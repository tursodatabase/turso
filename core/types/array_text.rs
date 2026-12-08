use std::fmt::Write;

use crate::dialect::Dialect;
use crate::numeric::Numeric;
use crate::types::{TextOutput, Value};
use crate::vdbe::array_value::{
    inner_array, ArrayValue, ArrayView, DEFAULT_LOWER_BOUND, MAX_DIMENSIONS,
};
use crate::{LimboError, Result};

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

/// Why a text is not the text of an array.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArrayTextError {
    Malformed,
    /// The text has more than MAX_DIMENSIONS dimensions.
    TooManyDimensions,
    /// A bound `[5:3]` has an upper bound below its lower bound.
    UpperBoundBelowLower,
    /// A bound `[1:2147483647]` has the largest upper bound, which a subscript cannot reach.
    UpperBoundTooLarge,
    /// A bound `[-5:2147483646]` is longer than a dimension can be.
    DimensionTooLong,
}

impl ArrayTextError {
    /// The error that a statement gives for the text `text`.
    pub fn into_error(self, text: &str) -> LimboError {
        match self {
            Self::Malformed => LimboError::MalformedArrayLiteral(text.to_string()),
            Self::TooManyDimensions => LimboError::ArrayTooManyDimensions {
                dimensions: MAX_DIMENSIONS + 1,
                maximum: MAX_DIMENSIONS,
            },
            Self::UpperBoundBelowLower => {
                LimboError::ArrayShape("upper bound cannot be less than lower bound".to_string())
            }
            Self::UpperBoundTooLarge => LimboError::ArrayBoundTooLarge {
                which: "upper",
                bound: i64::from(i32::MAX),
            },
            Self::DimensionTooLong => LimboError::ArraySizeTooLarge,
        }
    }
}

/// [parse_text_array_of_texts_value] that says why a text is refused.
pub fn read_text_array_of_texts(text: &str) -> std::result::Result<ArrayValue, ArrayTextError> {
    read_text_array_as(text, UnquotedElements::Texts)
}

/// How an unquoted element other than NULL is read.
#[derive(Clone, Copy, PartialEq, Eq)]
enum UnquotedElements {
    /// As an integer, then a float, then a text.
    Numbers,
    Texts,
}

fn parse_text_array_as(text: &str, unquoted: UnquotedElements) -> Option<ArrayValue> {
    read_text_array_as(text, unquoted).ok()
}

fn read_text_array_as(
    text: &str,
    unquoted: UnquotedElements,
) -> std::result::Result<ArrayValue, ArrayTextError> {
    let (bounds, body) = split_bounds(crate::util::trim_ascii_whitespace(text))?;
    let mut chars = body.char_indices().peekable();
    let (elements, dimensions) = parse_level(&mut chars, unquoted, &bounds, 0)?;
    if chars.any(|(_, c)| !is_array_space(c)) {
        return Err(ArrayTextError::Malformed);
    }
    if !bounds.is_empty() && bounds.len() != dimensions as usize {
        return Err(ArrayTextError::Malformed);
    }
    Ok(ArrayValue {
        dimensions,
        lower_bound: bounds
            .first()
            .map_or(DEFAULT_LOWER_BOUND, |(lower, _)| *lower),
        elements,
    })
}

/// Whether `c` is white space to `array_in`, which skips only ASCII white space.
fn is_array_space(c: char) -> bool {
    matches!(c, ' ' | '\t' | '\n' | '\r' | '\u{0b}' | '\u{0c}')
}

/// Splits the bounds of `[0:1][1:2]={{1,2}}` from its braces, where `[2]` stands for `[1:2]`.
/// The lower and upper bound of each dimension, and the text of the braces.
type SplitBounds<'a> = (Vec<(i32, i32)>, &'a str);

fn split_bounds(text: &str) -> std::result::Result<SplitBounds<'_>, ArrayTextError> {
    let mut bounds = Vec::new();
    let mut rest = text;
    while let Some(after) = rest.trim_start_matches(is_array_space).strip_prefix('[') {
        if bounds.len() == MAX_DIMENSIONS as usize {
            return Err(ArrayTextError::TooManyDimensions);
        }
        let (range, after) = after.split_once(']').ok_or(ArrayTextError::Malformed)?;
        let number = |text: &str| text.parse().map_err(|_| ArrayTextError::Malformed);
        let (lower, upper) = match range.split_once(':') {
            Some((lower, upper)) => (number(lower)?, number(upper)?),
            None => (DEFAULT_LOWER_BOUND, number(range)?),
        };
        if upper < lower {
            return Err(ArrayTextError::UpperBoundBelowLower);
        }
        if upper == i32::MAX {
            return Err(ArrayTextError::UpperBoundTooLarge);
        }
        if i64::from(upper) - i64::from(lower) + 1 > i64::from(i32::MAX) {
            return Err(ArrayTextError::DimensionTooLong);
        }
        bounds.push((lower, upper));
        rest = after;
    }
    if bounds.is_empty() {
        return Ok((bounds, text));
    }
    let body = rest
        .trim_start_matches(is_array_space)
        .strip_prefix('=')
        .ok_or(ArrayTextError::Malformed)?;
    Ok((bounds, body.trim_start_matches(is_array_space)))
}

type Chars<'a> = std::iter::Peekable<std::str::CharIndices<'a>>;

/// Reads one `{...}` as `array_in` does, after the cursor has reached its `{`. `bounds` are the
/// bounds that the text gives, and `depth` the dimension that is read. A sub-array becomes a nested
/// array blob, and all sub-arrays of a level have the same shape. Returns the elements and the
/// number of dimensions, or the reason the literal is refused.
fn parse_level(
    chars: &mut Chars<'_>,
    unquoted: UnquotedElements,
    bounds: &[(i32, i32)],
    depth: usize,
) -> std::result::Result<(Vec<Value>, u32), ArrayTextError> {
    let malformed = ArrayTextError::Malformed;
    skip_whitespace(chars);
    if chars.next().ok_or(malformed)?.1 != '{' {
        return Err(malformed);
    }
    if depth >= MAX_DIMENSIONS as usize {
        return Err(ArrayTextError::TooManyDimensions);
    }
    if !bounds.is_empty() && depth >= bounds.len() {
        return Err(malformed);
    }
    let mut elements = Vec::new();
    let mut dimensions = 1;
    let mut sub_dimensions = 0;
    let mut shape: Option<usize> = None;
    let mut empty_sub_arrays = 0;
    let mut first_is_sub_array = None;
    skip_whitespace(chars);
    if chars.next_if(|(_, c)| *c == '}').is_some() {
        return if bounds.get(depth).is_none() {
            Ok((elements, 1))
        } else {
            Err(malformed)
        };
    }
    loop {
        skip_whitespace(chars);
        let is_sub_array = chars.peek().ok_or(malformed)?.1 == '{';
        if *first_is_sub_array.get_or_insert(is_sub_array) != is_sub_array {
            return Err(malformed);
        }
        if is_sub_array {
            let (sub, nested) = parse_level(chars, unquoted, bounds, depth + 1)?;
            if shape.is_some_and(|first| first != sub.len()) {
                return Err(malformed);
            }
            shape = Some(sub.len());
            if sub.is_empty() {
                empty_sub_arrays += 1;
            } else {
                if elements.is_empty() {
                    sub_dimensions = nested;
                } else if sub_dimensions != nested {
                    return Err(malformed);
                }
                dimensions = nested + 1;
                let lower_bound = bounds
                    .get(depth + 1)
                    .map_or(DEFAULT_LOWER_BOUND, |(lower, _)| *lower);
                elements.push(
                    ArrayValue {
                        dimensions: nested,
                        lower_bound,
                        elements: sub,
                    }
                    .encode()
                    .map_err(|_| malformed)?,
                );
            }
        } else {
            elements.push(parse_element(chars, unquoted).ok_or(malformed)?);
        }
        skip_whitespace(chars);
        match chars.next().ok_or(malformed)?.1 {
            ',' => {}
            '}' => break,
            _ => return Err(malformed),
        }
    }
    if empty_sub_arrays > 0 {
        return if bounds.is_empty() {
            Ok((Vec::new(), 1))
        } else {
            Err(malformed)
        };
    }
    if let Some((lower, upper)) = bounds.get(depth) {
        if i64::from(*upper) - i64::from(*lower) + 1 != elements.len() as i64 {
            return Err(malformed);
        }
    }
    Ok((elements, dimensions))
}

/// Reads one element: white space, then either a quoted text or an unquoted one, then white space.
/// A quote must cover the whole element, as in `array_in`.
fn parse_element(chars: &mut Chars<'_>, unquoted: UnquotedElements) -> Option<Value> {
    skip_whitespace(chars);
    if chars.next_if(|(_, c)| *c == '"').is_some() {
        let mut element = String::new();
        loop {
            match chars.next()?.1 {
                '"' => break,
                '\\' => element.push(chars.next()?.1),
                c => element.push(c),
            }
        }
        skip_whitespace(chars);
        return matches!(chars.peek()?.1, ',' | '}').then(|| Value::build_text(element));
    }
    let mut element = String::new();
    let mut escaped = false;
    let mut kept = 0;
    loop {
        let &(_, c) = chars.peek()?;
        match c {
            '"' | '{' => return None,
            ',' | '}' => break,
            '\\' => {
                chars.next();
                element.push(chars.next()?.1);
                escaped = true;
                kept = element.len();
            }
            _ => {
                chars.next();
                element.push(c);
                if !is_array_space(c) {
                    kept = element.len();
                }
            }
        }
    }
    element.truncate(kept);
    if element.is_empty() {
        return None;
    }
    if escaped {
        return Some(Value::build_text(element));
    }
    if element.eq_ignore_ascii_case("null") {
        return Some(Value::Null);
    }
    if unquoted == UnquotedElements::Texts {
        return Some(Value::build_text(element));
    }
    if let Ok(i) = element.parse::<i64>() {
        return Some(Value::from_i64(i));
    }
    match element.parse::<f64>() {
        Ok(f) if f.is_finite() => Some(Value::from_f64(f)),
        Ok(_) => None,
        Err(_) => Some(Value::build_text(element)),
    }
}

fn skip_whitespace(chars: &mut Chars<'_>) {
    while chars.next_if(|(_, c)| is_array_space(*c)).is_some() {}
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
    let shape = ArrayValue::decode(blob)?.shape()?;
    if shape.iter().any(|(lower, _)| *lower != DEFAULT_LOWER_BOUND) {
        for (lower, length) in shape {
            let _ = write!(result, "[{lower}:{}]", i64::from(lower) + length as i64 - 1);
        }
        result.push('=');
    }
    write_braces(&mut result, &view, dialect, element_output.as_ref())?;
    Ok(result)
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
            matches!(c, ',' | '{' | '}' | '"' | '\\' | '\u{0b}') || c.is_ascii_whitespace()
        });
    if !needs_quoting {
        result.push_str(s);
        return;
    }
    result.push('"');
    for ch in s.chars() {
        if matches!(ch, '"' | '\\') {
            result.push('\\');
        }
        result.push(ch);
    }
    result.push('"');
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
    fn test_parse_text_array_follows_array_in() {
        let texts = |input: &str| parse_text_array_of_texts(input);
        assert_eq!(
            texts(r#"{a b, "c d" ,e\{f}"#).unwrap(),
            vec![
                Value::build_text("a b"),
                Value::build_text("c d"),
                Value::build_text("e{f")
            ]
        );
        assert_eq!(
            texts(r#"{"a\nb"}"#).unwrap(),
            vec![Value::build_text("anb")]
        );
        assert_eq!(
            texts("{\u{a0}a\u{a0}, b\u{3000}}").unwrap(),
            vec![
                Value::build_text("\u{a0}a\u{a0}"),
                Value::build_text("b\u{3000}")
            ]
        );
        assert_eq!(texts(r#"{"NULL",NULL}"#).unwrap()[1], Value::Null);
        assert_eq!(texts(r#"{"NULL"}"#).unwrap()[0], Value::build_text("NULL"));
        for malformed in [
            "{a}}",
            "{a,{b}}",
            "{a{b}",
            "{a,}",
            "{,a}",
            "{a,,b}",
            "{\"a}",
            "{{1,2},{3}}",
            "{{1},2}",
            "{{},{1}}",
            "{{1},{}}",
            "[1:1]={{}}",
            "{a} x",
            "{a}\u{a0}",
            r#"{a"b c"d}"#,
            r#"{"a"b}"#,
            r#"{"a" "b"}"#,
            r#"{a"b"}"#,
        ] {
            assert!(texts(malformed).is_none(), "{malformed}");
        }
    }

    #[test]
    fn parse_gives_the_number_of_dimensions_and_the_bounds_of_each() {
        let flat = parse_text_array_value("{1,2}").unwrap();
        assert_eq!(flat.dimensions, 1);
        let nested = parse_text_array_value("[1:2][0:1]={{1,2},{3,4}}").unwrap();
        assert_eq!((nested.dimensions, nested.lower_bound), (2, 1));
        let Value::Blob(first) = &nested.elements[0] else {
            panic!("a sub-array is a blob");
        };
        let first = ArrayValue::decode(first).unwrap();
        assert_eq!((first.dimensions, first.lower_bound), (1, 0));
        let deep = parse_text_array_value("{{{1},{2}},{{3},{4}}}").unwrap();
        assert_eq!(deep.dimensions, 3);
    }

    #[test]
    fn serialize_writes_the_bounds_of_every_dimension() {
        for text in [
            "{{1,2},{3,4}}",
            "[1:2][0:1]={{1,2},{3,4}}",
            "[0:1][1:1]={{1},{2}}",
            "{{{1},{2}},{{3},{4}}}",
        ] {
            let Some(Value::Blob(blob)) = parse_text_array_value(text).map(|a| a.encode().unwrap())
            else {
                panic!("{text}");
            };
            let written = serialize_array_from_blob(
                &blob,
                &crate::dialect::cannot_parse::DialectThatCannotParse,
                None,
            )
            .unwrap();
            assert_eq!(written, text);
        }
    }

    #[test]
    fn parse_reads_an_array_of_empty_arrays_as_empty() {
        for text in ["{{}}", "{{},{}}", "{ { } , { } }"] {
            let array = parse_text_array_value(text).unwrap();
            assert_eq!((array.dimensions, array.elements.len()), (1, 0), "{text}");
        }
    }

    #[test]
    fn test_parse_text_array_nested_gives_sub_arrays() {
        let nested = parse_text_array("{{1,2},{3,4}}").unwrap();
        assert_eq!(nested.len(), 2);
        let first = ArrayValue::decode(match &nested[0] {
            Value::Blob(blob) => blob,
            other => panic!("{other:?}"),
        })
        .unwrap();
        assert_eq!(first.elements, vec![Value::from_i64(1), Value::from_i64(2)]);
    }

    #[test]
    fn test_text_array_literal_round_trips_through_the_parser() {
        let elements = [
            "a\nb",
            "tab\t",
            "q\"uote",
            "back\\slash",
            "",
            "NULL",
            "{x}",
            "é ü",
            "\u{1}",
        ];
        let literal = text_array_literal(elements);
        let parsed = parse_text_array_of_texts(&literal).unwrap();
        let expected: Vec<Value> = elements.iter().map(|e| Value::build_text(*e)).collect();
        assert_eq!(parsed, expected, "{literal}");
        assert_eq!(text_array_literal(["a\nb"]), "{\"a\nb\"}");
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
            "[1:2]={{1,2},{3,4}}",
            "[1:2][0:1][1:1]={{1,2},{3,4}}",
            "[1:2][0:2]={{1,2},{3,4}}",
            "[1:3][0:1]={{1,2},{3,4}}",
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
    #[test]
    fn a_text_of_more_than_six_dimensions_is_refused_as_such() {
        let nested = |levels: usize| format!("{}1{}", "{".repeat(levels), "}".repeat(levels));
        assert_eq!(read_text_array_of_texts(&nested(6)).unwrap().dimensions, 6);
        for levels in [7, 8] {
            assert_eq!(
                read_text_array_of_texts(&nested(levels)),
                Err(ArrayTextError::TooManyDimensions)
            );
        }
        for text in ["{{{{{{{{", "{{{{{{{1}}", "{{{{{{{a}}}}}}}"] {
            assert_eq!(
                read_text_array_of_texts(text),
                Err(ArrayTextError::TooManyDimensions),
                "{text}"
            );
        }
        let bounds = |count: usize| format!("{}={{1}}", "[1:1]".repeat(count));
        assert_eq!(
            read_text_array_of_texts(&bounds(7)),
            Err(ArrayTextError::TooManyDimensions)
        );
        assert_eq!(
            read_text_array_of_texts("[1:1][1:1][1:1][1:1][1:1][1:1][x"),
            Err(ArrayTextError::TooManyDimensions)
        );
    }

    #[test]
    fn white_space_may_come_between_the_bounds() {
        let array = read_text_array_of_texts("[1:1] \r\n[1:2] ={{1,2}}").unwrap();
        assert_eq!(array.dimensions, 2);
        assert!(read_text_array_of_texts("[1:1][ 1:2]={{1,2}}").is_err());
    }

    #[test]
    fn a_text_deeper_than_its_bounds_is_malformed_before_the_limit() {
        assert_eq!(
            read_text_array_of_texts("[1:1][1:1][1:1][1:1][1:1]={{{{{{{a}}}}}}"),
            Err(ArrayTextError::Malformed)
        );
    }

    #[test]
    fn a_malformed_text_before_the_seventh_dimension_is_malformed() {
        for text in [
            "{x,{{{{{{{1}}}}}}}}",
            "{\"a\"b,{{{{{{{1}}}}}}}}",
            "[1:x][1:1][1:1][1:1][1:1][1:1][1:1]={1}",
        ] {
            assert_eq!(
                read_text_array_of_texts(text),
                Err(ArrayTextError::Malformed),
                "{text}"
            );
        }
    }
    #[test]
    fn a_bad_bound_is_refused_with_its_own_error() {
        for (text, error) in [
            ("[5:3]={1}", ArrayTextError::UpperBoundBelowLower),
            ("[0]={1}", ArrayTextError::UpperBoundBelowLower),
            ("[1:1][5:3]={{1}}", ArrayTextError::UpperBoundBelowLower),
            ("[5:3]={", ArrayTextError::UpperBoundBelowLower),
            ("[1:2147483647]={1}", ArrayTextError::UpperBoundTooLarge),
            ("[-5:2147483646]={1}", ArrayTextError::DimensionTooLong),
        ] {
            assert_eq!(read_text_array_of_texts(text), Err(error), "{text}");
        }
    }
}
