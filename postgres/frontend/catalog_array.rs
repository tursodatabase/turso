//! The text form of the array columns of the stored catalog tables, such as
//! `pg_class.relacl` and `pg_constraint.conkey`. The form is the text that
//! PostgreSQL's `array_in` reads and `array_out` prints. The catalog keeps
//! only arrays of one dimension in this form.
//!
//! FIXME(pg-fmgr): this module hand-codes the text form of `array_in` and
//! `array_out`. The ports of the two functions need a session, and the code
//! that reads and writes catalog rows has none. A way to call a port without
//! a session replaces this module.

use turso_core::Value;

use crate::functions::arrayutils::MAXDIM;

/// The elements of the text of an array of texts, such as `{a,"b c",NULL}`.
/// None when the text is not the text of an array of one dimension. An
/// array of empty arrays, such as `{{},{}}`, has no elements.
pub(crate) fn parse_text_array_of_texts(text: &str) -> Option<Vec<Value>> {
    parse_text_array_as(text, UnquotedElements::Texts)
}

/// [parse_text_array_of_texts] for an array of integers, such as `{1,2}`:
/// an unquoted element that is an integer is an integer. Another element
/// is a text.
pub(crate) fn parse_text_array_of_integers(text: &str) -> Option<Vec<Value>> {
    parse_text_array_as(text, UnquotedElements::Integers)
}

/// How an unquoted element other than NULL is read.
#[derive(Clone, Copy, PartialEq, Eq)]
enum UnquotedElements {
    /// As an integer, or as a text when it is not one.
    Integers,
    Texts,
}

fn parse_text_array_as(text: &str, unquoted: UnquotedElements) -> Option<Vec<Value>> {
    let (bounds, body) = split_bounds(text.trim_matches(is_array_space))?;
    if bounds.len() > 1 {
        return None;
    }
    let mut chars = body.char_indices().peekable();
    let elements = parse_level(&mut chars, unquoted, &bounds, 0)?;
    if chars.any(|(_, c)| !is_array_space(c)) {
        return None;
    }
    Some(elements)
}

/// Whether `c` is white space to `array_in`, which skips only ASCII white space.
fn is_array_space(c: char) -> bool {
    matches!(c, ' ' | '\t' | '\n' | '\r' | '\u{0b}' | '\u{0c}')
}

/// Splits the bounds of `[0:1][1:2]={{1,2}}` from its braces, where `[2]` stands for `[1:2]`.
/// The lower and upper bound of each dimension, and the text of the braces.
type SplitBounds<'a> = (Vec<(i32, i32)>, &'a str);

fn split_bounds(text: &str) -> Option<SplitBounds<'_>> {
    let mut bounds = Vec::new();
    let mut rest = text;
    while let Some(after) = rest.trim_start_matches(is_array_space).strip_prefix('[') {
        if bounds.len() == MAXDIM {
            return None;
        }
        let (range, after) = after.split_once(']')?;
        let number = |text: &str| text.parse::<i32>().ok();
        let (lower, upper) = match range.split_once(':') {
            Some((lower, upper)) => (number(lower)?, number(upper)?),
            None => (1, number(range)?),
        };
        // A subscript cannot reach the upper bound `i32::MAX`, and a
        // dimension cannot be longer than `i32::MAX`.
        if upper < lower
            || upper == i32::MAX
            || i64::from(upper) - i64::from(lower) + 1 > i64::from(i32::MAX)
        {
            return None;
        }
        bounds.push((lower, upper));
        rest = after;
    }
    if bounds.is_empty() {
        return Some((bounds, text));
    }
    let body = rest.trim_start_matches(is_array_space).strip_prefix('=')?;
    Some((bounds, body.trim_start_matches(is_array_space)))
}

type Chars<'a> = std::iter::Peekable<std::str::CharIndices<'a>>;

/// Reads one `{...}` as `array_in` does, after the cursor has reached its `{`. `bounds` are the
/// bounds that the text gives, and `depth` the dimension that is read. Gives the elements, or
/// None when the text is malformed or has a sub-array with elements.
fn parse_level(
    chars: &mut Chars<'_>,
    unquoted: UnquotedElements,
    bounds: &[(i32, i32)],
    depth: usize,
) -> Option<Vec<Value>> {
    skip_whitespace(chars);
    if chars.next()?.1 != '{' || depth >= MAXDIM || (!bounds.is_empty() && depth >= bounds.len()) {
        return None;
    }
    let mut elements = Vec::new();
    let mut empty_sub_arrays = 0;
    let mut first_is_sub_array = None;
    skip_whitespace(chars);
    if chars.next_if(|(_, c)| *c == '}').is_some() {
        return bounds.get(depth).is_none().then_some(elements);
    }
    loop {
        skip_whitespace(chars);
        let is_sub_array = chars.peek()?.1 == '{';
        if *first_is_sub_array.get_or_insert(is_sub_array) != is_sub_array {
            return None;
        }
        if is_sub_array {
            if !parse_level(chars, unquoted, bounds, depth + 1)?.is_empty() {
                return None;
            }
            empty_sub_arrays += 1;
        } else {
            elements.push(parse_element(chars, unquoted)?);
        }
        skip_whitespace(chars);
        match chars.next()?.1 {
            ',' => {}
            '}' => break,
            _ => return None,
        }
    }
    if empty_sub_arrays > 0 {
        return bounds.is_empty().then_some(Vec::new());
    }
    if let Some((lower, upper)) = bounds.get(depth) {
        if i64::from(*upper) - i64::from(*lower) + 1 != elements.len() as i64 {
            return None;
        }
    }
    Some(elements)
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
    if unquoted == UnquotedElements::Integers {
        if let Ok(i) = element.parse::<i64>() {
            return Some(Value::from_i64(i));
        }
    }
    Some(Value::build_text(element))
}

fn skip_whitespace(chars: &mut Chars<'_>) {
    while chars.next_if(|(_, c)| is_array_space(*c)).is_some() {}
}

/// The text of an array of the texts `elements`, such as `{a,"b c"}`.
pub(crate) fn text_array_literal<'a>(elements: impl IntoIterator<Item = &'a str>) -> String {
    let mut result = String::from("{");
    for (i, element) in elements.into_iter().enumerate() {
        if i > 0 {
            result.push(',');
        }
        write_text_element(&mut result, element);
    }
    result.push('}');
    result
}

/// Writes one element of [text_array_literal]. An element that `array_in`
/// would read differently is quoted.
fn write_text_element(result: &mut String, s: &str) {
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

    #[test]
    fn parse_follows_array_in() {
        let texts = parse_text_array_of_texts;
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
        assert_eq!(texts(r#"{"café","你好 🌍"}"#).unwrap().len(), 2);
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
            "[1,2,3]",
        ] {
            assert!(texts(malformed).is_none(), "{malformed}");
        }
    }

    #[test]
    fn parse_refuses_an_array_of_more_than_one_dimension() {
        for text in ["{{1,2},{3,4}}", "[1:1][1:2]={{1,2}}", "{{{{{{{1}}}}}}}"] {
            assert!(parse_text_array_of_texts(text).is_none(), "{text}");
        }
    }

    #[test]
    fn parse_reads_an_array_of_empty_arrays_as_empty() {
        for text in ["{{}}", "{{},{}}", "{ { } , { } }"] {
            assert_eq!(parse_text_array_of_texts(text), Some(Vec::new()), "{text}");
        }
        assert!(parse_text_array_of_texts("{{{{{{{}}}}}}}").is_none());
    }

    #[test]
    fn parse_reads_integers() {
        assert_eq!(
            parse_text_array_of_integers(r#"{1, -2,"3",x,NULL}"#).unwrap(),
            vec![
                Value::from_i64(1),
                Value::from_i64(-2),
                Value::build_text("3"),
                Value::build_text("x"),
                Value::Null
            ]
        );
    }

    #[test]
    fn parse_reads_the_bounds_of_an_array_text() {
        for (text, count) in [
            ("{1,2}", 2),
            ("[1:2]={1,2}", 2),
            ("[2]={1,2}", 2),
            ("[0:1]={1,2}", 2),
            (" [-2:0] = {1,2,3} ", 3),
            ("[2147483646:2147483646]={1}", 1),
        ] {
            assert_eq!(parse_text_array_of_texts(text).unwrap().len(), count);
        }
    }

    #[test]
    fn parse_refuses_bounds_that_do_not_fit_the_elements() {
        for text in [
            "[0:3]={1,2}",
            "[0:1]={1,2,3}",
            "[1:0]={}",
            "[0:-1]={}",
            "[5:3]={1}",
            "[2147483647:2147483647]={1}",
            "[1:2147483647]={1}",
            "[-5:2147483646]={1}",
            "[x:1]={1,2}",
            "[ 0:1]={1,2}",
            "[0:1 ]={1,2}",
            "[0:1]",
            "[0:1]{1,2}",
            "[2]={1}",
            "[0]={}",
            "[]={}",
        ] {
            assert!(parse_text_array_of_texts(text).is_none(), "{text}");
        }
    }

    #[test]
    fn text_array_literal_round_trips_through_the_parser() {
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
}
