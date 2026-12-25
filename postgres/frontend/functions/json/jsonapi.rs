//! Port of `src/common/jsonapi.c`: the JSON lexer and the recursive descent
//! parser.
//!
//! [pg_parse_json] reads a JSON text and calls the methods of a
//! [JsonSemAction] at each part of it, as PostgreSQL calls the function
//! pointers of its `JsonSemAction`. A method that an action does not write
//! does nothing, as a NULL pointer in C.
//!
//! In C a semantic action keeps a pointer to the lexer. Here each method
//! gets the lexer as its first argument.
//!
//! Not here: the incremental parser (`pg_parse_json_incremental`), which
//! only reads a backup manifest and the data of `COPY`. Its error types
//! `JSON_INCOMPLETE`, `JSON_INVALID_LEXER_TYPE` and `JSON_NESTING_TOO_DEEP`
//! are not here for that reason. `JSON_OUT_OF_MEMORY` and
//! `JSON_UNICODE_HIGH_ESCAPE` are errors of the frontend build of
//! PostgreSQL only. `JSON_UNICODE_UNTRANSLATABLE` cannot happen when the
//! encoding of the server is UTF8.

use std::cell::Cell;

use turso_core::{LimboError, Result};

use crate::functions::error::{Report, ERRCODE_STATEMENT_TOO_COMPLEX};

/// `JsonTokenType`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::functions) enum JsonTokenType {
    Invalid,
    String,
    Number,
    ObjectStart,
    ObjectEnd,
    ArrayStart,
    ArrayEnd,
    Comma,
    Colon,
    True,
    False,
    Null,
    End,
}

/// `JsonParseErrorType`, without `JSON_SUCCESS`.
#[derive(Debug)]
pub(in crate::functions) enum JsonParseErrorType {
    EscapingInvalid,
    EscapingRequired,
    ExpectedArrayFirst,
    ExpectedArrayNext,
    ExpectedColon,
    ExpectedEnd,
    ExpectedJson,
    ExpectedMore,
    ExpectedObjectFirst,
    ExpectedObjectNext,
    ExpectedString,
    InvalidToken,
    UnicodeCodePointZero,
    UnicodeEscapeFormat,
    UnicodeHighSurrogate,
    UnicodeLowSurrogate,
    /// `JSON_SEM_ACTION_FAILED`: a semantic action failed, with its error.
    /// In C the action has reported the error already.
    SemActionFailed(Box<LimboError>),
}

impl From<LimboError> for JsonParseErrorType {
    fn from(error: LimboError) -> Self {
        JsonParseErrorType::SemActionFailed(Box::new(error))
    }
}

/// The result of the lexer and of the parser.
type ParseResult = std::result::Result<(), JsonParseErrorType>;

/// `JsonParseContext`: where the parser is when it finds a token that it
/// does not expect.
#[derive(Clone, Copy)]
enum JsonParseContext {
    Value,
    String,
    ArrayStart,
    ArrayNext,
    ObjectStart,
    ObjectLabel,
    ObjectNext,
    End,
}

/// `JsonLexContext`. The fields that are pointers into the input in C are
/// byte offsets into `input` here.
pub(in crate::functions) struct JsonLexContext<'a> {
    pub(in crate::functions) input: &'a str,
    /// None is the NULL of C: the lexer is at the end of the input.
    token_start: Option<usize>,
    /// The offset of the byte after the token.
    pub(in crate::functions) token_terminator: usize,
    prev_token_terminator: usize,
    pub(in crate::functions) token_type: JsonTokenType,
    pub(in crate::functions) lex_level: i32,
    /// The number of the line of the token. The first line is line 1.
    pub(in crate::functions) line_number: i32,
    pub(in crate::functions) line_start: usize,
    need_escapes: bool,
    /// The text of the last string token without its escapes. The lexer
    /// fills it only when `need_escapes` is set.
    strval: String,
}

/// `makeJsonLexContextCstringLen`. With `need_escapes`, the lexer keeps the
/// text of each string without its escapes for the semantic actions.
pub(in crate::functions) fn make_json_lex_context_cstring_len(
    json: &str,
    need_escapes: bool,
) -> JsonLexContext<'_> {
    JsonLexContext {
        input: json,
        token_start: None,
        token_terminator: 0,
        prev_token_terminator: 0,
        token_type: JsonTokenType::Invalid,
        lex_level: 0,
        line_number: 1,
        line_start: 0,
        need_escapes,
        strval: String::new(),
    }
}

impl<'a> JsonLexContext<'a> {
    /// The text from `start` to the end of the token before the current
    /// one: what the callers of C copy between `result_start` and
    /// `prev_token_terminator`.
    pub(in crate::functions) fn text_before_token(&self, start: usize) -> &'a str {
        &self.input[start..self.prev_token_terminator]
    }

    /// The offset of the start of the current token. Panics at the end of
    /// the input.
    pub(in crate::functions) fn token_start(&self) -> usize {
        self.token_start
            .expect("a token that is not the end of the input")
    }
}

/// `JsonSemAction`: what a caller of the parser does at each part of the
/// JSON text. Each method gets the lexer, whose current token is the token
/// after the part for the `_end` methods and for `scalar`.
pub(in crate::functions) trait JsonSemAction {
    fn object_start(&mut self, _lex: &JsonLexContext<'_>) -> Result<()> {
        Ok(())
    }

    fn object_end(&mut self, _lex: &JsonLexContext<'_>) -> Result<()> {
        Ok(())
    }

    fn array_start(&mut self, _lex: &JsonLexContext<'_>) -> Result<()> {
        Ok(())
    }

    fn array_end(&mut self, _lex: &JsonLexContext<'_>) -> Result<()> {
        Ok(())
    }

    /// `fname` is None when the lexer does not keep the texts of strings.
    /// An action that keeps the name takes it. `object_field_end` then
    /// gets None.
    fn object_field_start(
        &mut self,
        _lex: &JsonLexContext<'_>,
        _fname: &mut Option<String>,
        _isnull: bool,
    ) -> Result<()> {
        Ok(())
    }

    fn object_field_end(
        &mut self,
        _lex: &JsonLexContext<'_>,
        _fname: Option<&str>,
        _isnull: bool,
    ) -> Result<()> {
        Ok(())
    }

    fn array_element_start(&mut self, _lex: &JsonLexContext<'_>, _isnull: bool) -> Result<()> {
        Ok(())
    }

    fn array_element_end(&mut self, _lex: &JsonLexContext<'_>, _isnull: bool) -> Result<()> {
        Ok(())
    }

    /// `token` is the text of the scalar: a string without its escapes, or
    /// the characters of another token. It is None for a string when the
    /// lexer does not keep the texts of strings.
    fn scalar(
        &mut self,
        _lex: &JsonLexContext<'_>,
        _token: Option<String>,
        _tokentype: JsonTokenType,
    ) -> Result<()> {
        Ok(())
    }

    /// Whether the action has `object_field_start` or `object_field_end`.
    /// The parser copies the name of a field only for them.
    fn has_object_field(&self) -> bool {
        true
    }

    /// Whether the action has `scalar`. The parser copies the text of a
    /// scalar only for it.
    fn has_scalar(&self) -> bool {
        true
    }
}

/// `nullSemAction`: the action that does nothing, for a parse that only
/// tests the syntax.
pub(super) struct NullSemAction;

impl JsonSemAction for NullSemAction {
    fn has_object_field(&self) -> bool {
        false
    }

    fn has_scalar(&self) -> bool {
        false
    }
}

/// `pg_parse_json`: parses the text of `lex` and calls the methods of `sem`
/// at the parts of the text.
pub(in crate::functions) fn pg_parse_json(
    lex: &mut JsonLexContext<'_>,
    sem: &mut dyn JsonSemAction,
) -> ParseResult {
    // Get the first token.
    json_lex(lex)?;

    match lex_peek(lex) {
        JsonTokenType::ObjectStart => parse_object(lex, sem)?,
        JsonTokenType::ArrayStart => parse_array(lex, sem)?,
        // A JSON text can be one scalar.
        _ => parse_scalar(lex, sem)?,
    }

    lex_expect(JsonParseContext::End, lex, JsonTokenType::End)
}

/// `json_count_array_elements`: the number of elements of the array whose
/// first token is the current token of `lex`. An `array_start` method
/// calls it. It does not move `lex`.
pub(in crate::functions) fn json_count_array_elements(
    lex: &JsonLexContext<'_>,
) -> std::result::Result<i32, JsonParseErrorType> {
    // The copy does not need the texts of the strings.
    let mut copylex = JsonLexContext {
        input: lex.input,
        token_start: lex.token_start,
        token_terminator: lex.token_terminator,
        prev_token_terminator: lex.prev_token_terminator,
        token_type: lex.token_type,
        lex_level: lex.lex_level + 1,
        line_number: lex.line_number,
        line_start: lex.line_start,
        need_escapes: false,
        strval: String::new(),
    };

    let mut count = 0;
    lex_expect(
        JsonParseContext::ArrayStart,
        &mut copylex,
        JsonTokenType::ArrayStart,
    )?;
    if lex_peek(&copylex) != JsonTokenType::ArrayEnd {
        loop {
            count += 1;
            parse_array_element(&mut copylex, &mut NullSemAction)?;
            if copylex.token_type != JsonTokenType::Comma {
                break;
            }
            json_lex(&mut copylex)?;
        }
    }
    lex_expect(
        JsonParseContext::ArrayNext,
        &mut copylex,
        JsonTokenType::ArrayEnd,
    )?;

    Ok(count)
}

/// `lex_peek`: the current token.
fn lex_peek(lex: &JsonLexContext<'_>) -> JsonTokenType {
    lex.token_type
}

/// `lex_expect`: moves to the next token when the current token is `token`,
/// and fails when it is not.
fn lex_expect(
    ctx: JsonParseContext,
    lex: &mut JsonLexContext<'_>,
    token: JsonTokenType,
) -> ParseResult {
    if lex_peek(lex) == token {
        json_lex(lex)
    } else {
        Err(report_parse_error(ctx, lex))
    }
}

fn parse_scalar(lex: &mut JsonLexContext<'_>, sem: &mut dyn JsonSemAction) -> ParseResult {
    let tok = lex_peek(lex);

    // A scalar is a string, a number, true, false or null.
    if !matches!(
        tok,
        JsonTokenType::String
            | JsonTokenType::Number
            | JsonTokenType::True
            | JsonTokenType::False
            | JsonTokenType::Null
    ) {
        return Err(report_parse_error(JsonParseContext::Value, lex));
    }

    // With no semantic function, only read the token.
    if !sem.has_scalar() {
        return json_lex(lex);
    }

    // The text of a string without its escapes, or the characters of
    // another token.
    let val = if tok == JsonTokenType::String {
        lex.need_escapes.then(|| lex.strval.clone())
    } else {
        Some(lex.input[lex.token_start()..lex.token_terminator].to_string())
    };

    // Read the token.
    json_lex(lex)?;

    sem.scalar(lex, val, tok)?;
    Ok(())
}

/// An object field is `"name" : value`, where the value is a scalar, an
/// object or an array.
fn parse_object_field(lex: &mut JsonLexContext<'_>, sem: &mut dyn JsonSemAction) -> ParseResult {
    if lex_peek(lex) != JsonTokenType::String {
        return Err(report_parse_error(JsonParseContext::String, lex));
    }
    // The name is None when the lexer does not keep the texts of strings.
    let mut fname = (sem.has_object_field() && lex.need_escapes).then(|| lex.strval.clone());
    json_lex(lex)?;

    lex_expect(JsonParseContext::ObjectLabel, lex, JsonTokenType::Colon)?;

    let tok = lex_peek(lex);
    let isnull = tok == JsonTokenType::Null;

    sem.object_field_start(lex, &mut fname, isnull)?;

    match tok {
        JsonTokenType::ObjectStart => parse_object(lex, sem)?,
        JsonTokenType::ArrayStart => parse_array(lex, sem)?,
        _ => parse_scalar(lex, sem)?,
    }

    sem.object_field_end(lex, fname.as_deref(), isnull)?;
    Ok(())
}

/// An object is a sequence of object fields between braces, with commas
/// between the fields. It can be empty.
fn parse_object(lex: &mut JsonLexContext<'_>, sem: &mut dyn JsonSemAction) -> ParseResult {
    let _depth = check_stack_depth()?;

    sem.object_start(lex)?;

    // The data of an object is one level deeper than the object. The level
    // goes up after the method for the start of the object and goes down
    // before the method for its end.
    lex.lex_level += 1;

    assert!(lex_peek(lex) == JsonTokenType::ObjectStart);
    json_lex(lex)?;

    match lex_peek(lex) {
        JsonTokenType::String => {
            parse_object_field(lex, sem)?;
            while lex_peek(lex) == JsonTokenType::Comma {
                json_lex(lex)?;
                parse_object_field(lex, sem)?;
            }
        }
        JsonTokenType::ObjectEnd => {}
        // A first token in the object that is not valid.
        _ => return Err(report_parse_error(JsonParseContext::ObjectStart, lex)),
    }

    lex_expect(JsonParseContext::ObjectNext, lex, JsonTokenType::ObjectEnd)?;

    lex.lex_level -= 1;

    sem.object_end(lex)?;
    Ok(())
}

fn parse_array_element(lex: &mut JsonLexContext<'_>, sem: &mut dyn JsonSemAction) -> ParseResult {
    let tok = lex_peek(lex);
    let isnull = tok == JsonTokenType::Null;

    sem.array_element_start(lex, isnull)?;

    // An array element is an object, an array or a scalar.
    match tok {
        JsonTokenType::ObjectStart => parse_object(lex, sem)?,
        JsonTokenType::ArrayStart => parse_array(lex, sem)?,
        _ => parse_scalar(lex, sem)?,
    }

    sem.array_element_end(lex, isnull)?;
    Ok(())
}

/// An array is a sequence of array elements between brackets, with commas
/// between the elements. It can be empty.
fn parse_array(lex: &mut JsonLexContext<'_>, sem: &mut dyn JsonSemAction) -> ParseResult {
    let _depth = check_stack_depth()?;

    sem.array_start(lex)?;

    // The data of an array is one level deeper than the array. The level
    // goes up after the method for the start of the array and goes down
    // before the method for its end.
    lex.lex_level += 1;

    lex_expect(JsonParseContext::ArrayStart, lex, JsonTokenType::ArrayStart)?;
    if lex_peek(lex) != JsonTokenType::ArrayEnd {
        parse_array_element(lex, sem)?;

        while lex_peek(lex) == JsonTokenType::Comma {
            json_lex(lex)?;
            parse_array_element(lex, sem)?;
        }
    }

    lex_expect(JsonParseContext::ArrayNext, lex, JsonTokenType::ArrayEnd)?;

    lex.lex_level -= 1;

    sem.array_end(lex)?;
    Ok(())
}

/// The characters of a token of letters and digits, for the report of a
/// token that is not valid. A byte of a character that is not ASCII is one
/// of them.
fn json_alphanumeric_char(c: u8) -> bool {
    c.is_ascii_alphanumeric() || c == b'_' || c >= 0x80
}

/// `json_lex`: reads one token from the input.
pub(super) fn json_lex(lex: &mut JsonLexContext<'_>) -> ParseResult {
    let input = lex.input.as_bytes();
    let end = input.len();
    let mut s = lex.token_terminator;

    // Skip the whitespace before the token.
    while s < end && matches!(input[s], b' ' | b'\t' | b'\n' | b'\r') {
        if input[s] == b'\n' {
            lex.line_number += 1;
            lex.line_start = s + 1;
        }
        s += 1;
    }
    lex.token_start = Some(s);

    if s >= end {
        lex.token_start = None;
        lex.prev_token_terminator = lex.token_terminator;
        lex.token_terminator = s;
        lex.token_type = JsonTokenType::End;
        return Ok(());
    }

    // A token of one character: a punctuation mark.
    let punctuation = match input[s] {
        b'{' => Some(JsonTokenType::ObjectStart),
        b'}' => Some(JsonTokenType::ObjectEnd),
        b'[' => Some(JsonTokenType::ArrayStart),
        b']' => Some(JsonTokenType::ArrayEnd),
        b',' => Some(JsonTokenType::Comma),
        b':' => Some(JsonTokenType::Colon),
        _ => None,
    };
    if let Some(token_type) = punctuation {
        lex.prev_token_terminator = lex.token_terminator;
        lex.token_terminator = s + 1;
        lex.token_type = token_type;
        return Ok(());
    }

    match input[s] {
        b'"' => {
            json_lex_string(lex)?;
            lex.token_type = JsonTokenType::String;
        }
        b'-' => {
            // A negative number.
            json_lex_number(lex, s + 1)?;
            lex.token_type = JsonTokenType::Number;
        }
        b'0'..=b'9' => {
            // A positive number.
            json_lex_number(lex, s)?;
            lex.token_type = JsonTokenType::Number;
        }
        _ => {
            // The only valid tokens here are true, false and null. For the
            // report of an error, read to the first character that is not a
            // letter or a digit, so that the report has the whole word.
            let mut p = s;
            while p < end && json_alphanumeric_char(input[p]) {
                p += 1;
            }

            // A punctuation mark or another character that is not expected:
            // the report has that one character.
            if p == s {
                lex.prev_token_terminator = lex.token_terminator;
                lex.token_terminator = s + 1;
                return Err(JsonParseErrorType::InvalidToken);
            }

            lex.prev_token_terminator = lex.token_terminator;
            lex.token_terminator = p;
            lex.token_type = match &input[s..p] {
                b"true" => JsonTokenType::True,
                b"null" => JsonTokenType::Null,
                b"false" => JsonTokenType::False,
                _ => return Err(JsonParseErrorType::InvalidToken),
            };
        }
    }

    Ok(())
}

/// `is_utf16_surrogate_first` of `mb/pg_wchar.h`.
// The same functions are private in `varlena.rs`.
fn is_utf16_surrogate_first(c: u32) -> bool {
    (0xD800..=0xDBFF).contains(&c)
}

/// `is_utf16_surrogate_second` of `mb/pg_wchar.h`.
fn is_utf16_surrogate_second(c: u32) -> bool {
    (0xDC00..=0xDFFF).contains(&c)
}

/// `surrogate_pair_to_codepoint` of `mb/pg_wchar.h`.
fn surrogate_pair_to_codepoint(first: u32, second: u32) -> u32 {
    ((first & 0x3FF) << 10) + 0x10000 + (second & 0x3FF)
}

/// `json_lex_string`: reads a string token, whose first character is at
/// `lex.token_start`. With `need_escapes`, `lex.strval` gets the text of the
/// string without its escapes.
///
/// Each error return moves `lex.token_terminator` to the place after the
/// character that has the error.
fn json_lex_string(lex: &mut JsonLexContext<'_>) -> ParseResult {
    let input_str = lex.input;
    let input = input_str.as_bytes();
    let end = input.len();
    let mut hi_surrogate: Option<u32> = None;

    // `FAIL_AT_CHAR_END`: the error is at the character that starts at `s`.
    macro_rules! fail_at_char_end {
        ($s:expr, $code:expr) => {{
            let s: usize = $s;
            let charlen = input_str[s..].chars().next().map_or(0, char::len_utf8);
            lex.token_terminator = s + charlen;
            return Err($code);
        }};
    }
    // `FAIL_OR_INCOMPLETE_AT_CHAR_START`: the input ended in the string.
    macro_rules! fail_at_char_start {
        ($s:expr, $code:expr) => {{
            lex.token_terminator = $s;
            return Err($code);
        }};
    }

    if lex.need_escapes {
        lex.strval.clear();
    }

    let mut s = lex.token_start();
    loop {
        s += 1;
        // The input ends before the string ends.
        if s >= end {
            fail_at_char_start!(s, JsonParseErrorType::InvalidToken);
        } else if input[s] == b'"' {
            break;
        } else if input[s] == b'\\' {
            // An escape.
            s += 1;
            if s >= end {
                fail_at_char_start!(s, JsonParseErrorType::InvalidToken);
            } else if input[s] == b'u' {
                let mut ch: u32 = 0;
                for _ in 1..=4 {
                    s += 1;
                    if s >= end {
                        fail_at_char_start!(s, JsonParseErrorType::InvalidToken);
                    }
                    match char::from(input[s]).to_digit(16) {
                        Some(digit) => ch = ch * 16 + digit,
                        None => fail_at_char_end!(s, JsonParseErrorType::UnicodeEscapeFormat),
                    }
                }
                if lex.need_escapes {
                    // Combine the two halves of a surrogate pair.
                    if is_utf16_surrogate_first(ch) {
                        if hi_surrogate.is_some() {
                            fail_at_char_end!(s, JsonParseErrorType::UnicodeHighSurrogate);
                        }
                        hi_surrogate = Some(ch);
                        continue;
                    } else if is_utf16_surrogate_second(ch) {
                        let Some(hi) = hi_surrogate.take() else {
                            fail_at_char_end!(s, JsonParseErrorType::UnicodeLowSurrogate);
                        };
                        ch = surrogate_pair_to_codepoint(hi, ch);
                    }

                    if hi_surrogate.is_some() {
                        fail_at_char_end!(s, JsonParseErrorType::UnicodeLowSurrogate);
                    }

                    // The type text cannot hold the code point zero.
                    if ch == 0 {
                        fail_at_char_end!(s, JsonParseErrorType::UnicodeCodePointZero);
                    }

                    // The encoding of the server is UTF8, so each code
                    // point has a character.
                    lex.strval
                        .push(char::from_u32(ch).expect("a code point that is not a surrogate"));
                }
            } else if lex.need_escapes {
                if hi_surrogate.is_some() {
                    fail_at_char_end!(s, JsonParseErrorType::UnicodeLowSurrogate);
                }

                match input[s] {
                    b'"' | b'\\' | b'/' => lex.strval.push(char::from(input[s])),
                    b'b' => lex.strval.push('\u{8}'),
                    b'f' => lex.strval.push('\u{c}'),
                    b'n' => lex.strval.push('\n'),
                    b'r' => lex.strval.push('\r'),
                    b't' => lex.strval.push('\t'),
                    _ => {
                        // Not a valid escape. The token starts here, so
                        // that the report has only the escape and not the
                        // whole string.
                        lex.token_start = Some(s);
                        fail_at_char_end!(s, JsonParseErrorType::EscapingInvalid);
                    }
                }
            } else if !b"\"\\/bfnrt".contains(&input[s]) {
                // The lexer does not keep the text, so it only tests the
                // escape.
                lex.token_start = Some(s);
                fail_at_char_end!(s, JsonParseErrorType::EscapingInvalid);
            }
        } else {
            if hi_surrogate.is_some() {
                fail_at_char_end!(s, JsonParseErrorType::UnicodeLowSurrogate);
            }

            // Go to the first byte that needs more work, and add all the
            // bytes before it in one step.
            let mut p = s;
            while p < end {
                let byte = input[p];
                if byte == b'\\' || byte == b'"' {
                    break;
                } else if byte <= 31 {
                    // RFC 4627 says that these characters must be escaped.
                    // The character cannot be printed, so it is not in the
                    // context of the report.
                    lex.token_terminator = p;
                    return Err(JsonParseErrorType::EscapingRequired);
                }
                p += 1;
            }

            if lex.need_escapes {
                lex.strval.push_str(&input_str[s..p]);
            }

            // The top of the loop adds one to `s`.
            s = p - 1;
        }
    }

    if hi_surrogate.is_some() {
        lex.token_terminator = s + 1;
        return Err(JsonParseErrorType::UnicodeLowSurrogate);
    }

    // The end of the string.
    lex.prev_token_terminator = lex.token_terminator;
    lex.token_terminator = s + 1;
    Ok(())
}

/// The scan of `json_lex_number`: whether the number that starts at `s` has
/// an error, and the offset of the byte after it.
///
/// A number of JSON has four parts:
///
/// 1. An optional minus sign, which the caller read.
/// 2. One `0`, or one or more digits whose first digit is not `0`.
/// 3. An optional fraction: a period and one or more digits.
/// 4. An optional exponent: `e` or `E`, an optional sign and one or more
///    digits.
fn scan_number(input: &[u8], mut s: usize) -> (bool, usize) {
    let end = input.len();
    let digit = |s: usize| s < end && input[s].is_ascii_digit();
    let mut error = false;

    // Part 2: the main digits.
    if s < end && input[s] == b'0' {
        s += 1;
    } else if s < end && (b'1'..=b'9').contains(&input[s]) {
        while digit(s) {
            s += 1;
        }
    } else {
        error = true;
    }

    // Part 3: the optional fraction.
    if s < end && input[s] == b'.' {
        s += 1;
        if !digit(s) {
            error = true;
        } else {
            while digit(s) {
                s += 1;
            }
        }
    }

    // Part 4: the optional exponent.
    if s < end && (input[s] == b'e' || input[s] == b'E') {
        s += 1;
        if s < end && (input[s] == b'+' || input[s] == b'-') {
            s += 1;
        }
        if !digit(s) {
            error = true;
        } else {
            while digit(s) {
                s += 1;
            }
        }
    }

    // Letters and digits after the number are a part of the token for the
    // report of the error, as in `json_lex`.
    while s < end && json_alphanumeric_char(input[s]) {
        error = true;
        s += 1;
    }

    (error, s)
}

/// `json_lex_number`: reads a number token. `s` is the offset of the first
/// character after the optional minus sign.
fn json_lex_number(lex: &mut JsonLexContext<'_>, s: usize) -> ParseResult {
    let (error, s) = scan_number(lex.input.as_bytes(), s);
    lex.prev_token_terminator = lex.token_terminator;
    lex.token_terminator = s;
    if error {
        return Err(JsonParseErrorType::InvalidToken);
    }
    Ok(())
}

/// `report_parse_error`: the error for the current token, which the parser
/// does not expect in the context `ctx`.
fn report_parse_error(ctx: JsonParseContext, lex: &JsonLexContext<'_>) -> JsonParseErrorType {
    // The input ended too early.
    if lex.token_start.is_none() || lex.token_type == JsonTokenType::End {
        return JsonParseErrorType::ExpectedMore;
    }

    match ctx {
        JsonParseContext::End => JsonParseErrorType::ExpectedEnd,
        JsonParseContext::Value => JsonParseErrorType::ExpectedJson,
        JsonParseContext::String => JsonParseErrorType::ExpectedString,
        JsonParseContext::ArrayStart => JsonParseErrorType::ExpectedArrayFirst,
        JsonParseContext::ArrayNext => JsonParseErrorType::ExpectedArrayNext,
        JsonParseContext::ObjectStart => JsonParseErrorType::ExpectedObjectFirst,
        JsonParseContext::ObjectLabel => JsonParseErrorType::ExpectedColon,
        JsonParseContext::ObjectNext => JsonParseErrorType::ExpectedObjectNext,
    }
}

/// `json_errdetail`: the detail message of a JSON error.
pub(in crate::functions) fn json_errdetail(
    error: &JsonParseErrorType,
    lex: &JsonLexContext<'_>,
) -> String {
    // The current token, for a message that prints it.
    let token = || &lex.input[lex.token_start()..lex.token_terminator];

    match error {
        JsonParseErrorType::EscapingInvalid => {
            format!("Escape sequence \"\\{}\" is invalid.", token())
        }
        JsonParseErrorType::EscapingRequired => format!(
            "Character with value 0x{:02x} must be escaped.",
            lex.input.as_bytes()[lex.token_terminator]
        ),
        JsonParseErrorType::ExpectedEnd => {
            format!("Expected end of input, but found \"{}\".", token())
        }
        JsonParseErrorType::ExpectedArrayFirst => {
            format!(
                "Expected array element or \"]\", but found \"{}\".",
                token()
            )
        }
        JsonParseErrorType::ExpectedArrayNext => {
            format!("Expected \",\" or \"]\", but found \"{}\".", token())
        }
        JsonParseErrorType::ExpectedColon => {
            format!("Expected \":\", but found \"{}\".", token())
        }
        JsonParseErrorType::ExpectedJson => {
            format!("Expected JSON value, but found \"{}\".", token())
        }
        JsonParseErrorType::ExpectedMore => "The input string ended unexpectedly.".to_string(),
        JsonParseErrorType::ExpectedObjectFirst => {
            format!("Expected string or \"}}\", but found \"{}\".", token())
        }
        JsonParseErrorType::ExpectedObjectNext => {
            format!("Expected \",\" or \"}}\", but found \"{}\".", token())
        }
        JsonParseErrorType::ExpectedString => {
            format!("Expected string, but found \"{}\".", token())
        }
        JsonParseErrorType::InvalidToken => format!("Token \"{}\" is invalid.", token()),
        JsonParseErrorType::UnicodeCodePointZero => {
            "\\u0000 cannot be converted to text.".to_string()
        }
        JsonParseErrorType::UnicodeEscapeFormat => {
            "\"\\u\" must be followed by four hexadecimal digits.".to_string()
        }
        JsonParseErrorType::UnicodeHighSurrogate => {
            "Unicode high surrogate must not follow a high surrogate.".to_string()
        }
        JsonParseErrorType::UnicodeLowSurrogate => {
            "Unicode low surrogate must follow a high surrogate.".to_string()
        }
        JsonParseErrorType::SemActionFailed(_) => {
            unreachable!("the semantic action has the error")
        }
    }
}

/// The bytes of stack that the ports of this family use before they fail.
const STACK_DEPTH_LIMIT: usize = 1024 * 1024;

thread_local! {
    /// The address of the stack at the outermost call of [check_stack_depth]
    /// whose [StackDepthGuard] is alive. None when there is no such guard.
    static STACK_BASE: Cell<Option<usize>> = const { Cell::new(None) };
}

/// A function that called [check_stack_depth] keeps this until it returns.
/// The guard of the outermost function clears [STACK_BASE], because the next
/// call on the thread can run on a different stack. The stack does not change
/// while a guard is alive, because a port does no I/O: it runs to its end.
#[must_use = "the depth is measured from the outermost function that keeps its guard"]
pub(in crate::functions) struct StackDepthGuard {
    outermost: bool,
}

impl Drop for StackDepthGuard {
    fn drop(&mut self) {
        if self.outermost {
            STACK_BASE.set(None);
        }
    }
}

/// `check_stack_depth` of `src/backend/utils/misc/stack_depth.c`: fails
/// when the stack is too deep. A function that calls itself for each level
/// of a JSON value calls it, so that a value with very many levels gives an
/// error and does not end the process. The function keeps the guard until it
/// returns: `let _depth = check_stack_depth()?;`.
// FIXME(pg-stack-depth): PostgreSQL compares the depth of the stack of the
// process with the setting `max_stack_depth` (2MB when the server starts).
// A port cannot read where the stack of its thread starts nor how large it
// is, and a thread of the engine can have a stack of only 2MB. So the depth
// here is from the outermost function that keeps its guard, and the limit is
// 1MB, half of PostgreSQL's 2MB. The stack that the engine used before that
// function does not count. PostgreSQL parses about 16000 levels of JSON
// arrays. The number of levels here is smaller and is not the
// same in each build: a frame of a build without optimization is larger, so
// that build reaches the limit at fewer levels (a debug build fails at 1000
// levels, which PostgreSQL parses). A function of the engine that gives the
// stack that is left, with the setting, replaces this.
pub(in crate::functions) fn check_stack_depth() -> Result<StackDepthGuard> {
    let marker = 0u8;
    let here = std::ptr::from_ref(&marker).addr();
    let Some(base) = STACK_BASE.get() else {
        STACK_BASE.set(Some(here));
        return Ok(StackDepthGuard { outermost: true });
    };
    // The stack grows to lower addresses. Two calls that the compiler puts in
    // one frame can have their markers in the other order.
    if base.saturating_sub(here) > STACK_DEPTH_LIMIT {
        return Err(
            Report::new(ERRCODE_STATEMENT_TOO_COMPLEX, "stack depth limit exceeded")
                .hint(format!(
                    "Increase the configuration parameter \"max_stack_depth\" (currently {}kB), \
             after ensuring the platform's stack depth limit is adequate.",
                    STACK_DEPTH_LIMIT / 1024
                ))
                .into(),
        );
    }
    Ok(StackDepthGuard { outermost: false })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn count_array_elements() {
        for (text, count) in [("[]", 0), ("[1]", 1), ("[1, [2, 3], {\"a\": [4]}]", 3)] {
            let mut lex = make_json_lex_context_cstring_len(text, false);
            json_lex(&mut lex).unwrap();
            assert_eq!(json_count_array_elements(&lex).unwrap(), count, "{text}");
            // The lexer did not move.
            assert_eq!(lex.token_type, JsonTokenType::ArrayStart);
        }
    }

    /// An embedder can run the statements of one thread on several stacks.
    /// Each stack is far from the other one, but no value here is deep.
    /// The first stack runs again at the end, because the new stack can be
    /// at a higher or at a lower address.
    #[test]
    fn the_depth_is_that_of_the_stack_that_runs() {
        let (_io, db) = crate::open_database(
            ":memory:",
            None,
            crate::OpenFlags::default(),
            crate::DatabaseOpts::new(),
        )
        .unwrap();
        let conn = crate::Connection::connect(&db).unwrap();
        let query = |sql: &str| {
            let rows = conn.prepare(sql)?.run_collect_rows()?;
            Ok::<_, crate::Error>(rows[0][0].to_string())
        };
        let check = |stack: &str| {
            for (sql, expected) in [
                (
                    "SELECT row_to_json(t)::text FROM (SELECT 1 AS a) t",
                    r#"{"a":1}"#,
                ),
                (
                    "SELECT json_agg(a)::text FROM (VALUES (1), (2)) AS t(a)",
                    "[1, 2]",
                ),
                ("SELECT '[[1]]'::json::text", "[[1]]"),
                ("SELECT to_jsonb(ARRAY[1])::text", "[1]"),
                (
                    r#"SELECT jsonb_set('{"a":{"b":1}}', '{a,b}', '2')::text"#,
                    r#"{"a": {"b": 2}}"#,
                ),
                (
                    r#"SELECT ('{"a":[1]}'::jsonb @> '{"a":[1]}'::jsonb)::text"#,
                    "true",
                ),
            ] {
                assert_eq!(query(sql).unwrap(), expected, "{stack}: {sql}");
            }
            let sql = "SELECT (repeat('[', 100000) || repeat(']', 100000))::json";
            assert_eq!(query(sql).unwrap_err().sqlstate, "54001", "{stack}");
        };
        check("the stack of the thread");
        stacker::grow(8 * STACK_DEPTH_LIMIT, || check("a second stack"));
        check("the stack of the thread, again");
    }
}
