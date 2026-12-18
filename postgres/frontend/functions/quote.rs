//! Ports of `src/backend/utils/adt/quote.c`: `quote_ident`, `quote_literal`
//! and `quote_nullable`.
//!
//! [quote_identifier] is a port of the function of
//! `src/backend/utils/adt/ruleutils.c`, which `quote_ident` and `format`
//! call. It is here because the family of `ruleutils.c` has no module yet.

#[rustfmt::skip]
mod kwlist;

use std::borrow::Cow;

use turso_core::{Result, Value};

use crate::functions::call::Call;
use crate::functions::datum;
use crate::functions::{ports, set_ports, Port, SetPort};

pub(super) const PORTS: &[Port] = ports![quote_ident, quote_literal, quote_nullable];

pub(super) const SET_PORTS: &[SetPort] = set_ports![];

/// The category of a key word: the third field of `PG_KEYWORD`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum KeywordCategory {
    Unreserved,
    ColName,
    TypeFuncName,
    Reserved,
}

/// `quote_ident(text)`.
fn quote_ident(call: &Call<'_>) -> Result<Value> {
    Ok(datum::text(quote_identifier(
        call.text(0),
        quote_all_identifiers(call),
    )))
}

/// `quote_literal(text)`.
fn quote_literal(call: &Call<'_>) -> Result<Value> {
    Ok(datum::text(quote_literal_cstr(call.text(0))))
}

/// `quote_nullable(text)`. The function is not strict.
fn quote_nullable(call: &Call<'_>) -> Result<Value> {
    if call.is_null(0) {
        Ok(datum::text("NULL"))
    } else {
        quote_literal(call)
    }
}

/// The setting `quote_all_identifiers` of the session of `call`.
pub(super) fn quote_all_identifiers(call: &Call<'_>) -> bool {
    call.session().setting("quote_all_identifiers").as_deref() == Some("on")
}

/// `quote_identifier`: `ident` as it must be written in a statement. The
/// result has double quotes when `ident` is not a lowercase identifier, or
/// when it is a key word that an identifier cannot be.
pub(super) fn quote_identifier(ident: &str, quote_all_identifiers: bool) -> Cow<'_, str> {
    let bytes = ident.as_bytes();
    let mut safe = matches!(bytes.first(), Some(b'a'..=b'z' | b'_'))
        && bytes
            .iter()
            .all(|ch| matches!(ch, b'a'..=b'z' | b'0'..=b'9' | b'_'));
    if quote_all_identifiers {
        safe = false;
    }
    if safe {
        // An unreserved key word needs no quotes. A key word of another
        // category can be an identifier in some places only, so PostgreSQL
        // quotes it in all places.
        let category = scan_keyword_lookup(ident);
        if category.is_some_and(|category| category != KeywordCategory::Unreserved) {
            safe = false;
        }
    }
    if safe {
        return Cow::Borrowed(ident);
    }
    let mut result = String::with_capacity(ident.len() + 2);
    result.push('"');
    for ch in ident.chars() {
        if ch == '"' {
            result.push('"');
        }
        result.push(ch);
    }
    result.push('"');
    Cow::Owned(result)
}

/// `quote_literal_cstr`: `rawstr` as a string constant. A quote is written
/// two times. When the text has a backslash, each backslash is written two
/// times and the constant starts with `E`.
pub(super) fn quote_literal_cstr(rawstr: &str) -> String {
    let mut result = String::with_capacity(rawstr.len() + 3);
    if rawstr.contains('\\') {
        result.push('E');
    }
    result.push('\'');
    for ch in rawstr.chars() {
        if ch == '\'' || ch == '\\' {
            result.push(ch);
        }
        result.push(ch);
    }
    result.push('\'');
    result
}

/// `ScanKeywordLookup`: the category of `ident` when it is a key word.
/// PostgreSQL also finds a key word that has uppercase ASCII letters. No
/// caller here has such a text.
fn scan_keyword_lookup(ident: &str) -> Option<KeywordCategory> {
    kwlist::SCAN_KEYWORDS
        .binary_search_by(|(word, _)| word.as_bytes().cmp(ident.as_bytes()))
        .ok()
        .map(|at| kwlist::SCAN_KEYWORDS[at].1)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::functions::varlena::testing::*;
    use crate::functions::{oid_function_call, FixedSession, Site};

    #[test]
    #[rustfmt::skip]
    fn quote_ident_quotes_what_is_not_a_lowercase_identifier() {
        ok("quote_ident", DEFAULT, &[t("")], t("\"\""));
        ok("quote_ident", DEFAULT, &[t("abc")], t("abc"));
        ok("quote_ident", DEFAULT, &[t("a_b1")], t("a_b1"));
        ok("quote_ident", DEFAULT, &[t("_a")], t("_a"));
        ok("quote_ident", DEFAULT, &[t("1a")], t("\"1a\""));
        ok("quote_ident", DEFAULT, &[t("Abc")], t("\"Abc\""));
        ok("quote_ident", DEFAULT, &[t("aBc")], t("\"aBc\""));
        ok("quote_ident", DEFAULT, &[t("a b")], t("\"a b\""));
        ok("quote_ident", DEFAULT, &[t("a-b")], t("\"a-b\""));
        ok("quote_ident", DEFAULT, &[t("a\"b")], t("\"a\"\"b\""));
        ok("quote_ident", DEFAULT, &[t("\"")], t("\"\"\"\""));
        ok("quote_ident", DEFAULT, &[t("\"\"")], t("\"\"\"\"\"\""));
        ok("quote_ident", DEFAULT, &[t("select")], t("\"select\""));
        ok("quote_ident", DEFAULT, &[t("table")], t("\"table\""));
        ok("quote_ident", DEFAULT, &[t("user")], t("\"user\""));
        ok("quote_ident", DEFAULT, &[t("between")], t("\"between\""));
        ok("quote_ident", DEFAULT, &[t("authorization")], t("\"authorization\""));
        ok("quote_ident", DEFAULT, &[t("abort")], t("abort"));
        ok("quote_ident", DEFAULT, &[t("name")], t("name"));
        ok("quote_ident", DEFAULT, &[t("text")], t("text"));
        ok("quote_ident", DEFAULT, &[t("int")], t("\"int\""));
        ok("quote_ident", DEFAULT, &[t("integer")], t("\"integer\""));
        ok("quote_ident", DEFAULT, &[t("char")], t("\"char\""));
        ok("quote_ident", DEFAULT, &[t("été")], t("\"été\""));
        ok("quote_ident", DEFAULT, &[t("a$b")], t("\"a$b\""));
        ok("quote_ident", DEFAULT, &[t("a.b")], t("\"a.b\""));
        ok("quote_ident", DEFAULT, &[t("end")], t("\"end\""));
        ok("quote_ident", DEFAULT, &[t("zone")], t("zone"));
        ok("quote_ident", DEFAULT, &[t("analyse")], t("\"analyse\""));
        ok("quote_ident", DEFAULT, &[t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")], t("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"));
    }

    /// The reference server has 494 key words, and `quote_ident` quotes 164
    /// of them: `select count(*) filter (where quote_ident(word) <> word)
    /// from pg_get_keywords()`. The numbers of each category are those of
    /// `select catcode, count(*) from pg_get_keywords() group by 1`.
    #[test]
    fn the_key_words_are_those_of_the_server() {
        let count = |category| {
            kwlist::SCAN_KEYWORDS
                .iter()
                .filter(|(_, c)| *c == category)
                .count()
        };
        assert_eq!(kwlist::SCAN_KEYWORDS.len(), 494);
        assert_eq!(count(KeywordCategory::Unreserved), 330);
        assert_eq!(count(KeywordCategory::ColName), 63);
        assert_eq!(count(KeywordCategory::TypeFuncName), 23);
        assert_eq!(count(KeywordCategory::Reserved), 78);
        assert!(kwlist::SCAN_KEYWORDS
            .windows(2)
            .all(|pair| pair[0].0.as_bytes() < pair[1].0.as_bytes()));
        let quoted = kwlist::SCAN_KEYWORDS
            .iter()
            .filter(|(word, _)| quote_identifier(word, false) != *word)
            .count();
        assert_eq!(quoted, 164);
    }

    /// `set quote_all_identifiers = on; select quote_ident('abc')`.
    #[test]
    fn quote_all_identifiers_quotes_each_identifier() {
        let session = FixedSession::default().set("quote_all_identifiers", "on");
        let result = oid_function_call(
            crate::functions::tests::row_of("quote_ident").oid,
            &Site::DIRECT,
            &session,
            &[t("abc")],
        )
        .unwrap();
        assert_eq!(result, t("\"abc\""));
    }

    #[test]
    #[rustfmt::skip]
    fn quote_literal_and_quote_nullable_double_quotes_and_backslashes() {
        ok("quote_literal", DEFAULT, &[t("")], t("''"));
        ok("quote_literal", DEFAULT, &[t("abc")], t("'abc'"));
        ok("quote_literal", DEFAULT, &[t("it's")], t("'it''s'"));
        ok("quote_literal", DEFAULT, &[t("''")], t("''''''"));
        ok("quote_literal", DEFAULT, &[t("a\\b")], t("E'a\\\\b'"));
        ok("quote_literal", DEFAULT, &[t("\\")], t("E'\\\\'"));
        ok("quote_literal", DEFAULT, &[t("a\\'b")], t("E'a\\\\''b'"));
        ok("quote_literal", DEFAULT, &[t("\\\\")], t("E'\\\\\\\\'"));
        ok("quote_literal", DEFAULT, &[t("hé'é")], t("'hé''é'"));
        ok("quote_literal", DEFAULT, &[t("a\nb")], t("'a\nb'"));
        ok("quote_literal", DEFAULT, &[t("E'x'")], t("'E''x'''"));
        ok("quote_nullable", DEFAULT, &[t("")], t("''"));
        ok("quote_nullable", DEFAULT, &[t("abc")], t("'abc'"));
        ok("quote_nullable", DEFAULT, &[t("it's")], t("'it''s'"));
        ok("quote_nullable", DEFAULT, &[t("''")], t("''''''"));
        ok("quote_nullable", DEFAULT, &[t("a\\b")], t("E'a\\\\b'"));
        ok("quote_nullable", DEFAULT, &[t("\\")], t("E'\\\\'"));
        ok("quote_nullable", DEFAULT, &[t("a\\'b")], t("E'a\\\\''b'"));
        ok("quote_nullable", DEFAULT, &[t("\\\\")], t("E'\\\\\\\\'"));
        ok("quote_nullable", DEFAULT, &[t("hé'é")], t("'hé''é'"));
        ok("quote_nullable", DEFAULT, &[t("a\nb")], t("'a\nb'"));
        ok("quote_nullable", DEFAULT, &[t("E'x'")], t("'E''x'''"));
        ok("quote_nullable", DEFAULT, &[null()], t("NULL"));
    }
}
