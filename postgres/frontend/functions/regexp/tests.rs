//! Tests of the ports of `regexp.c`.
//!
//! A call has the collation `"C"`, as an argument with `COLLATE "C"` gives it
//! in SQL. The tests of other collations run in [under].

use std::cell::Cell;

use turso_core::LimboError;

use super::*;
use crate::error::PgError;
use crate::functions::arrayfuncs::tests::out;
use crate::functions::arrayfuncs::ArrayType;
use crate::functions::call::{oid_function_call, Site};
use crate::functions::pg_locale::tests::{PG_C_UTF8, PG_UNICODE_FAST};
use crate::functions::pg_locale::{C_COLLATION_OID, DEFAULT_COLLATION_OID};
use crate::functions::session::FixedSession;
use crate::functions::tests::row_of;

mod reference;
mod reference_unicode;

/// The collations with the locale `C.UTF-8` of the builtin provider. The
/// database has that locale, so the default collation is one of them.
const C_UTF8: &[Oid] = &[DEFAULT_COLLATION_OID, PG_C_UTF8];

/// The collation with the locale `PG_UNICODE_FAST` of the builtin provider.
const UNICODE_FAST: &[Oid] = &[PG_UNICODE_FAST];

thread_local! {
    /// The collation of the calls of a test.
    static COLLATION: Cell<Oid> = const { Cell::new(C_COLLATION_OID) };
}

/// Runs `cases` once with each of the collations `collations`.
fn under(collations: &[Oid], cases: impl Fn()) {
    for &collation in collations {
        COLLATION.set(collation);
        cases();
    }
    COLLATION.set(C_COLLATION_OID);
}

fn t(text: &str) -> Value {
    datum::text(text)
}

fn i(value: i32) -> Value {
    datum::int32(value)
}

/// The SQLSTATE, the message and the hint of an error.
type Refusal = (String, String, Option<String>);

fn refusal(error: LimboError) -> Refusal {
    let error = PgError::expect(&error).clone();
    assert_eq!(error.detail, None);
    (error.code.to_string(), error.message, error.hint)
}

/// The result of the function whose C function is `symbol` on `args`, with
/// the collation `collation`. The registry finds the port.
fn call_with(symbol: &str, collation: Oid, args: &[Value]) -> Result<Value> {
    let row = row_of(symbol);
    assert_eq!(row.pronargs as usize, args.len(), "arguments of {symbol}");
    oid_function_call(
        row.oid,
        &Site::with_collation(collation),
        &FixedSession::default(),
        args,
    )
}

fn call(symbol: &str, args: &[Value]) -> Result<Value> {
    call_with(symbol, COLLATION.get(), args)
}

fn eq_bool(symbol: &str, args: &[Value], expected: bool) {
    let result = call(symbol, args).unwrap();
    assert_eq!(datum::get_bool(&result), expected, "{symbol} {args:?}");
}

fn eq_int(symbol: &str, args: &[Value], expected: i32) {
    let result = call(symbol, args).unwrap();
    assert_eq!(datum::get_int32(&result), expected, "{symbol} {args:?}");
}

fn eq_text(symbol: &str, args: &[Value], expected: &str) {
    let result = call(symbol, args).unwrap();
    assert_eq!(datum::get_text(&result), expected, "{symbol} {args:?}");
}

fn eq_null(symbol: &str, args: &[Value]) {
    let result = call(symbol, args).unwrap();
    assert!(
        matches!(result, Value::Null),
        "{symbol} {args:?}: {result:?}"
    );
}

fn eq_error(symbol: &str, args: &[Value], code: &str, message: &str) {
    let error = refusal(call(symbol, args).unwrap_err());
    assert_eq!(
        error,
        (code.to_string(), message.to_string(), None),
        "{symbol} {args:?}"
    );
}

fn eq_error_hint(symbol: &str, args: &[Value], code: &str, message: &str, hint: &str) {
    let error = refusal(call(symbol, args).unwrap_err());
    let expected = (
        code.to_string(),
        message.to_string(),
        Some(hint.to_string()),
    );
    assert_eq!(error, expected, "{symbol} {args:?}");
}

/// The rows of a function that returns a set with one column.
fn set(symbol: &str, args: &[Value]) -> Result<Vec<Value>> {
    let row = row_of(symbol);
    assert_eq!(row.pronargs as usize, args.len(), "arguments of {symbol}");
    let port = crate::functions::tests::set_port(row.oid);
    let site = Site::with_collation(COLLATION.get());
    let session = FixedSession::default();
    port(&Call::new(&site, &session, args))?
        .map(|row| {
            let mut row = row?;
            assert_eq!(row.len(), 1);
            Ok(row.remove(0))
        })
        .collect()
}

/// The rows of a function that returns a set of `text`.
fn rows(symbol: &str, args: &[Value]) -> Result<Vec<String>> {
    let rows = set(symbol, args)?;
    Ok(rows
        .iter()
        .map(|row| datum::get_text(row).to_string())
        .collect())
}

fn eq_rows(symbol: &str, args: &[Value], expected: &[&str]) {
    assert_eq!(rows(symbol, args).unwrap(), expected, "{symbol} {args:?}");
}

fn eq_rows_error(symbol: &str, args: &[Value], code: &str, message: &str) {
    let error = refusal(rows(symbol, args).unwrap_err());
    assert_eq!(
        error,
        (code.to_string(), message.to_string(), None),
        "{symbol} {args:?}"
    );
}

/// The elements of a `text[]` value of the functions here: an array of one
/// dimension with the lower bound 1.
fn elements(array: &Value) -> Vec<Option<String>> {
    let array = ArrayType::from_datum(array);
    assert_eq!(array.elemtype(), TEXTOID);
    assert_eq!(array.ndim(), 1);
    assert_eq!(array.lbound(), [1]);
    assert_eq!(array.hasnull(), array.contains_nulls());
    array
        .iter()
        .map(|element| (!element.is_null()).then(|| element.text().to_string()))
        .collect()
}

/// The elements of the array of a function that returns `text[]`, or None
/// when the function returns NULL.
fn array(symbol: &str, args: &[Value]) -> Result<Option<Vec<Option<String>>>> {
    let result = call(symbol, args)?;
    Ok((!matches!(result, Value::Null)).then(|| elements(&result)))
}

fn owned(elements: &[Option<&str>]) -> Vec<Option<String>> {
    elements
        .iter()
        .map(|element| element.map(str::to_string))
        .collect()
}

fn eq_array(symbol: &str, args: &[Value], expected: &[Option<&str>]) {
    let result = array(symbol, args).unwrap();
    assert_eq!(result, Some(owned(expected)), "{symbol} {args:?}");
}

fn eq_array_null(symbol: &str, args: &[Value]) {
    assert_eq!(array(symbol, args).unwrap(), None, "{symbol} {args:?}");
}

fn eq_array_error(symbol: &str, args: &[Value], code: &str, message: &str) {
    let error = refusal(array(symbol, args).unwrap_err());
    assert_eq!(
        error,
        (code.to_string(), message.to_string(), None),
        "{symbol} {args:?}"
    );
}

fn eq_array_error_hint(symbol: &str, args: &[Value], code: &str, message: &str, hint: &str) {
    let error = refusal(array(symbol, args).unwrap_err());
    let expected = (
        code.to_string(),
        message.to_string(),
        Some(hint.to_string()),
    );
    assert_eq!(error, expected, "{symbol} {args:?}");
}

/// The elements of the arrays of a function that returns a set of `text[]`.
fn arrays(symbol: &str, args: &[Value]) -> Result<Vec<Vec<Option<String>>>> {
    Ok(set(symbol, args)?.iter().map(elements).collect())
}

fn eq_arrays(symbol: &str, args: &[Value], expected: &[&[Option<&str>]]) {
    let expected: Vec<_> = expected.iter().map(|elements| owned(elements)).collect();
    assert_eq!(arrays(symbol, args).unwrap(), expected, "{symbol} {args:?}");
}

fn eq_arrays_error(symbol: &str, args: &[Value], code: &str, message: &str) {
    let error = refusal(arrays(symbol, args).unwrap_err());
    assert_eq!(
        error,
        (code.to_string(), message.to_string(), None),
        "{symbol} {args:?}"
    );
}

/// The pattern of the engine for the `SIMILAR TO` pattern `pattern` with
/// the escape string `escape`: what the parser of PostgreSQL makes of
/// `SIMILAR TO pattern [ESCAPE escape]`.
fn similar_to_escape(pattern: &str, escape: Option<&str>) -> Value {
    match escape {
        Some(escape) => call("similar_to_escape_2", &[t(pattern), t(escape)]),
        None => call("similar_to_escape_1", &[t(pattern)]),
    }
    .unwrap()
}

/// `string SIMILAR TO pattern [ESCAPE escape]`.
fn similar_to(string: &str, pattern: &str, escape: Option<&str>, expected: bool) {
    let args = [t(string), similar_to_escape(pattern, escape)];
    eq_bool("textregexeq", &args, expected);
}

/// `SUBSTRING(string SIMILAR pattern ESCAPE escape)`.
fn substring_similar(string: &str, pattern: &str, escape: Option<&str>, expected: Option<&str>) {
    let args = [t(string), similar_to_escape(pattern, escape)];
    match expected {
        Some(expected) => eq_text("textregexsubstr", &args, expected),
        None => eq_null("textregexsubstr", &args),
    }
}

/// Checks which characters of Unicode a pattern matches. A pattern is
/// `(pattern, flags, length, hash)`: `regexp_replace(s, pattern, '', flags)`
/// has `length` characters and the hash `hash`
/// (`hashtextextended(.. COLLATE "C", 0)`), where `s` is the string of every
/// character in order.
fn every_character_matches(collations: &[Oid], patterns: &[(&str, &str, usize, i64)]) {
    let every_character: String = ('\u{1}'..='\u{10ffff}').collect();
    let every_character = t(&every_character);
    under(collations, || {
        for &(pattern, flags, length, hash) in patterns {
            let args = [every_character.clone(), t(pattern), t(""), t(flags)];
            let rest = call("textregexreplace", &args).unwrap();
            assert_eq!(
                datum::get_text(&rest).chars().count(),
                length,
                "{pattern} {flags}"
            );
            let rest_hash = call_with(
                "hashtextextended",
                C_COLLATION_OID,
                &[rest, datum::int64(0)],
            )
            .unwrap();
            assert_eq!(datum::get_int64(&rest_hash), hash, "{pattern} {flags}");
        }
    });
}

/// The text that `array_out` gives for the arrays, as PostgreSQL shows them.
#[test]
fn arrays_as_text() {
    let one = |symbol: &str, string: &str, pattern: &str| {
        out(&call(symbol, &[t(string), t(pattern)]).unwrap())
    };
    let matched = |string, pattern| one("regexp_match_no_flags", string, pattern);
    assert_eq!(
        matched("foobarbequebaz", "(bar)(x)?(beque)"),
        "{bar,NULL,beque}"
    );
    assert_eq!(
        matched(r#"a "b" \ {c},NULL"#, r#"(a) ("b") (\\) ({c}),(NULL)()"#),
        r#"{a,"\"b\"","\\","{c}","NULL",""}"#
    );
    assert_eq!(matched("abc", "b"), "{b}");
    assert_eq!(matched("abc", "x*"), r#"{""}"#);

    let split = |string, pattern| one("regexp_split_to_array_no_flags", string, pattern);
    assert_eq!(split("a b  c", r"\s"), r#"{a,b,"",c}"#);
    assert_eq!(split("", "x"), r#"{""}"#);
    assert_eq!(split("abc", ""), "{a,b,c}");

    let matches = |string: &str, pattern: &str| -> Vec<String> {
        let args = [t(string), t(pattern), t("g")];
        let rows = set("regexp_matches", &args).unwrap();
        rows.iter().map(out).collect()
    };
    assert_eq!(matches("ab a", "(a)(b)?"), ["{a,b}", "{a,NULL}"]);
    assert_eq!(matches("ab", "x*"), [r#"{""}"#; 3]);
    assert_eq!(matches("ab", "(x)*"), ["{NULL}"; 3]);
    assert!(matches("ab", "x").is_empty());
}

/// A call whose expression has no collation fails when it compiles the
/// pattern. PostgreSQL gives this error for
/// `(c1 || c2) ~ 'a'` where the columns have the collations `"C"` and
/// `"POSIX"`.
#[test]
fn no_collation_is_an_error() {
    let args = [t("a"), t("a")];
    let error =
        refusal(call_with("textregexeq", crate::functions::INVALID_OID, &args).unwrap_err());
    let expected = (
        "42P22".to_string(),
        "could not determine which collation to use for regular expression".to_string(),
        Some("Use the COLLATE clause to set the collation explicitly.".to_string()),
    );
    assert_eq!(error, expected);
}

/// The cache keeps the 32 patterns used last, and the one used last is
/// first. A pattern that left the cache compiles again to the same result.
#[test]
fn the_cache_keeps_the_patterns_used_last() {
    let pattern = |n: usize| format!("^cache{n}$");
    let cached = || -> Vec<String> {
        RE_ARRAY.with_borrow(|re_array| {
            re_array
                .iter()
                .map(|entry| entry.cre_pat.to_string())
                .collect()
        })
    };
    RE_ARRAY.with_borrow_mut(Vec::clear);

    for n in 0..MAX_CACHED_RES {
        eq_bool("textregexeq", &[t("cache0"), t(&pattern(n))], n == 0);
    }
    let expected: Vec<String> = (0..MAX_CACHED_RES).rev().map(pattern).collect();
    assert_eq!(cached(), expected);

    // A use moves the entry to the front.
    eq_bool("textregexeq", &[t("cache0"), t(&pattern(0))], true);
    assert_eq!(cached()[0], pattern(0));
    assert_eq!(cached()[1], pattern(MAX_CACHED_RES - 1));
    assert_eq!(cached().len(), MAX_CACHED_RES);

    // A new pattern goes to the front, and the last entry leaves.
    eq_bool("textregexeq", &[t("cache0"), t("^new$")], false);
    assert_eq!(cached()[0], "^new$");
    assert_eq!(cached().len(), MAX_CACHED_RES);
    assert!(!cached().contains(&pattern(1)));
    eq_bool("textregexeq", &[t("cache1"), t(&pattern(1))], true);

    // The flags and the collation are parts of the key.
    eq_bool("texticregexeq", &[t("CACHE1"), t(&pattern(1))], true);
    eq_bool("textregexeq", &[t("CACHE1"), t(&pattern(1))], false);
    assert_eq!(cached()[0], pattern(1));
    assert_eq!(cached()[1], pattern(1));

    // A pattern that does not compile is not cached.
    let before = cached();
    call("textregexeq", &[t("a"), t("(")]).unwrap_err();
    assert_eq!(cached(), before);
}

/// The limit of nesting is lower than in PostgreSQL (see `STACK_DEPTH_LIMIT`),
/// but a pattern past it gives the error of PostgreSQL and does not crash.
#[test]
fn the_nesting_limit() {
    let nested = |open: &str, n: usize| format!("{}a{}", open.repeat(n), ")".repeat(n));
    // 391 levels is the limit of a debug build. A release build passes more.
    eq_bool("textregexeq", &[t("a"), t(&nested("(", 391))], true);
    let too_complex = "invalid regular expression: regular expression is too complex";
    // PostgreSQL passes 6531 levels, and fails with this error at 6532.
    for n in [6532, 100_000] {
        eq_error(
            "textregexeq",
            &[t("a"), t(&nested("(", n))],
            "2201B",
            too_complex,
        );
    }
}
