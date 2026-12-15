//! The errors of the core grammar and scanner of PostgreSQL (gram.y, scan.l)
//! that do not have the SQLSTATE syntax_error or that have a hint.
//!
//! pg_query gives the message of an error, but not its SQLSTATE and its
//! hint, so they come from the message. The parser of a statement and the
//! PL/pgSQL compiler, which parses the SQL of a body, both use this table.

use crate::sqlstate::{
    SQLSTATE_CHARACTER_NOT_IN_REPERTOIRE, SQLSTATE_DUPLICATE_OBJECT,
    SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INVALID_ESCAPE_SEQUENCE,
    SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_NONSTANDARD_USE_OF_ESCAPE_CHARACTER,
    SQLSTATE_RESERVED_NAME, SQLSTATE_SYNTAX_ERROR, SQLSTATE_WINDOWING_ERROR,
};
use crate::ParseError;

/// The format of the message of an error of PostgreSQL, where each `%s`
/// stands for any text, with the SQLSTATE and the hint of the error.
pub(crate) type KnownError = (&'static str, &'static str, Option<&'static str>);

/// The error of PostgreSQL for the message `message` that pg_query gives for
/// the SQL `sql`, if the grammar or the scanner gives it with a SQLSTATE
/// other than syntax_error or with a hint.
pub(crate) fn grammar_error(sql: &str, message: &str) -> Option<ParseError> {
    if message != INVALID_UNICODE_ESCAPE {
        return known_error(GRAMMAR_ERRORS, message);
    }
    // PostgreSQL gives this message for a bad Unicode escape in `E'...'`
    // from its scanner, and for one in `U&'...'` or `U&"..."` from its
    // parser, with other SQLSTATEs and hints. The first error in the text
    // wins, and pg_query does not give its place. Only the scanner refuses
    // the text of the first. When the scanner refuses a text that also has
    // `U&`, the parser can refuse an escape before the one of the scanner,
    // so the error is the one of the parser, as on main.
    let scanner_refuses = matches!(
        pg_query::scan(sql),
        Err(pg_query::Error::Scan(scan_message)) if scan_message == message
    );
    let may_hold_unicode_string = sql
        .as_bytes()
        .windows(2)
        .any(|pair| pair.eq_ignore_ascii_case(b"u&"));
    Some(if scanner_refuses && !may_hold_unicode_string {
        ParseError::sqlstate(SQLSTATE_INVALID_ESCAPE_SEQUENCE, message)
            .with_hint(r"Unicode escapes must be \uXXXX or \UXXXXXXXX.")
    } else {
        ParseError::sqlstate(SQLSTATE_SYNTAX_ERROR, message)
            .with_hint(r"Unicode escapes must be \XXXX or \+XXXXXX.")
    })
}

/// The message of PostgreSQL for a bad Unicode escape in a string constant.
const INVALID_UNICODE_ESCAPE: &str = "invalid Unicode escape";

/// The error of PostgreSQL with the message `message`, with the SQLSTATE and
/// the hint of the first row of `table` whose format gives `message`.
pub(crate) fn known_error(table: &[KnownError], message: &str) -> Option<ParseError> {
    let (_, sqlstate, hint) = table
        .iter()
        .find(|(format, _, _)| matches_format(message, format))?;
    let error = ParseError::sqlstate(sqlstate, message);
    Some(match hint {
        Some(hint) => error.with_hint(*hint),
        None => error,
    })
}

/// Whether `message` is a message that the format `format` of PostgreSQL's
/// errmsg gives, where each `%s` stands for any text.
pub(crate) fn matches_format(message: &str, format: &str) -> bool {
    let mut parts = format.split("%s");
    let first = parts.next().unwrap_or_default();
    let Some(mut rest) = message.strip_prefix(first) else {
        return false;
    };
    let parts: Vec<&str> = parts.collect();
    let Some((last, middle)) = parts.split_last() else {
        return rest.is_empty();
    };
    for part in middle {
        let Some(position) = rest.find(part) else {
            return false;
        };
        rest = &rest[position + part.len()..];
    }
    rest.ends_with(last)
}

// FIXME(pg-sqlstate): an error of libpg_query that holds its SQLSTATE and
// its hint would replace this table.
/// The errors of the core grammar and scanner of PostgreSQL 18, and of the
/// functions that they call, that do not have the SQLSTATE syntax_error or
/// that have a hint, by the format of their message, except the one that
/// [grammar_error] decides itself.
#[rustfmt::skip]
const GRAMMAR_ERRORS: &[KnownError] = &[
    ("frame start cannot be UNBOUNDED FOLLOWING", SQLSTATE_WINDOWING_ERROR, None),
    ("frame starting from following row cannot end with current row", SQLSTATE_WINDOWING_ERROR, None),
    ("frame end cannot be UNBOUNDED PRECEDING", SQLSTATE_WINDOWING_ERROR, None),
    ("frame starting from current row cannot have preceding rows", SQLSTATE_WINDOWING_ERROR, None),
    ("frame starting from following row cannot have preceding rows", SQLSTATE_WINDOWING_ERROR, None),
    ("UNIQUE predicate is not yet implemented", SQLSTATE_FEATURE_NOT_SUPPORTED, None),
    ("MATCH PARTIAL not yet implemented", SQLSTATE_FEATURE_NOT_SUPPORTED, None),
    ("CREATE ASSERTION is not yet implemented", SQLSTATE_FEATURE_NOT_SUPPORTED, None),
    ("CREATE EXTENSION ... FROM is no longer supported", SQLSTATE_FEATURE_NOT_SUPPORTED, None),
    ("CREATE OR REPLACE CONSTRAINT TRIGGER is not supported", SQLSTATE_FEATURE_NOT_SUPPORTED, None),
    ("CREATE SCHEMA IF NOT EXISTS cannot include schema elements", SQLSTATE_FEATURE_NOT_SUPPORTED, None),
    ("constraints cannot be altered to be NOT VALID", SQLSTATE_FEATURE_NOT_SUPPORTED, None),
    (
        "UNENCRYPTED PASSWORD is no longer supported",
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        Some("Remove UNENCRYPTED to store the password in encrypted form instead."),
    ),
    ("WITH CHECK OPTION not supported on recursive views", SQLSTATE_FEATURE_NOT_SUPPORTED, None),
    ("only string constants are supported in JSON_TABLE path specification", SQLSTATE_FEATURE_NOT_SUPPORTED, None),
    ("a column list with %s is only supported for ON DELETE actions", SQLSTATE_FEATURE_NOT_SUPPORTED, None),
    ("aggregates cannot have output arguments", SQLSTATE_FEATURE_NOT_SUPPORTED, None),
    (
        "an ordered-set aggregate with a VARIADIC direct argument must have one VARIADIC aggregated argument of the same data type",
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        None,
    ),
    ("current database cannot be changed", SQLSTATE_FEATURE_NOT_SUPPORTED, None),
    ("dropping an enum value is not implemented", SQLSTATE_FEATURE_NOT_SUPPORTED, None),
    ("%s constraints cannot be marked DEFERRABLE", SQLSTATE_FEATURE_NOT_SUPPORTED, None),
    ("%s constraints cannot be marked NOT VALID", SQLSTATE_FEATURE_NOT_SUPPORTED, None),
    ("%s constraints cannot be marked NO INHERIT", SQLSTATE_FEATURE_NOT_SUPPORTED, None),
    ("%s constraints cannot be marked NOT ENFORCED", SQLSTATE_FEATURE_NOT_SUPPORTED, None),
    ("%s constraints cannot be marked ENFORCED", SQLSTATE_FEATURE_NOT_SUPPORTED, None),
    ("unsafe use of string constant with Unicode escapes", SQLSTATE_FEATURE_NOT_SUPPORTED, None),
    (
        r"unsafe use of \' in a string literal",
        SQLSTATE_NONSTANDARD_USE_OF_ESCAPE_CHARACTER,
        Some(r"Use '' to write quotes in strings. \' is insecure in client-only encodings."),
    ),
    // The scanner checks that the bytes of a string constant, which escapes
    // can give, are valid in the encoding (report_invalid_encoding).
    ("invalid byte sequence for encoding \"%s\": %s", SQLSTATE_CHARACTER_NOT_IN_REPERTOIRE, None),
    ("column number must be in range from 1 to %s", SQLSTATE_INVALID_PARAMETER_VALUE, None),
    ("precision for type float must be at least 1 bit", SQLSTATE_INVALID_PARAMETER_VALUE, None),
    ("precision for type float must be less than 54 bits", SQLSTATE_INVALID_PARAMETER_VALUE, None),
    ("unrecognized JSON encoding: %s", SQLSTATE_INVALID_PARAMETER_VALUE, None),
    ("unrecognized partitioning strategy \"%s\"", SQLSTATE_INVALID_PARAMETER_VALUE, None),
    ("modulus for hash partition provided more than once", SQLSTATE_DUPLICATE_OBJECT, None),
    ("remainder for hash partition provided more than once", SQLSTATE_DUPLICATE_OBJECT, None),
    ("role name \"%s\" is reserved", SQLSTATE_RESERVED_NAME, None),
    ("%s cannot be used as a role name here", SQLSTATE_RESERVED_NAME, None),
    (
        "LIMIT #,# syntax is not supported",
        SQLSTATE_SYNTAX_ERROR,
        Some("Use separate LIMIT and OFFSET clauses."),
    ),
    (
        "missing argument",
        SQLSTATE_SYNTAX_ERROR,
        Some("Use NONE to denote the missing argument of a unary operator."),
    ),
    (
        "unrecognized row security option \"%s\"",
        SQLSTATE_SYNTAX_ERROR,
        Some("Only PERMISSIVE or RESTRICTIVE policies are supported currently."),
    ),
];

#[cfg(test)]
mod tests {
    use super::matches_format;

    #[test]
    fn format_with_values_matches() {
        assert!(matches_format(
            "variable \"x\" is declared CONSTANT",
            "variable \"%s\" is declared CONSTANT"
        ));
        assert!(matches_format(
            "variable \"a\" has pseudo-type trigger",
            "variable \"%s\" has pseudo-type %s"
        ));
        assert!(matches_format(
            "no function body specified",
            "no function body specified"
        ));
    }

    #[test]
    fn other_text_does_not_match() {
        assert!(!matches_format(
            "variable \"x\" is declared CONSTANT, really",
            "variable \"%s\" is declared CONSTANT"
        ));
        assert!(!matches_format(
            "no function body specified here",
            "no function body specified"
        ));
        assert!(!matches_format(
            "syntax error at or near \"x\"",
            "type \"%s\" does not exist"
        ));
    }
}
