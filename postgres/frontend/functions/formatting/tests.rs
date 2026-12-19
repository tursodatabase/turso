//! Tests of the ports of `formatting.c`. Each expected value is from
//! PostgreSQL 18.7.

use turso_core::{LimboError, Result, Value};
use turso_pg_catalog::PgProc;

use super::cases::*;
use crate::functions::pg_locale::DEFAULT_COLLATION_OID;
use crate::functions::timestamp::tests::{in_zone, input, output};
use crate::functions::{oid_function_call, FixedSession, Site};

/// The SQLSTATE, the message, the DETAIL and the HINT of an error.
type Error<'a> = (&'a str, &'a str, Option<&'a str>, Option<&'a str>);

/// A call: the oid of the pg_proc row, the texts of the arguments (`\N`
/// for NULL), and the text of the result or the error.
pub(super) type Case = (
    u32,
    &'static [&'static str],
    std::result::Result<&'static str, Error<'static>>,
);

/// The text of the result of the function `function` on the arguments
/// `args` (texts, or `\N` for NULL), called with the collation `default`
/// as SQL calls it.
fn evaluate(function: u32, args: &[&str], session: &FixedSession) -> Result<String> {
    let row = PgProc::by_oid(function).expect("a pg_proc row");
    let args = args
        .iter()
        .zip(row.proargtypes)
        .map(|(text, type_oid)| match *text {
            "\\N" => Ok(Value::Null),
            text => input(*type_oid, text, session),
        })
        .collect::<Result<Vec<Value>>>()?;
    let site = Site::with_collation(DEFAULT_COLLATION_OID);
    let result = oid_function_call(function, &site, session, &args)?;
    output(row.prorettype, &result, session)
}

/// Runs each call of `cases` in `session` and compares the text of the
/// result, or the error, with the case.
fn check(cases: &[Case], session: &FixedSession) {
    let mut failures = Vec::new();
    for (function, args, expected) in cases {
        let row = PgProc::by_oid(*function).expect("a pg_proc row");
        let got = evaluate(*function, args, session);
        let got = match &got {
            Ok(text) => Ok(text.as_str()),
            Err(LimboError::Dialect(error)) => Err((
                error.code,
                error.message.as_str(),
                error.detail.as_deref(),
                error.hint.as_deref(),
            )),
            Err(other) => panic!("{other:?}"),
        };
        if got != *expected {
            failures.push(format!("{}{args:?}: {got:?}, not {expected:?}", row.prosrc));
        }
    }
    assert!(
        failures.is_empty(),
        "{} of {} cases differ:\n{}",
        failures.len(),
        cases.len(),
        failures.join("\n")
    );
}

#[test]
fn to_char_of_timestamps() {
    check(TO_CHAR_TIMESTAMP, &in_zone("Etc/UTC"));
}

#[test]
fn to_char_of_timestamps_with_time_zone() {
    for (zone, cases) in [
        ("Etc/UTC", TO_CHAR_TIMESTAMPTZ_UTC),
        ("America/New_York", TO_CHAR_TIMESTAMPTZ_NEW_YORK),
        ("Asia/Kolkata", TO_CHAR_TIMESTAMPTZ_KOLKATA),
        ("America/St_Johns", TO_CHAR_TIMESTAMPTZ_ST_JOHNS),
        ("Australia/Lord_Howe", TO_CHAR_TIMESTAMPTZ_LORD_HOWE),
        ("Europe/Helsinki", TO_CHAR_TIMESTAMPTZ_HELSINKI),
        ("Pacific/Chatham", TO_CHAR_TIMESTAMPTZ_CHATHAM),
        ("Africa/Monrovia", TO_CHAR_TIMESTAMPTZ_MONROVIA),
        ("America/Caracas", TO_CHAR_TIMESTAMPTZ_CARACAS),
    ] {
        check(cases, &in_zone(zone));
    }
}

#[test]
fn to_char_of_intervals() {
    check(TO_CHAR_INTERVAL, &in_zone("Etc/UTC"));
}

#[test]
fn to_char_of_numbers() {
    let session = in_zone("Etc/UTC");
    for cases in [
        TO_CHAR_NUMERIC,
        TO_CHAR_INT4,
        TO_CHAR_INT8,
        TO_CHAR_FLOAT4,
        TO_CHAR_FLOAT8,
    ] {
        check(cases, &session);
    }
}

#[test]
fn to_number_of_texts() {
    check(TO_NUMBER, &in_zone("Etc/UTC"));
}

#[test]
fn to_timestamp_and_to_date_of_texts() {
    for (zone, cases) in [
        ("Etc/UTC", TO_TIMESTAMP_UTC),
        ("America/New_York", TO_TIMESTAMP_NEW_YORK),
        ("Asia/Kolkata", TO_TIMESTAMP_KOLKATA),
    ] {
        check(cases, &in_zone(zone));
    }
}

/// The symbols of a locale other than `C` for numbers are refused: there
/// is no locale data. A format without such symbols works in each locale.
#[test]
fn number_formats_refuse_symbols_of_another_locale() {
    for setting in ["lc_numeric", "lc_monetary"] {
        let session = in_zone("Etc/UTC").set(setting, "fi_FI.utf8");
        for (function, args) in [(1772, ["1.5", "9D9"]), (1777, ["1.5", "9D9"])] {
            let error = evaluate(function, &args, &session).unwrap_err();
            let LimboError::Dialect(error) = error else {
                panic!("{error:?}");
            };
            assert_eq!(error.code, "0A000");
        }
        let text = evaluate(1772, &["1.5", "9.9"], &session).expect("a text");
        assert_eq!(text, " 1.5");
    }
}

/// The names of the days and of the months of a locale other than `C` are
/// refused: there is no locale data.
#[test]
fn to_char_refuses_localized_names_of_another_locale() {
    let session = in_zone("Etc/UTC").set("lc_time", "fi_FI.utf8");
    let error = evaluate(2049, &["2000-01-01", "TMMonth"], &session).unwrap_err();
    let LimboError::Dialect(error) = error else {
        panic!("{error:?}");
    };
    assert_eq!(error.code, "0A000");
    let error = evaluate(1778, &["tammikuu 2000", "TMMonth YYYY"], &session).unwrap_err();
    let LimboError::Dialect(error) = error else {
        panic!("{error:?}");
    };
    assert_eq!(error.code, "0A000");
    // Without the prefix TM, the names are English in every locale.
    let text = evaluate(2049, &["2000-01-01", "Month"], &session).expect("a text");
    assert_eq!(text, "January  ");
}
