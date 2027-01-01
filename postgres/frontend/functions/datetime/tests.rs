//! Tests of the parser and the writers. Each expected value is from
//! PostgreSQL 18.

use std::collections::HashMap;

use super::cases::*;
use crate::error::PgError;
use crate::functions::datum;
use crate::functions::tests::row_of;
use crate::functions::timestamp::tests::{evaluate, in_zone_at};
use crate::functions::{oid_function_call, FixedSession, Site};

/// Gives each text of `cases` to the input function `input` and the result
/// to the output function `output`, in `session`, and compares the text or
/// the error with the case.
fn check(cases: &[Case], session: &FixedSession, input: &str, output: &str) {
    let input = row_of(input).oid;
    let output = row_of(output).oid;
    let mut failures = Vec::new();
    for (text, expected) in cases {
        let args = [datum::cstring(*text), datum::oid(0), datum::int32(-1)];
        let got = oid_function_call(input, &Site::DIRECT, session, &args)
            .and_then(|value| oid_function_call(output, &Site::DIRECT, session, &[value]));
        let got = match &got {
            Ok(value) => Ok(datum::get_text(value)),
            Err(error) => {
                let error = PgError::expect(error);
                Err((error.code.as_str(), error.message.as_str()))
            }
        };
        if got != *expected {
            failures.push(format!("{text:?}: {got:?}, not {expected:?}"));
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

/// A time zone of the session, a text, and what PostgreSQL 18 answers for
/// the text as a `timestamptz`.
type DstCase = (
    &'static str,
    &'static str,
    Result<&'static str, (&'static str, &'static str)>,
);

/// Texts with an abbreviation of the time zone of the session.
#[rustfmt::skip]
const SESSION_ABBREVIATIONS: &[DstCase] = &[
    ("America/Los_Angeles", "2000-01-01 12:00 PST", Ok("2000-01-01 12:00:00-08")),
    ("America/Los_Angeles", "2000-07-01 12:00 PST", Ok("2000-07-01 13:00:00-07")),
    ("America/Los_Angeles", "2000-01-01 12:00 PDT", Ok("2000-01-01 11:00:00-08")),
    ("America/Los_Angeles", "1900-01-01 12:00 LMT", Ok("1900-01-01 11:52:58-08")),
    ("America/Los_Angeles", "2000-01-01 12:00 LMT", Ok("2000-01-01 11:52:58-08")),
    ("America/Los_Angeles", "2000-01-01 12:00 PST DST", Ok("2000-01-01 11:00:00-08")),
    ("America/Los_Angeles", "2000-01-01 12:00 DST PST", Ok("2000-01-01 12:00:00-08")),
    ("America/Los_Angeles", "2000-01-01 12:00 PDT DST", Err(("22007", "invalid input syntax for type timestamp with time zone: \"2000-01-01 12:00 PDT DST\""))),
    ("America/Los_Angeles", "2000-01-01 12:00 DST PDT", Err(("22007", "invalid input syntax for type timestamp with time zone: \"2000-01-01 12:00 DST PDT\""))),
    ("America/Los_Angeles", "2000-01-01 12:00 LMT DST", Ok("2000-01-01 10:52:58-08")),
    ("America/Los_Angeles", "2000-01-01 12:00 PWT DST", Err(("22007", "invalid input syntax for type timestamp with time zone: \"2000-01-01 12:00 PWT DST\""))),
    ("Europe/London", "2000-01-01 12:00 BST", Ok("2000-01-01 11:00:00+00")),
    ("Europe/London", "1970-01-01 12:00 BST", Ok("1970-01-01 12:00:00+01")),
    ("Europe/London", "2000-01-01 12:00 BST DST", Err(("22007", "invalid input syntax for type timestamp with time zone: \"2000-01-01 12:00 BST DST\""))),
    ("Europe/London", "2000-01-01 12:00 DST BST", Err(("22007", "invalid input syntax for type timestamp with time zone: \"2000-01-01 12:00 DST BST\""))),
    ("Europe/London", "2000-01-01 12:00 GMT DST", Ok("2000-01-01 11:00:00+00")),
    ("Australia/Lord_Howe", "2000-01-01 12:00 AEST DST", Ok("2000-01-01 12:00:00+11")),
    ("Australia/Lord_Howe", "2000-01-01 12:00 LMT DST", Ok("2000-01-01 11:23:40+11")),
    ("Australia/Lord_Howe", "2000-01-01 12:00 +11 DST", Ok("2000-01-01 11:00:00+11")),
];

// An abbreviation of the time zone of the session has the meaning of that
// zone. "DST" after it adds an hour when its meaning is fixed and it is a
// standard time, and is an error after the other kinds.
#[test]
fn dst_next_to_an_abbreviation_of_the_session_zone() {
    let input = row_of("timestamptz_in").oid;
    let output = row_of("timestamptz_out").oid;
    for (timezone, text, expected) in SESSION_ABBREVIATIONS {
        let session = FixedSession::default().set("timezone", timezone);
        let args = [datum::cstring(*text), datum::oid(0), datum::int32(-1)];
        let got = oid_function_call(input, &Site::DIRECT, &session, &args)
            .and_then(|value| oid_function_call(output, &Site::DIRECT, &session, &[value]));
        let got = match &got {
            Ok(value) => Ok(datum::get_text(value)),
            Err(error) => {
                let error = PgError::expect(error);
                Err((error.code.as_str(), error.message.as_str()))
            }
        };
        assert_eq!(got, *expected, "{text:?} in {timezone}");
    }
}

/// The zones whose abbreviations are in another order on the server of the
/// tables. The order is that of the file of the zone. The files of the
/// server have each transition to the year 2037, and the files of
/// `turso_pg_tz` stop where the rule of the zone starts, as those that
/// PostgreSQL makes of its own data. So the abbreviations that come after
/// the last change of the rules of this zone are in the order of the
/// transitions on the server, and in the order of the rule here.
const OTHER_ORDER_ON_THE_SERVER: &[&str] = &["America/North_Dakota/Beulah"];

#[test]
fn the_abbreviations_of_the_session_zone() {
    let function = row_of("pg_timezone_abbrevs_zone").oid;
    let mut failures = Vec::new();
    for (timezone, expected) in ZONE_ABBREVS {
        let session = in_zone_at(timezone, ZONE_TABLES_NOW);
        let rows = evaluate(function, &[], &session).expect("rows");
        let mut got: Vec<&str> = rows.lines().collect();
        let mut expected = expected.to_vec();
        if OTHER_ORDER_ON_THE_SERVER.contains(timezone) {
            assert_ne!(got, expected, "{timezone}");
            got.sort_unstable();
            expected.sort_unstable();
        }
        if got != expected {
            failures.push(format!("{timezone}: {got:?}, not {expected:?}"));
        }
    }
    assert!(
        failures.is_empty(),
        "{} of {} zones differ:\n{}",
        failures.len(),
        ZONE_ABBREVS.len(),
        failures.join("\n")
    );
}

/// The names of the server of the tables that are not zones of the data of
/// PostgreSQL: files that the package of the system adds.
const ONLY_ON_THE_SERVER: &[&str] = &["localtime", "posixrules"];

// PostgreSQL gives the rows in the order of the file system, so the test
// finds each row by its name. `turso_pg_tz` has the links of the file
// `backward`, which the system of the server does not install, so the port
// has more rows than the table.
#[test]
fn the_names_of_the_zones() {
    let function = row_of("pg_timezone_names").oid;
    let session = in_zone_at("Etc/UTC", ZONE_TABLES_NOW);
    let rows = evaluate(function, &[], &session).expect("rows");
    let mut by_name = HashMap::new();
    for row in rows.lines() {
        let name = row.split('|').next().expect("a name");
        assert!(by_name.insert(name, row).is_none(), "{name} has two rows");
    }
    let mut failures = Vec::new();
    for expected in ZONE_NAMES {
        let name = expected.split('|').next().expect("a name");
        if ONLY_ON_THE_SERVER.contains(&name) {
            assert!(!by_name.contains_key(name), "{name}");
            continue;
        }
        let got = by_name.get(name).copied();
        if got != Some(*expected) {
            failures.push(format!("{got:?}, not {expected:?}"));
        }
    }
    assert!(
        failures.is_empty(),
        "{} of {} zones differ:\n{}",
        failures.len(),
        ZONE_NAMES.len(),
        failures.join("\n")
    );
    assert_eq!(by_name.len(), turso_pg_tz::zones().count());
}

fn session(datestyle: &str, timezone: &str, intervalstyle: &str) -> FixedSession {
    FixedSession::default()
        .set("datestyle", datestyle)
        .set("timezone", timezone)
        .set("intervalstyle", intervalstyle)
}

#[test]
fn texts_in_the_first_settings() {
    let session = FixedSession::default();
    check(TIMESTAMP_ISO_MDY, &session, "timestamp_in", "timestamp_out");
    check(
        TIMESTAMPTZ_ISO_MDY_UTC,
        &session,
        "timestamptz_in",
        "timestamptz_out",
    );
    check(INTERVAL_POSTGRES, &session, "interval_in", "interval_out");
}

#[test]
fn texts_in_the_postgres_style() {
    let session = session("Postgres, DMY", "America/Los_Angeles", "postgres_verbose");
    check(
        TIMESTAMP_POSTGRES_DMY,
        &session,
        "timestamp_in",
        "timestamp_out",
    );
    check(
        TIMESTAMPTZ_POSTGRES_DMY_LOS_ANGELES,
        &session,
        "timestamptz_in",
        "timestamptz_out",
    );
    check(
        INTERVAL_POSTGRES_VERBOSE,
        &session,
        "interval_in",
        "interval_out",
    );
}

#[test]
fn texts_in_the_sql_style() {
    let session = session("SQL, YMD", "Europe/London", "sql_standard");
    check(TIMESTAMP_SQL_YMD, &session, "timestamp_in", "timestamp_out");
    check(
        TIMESTAMPTZ_SQL_YMD_LONDON,
        &session,
        "timestamptz_in",
        "timestamptz_out",
    );
    check(
        INTERVAL_SQL_STANDARD,
        &session,
        "interval_in",
        "interval_out",
    );
}

#[test]
fn texts_in_the_german_style() {
    let session = session("German, MDY", "Australia/Lord_Howe", "iso_8601");
    check(
        TIMESTAMP_GERMAN_MDY,
        &session,
        "timestamp_in",
        "timestamp_out",
    );
    check(
        TIMESTAMPTZ_GERMAN_MDY_LORD_HOWE,
        &session,
        "timestamptz_in",
        "timestamptz_out",
    );
    check(INTERVAL_ISO_8601, &session, "interval_in", "interval_out");
}
