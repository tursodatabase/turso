//! Tests of the ports of `date.c`. Each expected value is from
//! PostgreSQL 18.

use turso_core::Value;

use super::cases::*;
use super::*;
use crate::error::PgError;
use crate::functions::timestamp::tests::{
    check_calls, check_recv, function, in_zone_at, input, output, typmodin,
};
use crate::functions::{oid_function_call, FixedSession, Site};

const DATEOID: u32 = 1082;
const TIMEOID: u32 = 1083;
const TIMETZOID: u32 = 1266;

/// The instant of the clock of the sessions of the tests that read the
/// clock. PostgreSQL ran the cases of those tests on this day.
const NOW: &str = "2026-12-14 12:00:00+00";

fn with_date_style(style: &str) -> FixedSession {
    FixedSession::default().set("datestyle", style)
}

#[test]
fn input_and_output() {
    check_calls(IO, &FixedSession::default());
}

#[test]
fn date_styles() {
    check_calls(IO_ISO_DMY, &with_date_style("ISO, DMY"));
    check_calls(IO_ISO_YMD, &with_date_style("ISO, YMD"));
    check_calls(IO_SQL_MDY, &with_date_style("SQL, MDY"));
    check_calls(IO_SQL_DMY, &with_date_style("SQL, DMY"));
    check_calls(IO_POSTGRES_MDY, &with_date_style("Postgres, MDY"));
    check_calls(IO_POSTGRES_DMY, &with_date_style("Postgres, DMY"));
    check_calls(IO_GERMAN_YMD, &with_date_style("German, YMD"));
}

#[test]
fn comparisons_and_hashes() {
    check_calls(COMPARE, &FixedSession::default());
    check_calls(COMPARE_TZ_UTC, &FixedSession::default());
    check_calls(COMPARE_TZ_NEW_YORK, &in_zone_at("America/New_York", NOW));
    check_calls(COMPARE_TZ_TOKYO, &in_zone_at("Asia/Tokyo", NOW));
}

#[test]
fn arithmetic() {
    check_calls(ARITH, &FixedSession::default());
}

#[test]
fn casts_constructors_and_overlaps() {
    check_calls(MISC, &FixedSession::default());
}

#[test]
fn parts() {
    check_calls(PART, &FixedSession::default());
}

#[test]
fn zones() {
    check_calls(ZONE_UTC, &in_zone_at("Etc/UTC", NOW));
    check_calls(ZONE_NEW_YORK, &in_zone_at("America/New_York", NOW));
    check_calls(ZONE_SYDNEY, &in_zone_at("Australia/Sydney", NOW));
    check_calls(ZONE_KOLKATA, &in_zone_at("Asia/Kolkata", NOW));
}

#[test]
fn receive_functions() {
    check_recv(RECV);
}

#[test]
fn type_modifier_inputs() {
    let error = |code: &str, message: &str| Err((code.to_string(), message.to_string()));
    for (function, tz) in [("timetypmodin", ""), ("timetztypmodin", " WITH TIME ZONE")] {
        // PostgreSQL also gives a WARNING for 7 and the larger ones.
        let accepted = [
            ("{0}", 0),
            ("{3}", 3),
            ("{6}", 6),
            ("{7}", 6),
            ("{100}", 6),
            ("{2147483647}", 6),
        ];
        for (modifiers, typmod) in accepted {
            assert_eq!(typmodin(function, modifiers), Ok(typmod), "{function}");
        }
        assert_eq!(
            typmodin(function, "{-1}"),
            error(
                "22023",
                &format!("TIME(-1){tz} precision must not be negative")
            )
        );
        for modifiers in ["{}", "{{1}}"] {
            assert_eq!(
                typmodin(function, modifiers),
                error("2202E", "typmod array must be one-dimensional")
            );
        }
        assert_eq!(
            typmodin(function, "{1,2}"),
            error("22023", "invalid type modifier")
        );
        assert_eq!(
            typmodin(function, "{a}"),
            error("22P02", "invalid input syntax for type integer: \"a\"")
        );
        assert_eq!(
            typmodin(function, "{NULL}"),
            error("22004", "typmod array must not contain nulls")
        );
        assert_eq!(
            typmodin(function, "{2147483648}"),
            error(
                "22003",
                "value \"2147483648\" is out of range for type integer"
            )
        );
    }
}

/// The sessions of the tests of the clock: a time zone, and an instant
/// at which the day in the zone is not the day in UTC.
const CLOCKS: [(&str, &str); 3] = [
    ("America/New_York", "2026-12-15 03:00:00.123456+00"),
    ("Pacific/Kiritimati", "2026-12-14 12:00:00.5+00"),
    ("Etc/GMT+12", "2026-12-15 05:00:00+00"),
];

// PostgreSQL gave the same differences in the three zones, at its own
// time.
#[test]
fn inputs_of_the_current_date() {
    // The days from `CURRENT_DATE` to the date that a text is.
    let differences = [
        ("today", 0),
        ("tomorrow", 1),
        ("yesterday", -1),
        ("now", 0),
        ("today 10:30", 0),
        ("tomorrow EST", 1),
        ("yesterday allballs", -1),
        ("TODAY", 0),
        ("tomorrow zulu", 1),
        ("today +14", 0),
        ("today -12", 0),
        ("tomorrow 24:00", 1),
        ("today America/New_York", 0),
    ];
    let refused = [
        "now Asia/Tokyo",
        "today tomorrow",
        "now 10:30",
        "today 2024-01-01",
        "now EST",
    ];
    for (timezone, now) in CLOCKS {
        let session = in_zone_at(timezone, now);
        let today = get_sql_current_date(&session).unwrap();
        for (text, difference) in differences {
            let date = input(DATEOID, text, &session).unwrap();
            assert_eq!(get_date(&date) - today, difference, "{text} in {timezone}");
        }
        for text in refused {
            match input(DATEOID, text, &session) {
                Err(error) => {
                    let error = PgError::expect(&error);
                    assert_eq!(error.code, "22007");
                    assert_eq!(
                        error.message,
                        format!("invalid input syntax for type date: \"{text}\"")
                    );
                }
                other => panic!("{text}: {other:?}"),
            }
        }
    }
}

// In PostgreSQL, `CURRENT_DATE = now()::date`, `CURRENT_TIME =
// now()::timetz`, `LOCALTIME = now()::time` and the same with a precision
// are true, and so are `'now'::time = LOCALTIME` and `'now'::timetz =
// CURRENT_TIME`.
#[test]
fn current_date_and_time() {
    for (timezone, now) in CLOCKS {
        let session = in_zone_at(timezone, now);
        let call = |prosrc: &str, args: &[Value]| {
            oid_function_call(function(prosrc), &Site::DIRECT, &session, args).unwrap()
        };
        let instant = call("now", &[]);

        let date = call("timestamptz_date", &[instant.clone()]);
        assert_eq!(get_sql_current_date(&session).unwrap(), get_date(&date));

        let time = call("timestamptz_time", &[instant.clone()]);
        let timetz = call("timestamptz_timetz", &[instant.clone()]);
        assert_eq!(get_sql_local_time(&session, -1).unwrap(), get_time(&time));
        assert_eq!(
            get_sql_current_time(&session, -1).unwrap(),
            get_timetz(&timetz)
        );
        assert_eq!(input(TIMEOID, "now", &session).unwrap(), time);
        assert_eq!(input(TIMETZOID, "now", &session).unwrap(), timetz);

        for typmod in [0, 2, 3, 6] {
            let scaled = call("time_scale", &[time.clone(), datum::int32(typmod)]);
            assert_eq!(
                get_sql_local_time(&session, typmod).unwrap(),
                get_time(&scaled)
            );
            let scaled = call("timetz_scale", &[timetz.clone(), datum::int32(typmod)]);
            assert_eq!(
                get_sql_current_time(&session, typmod).unwrap(),
                get_timetz(&scaled)
            );
        }
    }

    // The values at one instant, from the texts of that instant in
    // PostgreSQL: `'2026-12-15 03:00:00.123456+00'::timestamptz` cast to
    // `date`, `time(2)` and `timetz(2)` in America/New_York.
    let (timezone, now) = CLOCKS[0];
    let session = in_zone_at(timezone, now);
    let text = |type_oid: u32, value: Value| output(type_oid, &value, &session).unwrap();
    assert_eq!(
        text(DATEOID, date_datum(get_sql_current_date(&session).unwrap())),
        "2026-12-14"
    );
    assert_eq!(
        text(
            TIMEOID,
            time_datum(get_sql_local_time(&session, 2).unwrap())
        ),
        "22:00:00.12"
    );
    assert_eq!(
        text(
            TIMETZOID,
            timetz_datum(&get_sql_current_time(&session, 2).unwrap())
        ),
        "22:00:00.12-05"
    );
}
