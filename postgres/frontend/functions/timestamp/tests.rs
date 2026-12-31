//! Tests of the ports of `timestamp.c`. Each expected value is from
//! PostgreSQL 18.

use std::cell::RefCell;

use turso_core::{LimboError, Result, Value};
use turso_pg_catalog::{PgProc, PgType, PG_PROC};

use super::cases::*;
use super::*;
use crate::functions::arrayfuncs::construct_md_array;
use crate::functions::tests::set_port;
use crate::functions::{implementation, oid_function_call, FixedSession, Internal, Site};

/// What a case expects and what a call gives: a text, or the SQLSTATE and
/// the message of an error.
type Outcome<'a> = std::result::Result<&'a str, (&'static str, &'a str)>;

const BOOLOID: u32 = 16;
const BYTEAOID: u32 = 17;
const INT8OID: u32 = 20;
const INT2OID: u32 = 21;
const INT4OID: u32 = 23;
const TEXTOID: u32 = 25;
const OIDOID: u32 = 26;
const FLOAT8OID: u32 = 701;
const TIMESTAMPOID: u32 = 1114;
const TIMESTAMPTZOID: u32 = 1184;
const INTERVALOID: u32 = 1186;
const CSTRINGOID: u32 = 2275;

/// The value of the type `type_oid` that the text `text` is, as a cast of
/// a literal makes it.
pub(in crate::functions) fn input(
    type_oid: u32,
    text: &str,
    session: &FixedSession,
) -> Result<Value> {
    Ok(match type_oid {
        BOOLOID => datum::bool(matches!(text, "t" | "true")),
        INT8OID | INT2OID | INT4OID | OIDOID => {
            datum::int64(text.parse().expect("an integer argument"))
        }
        FLOAT8OID => datum::float8(text.parse().expect("a float argument")),
        TEXTOID | CSTRINGOID => datum::text(text),
        _ => {
            let typinput = PgType::by_oid(type_oid).expect("a type").typinput;
            let args = [datum::cstring(text), datum::oid(0), datum::int32(-1)];
            oid_function_call(typinput, &Site::DIRECT, session, &args)?
        }
    })
}

/// The text of a value of the type `type_oid`, as a cast to `text` makes
/// it.
pub(in crate::functions) fn output(
    type_oid: u32,
    value: &Value,
    session: &FixedSession,
) -> Result<String> {
    if matches!(value, Value::Null) {
        return Ok("<NULL>".to_string());
    }
    Ok(match type_oid {
        BOOLOID => datum::get_bool(value).to_string(),
        INT8OID | INT2OID | INT4OID | OIDOID => datum::get_int64(value).to_string(),
        FLOAT8OID => datum::get_float8(value).to_string(),
        TEXTOID | CSTRINGOID => datum::get_text(value).to_string(),
        BYTEAOID => {
            let hex: String = datum::get_bytea(value)
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect();
            format!("\\x{hex}")
        }
        _ => {
            let typoutput = PgType::by_oid(type_oid).expect("a type").typoutput;
            let text = oid_function_call(typoutput, &Site::DIRECT, session, &[value.clone()])?;
            datum::get_text(&text).to_string()
        }
    })
}

/// The types of the columns of the rows of a function that returns a set.
fn column_types(row: &PgProc) -> Vec<u32> {
    match (row.proallargtypes, row.proargmodes) {
        (Some(types), Some(modes)) => types
            .iter()
            .zip(modes)
            .filter(|(_, mode)| matches!(mode, 'o' | 'b' | 't'))
            .map(|(oid, _)| *oid)
            .collect(),
        _ => vec![row.prorettype],
    }
}

/// The text of the result of the function with the oid `function` on the
/// arguments `args`, which are texts or `\N` for NULL.
pub(in crate::functions) fn evaluate(
    function: u32,
    args: &[&str],
    session: &FixedSession,
) -> Result<String> {
    let row = PgProc::by_oid(function).expect("a pg_proc row");
    assert_eq!(args.len(), row.proargtypes.len(), "{}", row.proname);
    let args = args
        .iter()
        .zip(row.proargtypes)
        .map(|(text, type_oid)| match *text {
            "\\N" => Ok(Value::Null),
            text => input(*type_oid, text, session),
        })
        .collect::<Result<Vec<Value>>>()?;

    if row.proretset {
        let port = set_port(function);
        let types = column_types(row);
        let mut lines = Vec::new();
        for result in port(&Call::new(&Site::DIRECT, session, &args))? {
            let columns = result?
                .iter()
                .zip(&types)
                .map(|(value, type_oid)| match *type_oid {
                    // psql writes a column with `boolout`, not with the
                    // cast to `text`.
                    BOOLOID if datum::get_bool(value) => Ok("t".to_string()),
                    BOOLOID => Ok("f".to_string()),
                    type_oid => output(type_oid, value, session),
                })
                .collect::<Result<Vec<String>>>()?;
            lines.push(columns.join("|"));
        }
        return Ok(lines.join("\n"));
    }

    let result = oid_function_call(function, &Site::DIRECT, session, &args)?;
    output(row.prorettype, &result, session)
}

/// Runs each call of `cases` in `session` and compares the text of the
/// result, or the error, with the case.
pub(in crate::functions) fn check_calls(cases: &[CallCase], session: &FixedSession) {
    let mut failures = Vec::new();
    for (function, args, expected) in cases {
        let row = PgProc::by_oid(*function).expect("a pg_proc row");
        let got = evaluate(*function, args, session);
        let got = outcome(&got);
        let same = match (&got, expected) {
            // PostgreSQL and Rust write a float in two ways.
            (Ok(got), Ok(expected)) if row.prorettype == FLOAT8OID && *expected != "<NULL>" => {
                let got: f64 = got.parse().expect("a float");
                let expected: f64 = expected.parse().expect("a float");
                got.to_bits() == expected.to_bits() || (got.is_nan() && expected.is_nan())
            }
            _ => got == *expected,
        };
        if !same {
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

/// Calls the receive function of each case on its bytes and its type
/// modifier, and compares the text of the value, or the error, with the
/// case.
pub(in crate::functions) fn check_recv(cases: &[RecvCase]) {
    let session = FixedSession::default();
    let mut failures = Vec::new();
    for (function, typmod, hex, expected) in cases {
        let row = PgProc::by_oid(*function).expect("a pg_proc row");
        let bytes = (0..hex.len())
            .step_by(2)
            .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).expect("two hexadecimal digits"))
            .collect();
        let args = [datum::bytea(bytes), datum::oid(0), datum::int32(*typmod)];
        let got = oid_function_call(*function, &Site::DIRECT, &session, &args)
            .and_then(|value| output(row.prorettype, &value, &session));
        if outcome(&got) != *expected {
            failures.push(format!(
                "{}[{hex}, {typmod}]: {got:?}, not {expected:?}",
                row.prosrc
            ));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// The type modifier that the `typmodin` function `prosrc` gives for the
/// `cstring[]` that the text `modifiers` is, or the SQLSTATE and the
/// message of its error. The text has the items in braces, as in `{1,2}`,
/// and a second pair of braces makes an array of two dimensions.
pub(in crate::functions) fn typmodin(
    prosrc: &str,
    modifiers: &str,
) -> std::result::Result<i32, (&'static str, String)> {
    // `cstring_in` has no port, so `array_in` cannot make the array.
    fn unwrap(text: &str) -> Option<&str> {
        text.strip_prefix('{')?.strip_suffix('}')
    }
    let inner = unwrap(modifiers).expect("braces");
    let (items, two_dimensions) = match unwrap(inner) {
        Some(items) => (items, true),
        None => (inner, false),
    };
    let elems: Vec<Value> = items
        .split(',')
        .filter(|item| !item.is_empty())
        .map(|item| match item {
            "NULL" => Value::Null,
            item => datum::cstring(item),
        })
        .collect();
    let length = elems.len() as i32;
    let array = if two_dimensions {
        construct_md_array(&elems, &[1, length], &[1, 1], CSTRINGOID)
    } else {
        construct_md_array(&elems, &[length], &[1], CSTRINGOID)
    };

    let session = FixedSession::default();
    let result = array
        .and_then(|array| oid_function_call(function(prosrc), &Site::DIRECT, &session, &[array]));
    match result {
        Ok(typmod) => Ok(datum::get_int32(&typmod)),
        Err(LimboError::Dialect(error)) => Err((error.code, error.message)),
        Err(other) => panic!("{other:?}"),
    }
}

/// The text of `result`, or the SQLSTATE and the message of its error.
fn outcome(result: &Result<String>) -> Outcome<'_> {
    match result {
        Ok(text) => Ok(text.as_str()),
        Err(LimboError::Dialect(error)) => Err((error.code, error.message.as_str())),
        Err(other) => panic!("{other:?}"),
    }
}

pub(in crate::functions) fn in_zone(timezone: &str) -> FixedSession {
    FixedSession::default().set("timezone", timezone)
}

/// A session in the time zone `timezone` whose clock shows the instant
/// that the text `now` is.
pub(in crate::functions) fn in_zone_at(timezone: &str, now: &str) -> FixedSession {
    let mut session = in_zone(timezone);
    let now = input(TIMESTAMPTZOID, now, &session).expect("a timestamp");
    session.now = datum::get_int64(&now);
    session
}

/// The oid of the first pg_proc row whose C function is `prosrc`.
pub(in crate::functions) fn function(prosrc: &str) -> u32 {
    let row = PG_PROC.iter().find(|row| row.prosrc == prosrc);
    row.unwrap_or_else(|| panic!("no pg_proc row of {prosrc}"))
        .oid
}

/// Calls a transition function of `sum(interval)` on the state `state`
/// and the text of an interval `text`, or NULL for `\N`. Returns the result
/// of the function.
fn transition(
    function: u32,
    state: &RefCell<Internal>,
    text: &str,
    session: &FixedSession,
) -> Result<Value> {
    let row = PgProc::by_oid(function).expect("a pg_proc row");
    let port = implementation(function).unwrap_or_else(|| panic!("no port of {}", row.prosrc));
    let value = match text {
        "\\N" => Value::Null,
        text => input(INTERVALOID, text, session)?,
    };
    let args = [Value::Null, value];
    let site = Site::DIRECT;
    port(&Call::new(&site, session, &args).in_aggregate(state))
}

/// The texts of `sum(interval)` and `avg(interval)` of the state `state`,
/// with `|` between them.
fn sum_and_average(state: &RefCell<Internal>, session: &FixedSession) -> Result<String> {
    let mut texts = Vec::new();
    for function in [INTERVAL_SUM, INTERVAL_AVG] {
        let row = PgProc::by_oid(function).expect("a pg_proc row");
        let port = implementation(function).unwrap_or_else(|| panic!("no port of {}", row.prosrc));
        let args = [Value::Null];
        let site = Site::DIRECT;
        let value = port(&Call::new(&site, session, &args).in_aggregate(state))?;
        texts.push(output(row.prorettype, &value, session)?);
    }
    Ok(texts.join("|"))
}

#[test]
fn comparisons_and_hashes() {
    check_calls(COMPARE_UTC, &FixedSession::default());
    check_calls(COMPARE_NEW_YORK, &in_zone("America/New_York"));
    check_calls(COMPARE_TOKYO, &in_zone("Asia/Tokyo"));
}

#[test]
fn arithmetic() {
    check_calls(ARITH_UTC, &FixedSession::default());
    check_calls(ARITH_NEW_YORK, &in_zone("America/New_York"));
}

#[test]
fn bins_and_truncations() {
    check_calls(TRUNC_UTC, &FixedSession::default());
    check_calls(TRUNC_NEW_YORK, &in_zone("America/New_York"));
    check_calls(TRUNC_LORD_HOWE, &in_zone("Australia/Lord_Howe"));
}

#[test]
fn parts() {
    check_calls(PART_UTC, &FixedSession::default());
    check_calls(PART_NEW_YORK, &in_zone("America/New_York"));
    check_calls(PART_LORD_HOWE, &in_zone("Australia/Lord_Howe"));
}

#[test]
fn zones() {
    check_calls(ZONE_UTC, &FixedSession::default());
    check_calls(ZONE_NEW_YORK, &in_zone("America/New_York"));
    check_calls(ZONE_LORD_HOWE, &in_zone("Australia/Lord_Howe"));
}

// An abbreviation of the time zone of the session comes before the table
// of the setting `timezone_abbreviations`, and it has one offset or the
// offset of the date. The time of the session is a time of the day on
// which PostgreSQL answered: the offset of an abbreviation in a `timetz` is
// that of today.
#[test]
fn abbreviations_of_the_session_zone() {
    let on_that_day = |timezone: &str| in_zone_at(timezone, "2026-12-15 12:00:00+00");
    check_calls(ABBREV_NEW_YORK, &on_that_day("America/New_York"));
    check_calls(ABBREV_DUBLIN, &on_that_day("Europe/Dublin"));
    check_calls(ABBREV_MOSCOW, &on_that_day("Europe/Moscow"));
    check_calls(ABBREV_KOLKATA, &on_that_day("Asia/Kolkata"));
    check_calls(ABBREV_LORD_HOWE, &on_that_day("Australia/Lord_Howe"));
    check_calls(ABBREV_POSIX, &on_that_day("EST5EDT,M3.2.0,M11.1.0"));
}

#[test]
fn series() {
    check_calls(SERIES_UTC, &FixedSession::default());
    check_calls(SERIES_NEW_YORK, &in_zone("America/New_York"));
}

#[test]
fn type_modifiers_and_constructors() {
    // The offset of an abbreviation that stands for a zone depends on the
    // date, and `pg_timezone_abbrevs_abbrevs` gives the offset of today.
    // PostgreSQL answered on this day.
    check_calls(MISC_UTC, &in_zone_at("Etc/UTC", "2026-12-14 12:00:00+00"));
    check_calls(MISC_NEW_YORK, &in_zone("America/New_York"));
}

#[test]
fn aggregates() {
    let session = FixedSession::default();
    for (inputs, whole, window) in AGGREGATES {
        let got = (|| {
            let state = RefCell::new(None);
            for text in *inputs {
                transition(INTERVAL_AVG_ACCUM, &state, text, &session)?;
            }
            sum_and_average(&state, &session)
        })();
        assert_eq!(outcome(&got), *whole, "{inputs:?}");

        // A frame of the row and the row before it: the executor takes
        // the row that leaves the frame out of the state, and then puts
        // the new row in.
        let got = (|| {
            let state = RefCell::new(None);
            let mut lines = Vec::new();
            for (n, text) in inputs.iter().enumerate() {
                if n >= 2 {
                    let removed =
                        transition(INTERVAL_AVG_ACCUM_INV, &state, inputs[n - 2], &session)?;
                    // NULL means that the function cannot take the row out.
                    assert_ne!(removed, Value::Null, "the window of {inputs:?}");
                }
                transition(INTERVAL_AVG_ACCUM, &state, text, &session)?;
                lines.push(sum_and_average(&state, &session)?);
            }
            Ok(lines.join("\n"))
        })();
        assert_eq!(outcome(&got), *window, "the window of {inputs:?}");
    }
}

#[test]
fn type_modifier_inputs() {
    let error = |code: &'static str, message: &str| Err((code, message.to_string()));
    for (function, tz) in [
        ("timestamptypmodin", ""),
        ("timestamptztypmodin", " WITH TIME ZONE"),
    ] {
        // PostgreSQL also gives a WARNING for 7 and 100.
        for (modifiers, typmod) in [("{0}", 0), ("{3}", 3), ("{6}", 6), ("{7}", 6), ("{100}", 6)] {
            assert_eq!(typmodin(function, modifiers), Ok(typmod), "{function}");
        }
        assert_eq!(
            typmodin(function, "{-1}"),
            error(
                "22023",
                &format!("TIMESTAMP(-1){tz} precision must not be negative")
            )
        );
        assert_eq!(
            typmodin(function, "{}"),
            error("2202E", "typmod array must be one-dimensional")
        );
        assert_eq!(
            typmodin(function, "{1,2}"),
            error("22023", "invalid type modifier")
        );
    }

    let intervals = [
        ("{32767}", -1),
        ("{4}", 327679),
        ("{2}", 196607),
        ("{8}", 589823),
        ("{1024}", 67174399),
        ("{2048}", 134283263),
        ("{4096}", 268500991),
        ("{6}", 458751),
        ("{1032}", 67698687),
        ("{3080}", 201916415),
        ("{7176}", 470351871),
        ("{3072}", 201392127),
        ("{7168}", 469827583),
        ("{6144}", 402718719),
        ("{32767,0}", 2147418112),
        ("{32767,6}", 2147418118),
        // PostgreSQL also gives a WARNING for 7 and 100.
        ("{32767,7}", 2147418118),
        ("{4096,3}", 268435459),
        ("{7176,100}", 470286342),
        ("{6,2}", 393218),
    ];
    for (modifiers, typmod) in intervals {
        assert_eq!(
            typmodin("intervaltypmodin", modifiers),
            Ok(typmod),
            "{modifiers}"
        );
    }
    let invalid = error("22023", "invalid INTERVAL type modifier");
    for modifiers in ["{1000}", "{1000,-1}", "{4096,1,2}", "{1000,1,2}", "{0}"] {
        assert_eq!(
            typmodin("intervaltypmodin", modifiers),
            invalid,
            "{modifiers}"
        );
    }
    assert_eq!(
        typmodin("intervaltypmodin", "{4096,-1}"),
        error("22023", "INTERVAL(-1) precision must not be negative")
    );
    assert_eq!(
        typmodin("intervaltypmodin", "{}"),
        error("2202E", "typmod array must be one-dimensional")
    );
    assert_eq!(
        typmodin("intervaltypmodin", "{x}"),
        error("22P02", "invalid input syntax for type integer: \"x\"")
    );
}

#[test]
fn receive_functions() {
    check_recv(RECV);
}

#[test]
fn inputs_of_the_current_time() {
    let sessions = [
        ("Etc/UTC", NOW_TIMESTAMP_UTC, NOW_TIMESTAMPTZ_UTC),
        (
            "America/New_York",
            NOW_TIMESTAMP_NEW_YORK,
            NOW_TIMESTAMPTZ_NEW_YORK,
        ),
    ];
    let mut failures = Vec::new();
    for (timezone, timestamps, instants) in sessions {
        let session = in_zone_at(timezone, NOW_DAY);
        let call = |prosrc: &str, args: &[Value]| {
            oid_function_call(function(prosrc), &Site::DIRECT, &session, args)
        };
        for (type_oid, cases) in [(TIMESTAMPOID, timestamps), (TIMESTAMPTZOID, instants)] {
            for (text, to_now, expected) in cases {
                // The interval to the value from `now()`, or from the
                // start of the day of `now()`.
                let got = (|| {
                    let value = input(type_oid, text, &session)?;
                    let mut base = call("now", &[])?;
                    let mut trunc = "timestamptz_trunc";
                    if type_oid == TIMESTAMPOID {
                        base = call("timestamptz_timestamp", &[base])?;
                        trunc = "timestamp_trunc";
                    }
                    if !to_now {
                        base = call(trunc, &[datum::text("day"), base])?;
                    }
                    let difference = call("timestamp_mi", &[value, base])?;
                    output(INTERVALOID, &difference, &session)
                })();
                if outcome(&got) != *expected {
                    failures.push(format!(
                        "{text:?} as the type {type_oid} in {timezone}: {got:?}, not {expected:?}"
                    ));
                }
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn clocks() {
    for (timezone, instant, text) in TIMEOFDAY {
        let session = in_zone_at(timezone, instant);
        let got = evaluate(function("timeofday"), &[], &session);
        assert_eq!(outcome(&got), Ok(*text), "{timezone} {instant}");

        // The clocks of the session, which a test session sets to one
        // time.
        for clock in ["now", "statement_timestamp", "clock_timestamp"] {
            let got = oid_function_call(function(clock), &Site::DIRECT, &session, &[]);
            assert_eq!(got.ok(), Some(datum::int64(session.now)), "{clock}");
        }
    }
}

/// The tables of calls have the SQLSTATE and the message of an error
/// only. These are the errors that have more.
#[test]
fn details_and_hints() {
    // A C function, its arguments, and the SQLSTATE, the message, the
    // DETAIL and the HINT of PostgreSQL 18.
    type Case = (
        &'static str,
        &'static [&'static str],
        (
            &'static str,
            &'static str,
            Option<&'static str>,
            Option<&'static str>,
        ),
    );
    #[rustfmt::skip]
    const CASES: &[Case] = &[
        ("make_timestamptz_at_timezone", &["2000", "1", "1", "0", "0", "0", "2"], ("22023", "invalid input syntax for type numeric time zone: \"2\"", None, Some("Numeric time zones must have \"-\" or \"+\" as first character."))),
        ("timestamp_in", &["13/13/2000", "0", "-1"], ("22008", "date/time field value out of range: \"13/13/2000\"", None, Some("Perhaps you need a different \"DateStyle\" setting."))),
        ("timestamptz_in", &["13/13/2000", "0", "-1"], ("22008", "date/time field value out of range: \"13/13/2000\"", None, Some("Perhaps you need a different \"DateStyle\" setting."))),
        ("interval_trunc", &["week", "1 day"], ("0A000", "unit \"week\" not supported for type interval", Some("Months usually have fractional weeks."), None)),
        ("interval_trunc", &["timezone", "1 day"], ("0A000", "unit \"timezone\" not supported for type interval", None, None)),
    ];
    let session = FixedSession::default();
    for (prosrc, args, expected) in CASES {
        let row = PgProc::by_oid(function(prosrc)).expect("a pg_proc row");
        let args: Vec<Value> = args
            .iter()
            .zip(row.proargtypes)
            .map(|(text, type_oid)| input(*type_oid, text, &session).expect("an argument"))
            .collect();
        match oid_function_call(row.oid, &Site::DIRECT, &session, &args) {
            Err(LimboError::Dialect(error)) => assert_eq!(
                (
                    error.code,
                    error.message.as_str(),
                    error.detail.as_deref(),
                    error.hint.as_deref()
                ),
                *expected
            ),
            other => panic!("{prosrc}: {other:?}"),
        }
    }
}
