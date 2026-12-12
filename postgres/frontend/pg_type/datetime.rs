//! PostgreSQL's date, time, timestamp and timestamp with time zone types. A date is
//! stored as the number of days since 2000-01-01, a time as the number of
//! microseconds since midnight and a timestamp as the number
//! of microseconds since 2000-01-01 00:00:00 UTC, so a stored value sorts as
//! the values do. `infinity` and `-infinity` are the largest and the smallest
//! integer.

mod arithmetic;
mod calendar;
mod formatting;
mod functions;
mod input;
pub(super) mod interval;
mod operators;
mod part;
mod to_char;
mod zones;

use super::{FormatName, RegisteredType};
use crate::error::{sqlstate_error, sqlstate_error_with_hint};
pub(crate) use arithmetic::{
    date_out_of_range, date_to_timestamp, time_out_of_range, timestamp_from_unix,
    timestamp_out_of_range, timestamp_to_date, timestamp_to_time, truncate_timestamp,
};
use calendar::{
    days_to_tm, timestamp_to_tm, tm_to_days, tm_to_timestamp, Tm, DATE_NOBEGIN, DATE_NOEND,
    POSTGRES_EPOCH_JDATE, TIMESTAMP_NOBEGIN, TIMESTAMP_NOEND, UNIX_EPOCH_JDATE, USECS_PER_DAY,
    USECS_PER_SEC,
};
pub(crate) use functions::{
    date_finite, interval_finite, register_datetime_functions, timestamp_finite,
};
use input::{DateTimeError, Decoded};
pub(crate) use operators::{register_date_operator_functions, DateOperator};
use std::sync::Arc;
use turso_core::ast;
use turso_core::types::{Conversion, Order, TextInput, TextOutput, TextOutputFn, Type};
use turso_core::{Connection, LimboError, Numeric, Result, Value};
use turso_pg_parser::sqlstate::{
    SQLSTATE_DATATYPE_MISMATCH, SQLSTATE_DATETIME_FIELD_OVERFLOW, SQLSTATE_FEATURE_NOT_SUPPORTED,
    SQLSTATE_INVALID_DATETIME_FORMAT, SQLSTATE_INVALID_PARAMETER_VALUE,
    SQLSTATE_INVALID_TIME_ZONE_DISPLACEMENT_VALUE,
};

const DATE_BUFFER_LEN: usize = 128 + 1;
const TIMESTAMP_BUFFER_LEN: usize = 128 + 25;

/// One of the types date, time, timestamp and timestamptz.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DateTime {
    Date,
    Time,
    Timestamp,
    TimestampTz,
}

impl DateTime {
    fn type_name(self) -> &'static str {
        match self {
            DateTime::Date => "date",
            DateTime::Time => "time",
            DateTime::Timestamp => "timestamp",
            DateTime::TimestampTz => "timestamptz",
        }
    }

    fn message_name(self) -> &'static str {
        match self {
            DateTime::Date => "date",
            DateTime::Time => "time",
            DateTime::Timestamp => "timestamp",
            DateTime::TimestampTz => "timestamp with time zone",
        }
    }

    fn read(self, connection: Option<&Arc<Connection>>, text: &str) -> Result<Value> {
        match self {
            DateTime::Date => date_input(connection, text),
            DateTime::Time => time_input(connection, text),
            DateTime::Timestamp => timestamp_value(connection, text, DateTime::Timestamp),
            DateTime::TimestampTz => timestamp_value(connection, text, DateTime::TimestampTz),
        }
    }

    fn output(self) -> TextOutputFn {
        match self {
            DateTime::Date => date_output,
            DateTime::Time => time_output,
            DateTime::Timestamp => timestamp_output,
            DateTime::TimestampTz => timestamptz_output,
        }
    }
}

impl Type for DateTime {
    fn name(&self) -> &str {
        self.type_name()
    }

    fn params(&self) -> Vec<ast::TypeParam> {
        vec![ast::TypeParam {
            name: "value".to_string(),
            ty: Some("any".to_string()),
        }]
    }

    fn base(&self) -> &str {
        "integer"
    }

    fn input(&self) -> Option<TextInput> {
        let input: TextInput = match self {
            DateTime::Date => date_input,
            DateTime::Time => time_input,
            DateTime::Timestamp => {
                |connection, text| timestamp_value(connection, text, DateTime::Timestamp)
            }
            DateTime::TimestampTz => {
                |connection, text| timestamp_value(connection, text, DateTime::TimestampTz)
            }
        };
        Some(input)
    }

    fn output(&self) -> Option<TextOutput> {
        Some(TextOutput::from_fn((*self).output()))
    }

    fn encode(&self) -> Option<Conversion> {
        Some(Conversion::Function(match self {
            DateTime::Date => encode_date,
            DateTime::Time => encode_time,
            DateTime::Timestamp => encode_timestamp,
            DateTime::TimestampTz => encode_timestamptz,
        }))
    }

    fn order(&self) -> Order {
        Order::Stored
    }
}

impl RegisteredType for DateTime {
    fn format_name(&self) -> FormatName {
        FormatName::Plain(match self {
            DateTime::Date => "date",
            DateTime::Time => "time without time zone",
            DateTime::Timestamp => "timestamp without time zone",
            DateTime::TimestampTz => "timestamp with time zone",
        })
    }
}

fn date_input(connection: Option<&Arc<Connection>>, text: &str) -> Result<Value> {
    let days = match input::decode(
        text,
        DATE_BUFFER_LEN,
        clock(connection),
        session_zone(connection),
    )
    .map_err(|error| parse_error(error, text, DateTime::Date))?
    {
        Decoded::Date { tm, .. } => tm_to_days(&tm).ok_or_else(|| out_of_range("date", text))?,
        Decoded::Epoch => UNIX_EPOCH_JDATE - POSTGRES_EPOCH_JDATE,
        Decoded::Late => DATE_NOEND,
        Decoded::Early => DATE_NOBEGIN,
    };
    Ok(Value::from_i64(i64::from(days)))
}

fn time_input(connection: Option<&Arc<Connection>>, text: &str) -> Result<Value> {
    input::decode_time_of_day(
        text,
        TIMESTAMP_BUFFER_LEN,
        clock(connection),
        session_zone(connection),
    )
    .map(Value::from_i64)
    .map_err(|error| parse_error(error, text, DateTime::Time))
}

fn timestamp_value(
    connection: Option<&Arc<Connection>>,
    text: &str,
    kind: DateTime,
) -> Result<Value> {
    let micros = match input::decode(
        text,
        TIMESTAMP_BUFFER_LEN,
        clock(connection),
        session_zone(connection),
    )
    .map_err(|error| parse_error(error, text, kind))?
    {
        Decoded::Date { tm, fsec, tz } => {
            let tz = (kind == DateTime::TimestampTz).then_some(tz);
            tm_to_timestamp(&tm, fsec, tz).ok_or_else(|| out_of_range("timestamp", text))?
        }
        Decoded::Epoch => i64::from(UNIX_EPOCH_JDATE - POSTGRES_EPOCH_JDATE) * USECS_PER_DAY,
        Decoded::Late => TIMESTAMP_NOEND,
        Decoded::Early => TIMESTAMP_NOBEGIN,
    };
    Ok(Value::from_i64(micros))
}

/// The time zone of the session that reads a text.
///
/// FIXME(pg-timezone): This is always UTC, because tursopg has no TimeZone setting. The setting of the session would replace it.
fn session_zone(_connection: Option<&Arc<Connection>>) -> &'static turso_pg_tz::Zone {
    static UTC: std::sync::OnceLock<&'static turso_pg_tz::Zone> = std::sync::OnceLock::new();
    UTC.get_or_init(|| turso_pg_tz::zone("UTC").expect("the database has UTC").zone)
}

/// The clock as a timestamp.
///
/// FIXME(pg-catalog): PostgreSQL reads `now` as the time the transaction started. An INPUT is not told when the transaction started, so `'now'::timestamptz` is the clock when the text is read, and `'now'::timestamptz = now()` is false.
fn clock(connection: Option<&Arc<Connection>>) -> Option<i64> {
    let instant = connection?.current_time_wall_clock();
    Some(timestamp_from_unix(instant.secs, i64::from(instant.micros)))
}

fn out_of_range(type_name: &str, text: &str) -> turso_core::LimboError {
    sqlstate_error(
        SQLSTATE_DATETIME_FIELD_OVERFLOW,
        format!("{type_name} out of range: \"{text}\""),
        None,
    )
}

fn parse_error(error: DateTimeError, text: &str, kind: DateTime) -> turso_core::LimboError {
    match error {
        DateTimeError::FieldOverflow => sqlstate_error(
            SQLSTATE_DATETIME_FIELD_OVERFLOW,
            format!("date/time field value out of range: \"{text}\""),
            None,
        ),
        DateTimeError::MonthDayFieldOverflow => sqlstate_error_with_hint(
            SQLSTATE_DATETIME_FIELD_OVERFLOW,
            format!("date/time field value out of range: \"{text}\""),
            "Perhaps you need a different \"DateStyle\" setting.",
        ),
        DateTimeError::TimeZoneDisplacementOverflow => sqlstate_error(
            SQLSTATE_INVALID_TIME_ZONE_DISPLACEMENT_VALUE,
            format!("time zone displacement out of range: \"{text}\""),
            None,
        ),
        DateTimeError::BadTimeZone(zone) => sqlstate_error(
            SQLSTATE_INVALID_PARAMETER_VALUE,
            format!("time zone \"{zone}\" not recognized"),
            None,
        ),
        DateTimeError::NotSupported(message) => {
            sqlstate_error(SQLSTATE_FEATURE_NOT_SUPPORTED, message, None)
        }
        DateTimeError::BadFormat => sqlstate_error(
            SQLSTATE_INVALID_DATETIME_FORMAT,
            format!(
                "invalid input syntax for type {}: \"{text}\"",
                kind.message_name()
            ),
            None,
        ),
    }
}

/// Text is read with the INPUT, and a number is the stored form.
fn encode_value(kind: DateTime, value: &Value) -> Result<Value> {
    match value {
        Value::Null => Ok(Value::Null),
        Value::Text(text) => kind.read(None, text.as_str()),
        Value::Numeric(Numeric::Integer(_)) => Ok(value.clone()),
        other => Err(sqlstate_error(
            SQLSTATE_DATATYPE_MISMATCH,
            format!("the value {other} is not of type {}", kind.type_name()),
            None,
        )),
    }
}

fn encode_date(value: &Value, _params: &[Value]) -> Result<Value> {
    encode_value(DateTime::Date, value)
}

fn encode_time(value: &Value, _params: &[Value]) -> Result<Value> {
    encode_value(DateTime::Time, value)
}

fn encode_timestamp(value: &Value, _params: &[Value]) -> Result<Value> {
    encode_value(DateTime::Timestamp, value)
}

fn encode_timestamptz(value: &Value, _params: &[Value]) -> Result<Value> {
    encode_value(DateTime::TimestampTz, value)
}

/// The integer that a stored date, time or timestamp holds.
pub(super) fn stored_integer(value: &Value) -> Result<i64> {
    match value {
        Value::Numeric(Numeric::Integer(number)) => Ok(*number),
        other => Err(LimboError::InternalError(format!(
            "{other} is not a stored integer"
        ))),
    }
}

fn stored_integer_of(value: &Value, kind: DateTime) -> Result<i64> {
    match value {
        Value::Numeric(Numeric::Integer(number)) => Ok(*number),
        other => Err(sqlstate_error(
            SQLSTATE_DATATYPE_MISMATCH,
            format!("the value {other} is not of type {}", kind.type_name()),
            None,
        )),
    }
}

/// The text of a date in the ISO style: `2024-01-05`, `0044-03-15 BC`,
/// `infinity`.
pub(crate) fn date_text(days: i32) -> String {
    match days {
        DATE_NOEND => "infinity".to_string(),
        DATE_NOBEGIN => "-infinity".to_string(),
        days => {
            let mut text = String::new();
            push_date(&mut text, &days_to_tm(days));
            push_era(&mut text, days_to_tm(days).year);
            text
        }
    }
}

/// The text of a time of day: `10:00:00.5`. A time is at most 24 hours.
pub(crate) fn time_text(micros: i64) -> Option<String> {
    if !(0..=USECS_PER_DAY).contains(&micros) {
        return None;
    }
    let seconds = micros / USECS_PER_SEC;
    let mut text = format!(
        "{:02}:{:02}:{:02}",
        seconds / 3600,
        seconds / 60 % 60,
        seconds % 60
    );
    let fraction = micros % USECS_PER_SEC;
    if fraction != 0 {
        text.push_str(format!(".{fraction:06}").trim_end_matches('0'));
    }
    Some(text)
}

/// The text of a timestamp in the ISO style: `2024-01-05 10:00:00.5`.
pub(crate) fn timestamp_text(micros: i64) -> Option<String> {
    timestamp_to_text(micros, ' ', None)
}

/// The text of a timestamptz in the ISO style, in UTC: `2024-01-05 10:00:00+00`.
pub(crate) fn timestamptz_text(micros: i64) -> Option<String> {
    timestamp_to_text(micros, ' ', Some("+00"))
}

/// The text of a timestamp in JSON: `2024-01-05T10:00:00.5`.
pub(crate) fn timestamp_json_text(micros: i64) -> Option<String> {
    timestamp_to_text(micros, 'T', None)
}

/// The text of a timestamptz in JSON, in UTC: `2024-01-05T10:00:00+00:00`.
pub(crate) fn timestamptz_json_text(micros: i64) -> Option<String> {
    timestamp_to_text(micros, 'T', Some("+00:00"))
}

fn timestamp_to_text(micros: i64, separator: char, zone: Option<&str>) -> Option<String> {
    match micros {
        TIMESTAMP_NOEND => return Some("infinity".to_string()),
        TIMESTAMP_NOBEGIN => return Some("-infinity".to_string()),
        _ => {}
    }
    let (tm, fsec) = timestamp_to_tm(micros)?;
    let mut text = String::new();
    push_date(&mut text, &tm);
    text.push(separator);
    push_time(&mut text, &tm, fsec);
    text.push_str(zone.unwrap_or_default());
    push_era(&mut text, tm.year);
    Some(text)
}

fn push_date(text: &mut String, tm: &Tm) {
    let year = if tm.year > 0 { tm.year } else { -(tm.year - 1) };
    text.push_str(&format!("{year:04}-{:02}-{:02}", tm.mon, tm.mday));
}

fn push_time(text: &mut String, tm: &Tm, fsec: i32) {
    text.push_str(&format!("{:02}:{:02}:{:02}", tm.hour, tm.min, tm.sec));
    if fsec != 0 {
        text.push_str(format!(".{fsec:06}").trim_end_matches('0'));
    }
}

fn push_era(text: &mut String, year: i32) {
    if year <= 0 {
        text.push_str(" BC");
    }
}

fn date_output(value: &Value) -> Result<String> {
    let days = stored_integer_of(value, DateTime::Date)?;
    i32::try_from(days)
        .map(date_text)
        .map_err(|_| not_stored(value, DateTime::Date))
}

fn time_output(value: &Value) -> Result<String> {
    time_text(stored_integer_of(value, DateTime::Time)?)
        .ok_or_else(|| not_stored(value, DateTime::Time))
}

fn timestamp_output(value: &Value) -> Result<String> {
    timestamp_text(stored_integer_of(value, DateTime::Timestamp)?)
        .ok_or_else(|| not_stored(value, DateTime::Timestamp))
}

fn timestamptz_output(value: &Value) -> Result<String> {
    timestamptz_text(stored_integer_of(value, DateTime::TimestampTz)?)
        .ok_or_else(|| not_stored(value, DateTime::TimestampTz))
}

fn not_stored(value: &Value, kind: DateTime) -> turso_core::LimboError {
    sqlstate_error(
        SQLSTATE_DATATYPE_MISMATCH,
        format!("the value {value} is not a stored {}", kind.type_name()),
        None,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stored(kind: DateTime, text: &str) -> Result<i64, String> {
        match kind.read(None, text) {
            Ok(Value::Numeric(Numeric::Integer(stored))) => Ok(stored),
            Ok(other) => Err(format!("not a stored number: {other}")),
            Err(error) => Err(error.to_string()),
        }
    }

    fn round_trip(kind: DateTime, text: &str) -> Result<String, String> {
        let value = Value::from_i64(stored(kind, text)?);
        (kind.output())(&value).map_err(|error| error.to_string())
    }

    #[test]
    fn a_date_is_the_number_of_days_since_2000() {
        assert_eq!(stored(DateTime::Date, "2000-01-01"), Ok(0));
        assert_eq!(stored(DateTime::Date, "2024-01-05"), Ok(8770));
        assert_eq!(stored(DateTime::Date, "1999-12-31"), Ok(-1));
        assert_eq!(stored(DateTime::Date, "epoch"), Ok(-10957));
        assert_eq!(stored(DateTime::Date, "infinity"), Ok(i64::from(i32::MAX)));
        assert_eq!(stored(DateTime::Date, "-infinity"), Ok(i64::from(i32::MIN)));
    }

    #[test]
    fn a_timestamp_is_the_number_of_microseconds_since_2000() {
        assert_eq!(
            stored(DateTime::Timestamp, "2024-01-02 03:04:05.5"),
            Ok(757_479_845_500_000)
        );
        assert_eq!(
            stored(DateTime::TimestampTz, "2024-01-05 10:00 +05:30"),
            stored(DateTime::Timestamp, "2024-01-05 04:30:00")
        );
        assert_eq!(stored(DateTime::Timestamp, "infinity"), Ok(i64::MAX));
        assert_eq!(stored(DateTime::TimestampTz, "-infinity"), Ok(i64::MIN));
    }

    #[test]
    fn a_time_is_the_number_of_microseconds_since_midnight() {
        assert_eq!(stored(DateTime::Time, "00:00"), Ok(0));
        assert_eq!(stored(DateTime::Time, "10:30:15.5"), Ok(37_815_500_000));
        assert_eq!(stored(DateTime::Time, "24:00"), Ok(USECS_PER_DAY));
        assert_eq!(
            stored(DateTime::Time, "2024-01-05 1:30 pm +05"),
            stored(DateTime::Time, "13:30")
        );
        assert_eq!(
            round_trip(DateTime::Time, "103015.25").as_deref(),
            Ok("10:30:15.25")
        );
        assert_eq!(
            round_trip(DateTime::Time, "24:00").as_deref(),
            Ok("24:00:00")
        );
    }

    #[test]
    fn text_that_is_not_a_time_fails_as_in_postgresql() {
        let sqlstate = |text: &str| match DateTime::Time.read(None, text) {
            Err(turso_core::LimboError::Dialect(error)) => error.code,
            other => panic!("{text}: {other:?}"),
        };
        for (text, expected) in [
            ("2024-01-05", "22007"),
            ("jan 10:00", "22007"),
            ("infinity", "22007"),
            ("24:00:01", "22008"),
            ("10:00 +16", "22009"),
        ] {
            assert_eq!(sqlstate(text), expected, "{text}");
        }
    }

    #[test]
    fn the_output_is_the_iso_style_of_postgresql() {
        for (kind, text, expected) in [
            (DateTime::Date, "0044-03-15 BC", "0044-03-15 BC"),
            (DateTime::Date, "2024.060", "2024-02-29"),
            (DateTime::Date, "j2451545", "2000-01-01"),
            (DateTime::Date, "240105", "2024-01-05"),
            (DateTime::Date, "jan 5 99", "1999-01-05"),
            (DateTime::Date, "1/2/03", "2003-01-02"),
            (DateTime::Date, "4713-11-24 BC", "4713-11-24 BC"),
            (DateTime::Date, "5874897-12-31", "5874897-12-31"),
            (
                DateTime::Timestamp,
                "2024-01-05 11:59:60",
                "2024-01-05 12:00:00",
            ),
            (
                DateTime::Timestamp,
                "2024-01-05 24:00",
                "2024-01-06 00:00:00",
            ),
            (
                DateTime::Timestamp,
                "2024-01-05 1:00 pm",
                "2024-01-05 13:00:00",
            ),
            (
                DateTime::Timestamp,
                "2024-01-05 10:00:00.123456789",
                "2024-01-05 10:00:00.123457",
            ),
            (
                DateTime::Timestamp,
                "294276-12-31 23:59:59.999999",
                "294276-12-31 23:59:59.999999",
            ),
            (
                DateTime::TimestampTz,
                "2024-01-05 10:00 +05:30",
                "2024-01-05 04:30:00+00",
            ),
            (
                DateTime::TimestampTz,
                "2024-01-05 z10:00",
                "2024-01-05 10:00:00+00",
            ),
            (DateTime::Timestamp, "-infinity", "-infinity"),
        ] {
            assert_eq!(round_trip(kind, text).as_deref(), Ok(expected), "{text}");
        }
    }

    #[test]
    fn text_that_is_not_a_date_fails_as_in_postgresql() {
        let sqlstate = |text: &str, kind: DateTime| match kind.read(None, text) {
            Err(turso_core::LimboError::Dialect(error)) => error.code,
            other => panic!("{text}: {other:?}"),
        };
        for (text, kind, expected) in [
            ("garbage", DateTime::Date, "22007"),
            ("2024-02-30", DateTime::Date, "22008"),
            ("99-01-05", DateTime::Date, "22008"),
            ("5874898-01-01", DateTime::Date, "22008"),
            ("294277-01-01", DateTime::Timestamp, "22008"),
            ("2024-01-05 25:00", DateTime::Timestamp, "22008"),
            ("2024-01-05 10:00 +16", DateTime::TimestampTz, "22009"),
            ("2024-01-05 10:00 amutc+", DateTime::TimestampTz, "22023"),
            (
                "2024-01-05 10:00 Nowhere/Land",
                DateTime::TimestampTz,
                "22023",
            ),
            ("10:00 Europe/Helsinki", DateTime::Time, "22007"),
            ("now", DateTime::Timestamp, "0A000"),
        ] {
            assert_eq!(sqlstate(text, kind), expected, "{text}");
        }
    }

    #[test]
    fn a_zone_name_is_read_with_its_rules() {
        assert_eq!(
            stored(DateTime::TimestampTz, "2024-01-05 est5edt"),
            stored(DateTime::Timestamp, "2024-01-05 05:00:00")
        );
        assert_eq!(
            stored(DateTime::TimestampTz, "2024-07-05 10:00 Europe/Helsinki"),
            stored(DateTime::Timestamp, "2024-07-05 07:00:00")
        );
        assert_eq!(
            stored(DateTime::TimestampTz, "2024-01-05 10:00 europe/helsinki"),
            stored(DateTime::Timestamp, "2024-01-05 08:00:00")
        );
        assert_eq!(
            stored(DateTime::TimestampTz, "2024-01-05 10:00 utc+3"),
            stored(DateTime::Timestamp, "2024-01-05 13:00:00")
        );
    }

    #[test]
    fn a_stored_number_out_of_range_has_no_text() {
        assert!(timestamp_text(i64::MIN + 1).is_none());
        assert!(date_output(&Value::from_i64(i64::MAX)).is_err());
    }
}
