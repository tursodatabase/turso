//! The functions of PostgreSQL's date and time types that are not operators,
//! registered under the `prosrc` of their `pg_proc` rows.

use super::arithmetic::{is_infinite_timestamp, truncate_timestamp};
use super::calendar::{
    date2j, float_time_overflows, is_valid_julian, is_valid_timestamp, Tm, DATE_NOBEGIN,
    DATE_NOEND, POSTGRES_EPOCH_JDATE, TIMESTAMP_END_JULIAN, UNIX_EPOCH_JDATE, USECS_PER_DAY,
    USECS_PER_SEC,
};
use super::input::{validate_date, DATE_MASK};
use super::interval::{interval_truncate, Interval, StoredInterval};
use super::part::{part_of, Part, Source};
use super::to_char::{interval_to_char, timestamp_to_char};
use super::unit::{not_supported, truncation_unit};
use super::zone_argument::{truncate_timestamptz_in_zone, truncation_zone_argument};
use crate::error::sqlstate_error;
use crate::functions::{
    pg_scalar_function, resolved_function, to_char_arguments, StoredNumeric, Timestamp, Timestamptz,
};
use turso_core::native_ext::FunctionArity;
use turso_core::{LimboError, Numeric, OpenOptions, Register, Result, Value};
use turso_pg_catalog::printf_g;
use turso_pg_parser::sqlstate::{
    SQLSTATE_DATETIME_FIELD_OVERFLOW, SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
};

pub(crate) fn register_datetime_functions(options: OpenOptions) -> OpenOptions {
    options
        .extension_function(resolved_function("isfinite", FunctionArity::Exact(1), true))
        .extension_function(resolved_function("extract", FunctionArity::Exact(2), true))
        .extension_function(resolved_function(
            "date_part",
            FunctionArity::Exact(2),
            true,
        ))
        .extension_function(pg_scalar_function(
            "extract_date",
            FunctionArity::Exact(2),
            true,
            |_, args| extract(Source::Date, args),
        ))
        .extension_function(pg_scalar_function(
            "extract_timestamp",
            FunctionArity::Exact(2),
            true,
            |_, args| extract(Source::Timestamp, args),
        ))
        .extension_function(pg_scalar_function(
            "extract_timestamptz",
            FunctionArity::Exact(2),
            false,
            |_, args| extract(Source::Timestamptz, args),
        ))
        .extension_function(pg_scalar_function(
            "extract_interval",
            FunctionArity::Exact(2),
            true,
            |_, args| extract(Source::Interval, args),
        ))
        .extension_function(pg_scalar_function(
            "date_part_date",
            FunctionArity::Exact(2),
            true,
            |_, args| date_part(Source::Date, args),
        ))
        .extension_function(pg_scalar_function(
            "timestamp_part",
            FunctionArity::Exact(2),
            true,
            |_, args| date_part(Source::Timestamp, args),
        ))
        .extension_function(pg_scalar_function(
            "timestamptz_part",
            FunctionArity::Exact(2),
            false,
            |_, args| date_part(Source::Timestamptz, args),
        ))
        .extension_function(pg_scalar_function(
            "interval_part",
            FunctionArity::Exact(2),
            true,
            |_, args| date_part(Source::Interval, args),
        ))
        .extension_function(resolved_function(
            "date_trunc",
            FunctionArity::OneOf(&[2, 3]),
            true,
        ))
        .extension_function(pg_scalar_function(
            "timestamp_trunc",
            FunctionArity::Exact(2),
            true,
            |_, args| truncate(Source::Timestamp, args).map(|micros| micros.map(Timestamp)),
        ))
        .extension_function(pg_scalar_function(
            "timestamptz_trunc",
            FunctionArity::Exact(2),
            false,
            |_, args| truncate(Source::Timestamptz, args).map(|micros| micros.map(Timestamptz)),
        ))
        .extension_function(pg_scalar_function(
            "timestamptz_trunc_zone",
            FunctionArity::Exact(3),
            true,
            |_, args| truncate_in_zone(args).map(|micros| micros.map(Timestamptz)),
        ))
        .extension_function(pg_scalar_function(
            "interval_trunc",
            FunctionArity::Exact(2),
            true,
            |_, args| truncate_interval(args),
        ))
        .extension_function(resolved_function(
            "to_timestamp",
            FunctionArity::OneOf(&[1, 2]),
            true,
        ))
        .extension_function(resolved_function(
            "timezone",
            FunctionArity::OneOf(&[1, 2]),
            true,
        ))
        .extension_function(pg_scalar_function(
            "float8_timestamptz",
            FunctionArity::Exact(1),
            true,
            |_, args| float8_timestamptz(args).map(|micros| micros.map(Timestamptz)),
        ))
        .extension_function(pg_scalar_function(
            "timestamp_to_char",
            FunctionArity::Exact(2),
            false,
            |_, args| timestamp_to_char_of(args, false),
        ))
        .extension_function(pg_scalar_function(
            "timestamptz_to_char",
            FunctionArity::Exact(2),
            false,
            |_, args| timestamp_to_char_of(args, true),
        ))
        .extension_function(pg_scalar_function(
            "interval_to_char",
            FunctionArity::Exact(2),
            false,
            |_, args| interval_to_char_of(args),
        ))
        .extension_function(pg_scalar_function(
            "make_timestamp",
            FunctionArity::Exact(6),
            true,
            |_, args| make_timestamp(args).map(|micros| micros.map(Timestamp)),
        ))
        .extension_function(pg_scalar_function(
            "make_timestamptz",
            // The row with seven arguments is chosen by this name too.
            FunctionArity::AtLeast(6),
            false,
            |_, args| make_timestamp(args).map(|micros| micros.map(Timestamptz)),
        ))
}

fn stored_integer(name: &str, args: &[Register]) -> Result<Option<i64>> {
    match args[0].get_value() {
        Value::Null => Ok(None),
        Value::Numeric(Numeric::Integer(value)) => Ok(Some(*value)),
        other => Err(LimboError::InternalError(format!(
            "{name} got {other}, which is not an integer"
        ))),
    }
}

pub(crate) fn date_finite(args: &[Value]) -> Result<Value> {
    let days = super::stored_integer(&args[0])?;
    Ok(boolean(
        days != i64::from(DATE_NOBEGIN) && days != i64::from(DATE_NOEND),
    ))
}

/// `isfinite(timestamptz)` runs it too.
pub(crate) fn timestamp_finite(args: &[Value]) -> Result<Value> {
    let micros = super::stored_integer(&args[0])?;
    Ok(boolean(!is_infinite_timestamp(micros)))
}

pub(crate) fn interval_finite(args: &[Value]) -> Result<Value> {
    Ok(boolean(Interval::from_value(&args[0])?.is_finite()))
}

fn boolean(value: bool) -> Value {
    Value::from_i64(i64::from(value))
}

/// `make_timestamp` and `make_timestamptz`, which agree in UTC: the arguments
/// are the year, month, day, hour, minute and the seconds with their fraction.
fn make_timestamp(args: &[Register]) -> Result<Option<i64>> {
    assert_eq!(
        args.len(),
        6,
        "the resolver gives make_timestamp six arguments"
    );
    if args
        .iter()
        .any(|arg| matches!(arg.get_value(), Value::Null))
    {
        return Ok(None);
    }
    let integer = |index: usize| {
        let value = stored_integer("make_timestamp", &args[index..])?
            .expect("make_timestamp returns early on a null argument");
        i32::try_from(value).map_err(|_| {
            sqlstate_error(
                SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
                "integer out of range",
                None,
            )
        })
    };
    let seconds = match args[5].get_value() {
        Value::Numeric(Numeric::Float(value)) => f64::from(*value),
        other => {
            return Err(LimboError::InternalError(format!(
                "make_timestamp got {other}, which is not a float"
            )))
        }
    };
    let (year, month, day) = (integer(0)?, integer(1)?, integer(2)?);
    let (hour, min) = (integer(3)?, integer(4)?);
    make_timestamp_internal(year, month, day, hour, min, seconds).map(Some)
}

/// `make_timestamp_internal`. A negative year is a year BC.
fn make_timestamp_internal(
    year: i32,
    month: i32,
    day: i32,
    hour: i32,
    min: i32,
    sec: f64,
) -> Result<i64> {
    let date_text = format!("{year}-{month:02}-{day:02}");
    let seconds_text = printf_g(sec, 2);
    let time_text = format!("{hour}:{min:02}:{seconds_text}");
    let overflow =
        |message: String| sqlstate_error(SQLSTATE_DATETIME_FIELD_OVERFLOW, message, None);
    let bc = year < 0;
    let mut tm = Tm {
        year: if bc { year.wrapping_neg() } else { year },
        mon: month,
        mday: day,
        ..Tm::default()
    };
    if validate_date(DATE_MASK, false, false, bc, &mut tm).is_err() {
        return Err(overflow(format!(
            "date field value out of range: {date_text}"
        )));
    }
    if !is_valid_julian(tm.year, tm.mon) {
        return Err(overflow(format!("date out of range: {date_text}")));
    }
    let date = i64::from(date2j(tm.year, tm.mon, tm.mday) - POSTGRES_EPOCH_JDATE);
    if float_time_overflows(hour, min, sec) {
        return Err(overflow(format!(
            "time field value out of range: {time_text}"
        )));
    }
    let time = (i64::from(hour) * 60 + i64::from(min)) * 60 * USECS_PER_SEC
        + (sec * USECS_PER_SEC as f64).round_ties_even() as i64;
    date.checked_mul(USECS_PER_DAY)
        .and_then(|micros| micros.checked_add(time))
        .filter(|micros| is_valid_timestamp(*micros))
        .ok_or_else(|| overflow(format!("timestamp out of range: {date_text} {time_text}")))
}

/// `extract_date`, `extract_timestamp`, `extract_timestamptz` and
/// `extract_interval`.
fn extract(source: Source, args: &[Register]) -> Result<Option<StoredNumeric>> {
    Ok(match part_of_arguments(source, args, true)? {
        Part::Numeric(value) => Some(StoredNumeric(value)),
        Part::Null => None,
        Part::Float(_) => unreachable!("extract gives a numeric"),
    })
}

/// `date_part_date`, `timestamp_part`, `timestamptz_part` and `interval_part`.
fn date_part(source: Source, args: &[Register]) -> Result<Option<f64>> {
    Ok(match part_of_arguments(source, args, false)? {
        Part::Float(value) => Some(value),
        Part::Null => None,
        Part::Numeric(_) => unreachable!("date_part gives a float8"),
    })
}

fn part_of_arguments(source: Source, args: &[Register], numeric: bool) -> Result<Part> {
    let (units, value) = (args[0].get_value(), args[1].get_value());
    if matches!(units, Value::Null) || matches!(value, Value::Null) {
        return Ok(Part::Null);
    }
    match units {
        Value::Text(units) => part_of(source, units.as_str(), value, numeric),
        other => Err(LimboError::InternalError(format!(
            "extract got {other}, which is not text"
        ))),
    }
}

/// `timestamp_trunc` and `timestamptz_trunc`. The session time zone is UTC, so
/// a timestamptz is cut like a timestamp.
fn truncate(source: Source, args: &[Register]) -> Result<Option<i64>> {
    let (Value::Text(field), Value::Numeric(Numeric::Integer(stored))) =
        (args[0].get_value(), args[1].get_value())
    else {
        return Ok(None);
    };
    let (unit, name) = truncation_unit(field.as_str(), source.type_name())?;
    truncate_timestamp(unit, *stored)?
        .map(Some)
        .ok_or_else(|| not_supported(&name, source.type_name(), None))
}

/// `timestamptz_trunc_zone`: the zone is looked up before the unit, as
/// PostgreSQL does.
fn truncate_in_zone(args: &[Register]) -> Result<Option<i64>> {
    let (Value::Text(field), Value::Numeric(Numeric::Integer(instant)), Value::Text(zone)) = (
        args[0].get_value(),
        args[1].get_value(),
        args[2].get_value(),
    ) else {
        return Ok(None);
    };
    let zone = truncation_zone_argument(zone.as_str())?;
    let type_name = Source::Timestamptz.type_name();
    let (unit, name) = truncation_unit(field.as_str(), type_name)?;
    truncate_timestamptz_in_zone(unit, *instant, &zone)?
        .map(Some)
        .ok_or_else(|| not_supported(&name, type_name, None))
}

/// `interval_trunc`.
fn truncate_interval(args: &[Register]) -> Result<Option<StoredInterval>> {
    let (Value::Text(field), value) = (args[0].get_value(), args[1].get_value()) else {
        return Ok(None);
    };
    if matches!(value, Value::Null) {
        return Ok(None);
    }
    let (unit, name) = truncation_unit(field.as_str(), Source::Interval.type_name())?;
    interval_truncate(unit, &name, Interval::from_value(value)?)
        .map(|truncated| Some(StoredInterval(truncated.to_value())))
}

/// `float8_timestamptz`: the timestamptz of the seconds since 1970-01-01.
fn float8_timestamptz(args: &[Register]) -> Result<Option<i64>> {
    let seconds = match args[0].get_value() {
        Value::Null => return Ok(None),
        Value::Numeric(Numeric::Float(seconds)) => f64::from(*seconds),
        other => {
            return Err(LimboError::InternalError(format!(
                "float8_timestamptz got {other}, which is not a float"
            )))
        }
    };
    let out_of_range = || {
        sqlstate_error(
            SQLSTATE_DATETIME_FIELD_OVERFLOW,
            format!("timestamp out of range: \"{}\"", printf_g(seconds, 0)),
            None,
        )
    };
    if seconds.is_nan() {
        return Err(sqlstate_error(
            SQLSTATE_DATETIME_FIELD_OVERFLOW,
            "timestamp cannot be NaN",
            None,
        ));
    }
    if seconds.is_infinite() {
        return Ok(Some(if seconds < 0.0 { i64::MIN } else { i64::MAX }));
    }
    let seconds_per_day = (USECS_PER_DAY / USECS_PER_SEC) as f64;
    if seconds < seconds_per_day * f64::from(-UNIX_EPOCH_JDATE)
        || seconds >= seconds_per_day * (TIMESTAMP_END_JULIAN - i64::from(UNIX_EPOCH_JDATE)) as f64
    {
        return Err(out_of_range());
    }
    let postgres_seconds =
        seconds - f64::from(POSTGRES_EPOCH_JDATE - UNIX_EPOCH_JDATE) * seconds_per_day;
    let micros = (postgres_seconds * USECS_PER_SEC as f64).round_ties_even() as i64;
    if !is_valid_timestamp(micros) {
        return Err(out_of_range());
    }
    Ok(Some(micros))
}

/// `timestamp_to_char` and `timestamptz_to_char`.
fn timestamp_to_char_of(args: &[Register], with_zone: bool) -> Result<Option<String>> {
    let Some((value, format)) = to_char_arguments(args)? else {
        return Ok(None);
    };
    timestamp_to_char(super::stored_integer(value)?, format, with_zone)
}

/// `interval_to_char`.
fn interval_to_char_of(args: &[Register]) -> Result<Option<String>> {
    let Some((value, format)) = to_char_arguments(args)? else {
        return Ok(None);
    };
    interval_to_char(Interval::from_value(value)?, format)
}
