//! The functions of PostgreSQL's date and time types that are not operators,
//! registered under the `prosrc` of their `pg_proc` rows.

use super::arithmetic::is_infinite_timestamp;
use super::calendar::{
    date2j, float_time_overflows, is_valid_julian, is_valid_timestamp, Tm, DATE_NOBEGIN,
    DATE_NOEND, POSTGRES_EPOCH_JDATE, USECS_PER_DAY, USECS_PER_SEC,
};
use super::input::{validate_date, DATE_MASK};
use super::interval::Interval;
use crate::error::sqlstate_error;
use crate::functions::{pg_scalar_function, Timestamp, Timestamptz};
use turso_core::native_ext::FunctionArity;
use turso_core::{LimboError, Numeric, OpenOptions, Register, Result, Value};
use turso_pg_catalog::printf_g;
use turso_pg_parser::sqlstate::{
    SQLSTATE_DATETIME_FIELD_OVERFLOW, SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
};

pub(crate) fn register_datetime_functions(options: OpenOptions) -> OpenOptions {
    options
        .extension_function(pg_scalar_function(
            "isfinite",
            FunctionArity::Exact(1),
            true,
            |_, _| isfinite_not_resolved(),
        ))
        .extension_function(pg_scalar_function(
            "date_finite",
            FunctionArity::Exact(1),
            true,
            |_, args| date_finite(args),
        ))
        .extension_function(pg_scalar_function(
            "timestamp_finite",
            FunctionArity::Exact(1),
            true,
            |_, args| timestamp_finite(args),
        ))
        .extension_function(pg_scalar_function(
            "interval_finite",
            FunctionArity::Exact(1),
            true,
            |_, args| interval_finite(args),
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

/// The name `isfinite` has to exist when the statement is bound. The resolver
/// replaces it with the `prosrc` of the row it chooses, so this runs only for
/// a call that the resolver did not choose.
fn isfinite_not_resolved() -> Result<Option<bool>> {
    Err(LimboError::InternalError(
        "isfinite was not resolved to a row of pg_proc".to_string(),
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

/// `date_finite`.
fn date_finite(args: &[Register]) -> Result<Option<bool>> {
    Ok(stored_integer("date_finite", args)?
        .map(|days| days != i64::from(DATE_NOBEGIN) && days != i64::from(DATE_NOEND)))
}

/// `timestamp_finite`, which `isfinite(timestamptz)` runs too.
fn timestamp_finite(args: &[Register]) -> Result<Option<bool>> {
    Ok(stored_integer("timestamp_finite", args)?.map(|micros| !is_infinite_timestamp(micros)))
}

/// `interval_finite`.
fn interval_finite(args: &[Register]) -> Result<Option<bool>> {
    match args[0].get_value() {
        Value::Null => Ok(None),
        value => Ok(Some(Interval::from_value(value)?.is_finite())),
    }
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
