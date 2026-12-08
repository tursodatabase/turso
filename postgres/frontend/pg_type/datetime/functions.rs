//! The functions of PostgreSQL's date and time types that are not operators,
//! registered under the `prosrc` of their `pg_proc` rows.

use super::arithmetic::is_infinite_timestamp;
use super::calendar::{DATE_NOBEGIN, DATE_NOEND};
use super::interval::Interval;
use crate::functions::pg_scalar_function;
use turso_core::native_ext::FunctionArity;
use turso_core::{LimboError, Numeric, OpenOptions, Register, Result, Value};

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
