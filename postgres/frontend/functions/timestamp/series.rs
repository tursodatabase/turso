//! `generate_series` of timestamps.

use turso_core::{Result, Value};

use super::arith::{timestamp_pl_interval_internal, timestamptz_pl_interval_internal};
use super::compare::{interval_sign, timestamp_cmp_internal};
use super::{get_interval, lookup_timezone, Interval};
use crate::functions::call::Call;
use crate::functions::datetime::session_timezone;
use crate::functions::datum;
use crate::functions::error::{ereport, ERRCODE_INVALID_PARAMETER_VALUE};
use crate::functions::Rows;

/// `generate_series_timestamp`: the timestamps from `start` to `finish`,
/// each one a `step` after the one before.
pub(super) fn generate_series_timestamp(call: &Call<'_>) -> Result<Rows> {
    let step = get_interval(call.datum(2));
    series(call, step, move |current| {
        timestamp_pl_interval_internal(current, &step)
    })
}

/// `generate_series_timestamptz`: [generate_series_timestamp] for
/// `timestamptz`. The time zone of the session says what a day and a month
/// of the step are.
pub(super) fn generate_series_timestamptz(call: &Call<'_>) -> Result<Rows> {
    generate_series_timestamptz_internal(call)
}

/// `generate_series_timestamptz_at_zone`: [generate_series_timestamptz]
/// with the time zone that the fourth argument names.
pub(super) fn generate_series_timestamptz_at_zone(call: &Call<'_>) -> Result<Rows> {
    generate_series_timestamptz_internal(call)
}

/// `generate_series_timestamptz_internal`.
fn generate_series_timestamptz_internal(call: &Call<'_>) -> Result<Rows> {
    let step = get_interval(call.datum(2));
    let attimezone = if call.nargs() == 4 {
        lookup_timezone(call.text(3), call.session())?
    } else {
        session_timezone(call.session())
    };
    series(call, step, move |current| {
        timestamptz_pl_interval_internal(current, &step, attimezone.zone())
    })
}

/// The rows of a series from the first argument to the second one. `next`
/// adds the step to a timestamp.
///
/// As in C, the sum for the next row is computed before a row is returned.
/// So a sum that is out of range is an error in place of the last row.
fn series(
    call: &Call<'_>,
    step: Interval,
    next: impl Fn(i64) -> Result<i64> + Send + 'static,
) -> Result<Rows> {
    let start = call.int64(0);
    let finish = call.int64(1);

    let step_sign = interval_sign(&step);
    if step_sign == 0 {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            "step size cannot equal zero",
        ));
    }
    if step.not_finite() {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            "step size cannot be infinite",
        ));
    }

    // None after the last row or after an error.
    let mut current = Some(start);
    Ok(Box::new(std::iter::from_fn(
        move || -> Option<Result<Vec<Value>>> {
            let result = current?;
            let order = timestamp_cmp_internal(result, finish);
            let more = if step_sign > 0 {
                order <= 0
            } else {
                order >= 0
            };
            if !more {
                current = None;
                return None;
            }
            match next(result) {
                Ok(sum) => {
                    current = Some(sum);
                    Some(Ok(vec![datum::int64(result)]))
                }
                Err(error) => {
                    current = None;
                    Some(Err(error))
                }
            }
        },
    )))
}
