//! `date_part` and `extract` of `timestamp.c`: one field of a timestamp or
//! of an interval.
//!
//! `date_part` returns a `float8` and `extract` returns a `numeric`. In C,
//! one function with the flag `retnumeric` computes both. Here that function
//! returns a [Part], and [float8_part] or [numeric_part] makes the datum.

use turso_core::{Result, Value};

use super::trunc::{date2isoweek, date2isoyear};
use super::{
    downcase_truncate_identifier, get_interval, interval2itm, set_epoch_timestamp, timestamp2tm,
    timestamp2tm_zone, timestamp_not_finite, unit_not_recognized, unit_not_supported, DT_NOBEGIN,
    INTERVAL_NAME, TIMESTAMPTZ_NAME, TIMESTAMP_NAME,
};
use crate::functions::call::Call;
use crate::functions::datetime::*;
use crate::functions::datum;
use crate::functions::numeric::{
    get_numeric, int64_div_fast_to_numeric, int64_to_numeric, numeric_add_opt_error,
    numeric_div_opt_error, numeric_in_internal, numeric_sub_opt_error,
};

/// `timestamp_part`: a field of a timestamp as a `float8`.
pub(super) fn timestamp_part(call: &Call<'_>) -> Result<Value> {
    Ok(float8_part(timestamp_part_common(call, false)?))
}

/// `extract_timestamp`: a field of a timestamp as a `numeric`.
pub(super) fn extract_timestamp(call: &Call<'_>) -> Result<Value> {
    numeric_part(call, timestamp_part_common(call, true)?)
}

/// `timestamptz_part`: a field of the local time of an instant in the time
/// zone of the session, as a `float8`.
pub(super) fn timestamptz_part(call: &Call<'_>) -> Result<Value> {
    Ok(float8_part(timestamptz_part_common(call, false)?))
}

/// `extract_timestamptz`: [timestamptz_part] as a `numeric`.
pub(super) fn extract_timestamptz(call: &Call<'_>) -> Result<Value> {
    numeric_part(call, timestamptz_part_common(call, true)?)
}

/// `interval_part`: a field of an interval as a `float8`.
pub(super) fn interval_part(call: &Call<'_>) -> Result<Value> {
    Ok(float8_part(interval_part_common(call, false)?))
}

/// `extract_interval`: a field of an interval as a `numeric`.
pub(super) fn extract_interval(call: &Call<'_>) -> Result<Value> {
    numeric_part(call, interval_part_common(call, true)?)
}

/// The result of a `*_part_common` function, before it is a datum.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Part {
    /// The SQL NULL: a field of an infinite value that has no limit.
    Null,
    /// A whole number, which C converts to a `float8` or to a `numeric`.
    Int(i64),
    /// A result of `date_part` that is not a whole number.
    Float(f64),
    /// A result of `extract` that is not a whole number.
    Numeric(NumericPart),
}

/// A `numeric` result in the terms of the C code that makes it.
#[derive(Debug, Clone, Copy, PartialEq)]
enum NumericPart {
    /// `int64_div_fast_to_numeric(value, scale)`: `value` divided by 10 to
    /// the power `scale`, with `scale` digits after the decimal point.
    DivFast { value: i64, scale: i32 },
    /// `numeric_in("Infinity")` or `numeric_in("-Infinity")`.
    Infinity { negative: bool },
    /// A Julian date with a fraction: `day + usecs / 86400000000` with
    /// `numeric_add_opt_error`, `numeric_div_opt_error` and
    /// `int64_to_numeric`.
    Julian { day: i64, usecs: i64 },
    /// The seconds from 1970 to a timestamp whose difference from `epoch`
    /// does not fit in an `int64`:
    /// `numeric_round((timestamp - epoch) / 1000000, 6)` with
    /// `numeric_sub_opt_error` and `numeric_div_opt_error`.
    WideEpoch { timestamp: i64, epoch: i64 },
    /// The seconds of an interval whose microseconds do not fit in an
    /// `int64`: `int64_div_fast_to_numeric(time, 6) + secs` with
    /// `numeric_add_opt_error`.
    WideIntervalEpoch { time: i64, secs: i64 },
}

/// The datum of a result of `date_part`.
fn float8_part(part: Part) -> Value {
    match part {
        Part::Null => Value::Null,
        Part::Int(value) => datum::float8(value as f64),
        Part::Float(value) => datum::float8(value),
        Part::Numeric(_) => unreachable!("date_part has no numeric result"),
    }
}

/// The datum of a result of `extract`: the `numeric` that the C code
/// makes with the functions of `numeric.c`.
fn numeric_part(call: &Call<'_>, part: Part) -> Result<Value> {
    let numeric = match part {
        Part::Null => return Ok(Value::Null),
        Part::Int(value) => return Ok(int64_to_numeric(value)),
        Part::Float(_) => unreachable!("extract has no float8 result"),
        Part::Numeric(numeric) => numeric,
    };
    match numeric {
        NumericPart::DivFast { value, scale } => int64_div_fast_to_numeric(value, scale),
        NumericPart::Infinity { negative: true } => numeric_in_internal("-Infinity", -1),
        NumericPart::Infinity { negative: false } => numeric_in_internal("Infinity", -1),
        NumericPart::Julian { day, usecs } => {
            let fraction = numeric_div_opt_error(
                get_numeric(&int64_to_numeric(usecs)),
                get_numeric(&int64_to_numeric(i64::from(SECS_PER_DAY) * 1_000_000)),
            )?;
            numeric_add_opt_error(get_numeric(&int64_to_numeric(day)), get_numeric(&fraction))
        }
        NumericPart::WideEpoch { timestamp, epoch } => {
            let difference = numeric_sub_opt_error(
                get_numeric(&int64_to_numeric(timestamp)),
                get_numeric(&int64_to_numeric(epoch)),
            )?;
            let seconds = numeric_div_opt_error(
                get_numeric(&difference),
                get_numeric(&int64_to_numeric(1_000_000)),
            )?;
            // C calls `numeric_round` with `DirectFunctionCall2`.
            call.oid_function_call(F_NUMERIC_ROUND, 0, &[seconds, datum::int32(6)])
        }
        NumericPart::WideIntervalEpoch { time, secs } => numeric_add_opt_error(
            get_numeric(&int64_div_fast_to_numeric(time, 6)?),
            get_numeric(&int64_to_numeric(secs)),
        ),
    }
}

/// The oid of the pg_proc row of `round(numeric, integer)`, whose C
/// function is `numeric_round`.
const F_NUMERIC_ROUND: u32 = 1707;

/// `timestamp_part_common`: the field of a timestamp that the text of the
/// first argument names.
fn timestamp_part_common(call: &Call<'_>, retnumeric: bool) -> Result<Part> {
    let timestamp = call.int64(1);
    let lowunits = downcase_truncate_identifier(call.text(0));
    let (ty, val) = decode_field(&lowunits);

    if timestamp_not_finite(timestamp) {
        let r = non_finite_timestamptz_part(ty, val, &lowunits, timestamp == DT_NOBEGIN, false)?;
        return Ok(non_finite_part(r, retnumeric));
    }

    match ty {
        UNITS => {
            let (tm, fsec) = timestamp2tm(timestamp).ok_or_else(timestamp_out_of_range)?;
            tm_part(val, &tm, fsec, None, retnumeric)
                .ok_or_else(|| unit_not_supported(&lowunits, TIMESTAMP_NAME))
        }
        RESERV if val == DTK_EPOCH => Ok(epoch_part(timestamp, retnumeric)),
        RESERV => Err(unit_not_supported(&lowunits, TIMESTAMP_NAME)),
        _ => Err(unit_not_recognized(&lowunits, TIMESTAMP_NAME)),
    }
}

/// `timestamptz_part_common`: the field of the local time of an instant
/// that the text of the first argument names.
fn timestamptz_part_common(call: &Call<'_>, retnumeric: bool) -> Result<Part> {
    let timestamp = call.int64(1);
    let lowunits = downcase_truncate_identifier(call.text(0));
    let (ty, val) = decode_field(&lowunits);

    if timestamp_not_finite(timestamp) {
        let r = non_finite_timestamptz_part(ty, val, &lowunits, timestamp == DT_NOBEGIN, true)?;
        return Ok(non_finite_part(r, retnumeric));
    }

    match ty {
        UNITS => {
            let zone = call.session().time_zone();
            let (tm, fsec, tz, _) =
                timestamp2tm_zone(timestamp, zone.zone()).ok_or_else(timestamp_out_of_range)?;
            tm_part(val, &tm, fsec, Some(tz), retnumeric)
                .ok_or_else(|| unit_not_supported(&lowunits, TIMESTAMPTZ_NAME))
        }
        RESERV if val == DTK_EPOCH => Ok(epoch_part(timestamp, retnumeric)),
        RESERV => Err(unit_not_supported(&lowunits, TIMESTAMPTZ_NAME)),
        _ => Err(unit_not_recognized(&lowunits, TIMESTAMPTZ_NAME)),
    }
}

/// `interval_part_common`: the field of an interval that the text of the
/// first argument names.
fn interval_part_common(call: &Call<'_>, retnumeric: bool) -> Result<Part> {
    let interval = get_interval(call.datum(1));
    let lowunits = downcase_truncate_identifier(call.text(0));
    let (ty, val) = decode_field(&lowunits);

    if interval.not_finite() {
        let r = non_finite_interval_part(ty, val, &lowunits, interval.is_nobegin())?;
        return Ok(non_finite_part(r, retnumeric));
    }

    if ty == UNITS {
        let tm = interval2itm(interval);
        let usecs = i64::from(tm.tm_sec) * 1_000_000 + i64::from(tm.tm_usec);
        return Ok(Part::Int(match val {
            DTK_MICROSEC => usecs,
            DTK_MILLISEC => {
                return Ok(if retnumeric {
                    Part::Numeric(NumericPart::DivFast {
                        value: usecs,
                        scale: 3,
                    })
                } else {
                    Part::Float(f64::from(tm.tm_sec) * 1000.0 + f64::from(tm.tm_usec) / 1000.0)
                });
            }
            DTK_SECOND => {
                return Ok(if retnumeric {
                    Part::Numeric(NumericPart::DivFast {
                        value: usecs,
                        scale: 6,
                    })
                } else {
                    Part::Float(f64::from(tm.tm_sec) + f64::from(tm.tm_usec) / 1_000_000.0)
                });
            }
            DTK_MINUTE => i64::from(tm.tm_min),
            DTK_HOUR => tm.tm_hour,
            DTK_DAY => i64::from(tm.tm_mday),
            DTK_WEEK => i64::from(tm.tm_mday / 7),
            DTK_MONTH => i64::from(tm.tm_mon),
            // A field of a negative interval is the negative of the field
            // of the interval with the other sign. The fields `tm_year`
            // and `tm_mon` do not give that, so this starts from the
            // months of the interval.
            DTK_QUARTER if interval.month >= 0 => i64::from(tm.tm_mon / 3 + 1),
            DTK_QUARTER => {
                i64::from(-(((interval.month.wrapping_neg() % MONTHS_PER_YEAR) / 3) + 1))
            }
            DTK_YEAR => i64::from(tm.tm_year),
            // A division of C and of Rust rounds to zero.
            DTK_DECADE => i64::from(tm.tm_year / 10),
            DTK_CENTURY => i64::from(tm.tm_year / 100),
            DTK_MILLENNIUM => i64::from(tm.tm_year / 1000),
            _ => return Err(unit_not_supported(&lowunits, INTERVAL_NAME)),
        }));
    }

    if ty == RESERV && val == DTK_EPOCH {
        let years = interval.month / MONTHS_PER_YEAR;
        let months = interval.month % MONTHS_PER_YEAR;
        if retnumeric {
            // `DAYS_PER_YEAR` has a fraction. It is a multiple of 0.25 and
            // `SECS_PER_DAY` is a multiple of 4, so 4 times the days by a
            // quarter of the seconds is exact in whole numbers.
            let secs_from_day_month = ((4.0 * DAYS_PER_YEAR) as i64 * i64::from(years)
                + i64::from(4 * DAYS_PER_MONTH) * i64::from(months)
                + 4 * i64::from(interval.day))
                * i64::from(SECS_PER_DAY / 4);

            // In an `int64` when it fits. It does not fit from about 10^9
            // days.
            let fast = secs_from_day_month
                .checked_mul(1_000_000)
                .and_then(|usecs| usecs.checked_add(interval.time));
            return Ok(Part::Numeric(match fast {
                Some(value) => NumericPart::DivFast { value, scale: 6 },
                None => NumericPart::WideIntervalEpoch {
                    time: interval.time,
                    secs: secs_from_day_month,
                },
            }));
        }

        let mut result = interval.time as f64 / 1_000_000.0;
        result += (DAYS_PER_YEAR * f64::from(SECS_PER_DAY)) * f64::from(years);
        result += (f64::from(DAYS_PER_MONTH) * f64::from(SECS_PER_DAY)) * f64::from(months);
        result += f64::from(SECS_PER_DAY) * f64::from(interval.day);
        return Ok(Part::Float(result));
    }

    Err(unit_not_recognized(&lowunits, INTERVAL_NAME))
}

/// The type and the value of the name of a field: a unit, or else a
/// special word such as `epoch`.
fn decode_field(lowunits: &str) -> (i32, i32) {
    let (ty, val) = decode_units(lowunits.as_bytes());
    if ty == UNKNOWN_FIELD {
        decode_special(lowunits.as_bytes())
    } else {
        (ty, val)
    }
}

/// The result for an infinite value: `r` is an infinity, or 0 for NULL.
fn non_finite_part(r: f64, retnumeric: bool) -> Part {
    if r == 0.0 {
        Part::Null
    } else if retnumeric {
        Part::Numeric(NumericPart::Infinity { negative: r < 0.0 })
    } else {
        Part::Float(r)
    }
}

/// `NonFiniteTimestampTzPart`: the field of an infinite timestamp. The
/// result is an infinity for a field that grows with the timestamp, and 0
/// for a field that goes around, which the caller makes NULL.
///
/// The errors are those of a finite timestamp.
fn non_finite_timestamptz_part(
    ty: i32,
    unit: i32,
    lowunits: &str,
    is_negative: bool,
    is_tz: bool,
) -> Result<f64> {
    let type_name = if is_tz {
        TIMESTAMPTZ_NAME
    } else {
        TIMESTAMP_NAME
    };
    if ty != UNITS && ty != RESERV {
        return Err(unit_not_recognized(lowunits, type_name));
    }

    match unit {
        DTK_MICROSEC | DTK_MILLISEC | DTK_SECOND | DTK_MINUTE | DTK_HOUR | DTK_DAY | DTK_MONTH
        | DTK_QUARTER | DTK_WEEK | DTK_DOW | DTK_ISODOW | DTK_DOY | DTK_TZ | DTK_TZ_MINUTE
        | DTK_TZ_HOUR => Ok(0.0),
        DTK_YEAR | DTK_DECADE | DTK_CENTURY | DTK_MILLENNIUM | DTK_JULIAN | DTK_ISOYEAR
        | DTK_EPOCH => Ok(signed_infinity(is_negative)),
        _ => Err(unit_not_supported(lowunits, type_name)),
    }
}

/// `NonFiniteIntervalPart`: [non_finite_timestamptz_part] for an infinite
/// interval.
fn non_finite_interval_part(ty: i32, unit: i32, lowunits: &str, is_negative: bool) -> Result<f64> {
    if ty != UNITS && ty != RESERV {
        return Err(unit_not_recognized(lowunits, INTERVAL_NAME));
    }

    match unit {
        DTK_MICROSEC | DTK_MILLISEC | DTK_SECOND | DTK_MINUTE | DTK_WEEK | DTK_MONTH
        | DTK_QUARTER => Ok(0.0),
        DTK_HOUR | DTK_DAY | DTK_YEAR | DTK_DECADE | DTK_CENTURY | DTK_MILLENNIUM | DTK_EPOCH => {
            Ok(signed_infinity(is_negative))
        }
        _ => Err(unit_not_supported(lowunits, INTERVAL_NAME)),
    }
}

fn signed_infinity(is_negative: bool) -> f64 {
    if is_negative {
        f64::NEG_INFINITY
    } else {
        f64::INFINITY
    }
}

/// The switch of `timestamp_part_common` and of `timestamptz_part_common`
/// for a unit: the field `val` of the fields `tm` and `fsec`. `tz` is the
/// offset from UTC of a `timestamptz`, in seconds and positive west of
/// Greenwich. None for a unit that the type does not have.
fn tm_part(val: i32, tm: &PgTm, fsec: Fsec, tz: Option<i32>, retnumeric: bool) -> Option<Part> {
    let usecs = i64::from(tm.tm_sec) * 1_000_000 + i64::from(fsec);
    let year = tm.tm_year;
    let julian = || date2j(year, tm.tm_mon, tm.tm_mday);

    let result: i32 = match val {
        DTK_TZ => -tz?,
        DTK_TZ_MINUTE => (-tz? / SECS_PER_MINUTE) % MINS_PER_HOUR,
        DTK_TZ_HOUR => -tz? / SECS_PER_HOUR,
        DTK_MICROSEC => return Some(Part::Int(usecs)),
        DTK_MILLISEC => {
            return Some(if retnumeric {
                Part::Numeric(NumericPart::DivFast {
                    value: usecs,
                    scale: 3,
                })
            } else {
                Part::Float(f64::from(tm.tm_sec) * 1000.0 + f64::from(fsec) / 1000.0)
            });
        }
        DTK_SECOND => {
            return Some(if retnumeric {
                Part::Numeric(NumericPart::DivFast {
                    value: usecs,
                    scale: 6,
                })
            } else {
                Part::Float(f64::from(tm.tm_sec) + f64::from(fsec) / 1_000_000.0)
            });
        }
        DTK_MINUTE => tm.tm_min,
        DTK_HOUR => tm.tm_hour,
        DTK_DAY => tm.tm_mday,
        DTK_MONTH => tm.tm_mon,
        DTK_QUARTER => (tm.tm_mon - 1) / 3 + 1,
        DTK_WEEK => date2isoweek(year, tm.tm_mon, tm.tm_mday),
        DTK_YEAR if year > 0 => year,
        // There is no year 0: the year before 1 AD is 1 BC.
        DTK_YEAR => year - 1,
        // The decade 199 is the years 1990 to 1999. The decade 0 starts
        // in 1 BC, and the decade -1 is 11 BC to 2 BC.
        DTK_DECADE if year >= 0 => year / 10,
        DTK_DECADE => -((8 - (year - 1)) / 10),
        // The century c is the years (c - 1) * 100 + 1 to c * 100 AD.
        // There is no century 0.
        DTK_CENTURY if year > 0 => (year + 99) / 100,
        DTK_CENTURY => -((99 - (year - 1)) / 100),
        DTK_MILLENNIUM if year > 0 => (year + 999) / 1000,
        DTK_MILLENNIUM => -((999 - (year - 1)) / 1000),
        DTK_JULIAN => {
            let secs = ((tm.tm_hour * MINS_PER_HOUR) + tm.tm_min) * SECS_PER_MINUTE + tm.tm_sec;
            return Some(if retnumeric {
                Part::Numeric(NumericPart::Julian {
                    day: i64::from(julian()),
                    usecs: i64::from(secs) * 1_000_000 + i64::from(fsec),
                })
            } else {
                Part::Float(
                    f64::from(julian())
                        + (f64::from(secs) + f64::from(fsec) / 1_000_000.0)
                            / f64::from(SECS_PER_DAY),
                )
            });
        }
        DTK_ISOYEAR => {
            let isoyear = date2isoyear(year, tm.tm_mon, tm.tm_mday);
            // A year BC, as for `DTK_YEAR`.
            if isoyear <= 0 {
                isoyear - 1
            } else {
                isoyear
            }
        }
        DTK_DOW => j2day(julian()),
        DTK_ISODOW => match j2day(julian()) {
            0 => 7,
            day => day,
        },
        DTK_DOY => julian() - date2j(year, 1, 1) + 1,
        _ => return None,
    };
    Some(Part::Int(i64::from(result)))
}

/// The case `DTK_EPOCH` of a timestamp: the seconds from 1970-01-01
/// 00:00:00 to the timestamp.
fn epoch_part(timestamp: i64, retnumeric: bool) -> Part {
    let epoch = set_epoch_timestamp();
    // The epoch is negative, so the sum cannot overflow.
    let fits = timestamp < i64::MAX + epoch;
    if retnumeric {
        Part::Numeric(if fits {
            NumericPart::DivFast {
                value: timestamp - epoch,
                scale: 6,
            }
        } else {
            NumericPart::WideEpoch { timestamp, epoch }
        })
    } else if fits {
        // The subtraction of whole numbers loses no precision.
        Part::Float((timestamp - epoch) as f64 / 1_000_000.0)
    } else {
        Part::Float((timestamp as f64 - epoch as f64) / 1_000_000.0)
    }
}
