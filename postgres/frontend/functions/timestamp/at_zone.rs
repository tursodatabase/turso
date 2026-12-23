//! `AT TIME ZONE`, `AT LOCAL` and the casts between `timestamp` and
//! `timestamptz` of `timestamp.c`.

use turso_core::{Result, Value};

use super::{
    dt2local, get_interval, interval_text, is_valid_timestamp, text_to_cstring_buffer,
    timestamp2timestamptz, timestamp2tm, timestamp2tm_zone, timestamp_not_finite,
    timestamptz2timestamp, tm2timestamp, Interval, TZ_STRLEN_MAX,
};
use crate::functions::call::Call;
use crate::functions::datetime::*;
use crate::functions::datum;
use crate::functions::error::{ereport, ERRCODE_INVALID_PARAMETER_VALUE};

/// `timestamp_zone`: the instant at which the time zone of the first
/// argument has the local time `timestamp`.
///
/// The other `AT TIME ZONE` functions move an instant to a zone. This one
/// says that the timestamp is a local time of the zone.
pub(super) fn timestamp_zone(call: &Call<'_>) -> Result<Value> {
    let timestamp = call.int64(1);
    if timestamp_not_finite(timestamp) {
        return Ok(datum::int64(timestamp));
    }

    let tzname = text_to_cstring_buffer(call.text(0), TZ_STRLEN_MAX + 1);
    let result = match decode_timezone_name(tzname, call.session())? {
        TimezoneName::FixedOffset(val) => dt2local(timestamp, val),
        // An abbreviation whose offset depends on the time.
        TimezoneName::DynTz(tz) => {
            let (mut tm, _) = timestamp2tm(timestamp).ok_or_else(timestamp_out_of_range)?;
            let tz = -determine_time_zone_abbrev_offset(&mut tm, tzname.as_bytes(), tz.zone());
            dt2local(timestamp, tz)
        }
        TimezoneName::Zone(tz) => {
            let (mut tm, fsec) = timestamp2tm(timestamp).ok_or_else(timestamp_out_of_range)?;
            let tz = determine_time_zone_offset(&mut tm, tz.zone());
            tm2timestamp(&tm, fsec, Some(tz)).ok_or_else(timestamp_out_of_range)?
        }
    };

    if !is_valid_timestamp(result) {
        return Err(timestamp_out_of_range());
    }
    Ok(datum::int64(result))
}

/// `timestamp_izone`: [timestamp_zone] with an interval as the offset of
/// the time zone from UTC.
pub(super) fn timestamp_izone(call: &Call<'_>) -> Result<Value> {
    let zone = get_interval(call.datum(0));
    let timestamp = call.int64(1);
    if timestamp_not_finite(timestamp) {
        return Ok(datum::int64(timestamp));
    }

    check_interval_zone(&zone, call)?;
    // C keeps the seconds in an `int`.
    let tz = (zone.time / USECS_PER_SEC) as i32;
    let result = dt2local(timestamp, tz);

    if !is_valid_timestamp(result) {
        return Err(timestamp_out_of_range());
    }
    Ok(datum::int64(result))
}

/// `timestamp_timestamptz`: the instant at which the time zone of the
/// session has the local time of the argument.
pub(super) fn timestamp_timestamptz(call: &Call<'_>) -> Result<Value> {
    let zone = call.session().time_zone();
    Ok(datum::int64(timestamp2timestamptz(
        call.int64(0),
        zone.zone(),
    )?))
}

/// `timestamptz_timestamp`: the local time of an instant in the time zone
/// of the session.
pub(super) fn timestamptz_timestamp(call: &Call<'_>) -> Result<Value> {
    let zone = call.session().time_zone();
    Ok(datum::int64(timestamptz2timestamp(
        call.int64(0),
        zone.zone(),
    )?))
}

/// `timestamptz_zone`: the local time of an instant in the time zone of
/// the first argument.
pub(super) fn timestamptz_zone(call: &Call<'_>) -> Result<Value> {
    let timestamp = call.int64(1);
    if timestamp_not_finite(timestamp) {
        return Ok(datum::int64(timestamp));
    }

    let tzname = text_to_cstring_buffer(call.text(0), TZ_STRLEN_MAX + 1);
    let result = match decode_timezone_name(tzname, call.session())? {
        TimezoneName::FixedOffset(val) => dt2local(timestamp, -val),
        // An abbreviation whose offset depends on the time.
        TimezoneName::DynTz(tz) => {
            let (tz, _) =
                determine_time_zone_abbrev_offset_ts(timestamp, tzname.as_bytes(), tz.zone())?;
            dt2local(timestamp, tz)
        }
        TimezoneName::Zone(tz) => {
            let (tm, fsec, ..) =
                timestamp2tm_zone(timestamp, tz.zone()).ok_or_else(timestamp_out_of_range)?;
            tm2timestamp(&tm, fsec, None).ok_or_else(timestamp_out_of_range)?
        }
    };

    if !is_valid_timestamp(result) {
        return Err(timestamp_out_of_range());
    }
    Ok(datum::int64(result))
}

/// `timestamptz_izone`: [timestamptz_zone] with an interval as the offset
/// of the time zone from UTC.
pub(super) fn timestamptz_izone(call: &Call<'_>) -> Result<Value> {
    let zone = get_interval(call.datum(0));
    let timestamp = call.int64(1);
    if timestamp_not_finite(timestamp) {
        return Ok(datum::int64(timestamp));
    }

    check_interval_zone(&zone, call)?;
    // C keeps the seconds in an `int`.
    let tz = (zone.time / USECS_PER_SEC).wrapping_neg() as i32;
    let result = dt2local(timestamp, tz);

    if !is_valid_timestamp(result) {
        return Err(timestamp_out_of_range());
    }
    Ok(datum::int64(result))
}

/// `timestamp_at_local`: [timestamp_timestamptz] under the name that the
/// grammar of `AT LOCAL` uses.
pub(super) fn timestamp_at_local(call: &Call<'_>) -> Result<Value> {
    timestamp_timestamptz(call)
}

/// `timestamptz_at_local`: [timestamptz_timestamp] under the name that
/// the grammar of `AT LOCAL` uses.
pub(super) fn timestamptz_at_local(call: &Call<'_>) -> Result<Value> {
    timestamptz_timestamp(call)
}

/// The checks of an interval that is the offset of a time zone: it is
/// finite and has only a time.
fn check_interval_zone(zone: &Interval, call: &Call<'_>) -> Result<()> {
    if zone.not_finite() {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            format!(
                "interval time zone \"{}\" must be finite",
                interval_text(zone, call.session())
            ),
        ));
    }

    if zone.month != 0 || zone.day != 0 {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            format!(
                "interval time zone \"{}\" must not include months or days",
                interval_text(zone, call.session())
            ),
        ));
    }
    Ok(())
}
