//! The functions of the type `time`.

use turso_core::{Result, Value};

use super::{
    anytime_typmodin, anytime_typmodout, date2timestamp, decode_field, overlaps,
    unit_not_recognized, unit_not_supported, TIME_NAME,
};
use crate::functions::call::Call;
use crate::functions::datetime::*;
use crate::functions::datum;
use crate::functions::error::{
    ereport, ERRCODE_DATETIME_FIELD_OVERFLOW, ERRCODE_DATETIME_VALUE_OUT_OF_RANGE,
    ERRCODE_INVALID_PRECEDING_OR_FOLLOWING_SIZE,
};
use crate::functions::hashfn::{
    hash_bytes_uint32, hash_bytes_uint32_extended, hash_datum, hash_extended_datum,
};
use crate::functions::numeric::{int64_div_fast_to_numeric, int64_to_numeric};
use crate::functions::timestamp::{
    downcase_truncate_identifier, fmt_02g, fold_int8, get_interval, interval_datum,
    is_valid_timestamp, pq_getmsgint64, timestamp2tm, timestamp2tm_zone, timestamp_not_finite,
    Interval,
};

/// `time_in`: reads a time from its text.
pub(super) fn time_in(call: &Call<'_>) -> Result<Value> {
    let str = call.cstring(0);
    let typmod = call.int32(2);

    let decoded = parse_date_time(str, MAXDATELEN + 1, MAXDATEFIELDS)
        .and_then(|mut fields| decode_time_only(&mut fields, true, call.session()))
        .map_err(|dterr| date_time_parse_error(dterr, str, "time"))?;

    let mut result = tm2time(&decoded.tm, decoded.fsec);
    adjust_time_for_typmod(&mut result, typmod);

    Ok(datum::int64(result))
}

/// `tm2time`: the time of the hour, the minute, the second and the
/// microseconds.
pub(crate) fn tm2time(tm: &PgTm, fsec: Fsec) -> i64 {
    i64::from((tm.tm_hour * MINS_PER_HOUR + tm.tm_min) * SECS_PER_MINUTE + tm.tm_sec)
        * USECS_PER_SEC
        + i64::from(fsec)
}

/// `time_overflows`: whether the fields of a time of day are out of
/// range.
pub(crate) fn time_overflows(hour: i32, min: i32, sec: i32, fsec: Fsec) -> bool {
    // The range of each field.
    if !(0..=HOURS_PER_DAY).contains(&hour)
        || !(0..MINS_PER_HOUR).contains(&min)
        || !(0..=SECS_PER_MINUTE).contains(&sec)
        || fsec < 0
        || i64::from(fsec) > USECS_PER_SEC
    {
        return true;
    }

    // The hour 24 and the second 60 are in range, so the sum needs its
    // own check: it must not be after 24:00:00.
    i64::from((hour * MINS_PER_HOUR + min) * SECS_PER_MINUTE + sec) * USECS_PER_SEC
        + i64::from(fsec)
        > USECS_PER_DAY
}

/// `float_time_overflows`: [time_overflows] for seconds with a fraction.
pub(crate) fn float_time_overflows(hour: i32, min: i32, sec: f64) -> bool {
    // The range of each field.
    if !(0..=HOURS_PER_DAY).contains(&hour) || !(0..MINS_PER_HOUR).contains(&min) {
        return true;
    }

    // The seconds are rounded before the check, so that an input that is
    // not exact gives no error.
    if sec.is_nan() {
        return true;
    }
    let sec = (sec * USECS_PER_SEC as f64).round_ties_even();
    if sec < 0.0 || sec > (i64::from(SECS_PER_MINUTE) * USECS_PER_SEC) as f64 {
        return true;
    }

    // The hour 24 and the second 60 are in range, so the sum needs its
    // own check. This is the sum that the callers make.
    i64::from((hour * MINS_PER_HOUR + min) * SECS_PER_MINUTE) * USECS_PER_SEC + sec as i64
        > USECS_PER_DAY
}

/// `time2tm`: the hour, the minute and the second of a time, and its
/// microseconds. The other fields are 0.
pub(crate) fn time2tm(time: i64) -> (PgTm, Fsec) {
    let mut time = time;
    // C keeps each quotient in an `int`.
    let tm_hour = (time / USECS_PER_HOUR) as i32;
    time -= i64::from(tm_hour) * USECS_PER_HOUR;
    let tm_min = (time / USECS_PER_MINUTE) as i32;
    time -= i64::from(tm_min) * USECS_PER_MINUTE;
    let tm_sec = (time / USECS_PER_SEC) as i32;
    time -= i64::from(tm_sec) * USECS_PER_SEC;
    let tm = PgTm {
        tm_hour,
        tm_min,
        tm_sec,
        ..PgTm::default()
    };
    (tm, time as Fsec)
}

/// `time_out`: writes a time as text.
pub(super) fn time_out(call: &Call<'_>) -> Result<Value> {
    let (tm, fsec) = time2tm(call.int64(0));
    let (style, _) = date_style(call.session());
    let mut buf = String::with_capacity(MAXDATELEN + 1);
    encode_time_only(&tm, fsec, false, 0, style, &mut buf);
    Ok(datum::cstring(buf))
}

/// `time_recv`: reads a time from its binary form.
pub(super) fn time_recv(call: &Call<'_>) -> Result<Value> {
    let typmod = call.int32(2);
    let mut cursor = 0;
    let mut result = pq_getmsgint64(call.bytea(0), &mut cursor)?;

    if !(0..=USECS_PER_DAY).contains(&result) {
        return Err(time_out_of_range());
    }

    adjust_time_for_typmod(&mut result, typmod);
    Ok(datum::int64(result))
}

/// `time_send`: writes a time in its binary form.
pub(super) fn time_send(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bytea(call.int64(0).to_be_bytes().to_vec()))
}

pub(super) fn timetypmodin(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(anytime_typmodin(false, call)?))
}

pub(super) fn timetypmodout(call: &Call<'_>) -> Result<Value> {
    Ok(datum::cstring(anytime_typmodout(false, call.int32(0))))
}

/// `make_time`: the time of an hour, a minute and seconds.
pub(super) fn make_time(call: &Call<'_>) -> Result<Value> {
    let tm_hour = call.int32(0);
    let tm_min = call.int32(1);
    let sec = call.float8(2);

    if float_time_overflows(tm_hour, tm_min, sec) {
        return Err(ereport(
            ERRCODE_DATETIME_FIELD_OVERFLOW,
            format!(
                "time field value out of range: {tm_hour}:{tm_min:02}:{}",
                fmt_02g(sec)
            ),
        ));
    }

    // The sum of `tm2time`.
    let time = i64::from((tm_hour * MINS_PER_HOUR + tm_min) * SECS_PER_MINUTE) * USECS_PER_SEC
        + (sec * USECS_PER_SEC as f64).round_ties_even() as i64;

    Ok(datum::int64(time))
}

/// `time_scale`: the cast of a `time` to `time(n)`.
pub(super) fn time_scale(call: &Call<'_>) -> Result<Value> {
    let mut result = call.int64(0);
    adjust_time_for_typmod(&mut result, call.int32(1));
    Ok(datum::int64(result))
}

/// `AdjustTimeForTypmod`: rounds a time to the precision of the type
/// modifier `typmod`.
pub(crate) fn adjust_time_for_typmod(time: &mut i64, typmod: i32) {
    const TIME_SCALES: [i64; MAX_TIME_PRECISION as usize + 1] =
        [1_000_000, 100_000, 10_000, 1_000, 100, 10, 1];
    const TIME_OFFSETS: [i64; MAX_TIME_PRECISION as usize + 1] =
        [500_000, 50_000, 5_000, 500, 50, 5, 0];

    if (0..=MAX_TIME_PRECISION).contains(&typmod) {
        let scale = TIME_SCALES[typmod as usize];
        let offset = TIME_OFFSETS[typmod as usize];
        *time = if *time >= 0 {
            (*time + offset) / scale * scale
        } else {
            -((-*time + offset) / scale * scale)
        };
    }
}

pub(super) fn time_eq(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(call.int64(0) == call.int64(1)))
}

pub(super) fn time_ne(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(call.int64(0) != call.int64(1)))
}

pub(super) fn time_lt(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(call.int64(0) < call.int64(1)))
}

pub(super) fn time_le(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(call.int64(0) <= call.int64(1)))
}

pub(super) fn time_gt(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(call.int64(0) > call.int64(1)))
}

pub(super) fn time_ge(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(call.int64(0) >= call.int64(1)))
}

/// `time_cmp`: the B-tree comparison function of `time`.
pub(super) fn time_cmp(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(call.int64(0).cmp(&call.int64(1)) as i32))
}

/// `time_hash`: `hashint8` of the time.
pub(super) fn time_hash(call: &Call<'_>) -> Result<Value> {
    Ok(hash_datum(hash_bytes_uint32(fold_int8(call.int64(0)))))
}

/// `time_hash_extended`: `hashint8extended` of the time.
pub(super) fn time_hash_extended(call: &Call<'_>) -> Result<Value> {
    Ok(hash_extended_datum(hash_bytes_uint32_extended(
        fold_int8(call.int64(0)),
        call.int64(1) as u64,
    )))
}

pub(super) fn time_larger(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int64(call.int64(0).max(call.int64(1))))
}

pub(super) fn time_smaller(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int64(call.int64(0).min(call.int64(1))))
}

/// `overlaps_time`: the operator `OVERLAPS` of two periods of times. A
/// NULL argument does not always give NULL, so the function is not
/// strict.
pub(super) fn overlaps_time(call: &Call<'_>) -> Result<Value> {
    let arg = |n: usize| (!call.is_null(n)).then(|| call.int64(n));
    let result = overlaps(
        [arg(0), arg(1), arg(2), arg(3)],
        |t1, t2| t1 > t2,
        |t1, t2| t1 < t2,
    );
    Ok(result.map_or(Value::Null, datum::bool))
}

/// `timestamp_time`: the cast of a `timestamp` to `time`.
pub(super) fn timestamp_time(call: &Call<'_>) -> Result<Value> {
    let timestamp = call.int64(0);
    if timestamp_not_finite(timestamp) {
        return Ok(Value::Null);
    }
    let (tm, fsec) = timestamp2tm(timestamp).ok_or_else(timestamp_out_of_range)?;
    Ok(datum::int64(tm2time(&tm, fsec)))
}

/// `timestamptz_time`: the cast of a `timestamptz` to `time`: the time of
/// day of the instant in the zone of the session.
pub(super) fn timestamptz_time(call: &Call<'_>) -> Result<Value> {
    let timestamp = call.int64(0);
    if timestamp_not_finite(timestamp) {
        return Ok(Value::Null);
    }
    let zone = call.session().time_zone();
    let (tm, fsec, ..) =
        timestamp2tm_zone(timestamp, zone.zone()).ok_or_else(timestamp_out_of_range)?;
    Ok(datum::int64(tm2time(&tm, fsec)))
}

/// `datetime_timestamp`: the timestamp of a date and a time.
pub(super) fn datetime_timestamp(call: &Call<'_>) -> Result<Value> {
    let mut result = date2timestamp(call.int32(0))?;
    if !timestamp_not_finite(result) {
        // The date is in the range of `timestamp` and the time is a
        // time of day, so the sum does not overflow.
        result += call.int64(1);
        if !is_valid_timestamp(result) {
            return Err(timestamp_out_of_range());
        }
    }
    Ok(datum::int64(result))
}

/// `time_interval`: the cast of a `time` to `interval`.
pub(super) fn time_interval(call: &Call<'_>) -> Result<Value> {
    Ok(interval_datum(&Interval {
        time: call.int64(0),
        day: 0,
        month: 0,
    }))
}

/// `interval_time`: the cast of an `interval` to `time`: the part of the
/// interval that is less than a day. The months and the days are ignored.
/// For a negative interval the result counts back from midnight: -2 hours
/// is 22:00:00.
pub(super) fn interval_time(call: &Call<'_>) -> Result<Value> {
    let span = get_interval(call.datum(0));

    if span.not_finite() {
        return Err(ereport(
            ERRCODE_DATETIME_VALUE_OUT_OF_RANGE,
            "cannot convert infinite interval to time",
        ));
    }

    let mut result = span.time % USECS_PER_DAY;
    if result < 0 {
        result += USECS_PER_DAY;
    }
    Ok(datum::int64(result))
}

/// `time_mi_time`: the interval from the second time to the first.
pub(super) fn time_mi_time(call: &Call<'_>) -> Result<Value> {
    Ok(interval_datum(&Interval {
        time: call.int64(0) - call.int64(1),
        day: 0,
        month: 0,
    }))
}

/// `time_pl_interval`: adds an interval to a time. The result goes around
/// at midnight.
pub(super) fn time_pl_interval(call: &Call<'_>) -> Result<Value> {
    let span = get_interval(call.datum(1));
    if span.not_finite() {
        return Err(cannot_add_infinite_interval());
    }
    Ok(datum::int64(wrap_to_day(
        call.int64(0).wrapping_add(span.time),
    )))
}

/// `time_mi_interval`: subtracts an interval from a time. The result goes
/// around at midnight.
pub(super) fn time_mi_interval(call: &Call<'_>) -> Result<Value> {
    let span = get_interval(call.datum(1));
    if span.not_finite() {
        return Err(cannot_subtract_infinite_interval());
    }
    Ok(datum::int64(wrap_to_day(
        call.int64(0).wrapping_sub(span.time),
    )))
}

/// `in_range_time_interval`: the `in_range` function of `time` with an
/// interval as the offset.
pub(super) fn in_range_time_interval(call: &Call<'_>) -> Result<Value> {
    let val = call.int64(0);
    let base = call.int64(1);
    let offset = get_interval(call.datum(2));
    let sub = call.bool(3);
    let less = call.bool(4);

    let Some(sum) = in_range_sum(base, &offset, sub)? else {
        return Ok(datum::bool(less));
    };

    Ok(datum::bool(if less { val <= sum } else { val >= sum }))
}

/// `time_part`: a field of a time as a `double precision`.
pub(super) fn time_part(call: &Call<'_>) -> Result<Value> {
    time_part_common(call, false)
}

/// `extract_time`: a field of a time as a `numeric`.
pub(super) fn extract_time(call: &Call<'_>) -> Result<Value> {
    time_part_common(call, true)
}

/// `time_part_common`: the code of [time_part] and of [extract_time].
fn time_part_common(call: &Call<'_>, retnumeric: bool) -> Result<Value> {
    let time = call.int64(1);
    let lowunits = downcase_truncate_identifier(call.text(0));
    let (ty, val) = decode_field(&lowunits);

    if ty == UNITS {
        let (tm, fsec) = time2tm(time);
        match time_field(&tm, fsec, val, retnumeric) {
            Some(result) => result,
            None => Err(unit_not_supported(&lowunits, TIME_NAME)),
        }
    } else if ty == RESERV && val == DTK_EPOCH {
        if retnumeric {
            int64_div_fast_to_numeric(time, 6)
        } else {
            Ok(datum::float8(time as f64 / 1000000.0))
        }
    } else {
        Err(unit_not_recognized(&lowunits, TIME_NAME))
    }
}

/// The field `val` of a time of day as a `numeric` or as a `double
/// precision`, for the fields that `time` and `timetz` both have. None
/// for another field.
pub(super) fn time_field(
    tm: &PgTm,
    fsec: Fsec,
    val: i32,
    retnumeric: bool,
) -> Option<Result<Value>> {
    let usecs = i64::from(tm.tm_sec) * 1_000_000 + i64::from(fsec);
    let intresult = match val {
        DTK_MICROSEC => usecs,
        // tm_sec * 1000 + fsec / 1000 = (tm_sec * 1000000 + fsec) / 1000
        DTK_MILLISEC if retnumeric => return Some(int64_div_fast_to_numeric(usecs, 3)),
        // The product is exact, so a fused multiply-add gives the same
        // number.
        DTK_MILLISEC => {
            return Some(Ok(datum::float8(
                f64::from(tm.tm_sec) * 1000.0 + f64::from(fsec) / 1000.0,
            )))
        }
        // tm_sec + fsec / 1000000 = (tm_sec * 1000000 + fsec) / 1000000
        DTK_SECOND if retnumeric => return Some(int64_div_fast_to_numeric(usecs, 6)),
        DTK_SECOND => {
            return Some(Ok(datum::float8(
                f64::from(tm.tm_sec) + f64::from(fsec) / 1000000.0,
            )))
        }
        DTK_MINUTE => i64::from(tm.tm_min),
        DTK_HOUR => i64::from(tm.tm_hour),
        _ => return None,
    };
    Some(Ok(int_field(intresult, retnumeric)))
}

/// A field that is an integer, as a `numeric` or as a `double precision`.
pub(super) fn int_field(intresult: i64, retnumeric: bool) -> Value {
    if retnumeric {
        int64_to_numeric(intresult)
    } else {
        datum::float8(intresult as f64)
    }
}

/// The sum of the `in_range` functions of `time` and `timetz`: the time
/// `base` minus or plus the time of `offset`. None when the sum is too
/// large for the type, which is after each time.
///
/// The months and the days of the offset are ignored, as the addition
/// and the subtraction of an interval do. The sum does not go around at
/// midnight.
pub(super) fn in_range_sum(base: i64, offset: &Interval, sub: bool) -> Result<Option<i64>> {
    // This also finds the offset -infinity.
    if offset.time < 0 {
        return Err(ereport(
            ERRCODE_INVALID_PRECEDING_OR_FOLLOWING_SIZE,
            "invalid preceding or following size in window function",
        ));
    }

    Ok(if sub {
        // The base is a time of day and the offset is not negative, so
        // there is no overflow.
        Some(base.wrapping_sub(offset.time))
    } else {
        base.checked_add(offset.time)
    })
}

/// The time of day of a sum or a difference of a time and an interval:
/// the rest of the division by a day, from 0 up to a day.
pub(super) fn wrap_to_day(result: i64) -> i64 {
    let result = result - result / USECS_PER_DAY * USECS_PER_DAY;
    if result < 0 {
        result + USECS_PER_DAY
    } else {
        result
    }
}

pub(super) fn time_out_of_range() -> turso_core::LimboError {
    ereport(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE, "time out of range")
}

pub(super) fn cannot_add_infinite_interval() -> turso_core::LimboError {
    ereport(
        ERRCODE_DATETIME_VALUE_OUT_OF_RANGE,
        "cannot add infinite interval to time",
    )
}

pub(super) fn cannot_subtract_infinite_interval() -> turso_core::LimboError {
    ereport(
        ERRCODE_DATETIME_VALUE_OUT_OF_RANGE,
        "cannot subtract infinite interval from time",
    )
}
