//! The functions of the type `timetz`.

use std::cmp::Ordering;

use turso_core::{Result, Value};

use super::time::{
    cannot_add_infinite_interval, cannot_subtract_infinite_interval, in_range_sum, int_field,
    time_field, time_out_of_range, wrap_to_day,
};
use super::{
    adjust_time_for_typmod, anytime_typmodin, anytime_typmodout, date_not_finite, decode_field,
    get_timetz, overlaps, time2tm, timetz_datum, unit_not_recognized, unit_not_supported,
    TimeTzADT, DATEVAL_NOBEGIN, TIMETZ_NAME,
};
use crate::functions::call::Call;
use crate::functions::datetime::*;
use crate::functions::datum;
use crate::functions::error::{
    ereport, ERRCODE_DATETIME_VALUE_OUT_OF_RANGE, ERRCODE_INVALID_PARAMETER_VALUE,
    ERRCODE_INVALID_TIME_ZONE_DISPLACEMENT_VALUE,
};
use crate::functions::hashfn::{
    hash_bytes_uint32, hash_bytes_uint32_extended, hash_datum, hash_extended_datum,
};
use crate::functions::numeric::int64_div_fast_to_numeric;
use crate::functions::session::Session;
use crate::functions::timestamp::{
    downcase_truncate_identifier, fold_int8, get_interval, interval_text, is_valid_timestamp,
    pq_getmsgint32, pq_getmsgint64, text_to_cstring_buffer, timestamp2tm_zone,
    timestamp_not_finite, DT_NOBEGIN, DT_NOEND, TZ_STRLEN_MAX,
};

/// `tm2timetz`: the `timetz` of the hour, the minute, the second, the
/// microseconds and the offset `tz` of the zone.
pub(crate) fn tm2timetz(tm: &PgTm, fsec: Fsec, tz: i32) -> TimeTzADT {
    TimeTzADT {
        time: super::tm2time(tm, fsec),
        zone: tz,
    }
}

/// `timetz_in`: reads a `timetz` from its text.
pub(super) fn timetz_in(call: &Call<'_>) -> Result<Value> {
    let str = call.cstring(0);
    let typmod = call.int32(2);

    let decoded = parse_date_time(str, MAXDATELEN + 1, MAXDATEFIELDS)
        .and_then(|mut fields| decode_time_only(&mut fields, true, call.session()))
        .map_err(|dterr| date_time_parse_error(dterr, str, "time with time zone"))?;

    let mut result = tm2timetz(&decoded.tm, decoded.fsec, decoded.tz);
    adjust_time_for_typmod(&mut result.time, typmod);

    Ok(timetz_datum(&result))
}

/// `timetz_out`: writes a `timetz` as text.
pub(super) fn timetz_out(call: &Call<'_>) -> Result<Value> {
    let (tm, fsec, tz) = timetz2tm(&get_timetz(call.datum(0)));
    let (style, _) = date_style(call.session());
    let mut buf = String::with_capacity(MAXDATELEN + 1);
    encode_time_only(&tm, fsec, true, tz, style, &mut buf);
    Ok(datum::cstring(buf))
}

/// `timetz_recv`: reads a `timetz` from its binary form.
pub(super) fn timetz_recv(call: &Call<'_>) -> Result<Value> {
    let buf = call.bytea(0);
    let typmod = call.int32(2);
    let mut cursor = 0;

    let mut time = pq_getmsgint64(buf, &mut cursor)?;
    if !(0..=USECS_PER_DAY).contains(&time) {
        return Err(time_out_of_range());
    }

    let zone = pq_getmsgint32(buf, &mut cursor)?;
    // The offset of a zone is less than `TZDISP_LIMIT`.
    if zone <= -TZDISP_LIMIT || zone >= TZDISP_LIMIT {
        return Err(ereport(
            ERRCODE_INVALID_TIME_ZONE_DISPLACEMENT_VALUE,
            "time zone displacement out of range",
        ));
    }

    adjust_time_for_typmod(&mut time, typmod);
    Ok(timetz_datum(&TimeTzADT { time, zone }))
}

/// `timetz_send`: writes a `timetz` in its binary form.
pub(super) fn timetz_send(call: &Call<'_>) -> Result<Value> {
    let time = get_timetz(call.datum(0));
    let mut buf = Vec::with_capacity(12);
    buf.extend_from_slice(&time.time.to_be_bytes());
    buf.extend_from_slice(&time.zone.to_be_bytes());
    Ok(datum::bytea(buf))
}

pub(super) fn timetztypmodin(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(anytime_typmodin(true, call)?))
}

pub(super) fn timetztypmodout(call: &Call<'_>) -> Result<Value> {
    Ok(datum::cstring(anytime_typmodout(true, call.int32(0))))
}

/// `timetz2tm`: the hour, the minute and the second of a `timetz`, its
/// microseconds and the offset of its zone.
fn timetz2tm(time: &TimeTzADT) -> (PgTm, Fsec, i32) {
    let (tm, fsec) = time2tm(time.time);
    (tm, fsec, time.zone)
}

/// `timetz_scale`: the cast of a `timetz` to `timetz(n)`.
pub(super) fn timetz_scale(call: &Call<'_>) -> Result<Value> {
    let mut result = get_timetz(call.datum(0));
    adjust_time_for_typmod(&mut result.time, call.int32(1));
    Ok(timetz_datum(&result))
}

/// `timetz_cmp_internal`: the order of two `timetz` values: -1, 0 or 1.
/// The time in UTC decides first, and then the zone: two values are equal
/// only when the time and the zone are equal.
fn timetz_cmp_internal(time1: &TimeTzADT, time2: &TimeTzADT) -> i32 {
    let utc = |time: &TimeTzADT| time.time.wrapping_add(i64::from(time.zone) * USECS_PER_SEC);
    (match utc(time1).cmp(&utc(time2)) {
        Ordering::Equal => time1.zone.cmp(&time2.zone),
        order => order,
    }) as i32
}

/// [timetz_cmp_internal] on the two arguments of a call.
fn timetz_cmp_of(call: &Call<'_>) -> i32 {
    timetz_cmp_internal(&get_timetz(call.datum(0)), &get_timetz(call.datum(1)))
}

pub(super) fn timetz_eq(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(timetz_cmp_of(call) == 0))
}

pub(super) fn timetz_ne(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(timetz_cmp_of(call) != 0))
}

pub(super) fn timetz_lt(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(timetz_cmp_of(call) < 0))
}

pub(super) fn timetz_le(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(timetz_cmp_of(call) <= 0))
}

pub(super) fn timetz_gt(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(timetz_cmp_of(call) > 0))
}

pub(super) fn timetz_ge(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(timetz_cmp_of(call) >= 0))
}

/// `timetz_cmp`: the B-tree comparison function of `timetz`.
pub(super) fn timetz_cmp(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(timetz_cmp_of(call)))
}

/// `timetz_hash`: the hash of the time (`hashint8`) and the hash of the
/// zone (`hash_uint32`), combined with XOR.
pub(super) fn timetz_hash(call: &Call<'_>) -> Result<Value> {
    let key = get_timetz(call.datum(0));
    Ok(hash_datum(
        hash_bytes_uint32(fold_int8(key.time)) ^ hash_bytes_uint32(key.zone as u32),
    ))
}

/// `timetz_hash_extended`: [timetz_hash] with a seed and 64 bits.
pub(super) fn timetz_hash_extended(call: &Call<'_>) -> Result<Value> {
    let key = get_timetz(call.datum(0));
    let seed = call.int64(1) as u64;
    Ok(hash_extended_datum(
        hash_bytes_uint32_extended(fold_int8(key.time), seed)
            ^ hash_bytes_uint32_extended(key.zone as u32, seed),
    ))
}

pub(super) fn timetz_larger(call: &Call<'_>) -> Result<Value> {
    let n = if timetz_cmp_of(call) > 0 { 0 } else { 1 };
    Ok(call.datum(n).clone())
}

pub(super) fn timetz_smaller(call: &Call<'_>) -> Result<Value> {
    let n = if timetz_cmp_of(call) < 0 { 0 } else { 1 };
    Ok(call.datum(n).clone())
}

/// `timetz_pl_interval`: adds an interval to a `timetz`. The result goes
/// around at midnight and keeps the zone.
pub(super) fn timetz_pl_interval(call: &Call<'_>) -> Result<Value> {
    let time = get_timetz(call.datum(0));
    let span = get_interval(call.datum(1));
    if span.not_finite() {
        return Err(cannot_add_infinite_interval());
    }
    Ok(timetz_datum(&TimeTzADT {
        time: wrap_to_day(time.time.wrapping_add(span.time)),
        zone: time.zone,
    }))
}

/// `timetz_mi_interval`: subtracts an interval from a `timetz`. The
/// result goes around at midnight and keeps the zone.
pub(super) fn timetz_mi_interval(call: &Call<'_>) -> Result<Value> {
    let time = get_timetz(call.datum(0));
    let span = get_interval(call.datum(1));
    if span.not_finite() {
        return Err(cannot_subtract_infinite_interval());
    }
    Ok(timetz_datum(&TimeTzADT {
        time: wrap_to_day(time.time.wrapping_sub(span.time)),
        zone: time.zone,
    }))
}

/// `in_range_timetz_interval`: the `in_range` function of `timetz` with
/// an interval as the offset.
pub(super) fn in_range_timetz_interval(call: &Call<'_>) -> Result<Value> {
    let val = get_timetz(call.datum(0));
    let base = get_timetz(call.datum(1));
    let offset = get_interval(call.datum(2));
    let sub = call.bool(3);
    let less = call.bool(4);

    let Some(time) = in_range_sum(base.time, &offset, sub)? else {
        return Ok(datum::bool(less));
    };
    let sum = TimeTzADT {
        time,
        zone: base.zone,
    };

    let order = timetz_cmp_internal(&val, &sum);
    Ok(datum::bool(if less { order <= 0 } else { order >= 0 }))
}

/// `overlaps_timetz`: the operator `OVERLAPS` of two periods of `timetz`
/// values. A NULL argument does not always give NULL, so the function is
/// not strict.
pub(super) fn overlaps_timetz(call: &Call<'_>) -> Result<Value> {
    let arg = |n: usize| (!call.is_null(n)).then(|| get_timetz(call.datum(n)));
    let result = overlaps(
        [arg(0), arg(1), arg(2), arg(3)],
        |t1, t2| timetz_cmp_internal(&t1, &t2) > 0,
        |t1, t2| timetz_cmp_internal(&t1, &t2) < 0,
    );
    Ok(result.map_or(Value::Null, datum::bool))
}

/// `timetz_time`: the cast of a `timetz` to `time`: the time without the
/// zone.
pub(super) fn timetz_time(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int64(get_timetz(call.datum(0)).time))
}

/// `time_timetz`: the cast of a `time` to `timetz`. The zone is the
/// offset of the zone of the session at this time of day on the day of
/// the start of the transaction.
pub(super) fn time_timetz(call: &Call<'_>) -> Result<Value> {
    let time = call.int64(0);
    let session = call.session();

    let mut tm = get_current_date_time(session)?;
    let (time_tm, _) = time2tm(time);
    tm.tm_hour = time_tm.tm_hour;
    tm.tm_min = time_tm.tm_min;
    tm.tm_sec = time_tm.tm_sec;
    let zone = session.time_zone();
    let tz = determine_time_zone_offset(&mut tm, zone.zone());

    Ok(timetz_datum(&TimeTzADT { time, zone: tz }))
}

/// `timestamptz_timetz`: the cast of a `timestamptz` to `timetz`: the
/// time of day of the instant in the zone of the session, with the offset
/// of the zone at the instant.
pub(super) fn timestamptz_timetz(call: &Call<'_>) -> Result<Value> {
    let timestamp = call.int64(0);
    if timestamp_not_finite(timestamp) {
        return Ok(Value::Null);
    }
    let zone = call.session().time_zone();
    let (tm, fsec, tz, _) =
        timestamp2tm_zone(timestamp, zone.zone()).ok_or_else(timestamp_out_of_range)?;
    Ok(timetz_datum(&tm2timetz(&tm, fsec, tz)))
}

/// `datetimetz_timestamptz`: the instant of a date and a `timetz`.
pub(super) fn datetimetz_timestamptz(call: &Call<'_>) -> Result<Value> {
    let date = call.int32(0);
    let time = get_timetz(call.datum(1));

    if date_not_finite(date) {
        return Ok(datum::int64(if date == DATEVAL_NOBEGIN {
            DT_NOBEGIN
        } else {
            DT_NOEND
        }));
    }

    let out_of_range = || {
        ereport(
            ERRCODE_DATETIME_VALUE_OUT_OF_RANGE,
            "date out of range for timestamp",
        )
    };

    // The first date and the first timestamp are the same day, so only
    // the last day needs a check here.
    if date >= TIMESTAMP_END_JULIAN - POSTGRES_EPOCH_JDATE {
        return Err(out_of_range());
    }
    let result = i64::from(date) * USECS_PER_DAY + time.time + i64::from(time.zone) * USECS_PER_SEC;

    // The offset of the zone can move the instant out of the range.
    if !is_valid_timestamp(result) {
        return Err(out_of_range());
    }

    Ok(datum::int64(result))
}

/// `timetz_part`: a field of a `timetz` as a `double precision`.
pub(super) fn timetz_part(call: &Call<'_>) -> Result<Value> {
    timetz_part_common(call, false)
}

/// `extract_timetz`: a field of a `timetz` as a `numeric`.
pub(super) fn extract_timetz(call: &Call<'_>) -> Result<Value> {
    timetz_part_common(call, true)
}

/// `timetz_part_common`: the code of [timetz_part] and of
/// [extract_timetz].
fn timetz_part_common(call: &Call<'_>, retnumeric: bool) -> Result<Value> {
    let time = get_timetz(call.datum(1));
    let lowunits = downcase_truncate_identifier(call.text(0));
    let (ty, val) = decode_field(&lowunits);

    if ty == UNITS {
        let (tm, fsec, tz) = timetz2tm(&time);
        let intresult = match val {
            DTK_TZ => -tz,
            DTK_TZ_MINUTE => (-tz / SECS_PER_MINUTE) % MINS_PER_HOUR,
            DTK_TZ_HOUR => -tz / SECS_PER_HOUR,
            _ => {
                return match time_field(&tm, fsec, val, retnumeric) {
                    Some(result) => result,
                    None => Err(unit_not_supported(&lowunits, TIMETZ_NAME)),
                }
            }
        };
        Ok(int_field(i64::from(intresult), retnumeric))
    } else if ty == RESERV && val == DTK_EPOCH {
        if retnumeric {
            // time / 1000000 + zone = (time + zone * 1000000) / 1000000
            int64_div_fast_to_numeric(time.time + i64::from(time.zone) * 1_000_000, 6)
        } else {
            Ok(datum::float8(
                time.time as f64 / 1000000.0 + f64::from(time.zone),
            ))
        }
    } else {
        Err(unit_not_recognized(&lowunits, TIMETZ_NAME))
    }
}

/// `timetz_zone`: a `timetz` in the time zone that a text names. The
/// offset of a zone with daylight saving time is its offset at the start
/// of the transaction.
pub(super) fn timetz_zone(call: &Call<'_>) -> Result<Value> {
    let t = get_timetz(call.datum(1));
    Ok(timetz_datum(&timetz_zone_internal(
        call.text(0),
        &t,
        call.session(),
    )?))
}

/// The code of [timetz_zone], for [timetz_at_local] also.
fn timetz_zone_internal(zone: &str, t: &TimeTzADT, session: &dyn Session) -> Result<TimeTzADT> {
    let tzname = text_to_cstring_buffer(zone, TZ_STRLEN_MAX + 1);

    let tz = match decode_timezone_name(tzname, session)? {
        TimezoneName::FixedOffset(val) => -val,
        // An abbreviation whose offset depends on the time: the offset at
        // the start of the transaction.
        TimezoneName::DynTz(tz) => {
            let now = session.transaction_timestamp();
            determine_time_zone_abbrev_offset_ts(now, tzname.as_bytes(), tz.zone())?.0
        }
        // The offset of the zone at the start of the transaction.
        TimezoneName::Zone(tz) => {
            let now = session.transaction_timestamp();
            let (_, _, tz, _) =
                timestamp2tm_zone(now, tz.zone()).ok_or_else(timestamp_out_of_range)?;
            tz
        }
    };

    Ok(in_zone(t, tz))
}

/// `timetz_izone`: a `timetz` in the time zone whose offset from UTC is
/// an interval.
pub(super) fn timetz_izone(call: &Call<'_>) -> Result<Value> {
    let zone = get_interval(call.datum(0));
    let time = get_timetz(call.datum(1));

    if zone.not_finite() {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            format!(
                "interval time zone \"{}\" must be finite",
                interval_text(&zone, call.session())
            ),
        ));
    }

    if zone.month != 0 || zone.day != 0 {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            format!(
                "interval time zone \"{}\" must not include months or days",
                interval_text(&zone, call.session())
            ),
        ));
    }

    // C keeps the seconds in an `int`.
    let tz = (zone.time / USECS_PER_SEC).wrapping_neg() as i32;

    Ok(timetz_datum(&in_zone(&time, tz)))
}

/// `timetz_at_local`: a `timetz` in the zone of the session. This is
/// [timetz_zone] with the name of that zone.
pub(super) fn timetz_at_local(call: &Call<'_>) -> Result<Value> {
    let session = call.session();
    let zone = session.time_zone();
    let time = get_timetz(call.datum(0));
    Ok(timetz_datum(&timetz_zone_internal(
        zone.name(),
        &time,
        session,
    )?))
}

/// The value `t` in the zone whose offset is `tz`: the same instant of
/// the day, with the time of day from 0 up to a day.
fn in_zone(t: &TimeTzADT, tz: i32) -> TimeTzADT {
    // C subtracts the offsets as `int` values.
    let mut time = t
        .time
        .wrapping_add(i64::from(t.zone.wrapping_sub(tz)) * USECS_PER_SEC);
    // The rest of a division of a negative number is negative.
    time = time.rem_euclid(USECS_PER_DAY);
    TimeTzADT { time, zone: tz }
}
