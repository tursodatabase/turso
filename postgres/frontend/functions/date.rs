//! Ports of `src/backend/utils/adt/date.c`: the functions of `date`, `time`
//! and `timetz`.
//!
//! The stored forms:
//!
//! | Type | Form |
//! |------|------|
//! | `date` | integer: days since 2000-01-01, PostgreSQL's `DateADT` (an `int32`). [DATEVAL_NOBEGIN] is `-infinity` and [DATEVAL_NOEND] is `infinity`. |
//! | `time` | integer: microseconds since midnight, PostgreSQL's `TimeADT` (an `int64`), from 0 to 86400000000. |
//! | `timetz` | blob of 12 bytes: `time` (microseconds since midnight, `i64`), then `zone` (seconds west of UTC, `i32`), each in little-endian order. These are the members of PostgreSQL's `TimeTzADT`. |
//!
//! [get_date] and [date_datum], [get_time] and [time_datum], [get_timetz]
//! and [timetz_datum] read and write the forms.
//!
//! `GetSQLCurrentDate`, `GetSQLCurrentTime` and `GetSQLLocalTime` are the
//! code of `CURRENT_DATE`, `CURRENT_TIME` and `LOCALTIME`. No pg_proc row
//! runs them: the executor calls [get_sql_current_date],
//! [get_sql_current_time] and [get_sql_local_time].
//!
//! Not here:
//! - `time_support`, which only PostgreSQL's planner calls.
//! - `date_sortsupport`, `date_skipsupport`: the engine orders keys with
//!   the comparison function of the type.

mod time;
mod timetz;

use turso_core::{LimboError, Result, Value};
use turso_pg_tz::Zone;

use crate::functions::arrayfuncs::getarg_arraytype;
use crate::functions::arrayutils::array_get_integer_typmods;
use crate::functions::call::Call;
use crate::functions::datetime::*;
use crate::functions::datum;
use crate::functions::error::{
    ereport, ERRCODE_DATETIME_FIELD_OVERFLOW, ERRCODE_DATETIME_VALUE_OUT_OF_RANGE,
    ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_INVALID_PARAMETER_VALUE,
};
use crate::functions::hashfn::{
    hash_bytes_uint32, hash_bytes_uint32_extended, hash_datum, hash_extended_datum,
};
use crate::functions::numeric::{int64_to_numeric, numeric_in_internal};
use crate::functions::session::Session;
use crate::functions::timestamp::{
    date2isoweek, date2isoyear, downcase_truncate_identifier, get_interval,
    in_range_timestamp_interval_internal, interval_um_internal, is_valid_timestamp, pq_getmsgint32,
    timestamp2tm, timestamp2tm_zone, timestamp_cmp_internal, timestamp_pl_interval_internal,
    DT_NOBEGIN, DT_NOEND, MIN_TIMESTAMP,
};
use crate::functions::{ports, set_ports, Port, SetPort};

use time::*;
use timetz::*;

pub(crate) use time::{
    adjust_time_for_typmod, float_time_overflows, time2tm, time_overflows, tm2time,
};
pub(crate) use timetz::tm2timetz;

pub(super) const PORTS: &[Port] = ports![
    date_in,
    date_out,
    date_recv,
    date_send,
    make_date,
    date_eq,
    date_ne,
    date_lt,
    date_le,
    date_gt,
    date_ge,
    date_cmp,
    hashdate,
    hashdateextended,
    date_finite,
    date_larger,
    date_smaller,
    date_mi,
    date_pli,
    date_mii,
    date_eq_timestamp,
    date_ne_timestamp,
    date_lt_timestamp,
    date_gt_timestamp,
    date_le_timestamp,
    date_ge_timestamp,
    date_cmp_timestamp,
    date_eq_timestamptz,
    date_ne_timestamptz,
    date_lt_timestamptz,
    date_gt_timestamptz,
    date_le_timestamptz,
    date_ge_timestamptz,
    date_cmp_timestamptz,
    timestamp_eq_date,
    timestamp_ne_date,
    timestamp_lt_date,
    timestamp_gt_date,
    timestamp_le_date,
    timestamp_ge_date,
    timestamp_cmp_date,
    timestamptz_eq_date,
    timestamptz_ne_date,
    timestamptz_lt_date,
    timestamptz_gt_date,
    timestamptz_le_date,
    timestamptz_ge_date,
    timestamptz_cmp_date,
    in_range_date_interval,
    extract_date,
    date_pl_interval,
    date_mi_interval,
    date_timestamp,
    timestamp_date,
    date_timestamptz,
    timestamptz_date,
    time_in,
    time_out,
    time_recv,
    time_send,
    timetypmodin,
    timetypmodout,
    make_time,
    time_scale,
    time_eq,
    time_ne,
    time_lt,
    time_le,
    time_gt,
    time_ge,
    time_cmp,
    time_hash,
    time_hash_extended,
    time_larger,
    time_smaller,
    overlaps_time,
    timestamp_time,
    timestamptz_time,
    datetime_timestamp,
    time_interval,
    interval_time,
    time_mi_time,
    time_pl_interval,
    time_mi_interval,
    in_range_time_interval,
    time_part,
    extract_time,
    timetz_in,
    timetz_out,
    timetz_recv,
    timetz_send,
    timetztypmodin,
    timetztypmodout,
    timetz_scale,
    timetz_eq,
    timetz_ne,
    timetz_lt,
    timetz_le,
    timetz_gt,
    timetz_ge,
    timetz_cmp,
    timetz_hash,
    timetz_hash_extended,
    timetz_larger,
    timetz_smaller,
    timetz_pl_interval,
    timetz_mi_interval,
    in_range_timetz_interval,
    overlaps_timetz,
    timetz_time,
    time_timetz,
    timestamptz_timetz,
    datetimetz_timestamptz,
    timetz_part,
    extract_timetz,
    timetz_zone,
    timetz_izone,
    timetz_at_local,
];

pub(super) const SET_PORTS: &[SetPort] = set_ports![];

/// `DATEVAL_NOBEGIN`: the date `-infinity`.
const DATEVAL_NOBEGIN: i32 = i32::MIN;
/// `DATEVAL_NOEND`: the date `infinity`.
const DATEVAL_NOEND: i32 = i32::MAX;

/// A value of the type `timetz`: PostgreSQL's `TimeTzADT`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TimeTzADT {
    /// The microseconds since midnight, in the zone.
    time: i64,
    /// The offset of the zone from UTC in seconds, positive west of
    /// Greenwich.
    zone: i32,
}

/// `DatumGetDateADT`: reads the stored form of a `date`.
#[cfg(test)]
fn get_date(value: &Value) -> i32 {
    datum::get_int32(value)
}

/// `PG_RETURN_DATEADT`: writes the stored form of a `date`.
fn date_datum(date: i32) -> Value {
    datum::int32(date)
}

/// `DatumGetTimeADT`: reads the stored form of a `time`.
#[cfg(test)]
fn get_time(value: &Value) -> i64 {
    datum::get_int64(value)
}

/// `PG_RETURN_TIMEADT`: writes the stored form of a `time`.
#[cfg(test)]
fn time_datum(time: i64) -> Value {
    datum::int64(time)
}

/// `DatumGetTimeTzADTP`: reads the stored form of a `timetz`.
fn get_timetz(value: &Value) -> TimeTzADT {
    let bytes: &[u8; 12] = datum::get_bytea(value)
        .try_into()
        .unwrap_or_else(|_| panic!("{value:?} is not a timetz datum"));
    let (time, zone) = bytes.split_at(8);
    TimeTzADT {
        time: i64::from_le_bytes(time.try_into().expect("8 bytes")),
        zone: i32::from_le_bytes(zone.try_into().expect("4 bytes")),
    }
}

/// `PG_RETURN_TIMETZADT_P`: writes the stored form of a `timetz`.
pub(crate) fn timetz_datum(time: &TimeTzADT) -> Value {
    let mut bytes = Vec::with_capacity(12);
    bytes.extend_from_slice(&time.time.to_le_bytes());
    bytes.extend_from_slice(&time.zone.to_le_bytes());
    datum::blob(bytes)
}

/// `DATE_NOT_FINITE`.
pub(super) fn date_not_finite(date: i32) -> bool {
    date == DATEVAL_NOBEGIN || date == DATEVAL_NOEND
}

/// `IS_VALID_DATE`: whether a finite date is in the range of the type.
pub(super) fn is_valid_date(date: i32) -> bool {
    (DATETIME_MIN_JULIAN - POSTGRES_EPOCH_JDATE..DATE_END_JULIAN - POSTGRES_EPOCH_JDATE)
        .contains(&date)
}

/// `date_in`: reads a date from its text.
fn date_in(call: &Call<'_>) -> Result<Value> {
    let str = call.cstring(0);

    let decoded = parse_date_time(str, MAXDATELEN + 1, MAXDATEFIELDS)
        .and_then(|mut fields| decode_date_time(&mut fields, true, call.session()))
        .map_err(|dterr| date_time_parse_error(dterr, str, "date"))?;

    let tm = match decoded.dtype {
        DTK_DATE => decoded.tm,
        // `GetEpochTime`.
        DTK_EPOCH => PgTm {
            tm_year: 1970,
            tm_mon: 1,
            tm_mday: 1,
            ..PgTm::default()
        },
        DTK_LATE => return Ok(date_datum(DATEVAL_NOEND)),
        DTK_EARLY => return Ok(date_datum(DATEVAL_NOBEGIN)),
        _ => return Err(date_time_parse_error(DtErr::BadFormat, str, "date")),
    };

    let out_of_range = || {
        ereport(
            ERRCODE_DATETIME_VALUE_OUT_OF_RANGE,
            format!("date out of range: \"{str}\""),
        )
    };

    // The Julian day functions overflow for other dates.
    if !is_valid_julian(tm.tm_year, tm.tm_mon, tm.tm_mday) {
        return Err(out_of_range());
    }

    let date = date2j(tm.tm_year, tm.tm_mon, tm.tm_mday) - POSTGRES_EPOCH_JDATE;

    // This finds a date that is just out of range.
    if !is_valid_date(date) {
        return Err(out_of_range());
    }

    Ok(date_datum(date))
}

/// `date_out`: writes a date as text.
fn date_out(call: &Call<'_>) -> Result<Value> {
    let date = call.int32(0);
    if date_not_finite(date) {
        return Ok(datum::cstring(encode_special_date(date)));
    }
    let tm = date2tm(date);
    let (style, order) = date_style(call.session());
    let mut buf = String::with_capacity(MAXDATELEN + 1);
    encode_date_only(&tm, style, order, &mut buf);
    Ok(datum::cstring(buf))
}

/// `date_recv`: reads a date from its binary form.
fn date_recv(call: &Call<'_>) -> Result<Value> {
    let mut cursor = 0;
    let result = pq_getmsgint32(call.bytea(0), &mut cursor)?;

    // The range of the values that `date_in` accepts.
    if !date_not_finite(result) && !is_valid_date(result) {
        return Err(date_out_of_range());
    }

    Ok(date_datum(result))
}

/// `date_send`: writes a date in its binary form.
fn date_send(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bytea(call.int32(0).to_be_bytes().to_vec()))
}

/// `make_date`: the date of a year, a month and a day.
fn make_date(call: &Call<'_>) -> Result<Value> {
    let mut tm = PgTm {
        tm_year: call.int32(0),
        tm_mon: call.int32(1),
        tm_mday: call.int32(2),
        ..PgTm::default()
    };
    let mut bc = false;

    let field_out_of_range = |tm: &PgTm| {
        ereport(
            ERRCODE_DATETIME_FIELD_OVERFLOW,
            format!(
                "date field value out of range: {}-{:02}-{:02}",
                tm.tm_year, tm.tm_mon, tm.tm_mday
            ),
        )
    };
    let out_of_range = |tm: &PgTm| {
        ereport(
            ERRCODE_DATETIME_VALUE_OUT_OF_RANGE,
            format!(
                "date out of range: {}-{:02}-{:02}",
                tm.tm_year, tm.tm_mon, tm.tm_mday
            ),
        )
    };

    // A negative year is a year BC.
    if tm.tm_year < 0 {
        bc = true;
        tm.tm_year = tm
            .tm_year
            .checked_neg()
            .ok_or_else(|| field_out_of_range(&tm))?;
    }

    // The messages have the fields as `validate_date` leaves them.
    if validate_date(DTK_DATE_M, false, false, bc, &mut tm).is_err() {
        return Err(field_out_of_range(&tm));
    }

    // The Julian day functions overflow for other dates.
    if !is_valid_julian(tm.tm_year, tm.tm_mon, tm.tm_mday) {
        return Err(out_of_range(&tm));
    }

    let date = date2j(tm.tm_year, tm.tm_mon, tm.tm_mday) - POSTGRES_EPOCH_JDATE;

    // This finds a date that is just out of range.
    if !is_valid_date(date) {
        return Err(out_of_range(&tm));
    }

    Ok(date_datum(date))
}

/// `GetSQLCurrentDate`: the value of `CURRENT_DATE`, the day of the start
/// of the transaction in the zone of the session.
///
/// PostgreSQL keeps the last result. That does not change a result, so it
/// is not here.
pub(crate) fn get_sql_current_date(session: &dyn Session) -> Result<i32> {
    let tm = get_current_date_time(session)?;
    Ok(date2j(tm.tm_year, tm.tm_mon, tm.tm_mday) - POSTGRES_EPOCH_JDATE)
}

/// `GetSQLCurrentTime`: the value of `CURRENT_TIME` and of
/// `CURRENT_TIME(typmod)`.
pub(crate) fn get_sql_current_time(session: &dyn Session, typmod: i32) -> Result<TimeTzADT> {
    let (tm, fsec, tz) = get_current_time_usec(session)?;
    let mut result = tm2timetz(&tm, fsec, tz);
    adjust_time_for_typmod(&mut result.time, typmod);
    Ok(result)
}

/// `GetSQLLocalTime`: the value of `LOCALTIME` and of `LOCALTIME(typmod)`.
pub(crate) fn get_sql_local_time(session: &dyn Session, typmod: i32) -> Result<i64> {
    let (tm, fsec, _) = get_current_time_usec(session)?;
    let mut result = tm2time(&tm, fsec);
    adjust_time_for_typmod(&mut result, typmod);
    Ok(result)
}

fn date_eq(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(call.int32(0) == call.int32(1)))
}

fn date_ne(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(call.int32(0) != call.int32(1)))
}

fn date_lt(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(call.int32(0) < call.int32(1)))
}

fn date_le(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(call.int32(0) <= call.int32(1)))
}

fn date_gt(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(call.int32(0) > call.int32(1)))
}

fn date_ge(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(call.int32(0) >= call.int32(1)))
}

/// `date_cmp`: the B-tree comparison function of `date`.
fn date_cmp(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(call.int32(0).cmp(&call.int32(1)) as i32))
}

fn hashdate(call: &Call<'_>) -> Result<Value> {
    Ok(hash_datum(hash_bytes_uint32(call.int32(0) as u32)))
}

fn hashdateextended(call: &Call<'_>) -> Result<Value> {
    Ok(hash_extended_datum(hash_bytes_uint32_extended(
        call.int32(0) as u32,
        call.int64(1) as u64,
    )))
}

fn date_finite(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(!date_not_finite(call.int32(0))))
}

fn date_larger(call: &Call<'_>) -> Result<Value> {
    Ok(date_datum(call.int32(0).max(call.int32(1))))
}

fn date_smaller(call: &Call<'_>) -> Result<Value> {
    Ok(date_datum(call.int32(0).min(call.int32(1))))
}

/// `date_mi`: the days from the second date to the first.
fn date_mi(call: &Call<'_>) -> Result<Value> {
    let date_val1 = call.int32(0);
    let date_val2 = call.int32(1);

    if date_not_finite(date_val1) || date_not_finite(date_val2) {
        return Err(ereport(
            ERRCODE_DATETIME_VALUE_OUT_OF_RANGE,
            "cannot subtract infinite dates",
        ));
    }

    Ok(datum::int32(date_val1.wrapping_sub(date_val2)))
}

/// `date_pli`: adds days to a date.
fn date_pli(call: &Call<'_>) -> Result<Value> {
    let date_val = call.int32(0);
    let days = call.int32(1);

    // An infinite date does not change.
    if date_not_finite(date_val) {
        return Ok(date_datum(date_val));
    }

    date_val
        .checked_add(days)
        .filter(|result| is_valid_date(*result))
        .map(date_datum)
        .ok_or_else(date_out_of_range)
}

/// `date_mii`: subtracts days from a date.
fn date_mii(call: &Call<'_>) -> Result<Value> {
    let date_val = call.int32(0);
    let days = call.int32(1);

    // An infinite date does not change.
    if date_not_finite(date_val) {
        return Ok(date_datum(date_val));
    }

    date_val
        .checked_sub(days)
        .filter(|result| is_valid_date(*result))
        .map(date_datum)
        .ok_or_else(date_out_of_range)
}

/// `date2timestamp_opt_overflow` with a place for the overflow: the
/// timestamp of the start of the day `date_val`, and 0. When the date is
/// after the range of `timestamp`, the result is `infinity` and 1.
///
/// The overflow -1 cannot occur: the first date and the first timestamp
/// are the same day.
fn date2timestamp_opt_overflow(date_val: i32) -> (i64, i32) {
    if date_val == DATEVAL_NOBEGIN {
        (DT_NOBEGIN, 0)
    } else if date_val == DATEVAL_NOEND {
        (DT_NOEND, 0)
    } else if date_val >= TIMESTAMP_END_JULIAN - POSTGRES_EPOCH_JDATE {
        (DT_NOEND, 1)
    } else {
        (i64::from(date_val) * USECS_PER_DAY, 0)
    }
}

/// `date2timestamp`: [date2timestamp_opt_overflow] with an error for an
/// overflow.
fn date2timestamp(date_val: i32) -> Result<i64> {
    match date2timestamp_opt_overflow(date_val) {
        (result, 0) => Ok(result),
        _ => Err(date_out_of_range_for_timestamp()),
    }
}

/// `date2timestamptz_opt_overflow` with a place for the overflow: the
/// instant of the start of the day `date_val` in the zone
/// `session_timezone`, and 0. When the instant is out of the range of
/// `timestamptz`, the result is an infinite timestamp and the sign of the
/// overflow, 1 or -1.
fn date2timestamptz_opt_overflow(date_val: i32, session_timezone: &Zone) -> (i64, i32) {
    if date_val == DATEVAL_NOBEGIN {
        return (DT_NOBEGIN, 0);
    }
    if date_val == DATEVAL_NOEND {
        return (DT_NOEND, 0);
    }
    // The first date and the first timestamp are the same day, so only
    // the last day needs a check here.
    if date_val >= TIMESTAMP_END_JULIAN - POSTGRES_EPOCH_JDATE {
        return (DT_NOEND, 1);
    }

    let mut tm = date2tm(date_val);
    let tz = determine_time_zone_offset(&mut tm, session_timezone);

    let result = i64::from(date_val) * USECS_PER_DAY + i64::from(tz) * USECS_PER_SEC;

    // The offset of the zone can move the instant out of the range.
    if is_valid_timestamp(result) {
        (result, 0)
    } else if result < MIN_TIMESTAMP {
        (DT_NOBEGIN, -1)
    } else {
        (DT_NOEND, 1)
    }
}

/// `date2timestamptz`: [date2timestamptz_opt_overflow] with an error for
/// an overflow.
fn date2timestamptz(date_val: i32, session_timezone: &Zone) -> Result<i64> {
    match date2timestamptz_opt_overflow(date_val, session_timezone) {
        (result, 0) => Ok(result),
        _ => Err(date_out_of_range_for_timestamp()),
    }
}

/// `date_cmp_timestamp_internal`: compares the start of the day `date_val`
/// with the timestamp `dt2`: -1, 0 or 1.
fn date_cmp_timestamp_internal(date_val: i32, dt2: i64) -> i32 {
    let (dt1, overflow) = date2timestamp_opt_overflow(date_val);
    if overflow > 0 {
        // dt1 is after each finite timestamp and before infinity.
        return if dt2 == DT_NOEND { -1 } else { 1 };
    }
    assert_eq!(overflow, 0);
    timestamp_cmp_internal(dt1, dt2)
}

fn date_eq_timestamp(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(
        date_cmp_timestamp_internal(call.int32(0), call.int64(1)) == 0,
    ))
}

fn date_ne_timestamp(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(
        date_cmp_timestamp_internal(call.int32(0), call.int64(1)) != 0,
    ))
}

fn date_lt_timestamp(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(
        date_cmp_timestamp_internal(call.int32(0), call.int64(1)) < 0,
    ))
}

fn date_gt_timestamp(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(
        date_cmp_timestamp_internal(call.int32(0), call.int64(1)) > 0,
    ))
}

fn date_le_timestamp(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(
        date_cmp_timestamp_internal(call.int32(0), call.int64(1)) <= 0,
    ))
}

fn date_ge_timestamp(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(
        date_cmp_timestamp_internal(call.int32(0), call.int64(1)) >= 0,
    ))
}

fn date_cmp_timestamp(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(date_cmp_timestamp_internal(
        call.int32(0),
        call.int64(1),
    )))
}

/// `date_cmp_timestamptz_internal`: compares the start of the day
/// `date_val` in the zone `session_timezone` with the instant `dt2`: -1, 0
/// or 1.
fn date_cmp_timestamptz_internal(date_val: i32, dt2: i64, session_timezone: &Zone) -> i32 {
    let (dt1, overflow) = date2timestamptz_opt_overflow(date_val, session_timezone);
    if overflow > 0 {
        // dt1 is after each finite instant and before infinity.
        return if dt2 == DT_NOEND { -1 } else { 1 };
    }
    if overflow < 0 {
        // dt1 is before each finite instant and after -infinity.
        return if dt2 == DT_NOBEGIN { 1 } else { -1 };
    }
    timestamp_cmp_internal(dt1, dt2)
}

/// [date_cmp_timestamptz_internal] on the argument `date` of the type
/// `date` and the argument `timestamptz` of the type `timestamptz`.
fn date_cmp_timestamptz_of(call: &Call<'_>, date: usize, timestamptz: usize) -> i32 {
    let zone = call.session().time_zone();
    date_cmp_timestamptz_internal(call.int32(date), call.int64(timestamptz), zone.zone())
}

fn date_eq_timestamptz(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(date_cmp_timestamptz_of(call, 0, 1) == 0))
}

fn date_ne_timestamptz(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(date_cmp_timestamptz_of(call, 0, 1) != 0))
}

fn date_lt_timestamptz(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(date_cmp_timestamptz_of(call, 0, 1) < 0))
}

fn date_gt_timestamptz(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(date_cmp_timestamptz_of(call, 0, 1) > 0))
}

fn date_le_timestamptz(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(date_cmp_timestamptz_of(call, 0, 1) <= 0))
}

fn date_ge_timestamptz(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(date_cmp_timestamptz_of(call, 0, 1) >= 0))
}

fn date_cmp_timestamptz(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(date_cmp_timestamptz_of(call, 0, 1)))
}

// The functions with the timestamp first compare the date with it, so
// each of them tests the result for the other order.

fn timestamp_eq_date(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(
        date_cmp_timestamp_internal(call.int32(1), call.int64(0)) == 0,
    ))
}

fn timestamp_ne_date(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(
        date_cmp_timestamp_internal(call.int32(1), call.int64(0)) != 0,
    ))
}

fn timestamp_lt_date(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(
        date_cmp_timestamp_internal(call.int32(1), call.int64(0)) > 0,
    ))
}

fn timestamp_gt_date(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(
        date_cmp_timestamp_internal(call.int32(1), call.int64(0)) < 0,
    ))
}

fn timestamp_le_date(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(
        date_cmp_timestamp_internal(call.int32(1), call.int64(0)) >= 0,
    ))
}

fn timestamp_ge_date(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(
        date_cmp_timestamp_internal(call.int32(1), call.int64(0)) <= 0,
    ))
}

fn timestamp_cmp_date(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(-date_cmp_timestamp_internal(
        call.int32(1),
        call.int64(0),
    )))
}

fn timestamptz_eq_date(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(date_cmp_timestamptz_of(call, 1, 0) == 0))
}

fn timestamptz_ne_date(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(date_cmp_timestamptz_of(call, 1, 0) != 0))
}

fn timestamptz_lt_date(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(date_cmp_timestamptz_of(call, 1, 0) > 0))
}

fn timestamptz_gt_date(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(date_cmp_timestamptz_of(call, 1, 0) < 0))
}

fn timestamptz_le_date(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(date_cmp_timestamptz_of(call, 1, 0) >= 0))
}

fn timestamptz_ge_date(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(date_cmp_timestamptz_of(call, 1, 0) <= 0))
}

fn timestamptz_cmp_date(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(-date_cmp_timestamptz_of(call, 1, 0)))
}

/// `in_range_date_interval`: the `in_range` function of `date` with an
/// interval as the offset. The dates become timestamps, and the function
/// of `timestamp` does the rest.
fn in_range_date_interval(call: &Call<'_>) -> Result<Value> {
    let val_stamp = date2timestamp(call.int32(0))?;
    let base_stamp = date2timestamp(call.int32(1))?;
    let offset = get_interval(call.datum(2));
    Ok(datum::bool(in_range_timestamp_interval_internal(
        val_stamp,
        base_stamp,
        &offset,
        call.bool(3),
        call.bool(4),
    )?))
}

/// `extract_date`: a field of a date as a `numeric`.
fn extract_date(call: &Call<'_>) -> Result<Value> {
    let date = call.int32(1);
    let lowunits = downcase_truncate_identifier(call.text(0));
    let (ty, val) = decode_field(&lowunits);

    if date_not_finite(date) && (ty == UNITS || ty == RESERV) {
        return match val {
            // The fields that go around.
            DTK_DAY | DTK_MONTH | DTK_QUARTER | DTK_WEEK | DTK_DOW | DTK_ISODOW | DTK_DOY => {
                Ok(Value::Null)
            }
            // The fields that grow with the date.
            DTK_YEAR | DTK_DECADE | DTK_CENTURY | DTK_MILLENNIUM | DTK_JULIAN | DTK_ISOYEAR
            | DTK_EPOCH => {
                if date == DATEVAL_NOBEGIN {
                    numeric_in_internal("-Infinity", -1)
                } else {
                    numeric_in_internal("Infinity", -1)
                }
            }
            _ => Err(unit_not_supported(&lowunits, DATE_NAME)),
        };
    }

    let intresult: i64 = if ty == UNITS {
        let (year, mon, mday) = j2date(date.wrapping_add(POSTGRES_EPOCH_JDATE));
        i64::from(match val {
            DTK_DAY => mday,
            DTK_MONTH => mon,
            DTK_QUARTER => (mon - 1) / 3 + 1,
            DTK_WEEK => date2isoweek(year, mon, mday),
            DTK_YEAR if year > 0 => year,
            // There is no year 0: the year before 1 AD is 1 BC.
            DTK_YEAR => year - 1,
            // As in `timestamp_part`.
            DTK_DECADE if year >= 0 => year / 10,
            DTK_DECADE => -((8 - (year - 1)) / 10),
            DTK_CENTURY if year > 0 => (year + 99) / 100,
            DTK_CENTURY => -((99 - (year - 1)) / 100),
            DTK_MILLENNIUM if year > 0 => (year + 999) / 1000,
            DTK_MILLENNIUM => -((999 - (year - 1)) / 1000),
            DTK_JULIAN => date.wrapping_add(POSTGRES_EPOCH_JDATE),
            DTK_ISOYEAR => {
                let isoyear = date2isoyear(year, mon, mday);
                // A year BC, as for `DTK_YEAR`.
                if isoyear <= 0 {
                    isoyear - 1
                } else {
                    isoyear
                }
            }
            DTK_DOW => j2day(date.wrapping_add(POSTGRES_EPOCH_JDATE)),
            DTK_ISODOW => match j2day(date.wrapping_add(POSTGRES_EPOCH_JDATE)) {
                0 => 7,
                day => day,
            },
            DTK_DOY => date2j(year, mon, mday) - date2j(year, 1, 1) + 1,
            _ => return Err(unit_not_supported(&lowunits, DATE_NAME)),
        })
    } else if ty == RESERV {
        match val {
            DTK_EPOCH => {
                (i64::from(date) + i64::from(POSTGRES_EPOCH_JDATE) - i64::from(UNIX_EPOCH_JDATE))
                    * i64::from(SECS_PER_DAY)
            }
            _ => return Err(unit_not_supported(&lowunits, DATE_NAME)),
        }
    } else {
        return Err(unit_not_recognized(&lowunits, DATE_NAME));
    };

    Ok(int64_to_numeric(intresult))
}

/// `date_pl_interval`: adds an interval to a date. The result is a
/// timestamp.
fn date_pl_interval(call: &Call<'_>) -> Result<Value> {
    let date_stamp = date2timestamp(call.int32(0))?;
    let span = get_interval(call.datum(1));
    Ok(datum::int64(timestamp_pl_interval_internal(
        date_stamp, &span,
    )?))
}

/// `date_mi_interval`: subtracts an interval from a date. The result is a
/// timestamp.
fn date_mi_interval(call: &Call<'_>) -> Result<Value> {
    let date_stamp = date2timestamp(call.int32(0))?;
    // `timestamp_mi_interval`.
    let tspan = interval_um_internal(&get_interval(call.datum(1)))?;
    Ok(datum::int64(timestamp_pl_interval_internal(
        date_stamp, &tspan,
    )?))
}

/// `date_timestamp`: the cast of a `date` to `timestamp`.
fn date_timestamp(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int64(date2timestamp(call.int32(0))?))
}

/// `timestamp_date`: the cast of a `timestamp` to `date`.
fn timestamp_date(call: &Call<'_>) -> Result<Value> {
    let timestamp = call.int64(0);
    let result = if timestamp == DT_NOBEGIN {
        DATEVAL_NOBEGIN
    } else if timestamp == DT_NOEND {
        DATEVAL_NOEND
    } else {
        let (tm, _) = timestamp2tm(timestamp).ok_or_else(timestamp_out_of_range)?;
        date2j(tm.tm_year, tm.tm_mon, tm.tm_mday) - POSTGRES_EPOCH_JDATE
    };
    Ok(date_datum(result))
}

/// `date_timestamptz`: the cast of a `date` to `timestamptz`.
fn date_timestamptz(call: &Call<'_>) -> Result<Value> {
    let zone = call.session().time_zone();
    Ok(datum::int64(date2timestamptz(call.int32(0), zone.zone())?))
}

/// `timestamptz_date`: the cast of a `timestamptz` to `date`: the day of
/// the instant in the zone of the session.
fn timestamptz_date(call: &Call<'_>) -> Result<Value> {
    let timestamp = call.int64(0);
    let result = if timestamp == DT_NOBEGIN {
        DATEVAL_NOBEGIN
    } else if timestamp == DT_NOEND {
        DATEVAL_NOEND
    } else {
        let zone = call.session().time_zone();
        let (tm, ..) =
            timestamp2tm_zone(timestamp, zone.zone()).ok_or_else(timestamp_out_of_range)?;
        date2j(tm.tm_year, tm.tm_mon, tm.tm_mday) - POSTGRES_EPOCH_JDATE
    };
    Ok(date_datum(result))
}

/// `format_type_be(DATEOID)`, for the messages of errors.
const DATE_NAME: &str = "date";
/// `format_type_be(TIMEOID)`.
const TIME_NAME: &str = "time without time zone";
/// `format_type_be(TIMETZOID)`.
const TIMETZ_NAME: &str = "time with time zone";

/// The fields of the day `date`, which is finite: `j2date` of its Julian
/// day. The time is midnight.
fn date2tm(date: i32) -> PgTm {
    let (tm_year, tm_mon, tm_mday) = j2date(date.wrapping_add(POSTGRES_EPOCH_JDATE));
    PgTm {
        tm_year,
        tm_mon,
        tm_mday,
        ..PgTm::default()
    }
}

fn date_out_of_range() -> LimboError {
    ereport(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE, "date out of range")
}

fn date_out_of_range_for_timestamp() -> LimboError {
    ereport(
        ERRCODE_DATETIME_VALUE_OUT_OF_RANGE,
        "date out of range for timestamp",
    )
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

/// The error of a name that is not a unit of time.
fn unit_not_recognized(lowunits: &str, type_name: &str) -> LimboError {
    ereport(
        ERRCODE_INVALID_PARAMETER_VALUE,
        format!("unit \"{lowunits}\" not recognized for type {type_name}"),
    )
}

/// The error of a unit of time that a type does not have.
fn unit_not_supported(lowunits: &str, type_name: &str) -> LimboError {
    ereport(
        ERRCODE_FEATURE_NOT_SUPPORTED,
        format!("unit \"{lowunits}\" not supported for type {type_name}"),
    )
}

/// `anytime_typmodin`: the type modifier of `time(n)` or of `timetz(n)`
/// from the `cstring[]` argument of a `typmodin` function.
fn anytime_typmodin(istz: bool, call: &Call<'_>) -> Result<i32> {
    let tl = array_get_integer_typmods(getarg_arraytype(call, 0))?;

    // The grammar gives one modifier.
    let [typmod] = tl[..] else {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            "invalid type modifier",
        ));
    };

    anytime_typmod_check(istz, typmod)
}

/// `anytime_typmod_check`: the type modifier of the precision `typmod`.
// FIXME(pg-warnings): for a precision above 6, PostgreSQL also raises the
// WARNING 22023 "TIME(n) precision reduced to maximum allowed, 6" (with
// " WITH TIME ZONE" after "TIME(n)" for `timetz`). A port can return only
// a value or an error. A way to raise a warning from a port replaces this.
fn anytime_typmod_check(istz: bool, typmod: i32) -> Result<i32> {
    if typmod < 0 {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            format!(
                "TIME({typmod}){} precision must not be negative",
                if istz { " WITH TIME ZONE" } else { "" }
            ),
        ));
    }
    Ok(typmod.min(MAX_TIME_PRECISION))
}

/// `anytime_typmodout`: the text of the type modifier of a `time` or a
/// `timetz`.
fn anytime_typmodout(istz: bool, typmod: i32) -> String {
    let tz = if istz {
        " with time zone"
    } else {
        " without time zone"
    };
    if typmod >= 0 {
        format!("({typmod}){tz}")
    } else {
        tz.to_string()
    }
}

/// The code of `overlaps_time` and of `overlaps_timetz`: whether the
/// period from `ts1` to `te1` and the period from `ts2` to `te2` overlap,
/// as the SQL standard says. A NULL argument is None, and so is a NULL
/// result: the standard has an answer for some periods with a NULL end.
fn overlaps<T: Copy>(
    [ts1, te1, ts2, te2]: [Option<T>; 4],
    gt: impl Fn(T, T) -> bool,
    lt: impl Fn(T, T) -> bool,
) -> Option<bool> {
    // The start of a period is its end that is not NULL, or else the
    // lesser of the two.
    let order = |ts: Option<T>, te: Option<T>| -> Option<(T, Option<T>)> {
        match (ts, te) {
            (None, None) => None,
            (None, Some(te)) => Some((te, None)),
            (Some(ts), None) => Some((ts, None)),
            (Some(ts), Some(te)) if gt(ts, te) => Some((te, Some(ts))),
            (Some(ts), Some(te)) => Some((ts, Some(te))),
        }
    };
    let (ts1, te1) = order(ts1, te1)?;
    let (ts2, te2) = order(ts2, te2)?;

    if gt(ts1, ts2) {
        // This is ts1 < te2 OR te1 < te2. With te1 not NULL, ts1 <= te1
        // and ts1 >= te2 give te1 >= te2.
        let te2 = te2?;
        if lt(ts1, te2) {
            return Some(true);
        }
        te1?;
        Some(false)
    } else if lt(ts1, ts2) {
        // This is ts2 < te1 OR te2 < te1.
        let te1 = te1?;
        if lt(ts2, te1) {
            return Some(true);
        }
        te2?;
        Some(false)
    } else {
        // For ts1 = ts2 the standard says te1 <> te2 OR te1 = te2: true
        // when neither is NULL.
        te1?;
        te2?;
        Some(true)
    }
}

#[cfg(test)]
mod cases;
#[cfg(test)]
mod tests;
