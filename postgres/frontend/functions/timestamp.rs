//! Ports of `src/backend/utils/adt/timestamp.c`: the functions of
//! `timestamp`, `timestamptz` and `interval`.
//!
//! The stored forms:
//!
//! | Type | Form |
//! |------|------|
//! | `timestamp` | integer: microseconds since 2000-01-01 00:00:00, PostgreSQL's `Timestamp`. `i64::MIN` is `-infinity` and `i64::MAX` is `infinity`. |
//! | `timestamptz` | integer: microseconds since 2000-01-01 00:00:00 UTC, PostgreSQL's `TimestampTz`, with the same two infinite values. |
//! | `interval` | blob of 16 bytes: `time` (microseconds, `i64`), then `day` (`i32`), then `month` (`i32`), each in little-endian order. These are the members of PostgreSQL's `Interval`. All three at their least values are `-infinity`, and all three at their largest values are `infinity`. |
//!
//! A port reads a `timestamp` or a `timestamptz` with [Call::int64] and
//! writes it with [datum::int64]. It reads an `interval` with
//! [get_interval] and writes it with [interval_datum].
//!
//! Not here:
//! - `timestamp_support`, `interval_support`,
//!   `generate_series_timestamp_support`, which only PostgreSQL's planner
//!   calls.
//! - `timestamp_sortsupport`, `timestamp_skipsupport`: the engine orders
//!   keys with the comparison function of the type.
//! - `interval_avg_combine`, `interval_avg_serialize`,
//!   `interval_avg_deserialize`: only parallel queries use them.
//! - `pg_postmaster_start_time`, `pg_conf_load_time`: there is no
//!   postmaster and no configuration file.
//! - `timestamp_izone_transform`, `timestamp_zone_transform`: PostgreSQL 18
//!   has no such functions.

use std::fmt::Write;

use turso_core::{Result, Value};
use turso_pg_tz::Zone;

use crate::functions::arrayfuncs::getarg_arraytype;
use crate::functions::arrayutils::array_get_integer_typmods;
use crate::functions::call::Call;
use crate::functions::datetime::*;
use crate::functions::datum;
use crate::functions::error::{
    ereport, Report, ERRCODE_DATETIME_FIELD_OVERFLOW, ERRCODE_DATETIME_VALUE_OUT_OF_RANGE,
    ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_INTERNAL_ERROR, ERRCODE_INVALID_PARAMETER_VALUE,
    ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE, ERRCODE_PROTOCOL_VIOLATION,
};
use crate::functions::session::Session;
use crate::functions::{ports, set_ports, Port, SetPort};

mod arith;
mod at_zone;
mod compare;
mod part;
mod series;
mod trunc;

use arith::*;
use at_zone::*;
use compare::*;
use part::{
    extract_interval, extract_timestamp, extract_timestamptz, interval_part, timestamp_part,
    timestamptz_part,
};
use series::*;
use trunc::{
    interval_trunc, timestamp_bin, timestamp_trunc, timestamptz_bin, timestamptz_trunc,
    timestamptz_trunc_zone,
};

pub(crate) use arith::{
    in_range_timestamp_interval_internal, interval_um_internal, timestamp_pl_interval_internal,
};
pub(crate) use compare::fold_int8;
pub(crate) use compare::timestamp_cmp_internal;
pub(crate) use trunc::{
    date2isoweek, date2isoyear, date2isoyearday, isoweek2date, isoweek2j, isoweekdate2date,
};

pub(super) const PORTS: &[Port] = ports![
    timestamp_in,
    timestamp_out,
    timestamp_recv,
    timestamp_send,
    timestamptypmodin,
    timestamptypmodout,
    timestamp_scale,
    timestamptz_in,
    make_timestamp,
    make_timestamptz,
    make_timestamptz_at_timezone,
    float8_timestamptz,
    timestamptz_out,
    timestamptz_recv,
    timestamptz_send,
    timestamptztypmodin,
    timestamptztypmodout,
    timestamptz_scale,
    interval_in,
    interval_out,
    interval_recv,
    interval_send,
    intervaltypmodin,
    intervaltypmodout,
    interval_scale,
    make_interval,
    now,
    statement_timestamp,
    clock_timestamp,
    timeofday,
    timestamp_finite,
    interval_finite,
    timestamp_eq,
    timestamp_ne,
    timestamp_lt,
    timestamp_gt,
    timestamp_le,
    timestamp_ge,
    timestamp_cmp,
    timestamp_hash,
    timestamp_hash_extended,
    timestamptz_hash,
    timestamptz_hash_extended,
    timestamp_eq_timestamptz,
    timestamp_ne_timestamptz,
    timestamp_lt_timestamptz,
    timestamp_gt_timestamptz,
    timestamp_le_timestamptz,
    timestamp_ge_timestamptz,
    timestamp_cmp_timestamptz,
    timestamptz_eq_timestamp,
    timestamptz_ne_timestamp,
    timestamptz_lt_timestamp,
    timestamptz_gt_timestamp,
    timestamptz_le_timestamp,
    timestamptz_ge_timestamp,
    timestamptz_cmp_timestamp,
    interval_eq,
    interval_ne,
    interval_lt,
    interval_gt,
    interval_le,
    interval_ge,
    interval_cmp,
    interval_hash,
    interval_hash_extended,
    overlaps_timestamp,
    timestamp_smaller,
    timestamp_larger,
    timestamp_mi,
    interval_justify_interval,
    interval_justify_hours,
    interval_justify_days,
    timestamp_pl_interval,
    timestamp_mi_interval,
    timestamptz_pl_interval,
    timestamptz_mi_interval,
    timestamptz_pl_interval_at_zone,
    timestamptz_mi_interval_at_zone,
    interval_um,
    interval_smaller,
    interval_larger,
    interval_pl,
    interval_mi,
    interval_mul,
    mul_d_interval,
    interval_div,
    in_range_timestamptz_interval,
    in_range_timestamp_interval,
    in_range_interval_interval,
    interval_avg_accum,
    interval_avg_accum_inv,
    interval_avg,
    interval_sum,
    timestamp_age,
    timestamptz_age,
    timestamp_bin,
    timestamp_trunc,
    timestamptz_bin,
    timestamptz_trunc,
    timestamptz_trunc_zone,
    interval_trunc,
    timestamp_part,
    timestamptz_part,
    interval_part,
    extract_timestamp,
    extract_timestamptz,
    extract_interval,
    timestamp_zone,
    timestamp_izone,
    timestamp_timestamptz,
    timestamptz_timestamp,
    timestamptz_zone,
    timestamptz_izone,
    timestamp_at_local,
    timestamptz_at_local,
];

pub(super) const SET_PORTS: &[SetPort] = set_ports![
    // Functions of `datetime.c`. `lib.rs` has no list for that module.
    pg_timezone_abbrevs_zone,
    pg_timezone_abbrevs_abbrevs,
    pg_timezone_names,
    generate_series_timestamp,
    generate_series_timestamptz,
    generate_series_timestamptz_at_zone,
];

/// `DT_NOBEGIN`: the timestamp `-infinity`.
pub(super) const DT_NOBEGIN: i64 = i64::MIN;
/// `DT_NOEND`: the timestamp `infinity`.
pub(super) const DT_NOEND: i64 = i64::MAX;

/// `MIN_TIMESTAMP`: the first timestamp, 4714-11-24 00:00:00 BC.
pub(super) const MIN_TIMESTAMP: i64 = -211_813_488_000_000_000;
/// `END_TIMESTAMP`: the timestamp after the last one, 294277-01-01
/// 00:00:00.
const END_TIMESTAMP: i64 = 9_223_371_331_200_000_000;

// The type modifier of an interval has a "range" in its high 16 bits and a
// "precision" in its low 16 bits. The range is a set of fields, of which
// only the smallest has an effect: fields smaller than it are zero. The
// precision is the number of digits of a fraction of a second.
pub(super) const INTERVAL_FULL_RANGE: i32 = 0x7FFF;
const INTERVAL_RANGE_MASK: i32 = 0x7FFF;
const INTERVAL_FULL_PRECISION: i32 = 0xFFFF;
const INTERVAL_PRECISION_MASK: i32 = 0xFFFF;

/// `INTERVAL_MASK`: the bit of the field `b` (`YEAR`, `MONTH`, ...) in
/// the range of an interval's type modifier.
pub(super) const fn interval_mask(b: i32) -> i32 {
    1 << b
}

/// `INTERVAL_TYPMOD`: the type modifier with the precision `p` and the
/// range `r`.
const fn interval_typmod(p: i32, r: i32) -> i32 {
    ((r & INTERVAL_RANGE_MASK) << 16) | (p & INTERVAL_PRECISION_MASK)
}

/// `INTERVAL_PRECISION`.
const fn interval_precision(typmod: i32) -> i32 {
    typmod & INTERVAL_PRECISION_MASK
}

/// `INTERVAL_RANGE`.
const fn interval_range(typmod: i32) -> i32 {
    (typmod >> 16) & INTERVAL_RANGE_MASK
}

/// A value of the type `interval`: PostgreSQL's `Interval`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct Interval {
    /// The microseconds, which are not days.
    pub(super) time: i64,
    /// The days, which are not months.
    pub(super) day: i32,
    /// The months and the years.
    pub(super) month: i32,
}

impl Interval {
    /// `INTERVAL_NOBEGIN`: the interval `-infinity`.
    const NOBEGIN: Interval = Interval {
        time: i64::MIN,
        day: i32::MIN,
        month: i32::MIN,
    };
    /// `INTERVAL_NOEND`: the interval `infinity`.
    const NOEND: Interval = Interval {
        time: i64::MAX,
        day: i32::MAX,
        month: i32::MAX,
    };

    /// `INTERVAL_IS_NOBEGIN`.
    fn is_nobegin(&self) -> bool {
        *self == Self::NOBEGIN
    }

    /// `INTERVAL_IS_NOEND`.
    fn is_noend(&self) -> bool {
        *self == Self::NOEND
    }

    /// `INTERVAL_NOT_FINITE`.
    pub(super) fn not_finite(&self) -> bool {
        self.is_nobegin() || self.is_noend()
    }
}

/// `DatumGetIntervalP`: reads the stored form of an `interval`.
pub(super) fn get_interval(value: &Value) -> Interval {
    let bytes: &[u8; 16] = datum::get_bytea(value)
        .try_into()
        .unwrap_or_else(|_| panic!("{value:?} is not an interval datum"));
    let (time, rest) = bytes.split_at(8);
    let (day, month) = rest.split_at(4);
    Interval {
        time: i64::from_le_bytes(time.try_into().expect("8 bytes")),
        day: i32::from_le_bytes(day.try_into().expect("4 bytes")),
        month: i32::from_le_bytes(month.try_into().expect("4 bytes")),
    }
}

/// `PG_RETURN_INTERVAL_P`: writes the stored form of an `interval`.
pub(super) fn interval_datum(interval: &Interval) -> Value {
    let mut bytes = Vec::with_capacity(16);
    bytes.extend_from_slice(&interval.time.to_le_bytes());
    bytes.extend_from_slice(&interval.day.to_le_bytes());
    bytes.extend_from_slice(&interval.month.to_le_bytes());
    datum::blob(bytes)
}

/// `TIMESTAMP_NOT_FINITE`.
pub(super) fn timestamp_not_finite(timestamp: i64) -> bool {
    timestamp == DT_NOBEGIN || timestamp == DT_NOEND
}

/// `IS_VALID_TIMESTAMP`: whether a finite timestamp is in the range of the
/// type.
pub(super) fn is_valid_timestamp(timestamp: i64) -> bool {
    (MIN_TIMESTAMP..END_TIMESTAMP).contains(&timestamp)
}

/// The error "interval out of range".
fn interval_out_of_range() -> turso_core::LimboError {
    ereport(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE, "interval out of range")
}

/// `timestamp_in`: reads a timestamp from its text.
fn timestamp_in(call: &Call<'_>) -> Result<Value> {
    let str = call.cstring(0);
    let typmod = call.int32(2);
    let mut result = any_timestamp_in(call, str, "timestamp", false)?;
    adjust_timestamp_for_typmod(&mut result, typmod)?;
    Ok(datum::int64(result))
}

/// `timestamp_out`: writes a timestamp as text.
fn timestamp_out(call: &Call<'_>) -> Result<Value> {
    let timestamp = call.int64(0);
    if timestamp_not_finite(timestamp) {
        return Ok(datum::cstring(encode_special_timestamp(timestamp)));
    }
    let (mut tm, fsec) = timestamp2tm(timestamp).ok_or_else(timestamp_out_of_range)?;
    let (style, order) = date_style(call.session());
    let mut buf = String::with_capacity(MAXDATELEN + 1);
    encode_date_time(&mut tm, fsec, false, 0, None, style, order, &mut buf);
    Ok(datum::cstring(buf))
}

/// `timestamp_recv`: reads a timestamp from its binary form.
fn timestamp_recv(call: &Call<'_>) -> Result<Value> {
    let typmod = call.int32(2);
    let mut cursor = 0;
    let mut timestamp = pq_getmsgint64(call.bytea(0), &mut cursor)?;

    // The range of the values that `timestamp_out` accepts.
    if !timestamp_not_finite(timestamp)
        && (timestamp2tm(timestamp).is_none() || !is_valid_timestamp(timestamp))
    {
        return Err(timestamp_out_of_range());
    }

    adjust_timestamp_for_typmod(&mut timestamp, typmod)?;
    Ok(datum::int64(timestamp))
}

/// `timestamp_send`: writes a timestamp in its binary form.
fn timestamp_send(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bytea(call.int64(0).to_be_bytes().to_vec()))
}

fn timestamptypmodin(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(anytimestamp_typmodin(false, call)?))
}

fn timestamptypmodout(call: &Call<'_>) -> Result<Value> {
    Ok(datum::cstring(anytimestamp_typmodout(false, call.int32(0))))
}

/// `timestamp_scale`: rounds a timestamp to the precision of a type
/// modifier. The cast of a `timestamp` to `timestamp(n)` calls it.
fn timestamp_scale(call: &Call<'_>) -> Result<Value> {
    let mut result = call.int64(0);
    adjust_timestamp_for_typmod(&mut result, call.int32(1))?;
    Ok(datum::int64(result))
}

/// `AdjustTimestampForTypmod`: rounds a `timestamp` or a `timestamptz` to
/// the precision of the type modifier `typmod`.
pub(crate) fn adjust_timestamp_for_typmod(time: &mut i64, typmod: i32) -> Result<()> {
    const TIMESTAMP_SCALES: [i64; MAX_TIMESTAMP_PRECISION as usize + 1] =
        [1_000_000, 100_000, 10_000, 1000, 100, 10, 1];
    const TIMESTAMP_OFFSETS: [i64; MAX_TIMESTAMP_PRECISION as usize + 1] =
        [500_000, 50_000, 5000, 500, 50, 5, 0];

    if !timestamp_not_finite(*time) && typmod != -1 && typmod != MAX_TIMESTAMP_PRECISION {
        if !(0..=MAX_TIMESTAMP_PRECISION).contains(&typmod) {
            return Err(ereport(
                ERRCODE_INVALID_PARAMETER_VALUE,
                format!(
                    "timestamp({typmod}) precision must be between 0 and {MAX_TIMESTAMP_PRECISION}"
                ),
            ));
        }
        let scale = TIMESTAMP_SCALES[typmod as usize];
        let offset = TIMESTAMP_OFFSETS[typmod as usize];
        // PostgreSQL does not check these sums. A sum that overflows wraps
        // there.
        *time = if *time >= 0 {
            (time.wrapping_add(offset) / scale).wrapping_mul(scale)
        } else {
            ((time.wrapping_neg().wrapping_add(offset) / scale).wrapping_mul(scale)).wrapping_neg()
        };
    }
    Ok(())
}

/// `timestamptz_in`: reads a timestamp with a time zone from its text.
fn timestamptz_in(call: &Call<'_>) -> Result<Value> {
    let str = call.cstring(0);
    let typmod = call.int32(2);
    let mut result = any_timestamp_in(call, str, "timestamp with time zone", true)?;
    adjust_timestamp_for_typmod(&mut result, typmod)?;
    Ok(datum::int64(result))
}

/// `make_timestamp`: the timestamp of a year, a month, a day, an hour, a
/// minute and a second.
fn make_timestamp(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int64(make_timestamp_of_args(call)?))
}

/// `make_timestamptz`: [make_timestamp] in the time zone of the session.
fn make_timestamptz(call: &Call<'_>) -> Result<Value> {
    let result = make_timestamp_of_args(call)?;
    Ok(datum::int64(timestamp2timestamptz(
        result,
        call.session().time_zone().zone(),
    )?))
}

/// `make_timestamptz_at_timezone`: [make_timestamp] in the time zone of
/// the seventh argument.
fn make_timestamptz_at_timezone(call: &Call<'_>) -> Result<Value> {
    let zone = call.text(6);
    let timestamp = make_timestamp_of_args(call)?;

    let (mut tt, _) = timestamp2tm(timestamp).ok_or_else(timestamp_out_of_range)?;
    let tz = parse_sane_timezone(&mut tt, zone, call)?;
    let result = dt2local(timestamp, -tz);
    if !is_valid_timestamp(result) {
        return Err(timestamp_out_of_range());
    }
    Ok(datum::int64(result))
}

/// `float8_timestamptz`: `to_timestamp(double precision)`, the instant
/// that is a number of seconds after 1970-01-01 00:00:00 UTC.
fn float8_timestamptz(call: &Call<'_>) -> Result<Value> {
    let mut seconds = call.float8(0);

    if seconds.is_nan() {
        return Err(ereport(
            ERRCODE_DATETIME_VALUE_OUT_OF_RANGE,
            "timestamp cannot be NaN",
        ));
    }

    let result = if seconds.is_infinite() {
        if seconds < 0.0 {
            DT_NOBEGIN
        } else {
            DT_NOEND
        }
    } else {
        let out_of_range = || {
            ereport(
                ERRCODE_DATETIME_VALUE_OUT_OF_RANGE,
                format!("timestamp out of range: \"{}\"", fmt_g(call.float8(0))),
            )
        };
        if seconds < f64::from(SECS_PER_DAY) * f64::from(DATETIME_MIN_JULIAN - UNIX_EPOCH_JDATE)
            || seconds
                >= f64::from(SECS_PER_DAY) * f64::from(TIMESTAMP_END_JULIAN - UNIX_EPOCH_JDATE)
        {
            return Err(out_of_range());
        }

        // From the epoch of Unix to the epoch of PostgreSQL.
        seconds -= f64::from((POSTGRES_EPOCH_JDATE - UNIX_EPOCH_JDATE) * SECS_PER_DAY);

        seconds = (seconds * USECS_PER_SEC as f64).round_ties_even();
        let result = seconds as i64;

        // The rounding can make a value just out of range.
        if !is_valid_timestamp(result) {
            return Err(out_of_range());
        }
        result
    };

    Ok(datum::int64(result))
}

/// `timestamptz_out`: writes a timestamp with a time zone as text, in the
/// time zone of the session.
fn timestamptz_out(call: &Call<'_>) -> Result<Value> {
    let dt = call.int64(0);
    if timestamp_not_finite(dt) {
        return Ok(datum::cstring(encode_special_timestamp(dt)));
    }
    let zone = call.session().time_zone();
    let (mut tm, fsec, tz, tzn) =
        timestamp2tm_zone(dt, zone.zone()).ok_or_else(timestamp_out_of_range)?;
    let (style, order) = date_style(call.session());
    let mut buf = String::with_capacity(MAXDATELEN + 1);
    encode_date_time(&mut tm, fsec, true, tz, Some(tzn), style, order, &mut buf);
    Ok(datum::cstring(buf))
}

/// `timestamptz_recv`: reads a timestamp with a time zone from its binary
/// form.
fn timestamptz_recv(call: &Call<'_>) -> Result<Value> {
    let typmod = call.int32(2);
    let mut cursor = 0;
    let mut timestamp = pq_getmsgint64(call.bytea(0), &mut cursor)?;

    // The range of the values that `timestamptz_out` accepts.
    if !timestamp_not_finite(timestamp)
        && (timestamp2tm(timestamp).is_none() || !is_valid_timestamp(timestamp))
    {
        return Err(timestamp_out_of_range());
    }

    adjust_timestamp_for_typmod(&mut timestamp, typmod)?;
    Ok(datum::int64(timestamp))
}

/// `timestamptz_send`: writes a timestamp with a time zone in its binary
/// form.
fn timestamptz_send(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bytea(call.int64(0).to_be_bytes().to_vec()))
}

fn timestamptztypmodin(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int32(anytimestamp_typmodin(true, call)?))
}

fn timestamptztypmodout(call: &Call<'_>) -> Result<Value> {
    Ok(datum::cstring(anytimestamp_typmodout(true, call.int32(0))))
}

/// `timestamptz_scale`: rounds a timestamp with a time zone to the
/// precision of a type modifier.
fn timestamptz_scale(call: &Call<'_>) -> Result<Value> {
    let mut result = call.int64(0);
    adjust_timestamp_for_typmod(&mut result, call.int32(1))?;
    Ok(datum::int64(result))
}

/// `interval_in`: reads an interval from its text.
fn interval_in(call: &Call<'_>) -> Result<Value> {
    let str = call.cstring(0);
    let typmod = call.int32(2);

    let range = if typmod >= 0 {
        interval_range(typmod)
    } else {
        INTERVAL_FULL_RANGE
    };

    let mut decoded = parse_date_time(str, 256, MAXDATEFIELDS)
        .and_then(|mut fields| decode_interval(&mut fields, range, interval_style(call.session())));

    // A text that those functions do not know can be of ISO 8601.
    if matches!(decoded, Err(DtErr::BadFormat)) {
        decoded = decode_iso8601_interval(str);
    }

    let (dtype, itm_in) = decoded.map_err(|dterr| {
        let dterr = match dterr {
            DtErr::FieldOverflow => DtErr::IntervalOverflow,
            other => other,
        };
        date_time_parse_error(dterr, str, "interval")
    })?;

    let mut result = match dtype {
        DTK_DELTA => itmin2interval(&itm_in).ok_or_else(interval_out_of_range)?,
        DTK_LATE => Interval::NOEND,
        DTK_EARLY => Interval::NOBEGIN,
        _ => panic!("unexpected dtype {dtype} while parsing interval \"{str}\""),
    };

    adjust_interval_for_typmod(&mut result, typmod)?;
    Ok(interval_datum(&result))
}

/// `interval_out`: writes an interval as text.
fn interval_out(call: &Call<'_>) -> Result<Value> {
    let span = get_interval(call.datum(0));
    Ok(datum::cstring(interval_text(&span, call.session())))
}

/// The code of `interval_out`: the text of an interval in the interval
/// style of the session.
pub(super) fn interval_text(span: &Interval, session: &dyn Session) -> String {
    if span.not_finite() {
        return encode_special_interval(span).to_string();
    }
    let itm = interval2itm(*span);
    let mut buf = String::with_capacity(MAXDATELEN + 1);
    encode_interval(&itm, interval_style(session), &mut buf);
    buf
}

/// `interval_recv`: reads an interval from its binary form.
fn interval_recv(call: &Call<'_>) -> Result<Value> {
    let buf = call.bytea(0);
    let typmod = call.int32(2);
    let mut cursor = 0;

    let mut interval = Interval {
        time: pq_getmsgint64(buf, &mut cursor)?,
        day: pq_getmsgint32(buf, &mut cursor)?,
        month: pq_getmsgint32(buf, &mut cursor)?,
    };

    adjust_interval_for_typmod(&mut interval, typmod)?;
    Ok(interval_datum(&interval))
}

/// `interval_send`: writes an interval in its binary form.
fn interval_send(call: &Call<'_>) -> Result<Value> {
    let interval = get_interval(call.datum(0));
    let mut buf = Vec::with_capacity(16);
    buf.extend_from_slice(&interval.time.to_be_bytes());
    buf.extend_from_slice(&interval.day.to_be_bytes());
    buf.extend_from_slice(&interval.month.to_be_bytes());
    Ok(datum::bytea(buf))
}

/// `intervaltypmodin`: the type modifier of an interval from the
/// `cstring[]` argument of a `typmodin` function. The first modifier is
/// the set of fields. The second one, which is optional, is the
/// precision.
// FIXME(pg-warnings): for a precision above 6, PostgreSQL also raises the
// WARNING 22023 "INTERVAL(n) precision reduced to maximum allowed, 6". A
// port can return only a value or an error. A way to raise a warning from
// a port replaces this.
fn intervaltypmodin(call: &Call<'_>) -> Result<Value> {
    let tl = array_get_integer_typmods(getarg_arraytype(call, 0))?;
    let invalid = || {
        ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            "invalid INTERVAL type modifier",
        )
    };

    // The grammar gives a set of fields that exists, but SQL can name the
    // type as "interval"(1000).
    if tl
        .first()
        .is_some_and(|range| interval_fields(*range).is_none())
    {
        return Err(invalid());
    }

    let typmod = match tl[..] {
        [INTERVAL_FULL_RANGE] => -1,
        [range] => interval_typmod(INTERVAL_FULL_PRECISION, range),
        [_, precision] if precision < 0 => {
            return Err(ereport(
                ERRCODE_INVALID_PARAMETER_VALUE,
                format!("INTERVAL({precision}) precision must not be negative"),
            ))
        }
        [range, precision] => interval_typmod(precision.min(MAX_INTERVAL_PRECISION), range),
        _ => return Err(invalid()),
    };

    Ok(datum::int32(typmod))
}

/// `intervaltypmodout`: the text of the type modifier of an interval,
/// such as ` day to second(3)`.
fn intervaltypmodout(call: &Call<'_>) -> Result<Value> {
    let typmod = call.int32(0);
    if typmod < 0 {
        return Ok(datum::cstring(""));
    }

    let fields = interval_range(typmod);
    let precision = interval_precision(typmod);

    let fieldstr = match interval_fields(fields) {
        Some(IntervalFields::Year) => " year",
        Some(IntervalFields::Month) => " month",
        Some(IntervalFields::Day) => " day",
        Some(IntervalFields::Hour) => " hour",
        Some(IntervalFields::Minute) => " minute",
        Some(IntervalFields::Second) => " second",
        Some(IntervalFields::YearToMonth) => " year to month",
        Some(IntervalFields::DayToHour) => " day to hour",
        Some(IntervalFields::DayToMinute) => " day to minute",
        Some(IntervalFields::DayToSecond) => " day to second",
        Some(IntervalFields::HourToMinute) => " hour to minute",
        Some(IntervalFields::HourToSecond) => " hour to second",
        Some(IntervalFields::MinuteToSecond) => " minute to second",
        Some(IntervalFields::Full) => "",
        // An `elog` in C. It is an error and not a panic, because SQL can
        // call this function with each integer.
        None => {
            return Err(ereport(
                ERRCODE_INTERNAL_ERROR,
                format!("invalid INTERVAL typmod: 0x{typmod:x}"),
            ))
        }
    };

    Ok(datum::cstring(if precision != INTERVAL_FULL_PRECISION {
        format!("{fieldstr}({precision})")
    } else {
        fieldstr.to_string()
    }))
}

/// `interval_scale`: makes an interval fit a type modifier. The cast of an
/// `interval` to an interval with fields or a precision calls it.
fn interval_scale(call: &Call<'_>) -> Result<Value> {
    let mut result = get_interval(call.datum(0));
    adjust_interval_for_typmod(&mut result, call.int32(1))?;
    Ok(interval_datum(&result))
}

/// `make_interval`: the interval of years, months, weeks, days, hours,
/// minutes and seconds.
fn make_interval(call: &Call<'_>) -> Result<Value> {
    let years = call.int32(0);
    let months = call.int32(1);
    let weeks = call.int32(2);
    let days = call.int32(3);
    let hours = call.int32(4);
    let mins = call.int32(5);
    let secs = call.float8(6);

    // An argument that makes a field of the interval overflow is refused.
    if secs.is_infinite() || secs.is_nan() {
        return Err(interval_out_of_range());
    }

    let month = years
        .checked_mul(MONTHS_PER_YEAR)
        .and_then(|month| month.checked_add(months))
        .ok_or_else(interval_out_of_range)?;

    let day = weeks
        .checked_mul(DAYS_PER_WEEK)
        .and_then(|day| day.checked_add(days))
        .ok_or_else(interval_out_of_range)?;

    // This cannot overflow 64 bits.
    let time = i64::from(hours) * USECS_PER_HOUR + i64::from(mins) * USECS_PER_MINUTE;

    let secs = float8_mul(secs, USECS_PER_SEC as f64)?.round_ties_even();
    if !float8_fits_in_int64(secs) {
        return Err(interval_out_of_range());
    }
    let time = time
        .checked_add(secs as i64)
        .ok_or_else(interval_out_of_range)?;

    let result = Interval { time, day, month };
    if result.not_finite() {
        return Err(interval_out_of_range());
    }
    Ok(interval_datum(&result))
}

/// `now`: the time at which the transaction started.
fn now(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int64(call.session().transaction_timestamp()))
}

/// `statement_timestamp`: the time at which the statement started.
fn statement_timestamp(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int64(call.session().statement_timestamp()))
}

/// `clock_timestamp`: the time of the clock now.
fn clock_timestamp(call: &Call<'_>) -> Result<Value> {
    Ok(datum::int64(call.session().clock_timestamp()))
}

/// `timeofday`: the time of the clock as text, such as
/// `Sat Jan 01 00:00:00.000000 2000 UTC`.
fn timeofday(call: &Call<'_>) -> Result<Value> {
    // The seconds and the microseconds of `gettimeofday`.
    let now = call.session().clock_timestamp();
    let tv_sec = now.div_euclid(USECS_PER_SEC)
        + i64::from(POSTGRES_EPOCH_JDATE - UNIX_EPOCH_JDATE) * i64::from(SECS_PER_DAY);
    let tv_usec = now.rem_euclid(USECS_PER_SEC);

    let zone = call.session().time_zone();
    let (tm, offset) = pg_localtime(tv_sec, zone.zone());
    let wday = j2day(date2j(tm.tm_year, tm.tm_mon, tm.tm_mday));

    // "%a %b %d %H:%M:%S", then the microseconds, then "%Y %Z".
    let mut buf = String::with_capacity(40);
    let _ = write!(
        buf,
        "{} {} {:02} {:02}:{:02}:{:02}.{tv_usec:06} ",
        &DAYS[wday as usize][..3],
        MONTHS[(tm.tm_mon - 1) as usize],
        tm.tm_mday,
        tm.tm_hour,
        tm.tm_min,
        tm.tm_sec,
    );
    strftime_year(&mut buf, tm.tm_year);
    buf.push(' ');
    buf.push_str(offset);
    Ok(datum::text(buf))
}

/// `timestamptz_to_time_t`: the seconds since 1970-01-01 00:00:00 UTC of a
/// `timestamptz`.
pub(super) fn timestamptz_to_time_t(t: i64) -> i64 {
    t / USECS_PER_SEC + i64::from(POSTGRES_EPOCH_JDATE - UNIX_EPOCH_JDATE) * i64::from(SECS_PER_DAY)
}

/// `dt2time`: the hour, the minute, the second and the microsecond of a
/// number of microseconds.
pub(super) fn dt2time(jd: i64) -> (i32, i32, i32, Fsec) {
    let mut time = jd;
    // An hour that is not an `int` is cut to one, as in C.
    let hour = (time / USECS_PER_HOUR) as i32;
    time = time.wrapping_sub(i64::from(hour).wrapping_mul(USECS_PER_HOUR));
    let min = (time / USECS_PER_MINUTE) as i32;
    time = time.wrapping_sub(i64::from(min).wrapping_mul(USECS_PER_MINUTE));
    let sec = (time / USECS_PER_SEC) as i32;
    let fsec = time.wrapping_sub(i64::from(sec).wrapping_mul(USECS_PER_SEC)) as Fsec;
    (hour, min, sec, fsec)
}

/// `timestamp2tm` without a time zone (`tzp == NULL`): the fields of a
/// finite timestamp. None when the timestamp is out of range.
///
/// The year is the full year and the month is from 1, not as in C's
/// `struct tm`.
pub(super) fn timestamp2tm(dt: i64) -> Option<(PgTm, Fsec)> {
    let mut time = dt;
    let mut date = time / USECS_PER_DAY;
    if date != 0 {
        time -= date * USECS_PER_DAY;
    }
    if time < 0 {
        time += USECS_PER_DAY;
        date -= 1;
    }

    // From days since 2000-01-01 to a Julian date.
    date += i64::from(POSTGRES_EPOCH_JDATE);

    // The Julian day functions do not work for negative Julian days.
    if date < 0 || date > i64::from(i32::MAX) {
        return None;
    }

    let mut tm = PgTm::default();
    (tm.tm_year, tm.tm_mon, tm.tm_mday) = j2date(date as i32);
    let fsec;
    (tm.tm_hour, tm.tm_min, tm.tm_sec, fsec) = dt2time(time);
    tm.tm_isdst = -1;
    tm.tm_gmtoff = 0;
    Some((tm, fsec))
}

/// `timestamp2tm` with a time zone (`tzp != NULL`): the fields of a finite
/// `timestamptz` in the zone `attimezone`, the offset of the zone from UTC
/// at that instant in seconds, positive west of Greenwich, and the
/// abbreviation of the zone at that instant. None when the timestamp is
/// out of range.
pub(super) fn timestamp2tm_zone(dt: i64, attimezone: &Zone) -> Option<(PgTm, Fsec, i32, &str)> {
    // The same range as without a time zone.
    let (_, fsec) = timestamp2tm(dt)?;

    // To whole seconds since the epoch of Unix. The subtraction of the
    // microseconds makes the division round down.
    let utime = (dt - i64::from(fsec)) / USECS_PER_SEC
        + i64::from(POSTGRES_EPOCH_JDATE - UNIX_EPOCH_JDATE) * i64::from(SECS_PER_DAY);
    let (tm, abbreviation) = pg_localtime(utime, attimezone);
    let tz = -(tm.tm_gmtoff as i32);
    Some((tm, fsec, tz, abbreviation))
}

/// `tm2timestamp`: the timestamp of the fields `tm` and `fsec`. With `tzp`,
/// the fields are a local time with that offset from UTC in seconds,
/// positive west of Greenwich, and the result is a `timestamptz`. None
/// when the result is out of range.
pub(super) fn tm2timestamp(tm: &PgTm, fsec: Fsec, tzp: Option<i32>) -> Option<i64> {
    // The Julian day functions overflow for other dates.
    if !is_valid_julian(tm.tm_year, tm.tm_mon, tm.tm_mday) {
        return None;
    }

    let date =
        i64::from(date2j(tm.tm_year, tm.tm_mon, tm.tm_mday)) - i64::from(POSTGRES_EPOCH_JDATE);
    let time = time2t(tm.tm_hour, tm.tm_min, tm.tm_sec, fsec);

    let mut result = date.checked_mul(USECS_PER_DAY)?.checked_add(time)?;
    if let Some(tz) = tzp {
        result = dt2local(result, -tz);
    }

    // This finds a timestamp that is just out of range.
    is_valid_timestamp(result).then_some(result)
}

/// `interval2itm`: the fields of an interval. No field can overflow.
pub(super) fn interval2itm(span: Interval) -> PgItm {
    let mut itm = PgItm {
        tm_year: span.month / MONTHS_PER_YEAR,
        tm_mon: span.month % MONTHS_PER_YEAR,
        tm_mday: span.day,
        ..PgItm::default()
    };
    let mut time = span.time;

    let mut tfrac = time / USECS_PER_HOUR;
    time -= tfrac * USECS_PER_HOUR;
    itm.tm_hour = tfrac;
    tfrac = time / USECS_PER_MINUTE;
    time -= tfrac * USECS_PER_MINUTE;
    itm.tm_min = tfrac as i32;
    tfrac = time / USECS_PER_SEC;
    time -= tfrac * USECS_PER_SEC;
    itm.tm_sec = tfrac as i32;
    itm.tm_usec = time as i32;
    itm
}

/// `itm2interval`: the interval of the fields `itm`. None on overflow.
/// The result of a computation is finite, so an infinite result is an
/// overflow too.
fn itm2interval(itm: &PgItm) -> Option<Interval> {
    let total_months = i64::from(itm.tm_year) * i64::from(MONTHS_PER_YEAR) + i64::from(itm.tm_mon);
    let month = i32::try_from(total_months).ok()?;
    let time = itm
        .tm_hour
        .checked_mul(USECS_PER_HOUR)?
        .checked_add(i64::from(itm.tm_min) * USECS_PER_MINUTE)?
        .checked_add(i64::from(itm.tm_sec) * USECS_PER_SEC)?
        .checked_add(i64::from(itm.tm_usec))?;
    let span = Interval {
        time,
        day: itm.tm_mday,
        month,
    };
    (!span.not_finite()).then_some(span)
}

/// `itmin2interval`: the interval of the fields `itm_in` that the input
/// functions read. None on overflow.
///
/// An infinite result is not an overflow. A database of PostgreSQL before
/// version 17 can have a finite interval whose fields are all the least or
/// all the largest numbers. Such an interval becomes infinite here, so
/// that the dump of that database loads.
pub(super) fn itmin2interval(itm_in: &PgItmIn) -> Option<Interval> {
    let total_months =
        i64::from(itm_in.tm_year) * i64::from(MONTHS_PER_YEAR) + i64::from(itm_in.tm_mon);
    Some(Interval {
        time: itm_in.tm_usec,
        day: itm_in.tm_mday,
        month: i32::try_from(total_months).ok()?,
    })
}

fn timestamp_finite(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(!timestamp_not_finite(call.int64(0))))
}

fn interval_finite(call: &Call<'_>) -> Result<Value> {
    Ok(datum::bool(!get_interval(call.datum(0)).not_finite()))
}

/// `SetEpochTimestamp`: the timestamp 1970-01-01 00:00:00.
fn set_epoch_timestamp() -> i64 {
    -i64::from(POSTGRES_EPOCH_JDATE - UNIX_EPOCH_JDATE) * USECS_PER_DAY
}

/// `timestamp2timestamptz`: the instant of the local time `timestamp` in
/// the zone `session_timezone`, which is the zone of the session.
fn timestamp2timestamptz(timestamp: i64, session_timezone: &Zone) -> Result<i64> {
    match timestamp2timestamptz_opt_overflow(timestamp, session_timezone)? {
        (result, 0) => Ok(result),
        _ => Err(timestamp_out_of_range()),
    }
}

/// `timestamp2timestamptz_opt_overflow` with a place for the overflow:
/// the instant of the local time `timestamp` in the zone
/// `session_timezone`, and 0. When the instant is out of the range of
/// `timestamptz`, the result is an infinite timestamp and the sign of the
/// overflow, 1 or -1.
fn timestamp2timestamptz_opt_overflow(
    timestamp: i64,
    session_timezone: &Zone,
) -> Result<(i64, i32)> {
    if timestamp_not_finite(timestamp) {
        return Ok((timestamp, 0));
    }

    let (mut tm, _) = timestamp2tm(timestamp).ok_or_else(timestamp_out_of_range)?;
    let tz = determine_time_zone_offset(&mut tm, session_timezone);
    let result = dt2local(timestamp, -tz);
    Ok(if is_valid_timestamp(result) {
        (result, 0)
    } else if result < MIN_TIMESTAMP {
        (DT_NOBEGIN, -1)
    } else {
        (DT_NOEND, 1)
    })
}

/// `lookup_timezone`: the zone that the text `zone` names: a zone, an
/// abbreviation or a numeric offset.
fn lookup_timezone(zone: &str, session: &dyn Session) -> Result<PgTz> {
    decode_timezone_name_to_tz(text_to_cstring_buffer(zone, TZ_STRLEN_MAX + 1), session)
}

/// `timestamptz2timestamp`: the local time of the instant `timestamp` in
/// the zone `session_timezone`, which is the zone of the session.
pub(crate) fn timestamptz2timestamp(timestamp: i64, session_timezone: &Zone) -> Result<i64> {
    if timestamp_not_finite(timestamp) {
        return Ok(timestamp);
    }
    let (tm, fsec, ..) =
        timestamp2tm_zone(timestamp, session_timezone).ok_or_else(timestamp_out_of_range)?;
    tm2timestamp(&tm, fsec, None).ok_or_else(timestamp_out_of_range)
}

/// `dt2local`: moves a timestamp by a time zone offset in seconds.
fn dt2local(dt: i64, timezone: i32) -> i64 {
    dt.wrapping_sub(i64::from(timezone).wrapping_mul(USECS_PER_SEC))
}

/// `AdjustIntervalForTypmod`: makes an interval fit the fields and the
/// precision of the type modifier `typmod`.
fn adjust_interval_for_typmod(interval: &mut Interval, typmod: i32) -> Result<()> {
    const INTERVAL_SCALES: [i64; MAX_INTERVAL_PRECISION as usize + 1] =
        [1_000_000, 100_000, 10_000, 1000, 100, 10, 1];
    const INTERVAL_OFFSETS: [i64; MAX_INTERVAL_PRECISION as usize + 1] =
        [500_000, 50_000, 5000, 500, 50, 5, 0];

    // A type modifier does not change an infinite interval.
    if interval.not_finite() {
        return Ok(());
    }

    // -1 is no fields and no precision, as for all types.
    if typmod < 0 {
        return Ok(());
    }
    let range = interval_range(typmod);
    let precision = interval_precision(typmod);

    // The fields to the right of the last field of the type modifier
    // become zero. The fields to the left of it stay. So `INTERVAL YEAR TO
    // MONTH` and `INTERVAL MONTH` do the same thing.
    use IntervalFields::*;
    match interval_fields(range) {
        Some(Full) => {}
        Some(Year) => {
            interval.month = (interval.month / MONTHS_PER_YEAR) * MONTHS_PER_YEAR;
            interval.day = 0;
            interval.time = 0;
        }
        Some(Month | YearToMonth) => {
            interval.day = 0;
            interval.time = 0;
        }
        Some(Day) => interval.time = 0,
        Some(Hour | DayToHour) => {
            interval.time = (interval.time / USECS_PER_HOUR) * USECS_PER_HOUR;
        }
        Some(Minute | DayToMinute | HourToMinute) => {
            interval.time = (interval.time / USECS_PER_MINUTE) * USECS_PER_MINUTE;
        }
        // The fraction of a second is rounded below.
        Some(Second | DayToSecond | HourToSecond | MinuteToSecond) => {}
        // An `elog` in C. It is an error and not a panic, because SQL can
        // call `interval(interval, integer)` with each integer.
        None => {
            return Err(ereport(
                ERRCODE_INTERNAL_ERROR,
                format!("unrecognized interval typmod: {typmod}"),
            ))
        }
    }

    if precision != INTERVAL_FULL_PRECISION {
        if !(0..=MAX_INTERVAL_PRECISION).contains(&precision) {
            return Err(ereport(
                ERRCODE_INVALID_PARAMETER_VALUE,
                format!(
                    "interval({precision}) precision must be between 0 and {MAX_INTERVAL_PRECISION}"
                ),
            ));
        }
        let offset = INTERVAL_OFFSETS[precision as usize];
        let scale = INTERVAL_SCALES[precision as usize];
        let rounded = if interval.time >= 0 {
            interval.time.checked_add(offset)
        } else {
            interval.time.checked_sub(offset)
        }
        .ok_or_else(interval_out_of_range)?;
        interval.time = rounded - rounded % scale;
    }

    Ok(())
}

/// `parse_sane_timezone`: the offset from UTC, in seconds and positive
/// west of Greenwich, of the time zone `zone` at the local time `tm`.
/// `zone` is a numeric offset, an abbreviation or the name of a zone.
fn parse_sane_timezone(tm: &mut PgTm, zone: &str, call: &Call<'_>) -> Result<i32> {
    let tzname = text_to_cstring_buffer(zone, TZ_STRLEN_MAX + 1);

    // `pg_tzset` reads numbers that `DecodeTimezone` refuses. To refuse
    // them here also, a name must not start with a digit.
    if tzname.as_bytes().first().is_some_and(u8::is_ascii_digit) {
        return Err(Report::new(
            ERRCODE_INVALID_PARAMETER_VALUE,
            format!("invalid input syntax for type numeric time zone: \"{tzname}\""),
        )
        .hint("Numeric time zones must have \"-\" or \"+\" as first character.")
        .into());
    }

    // First a numeric offset. When `DecodeTimezone` does not know the
    // format, an abbreviation or a name.
    match decode_timezone(tzname) {
        Ok(tz) => Ok(tz),
        Err(DtErr::TzDispOverflow) => Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            format!("numeric time zone \"{tzname}\" out of range"),
        )),
        Err(DtErr::BadFormat) => Ok(match decode_timezone_name(tzname, call.session())? {
            TimezoneName::FixedOffset(val) => -val,
            TimezoneName::DynTz(tz) => {
                determine_time_zone_abbrev_offset(tm, tzname.as_bytes(), tz.zone())
            }
            TimezoneName::Zone(tz) => determine_time_zone_offset(tm, tz.zone()),
        }),
        Err(_) => Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            format!("time zone \"{tzname}\" not recognized"),
        )),
    }
}

/// `format_type_be(TIMESTAMPOID)`, for the messages of errors.
const TIMESTAMP_NAME: &str = "timestamp without time zone";
/// `format_type_be(TIMESTAMPTZOID)`.
const TIMESTAMPTZ_NAME: &str = "timestamp with time zone";
/// `format_type_be(INTERVALOID)`.
const INTERVAL_NAME: &str = "interval";

/// The error of a name that is not a unit of time.
fn unit_not_recognized(lowunits: &str, type_name: &str) -> turso_core::LimboError {
    ereport(
        ERRCODE_INVALID_PARAMETER_VALUE,
        format!("unit \"{lowunits}\" not recognized for type {type_name}"),
    )
}

/// The error of a unit of time that a function does not have for a type.
fn unit_not_supported(lowunits: &str, type_name: &str) -> turso_core::LimboError {
    ereport(
        ERRCODE_FEATURE_NOT_SUPPORTED,
        format!("unit \"{lowunits}\" not supported for type {type_name}"),
    )
}

/// `downcase_truncate_identifier` (scansup.c) without a warning: `ident`
/// with the ASCII letters in lowercase, cut to the longest name of an
/// identifier (`NAMEDATALEN - 1` bytes) between two characters. The names
/// of the units of time go through it.
pub(super) fn downcase_truncate_identifier(ident: &str) -> String {
    const NAMEDATALEN: usize = 64;
    let mut len = ident.len().min(NAMEDATALEN - 1);
    while !ident.is_char_boundary(len) {
        len -= 1;
    }
    ident[..len].to_ascii_lowercase()
}

/// `TZ_STRLEN_MAX`: the longest name of a time zone.
pub(super) const TZ_STRLEN_MAX: usize = 255;

/// `text_to_cstring_buffer`: the part of `text` that fits in a buffer of
/// `dst_len` bytes with its end byte. The cut is between two characters.
pub(super) fn text_to_cstring_buffer(text: &str, dst_len: usize) -> &str {
    let mut len = text.len().min(dst_len - 1);
    while !text.is_char_boundary(len) {
        len -= 1;
    }
    &text[..len]
}

/// The common code of `timestamp_in` and `timestamptz_in`: the timestamp
/// of the text `str`, before the type modifier.
fn any_timestamp_in(call: &Call<'_>, str: &str, datatype: &str, istz: bool) -> Result<i64> {
    let decoded = parse_date_time(str, MAXDATELEN + MAXDATEFIELDS, MAXDATEFIELDS)
        .and_then(|mut fields| decode_date_time(&mut fields, true, call.session()))
        .map_err(|dterr| date_time_parse_error(dterr, str, datatype))?;

    match decoded.dtype {
        DTK_DATE => {
            tm2timestamp(&decoded.tm, decoded.fsec, istz.then_some(decoded.tz)).ok_or_else(|| {
                ereport(
                    ERRCODE_DATETIME_VALUE_OUT_OF_RANGE,
                    format!("timestamp out of range: \"{str}\""),
                )
            })
        }
        DTK_EPOCH => Ok(set_epoch_timestamp()),
        DTK_LATE => Ok(DT_NOEND),
        DTK_EARLY => Ok(DT_NOBEGIN),
        dtype => panic!("unexpected dtype {dtype} while parsing {datatype} \"{str}\""),
    }
}

/// `anytimestamp_typmodin`: the type modifier of `timestamp(n)` or of
/// `timestamptz(n)` from the `cstring[]` argument of a `typmodin`
/// function.
fn anytimestamp_typmodin(istz: bool, call: &Call<'_>) -> Result<i32> {
    let tl = array_get_integer_typmods(getarg_arraytype(call, 0))?;

    // The grammar gives one modifier.
    let [typmod] = tl[..] else {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            "invalid type modifier",
        ));
    };

    anytimestamp_typmod_check(istz, typmod)
}

/// `anytimestamp_typmod_check`: the type modifier of the precision
/// `typmod`.
// FIXME(pg-warnings): for a precision above 6, PostgreSQL also raises the
// WARNING 22023 "TIMESTAMP(n) precision reduced to maximum allowed, 6"
// (with " WITH TIME ZONE" after "TIMESTAMP(n)" for `timestamptz`). A port
// can return only a value or an error. A way to raise a warning from a
// port replaces this.
fn anytimestamp_typmod_check(istz: bool, typmod: i32) -> Result<i32> {
    if typmod < 0 {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            format!(
                "TIMESTAMP({typmod}){} precision must not be negative",
                if istz { " WITH TIME ZONE" } else { "" }
            ),
        ));
    }
    Ok(typmod.min(MAX_TIMESTAMP_PRECISION))
}

/// `anytimestamp_typmodout`: the text of the type modifier of a
/// `timestamp` or a `timestamptz`.
fn anytimestamp_typmodout(istz: bool, typmod: i32) -> String {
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

/// The arguments of `make_timestamp` and `make_timestamptz`.
fn make_timestamp_of_args(call: &Call<'_>) -> Result<i64> {
    make_timestamp_internal(
        call.int32(0),
        call.int32(1),
        call.int32(2),
        call.int32(3),
        call.int32(4),
        call.float8(5),
    )
}

/// `make_timestamp_internal`: the timestamp of the fields.
fn make_timestamp_internal(
    year: i32,
    month: i32,
    day: i32,
    hour: i32,
    min: i32,
    sec: f64,
) -> Result<i64> {
    let mut tm = PgTm {
        tm_year: year,
        tm_mon: month,
        tm_mday: day,
        ..PgTm::default()
    };

    // A negative year is a year BC.
    let mut bc = false;
    if tm.tm_year < 0 {
        bc = true;
        tm.tm_year = tm.tm_year.wrapping_neg();
    }

    if validate_date(DTK_DATE_M, false, false, bc, &mut tm).is_err() {
        return Err(ereport(
            ERRCODE_DATETIME_FIELD_OVERFLOW,
            format!("date field value out of range: {year}-{month:02}-{day:02}"),
        ));
    }

    if !is_valid_julian(tm.tm_year, tm.tm_mon, tm.tm_mday) {
        return Err(ereport(
            ERRCODE_DATETIME_VALUE_OUT_OF_RANGE,
            format!("date out of range: {year}-{month:02}-{day:02}"),
        ));
    }

    let date =
        i64::from(date2j(tm.tm_year, tm.tm_mon, tm.tm_mday)) - i64::from(POSTGRES_EPOCH_JDATE);

    if crate::functions::date::float_time_overflows(hour, min, sec) {
        return Err(ereport(
            ERRCODE_DATETIME_FIELD_OVERFLOW,
            format!(
                "time field value out of range: {hour}:{min:02}:{}",
                fmt_02g(sec)
            ),
        ));
    }

    // As `tm2time` of `date.c` does.
    let time = i64::from((hour * MINS_PER_HOUR + min) * SECS_PER_MINUTE) * USECS_PER_SEC
        + (sec * USECS_PER_SEC as f64).round_ties_even() as i64;

    date.checked_mul(USECS_PER_DAY)
        .and_then(|result| result.checked_add(time))
        // This finds a timestamp that is just out of range.
        .filter(|result| is_valid_timestamp(*result))
        .ok_or_else(|| {
            ereport(
                ERRCODE_DATETIME_VALUE_OUT_OF_RANGE,
                format!(
                    "timestamp out of range: {year}-{month:02}-{day:02} {hour}:{min:02}:{}",
                    fmt_02g(sec)
                ),
            )
        })
}

/// `EncodeSpecialInterval`: the text of an infinite interval.
fn encode_special_interval(interval: &Interval) -> &'static str {
    if interval.is_nobegin() {
        EARLY
    } else if interval.is_noend() {
        LATE
    } else {
        panic!("invalid argument for EncodeSpecialInterval")
    }
}

/// The sets of fields that the type modifier of an interval can have.
#[derive(Clone, Copy, PartialEq, Eq)]
enum IntervalFields {
    Year,
    Month,
    Day,
    Hour,
    Minute,
    Second,
    YearToMonth,
    DayToHour,
    DayToMinute,
    DayToSecond,
    HourToMinute,
    HourToSecond,
    MinuteToSecond,
    Full,
}

/// The set of fields of the range `range` of a type modifier. None when
/// the range is not one that the grammar makes.
fn interval_fields(range: i32) -> Option<IntervalFields> {
    const Y: i32 = interval_mask(YEAR);
    const MO: i32 = interval_mask(MONTH);
    const D: i32 = interval_mask(DAY);
    const H: i32 = interval_mask(HOUR);
    const MI: i32 = interval_mask(MINUTE);
    const S: i32 = interval_mask(SECOND);
    const Y_MO: i32 = Y | MO;
    const D_H: i32 = D | H;
    const D_MI: i32 = D | H | MI;
    const D_S: i32 = D | H | MI | S;
    const H_MI: i32 = H | MI;
    const H_S: i32 = H | MI | S;
    const MI_S: i32 = MI | S;
    Some(match range {
        Y => IntervalFields::Year,
        MO => IntervalFields::Month,
        D => IntervalFields::Day,
        H => IntervalFields::Hour,
        MI => IntervalFields::Minute,
        S => IntervalFields::Second,
        Y_MO => IntervalFields::YearToMonth,
        D_H => IntervalFields::DayToHour,
        D_MI => IntervalFields::DayToMinute,
        D_S => IntervalFields::DayToSecond,
        H_MI => IntervalFields::HourToMinute,
        H_S => IntervalFields::HourToSecond,
        MI_S => IntervalFields::MinuteToSecond,
        INTERVAL_FULL_RANGE => IntervalFields::Full,
        _ => return None,
    })
}

/// `pg_localtime`: the fields of the instant `utime`, in seconds since
/// 1970-01-01 00:00:00 UTC, in the zone `tz`, and the abbreviation of the
/// zone at that instant. The year is the full year and the month is from
/// 1. `tm_wday` and `tm_yday` are not set.
fn pg_localtime(utime: i64, tz: &Zone) -> (PgTm, &str) {
    let offset = tz.offset_at(utime);
    let local = utime + i64::from(offset.utc_offset);
    let days = local.div_euclid(i64::from(SECS_PER_DAY));
    let rem = local.rem_euclid(i64::from(SECS_PER_DAY)) as i32;
    let (year, month, day) = civil_from_days(days);
    let tm = PgTm {
        tm_year: year,
        tm_mon: month,
        tm_mday: day,
        tm_hour: rem / SECS_PER_HOUR,
        tm_min: rem % SECS_PER_HOUR / SECS_PER_MINUTE,
        tm_sec: rem % SECS_PER_MINUTE,
        tm_isdst: i32::from(offset.is_dst),
        tm_gmtoff: i64::from(offset.utc_offset),
        ..PgTm::default()
    };
    (tm, offset.abbreviation)
}

/// The year, the month and the day of a number of days since 1970-01-01,
/// in the Gregorian calendar. `j2date` does not do this job, because the
/// local date of the first timestamps is before the Julian day 0.
fn civil_from_days(days: i64) -> (i32, i32, i32) {
    // The eras of 400 years start on March 1, so that the leap day is the
    // last day of a year.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    (year as i32, month as i32, day as i32)
}

/// `%Y` of `pg_strftime`: the year `year`.
fn strftime_year(buf: &mut String, year: i32) {
    let mut trail = year % 100;
    let mut lead = year / 100;
    if trail < 0 && lead > 0 {
        trail += 100;
        lead -= 1;
    } else if lead < 0 && trail > 0 {
        trail -= 100;
        lead += 1;
    }
    if lead == 0 && trail < 0 {
        buf.push_str("-0");
    } else {
        let _ = write!(buf, "{lead:02}");
    }
    let _ = write!(buf, "{:02}", trail.abs());
}

/// `time2t`: the microseconds of the fields of a time.
fn time2t(hour: i32, min: i32, sec: i32, fsec: Fsec) -> i64 {
    // The first sums are sums of `int` in C, which wrap.
    i64::from(
        hour.wrapping_mul(MINS_PER_HOUR)
            .wrapping_add(min)
            .wrapping_mul(SECS_PER_MINUTE)
            .wrapping_add(sec),
    ) * USECS_PER_SEC
        + i64::from(fsec)
}

/// `pq_getmsgint64` of `pqformat.c`: reads an `int64` of the binary form
/// at `cursor`.
pub(super) fn pq_getmsgint64(buf: &[u8], cursor: &mut usize) -> Result<i64> {
    Ok(i64::from_be_bytes(pq_copymsgbytes(buf, cursor)?))
}

/// `pq_getmsgint` of `pqformat.c` for 4 bytes.
pub(super) fn pq_getmsgint32(buf: &[u8], cursor: &mut usize) -> Result<i32> {
    Ok(i32::from_be_bytes(pq_copymsgbytes(buf, cursor)?))
}

/// `pq_copymsgbytes` of `pqformat.c`: the next `N` bytes of the binary
/// form.
fn pq_copymsgbytes<const N: usize>(buf: &[u8], cursor: &mut usize) -> Result<[u8; N]> {
    let bytes = buf
        .get(*cursor..)
        .and_then(|rest| rest.first_chunk::<N>())
        .ok_or_else(|| {
            ereport(
                ERRCODE_PROTOCOL_VIOLATION,
                "insufficient data left in message",
            )
        })?;
    *cursor += N;
    Ok(*bytes)
}

/// `float8_mul` of `float.h`: a product, with PostgreSQL's errors for an
/// overflow and an underflow.
fn float8_mul(val1: f64, val2: f64) -> Result<f64> {
    let result = val1 * val2;
    if result.is_infinite() && !val1.is_infinite() && !val2.is_infinite() {
        return Err(ereport(
            ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
            "value out of range: overflow",
        ));
    }
    if result == 0.0 && val1 != 0.0 && val2 != 0.0 {
        return Err(ereport(
            ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE,
            "value out of range: underflow",
        ));
    }
    Ok(result)
}

/// `FLOAT8_FITS_IN_INT64`: whether a `double` without a fraction is an
/// `int64`.
fn float8_fits_in_int64(num: f64) -> bool {
    num >= i64::MIN as f64 && num < -(i64::MIN as f64)
}

/// `%02g` of `printf`: [fmt_g] in at least two characters, with zeros
/// after the sign.
pub(super) fn fmt_02g(value: f64) -> String {
    let text = fmt_g(value);
    if text.len() >= 2 || !value.is_finite() {
        return text;
    }
    format!("0{text}")
}

/// `%g` of `printf`: a `double` with at most 6 significant digits, in the
/// shorter of the fixed and the scientific notation, without zeros at the
/// end.
fn fmt_g(value: f64) -> String {
    const PRECISION: i32 = 6;
    // The words of PostgreSQL's own `snprintf`, not those of the C library.
    // Its NaN has no sign.
    if value.is_nan() {
        return "NaN".to_string();
    }
    if value.is_infinite() {
        return if value < 0.0 { "-Infinity" } else { "Infinity" }.to_string();
    }
    if value == 0.0 {
        return if value.is_sign_negative() { "-0" } else { "0" }.to_string();
    }

    // The exponent of the value after it is rounded to the digits.
    let scientific = format!("{:.*e}", (PRECISION - 1) as usize, value);
    let (mantissa, exponent) = scientific
        .split_once('e')
        .expect("the scientific notation has an exponent");
    let exponent: i32 = exponent.parse().expect("the exponent is a number");

    let strip = |digits: &str| -> String {
        if digits.contains('.') {
            digits
                .trim_end_matches('0')
                .trim_end_matches('.')
                .to_string()
        } else {
            digits.to_string()
        }
    };

    if !(-4..PRECISION).contains(&exponent) {
        let sign = if exponent < 0 { '-' } else { '+' };
        format!("{}e{sign}{:02}", strip(mantissa), exponent.abs())
    } else {
        strip(&format!(
            "{:.*}",
            (PRECISION - 1 - exponent) as usize,
            value
        ))
    }
}

#[cfg(test)]
pub(super) mod cases;
#[cfg(test)]
pub(super) mod tests;
