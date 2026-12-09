//! PostgreSQL's arithmetic on intervals, ported from timestamp.c: sums,
//! differences, products with a float, justifying, and adding an interval
//! to a date or a timestamp.

use super::super::arithmetic::{
    date_to_timestamp, is_infinite_timestamp, timestamp_out_of_range, timestamp_plus_interval,
};
use super::super::calendar::{
    days_in_month, is_valid_timestamp, timestamp_to_tm, HOURS_PER_DAY, SECS_PER_MINUTE,
    USECS_PER_DAY, USECS_PER_HOUR, USECS_PER_MINUTE, USECS_PER_SEC,
};
use super::output::Fields;
use super::Interval;
use crate::error::sqlstate_error;
use turso_core::Result;
use turso_pg_parser::datetime_unit::DatetimeUnit;
use turso_pg_parser::sqlstate::{
    SQLSTATE_DATETIME_FIELD_OVERFLOW, SQLSTATE_DIVISION_BY_ZERO, SQLSTATE_FEATURE_NOT_SUPPORTED,
};

pub(super) const DAYS_PER_MONTH: i32 = 30;
const SECS_PER_DAY: f64 = 86_400.0;
const MICROSECONDS_PER_SECOND: f64 = 1_000_000.0;

pub(crate) fn interval_out_of_range() -> turso_core::LimboError {
    sqlstate_error(
        SQLSTATE_DATETIME_FIELD_OVERFLOW,
        "interval out of range",
        None,
    )
}

/// Fails with "interval out of range" when `interval` is not finite: the
/// result of a computation on finite intervals must not be.
fn finite(interval: Interval) -> Result<Interval> {
    if interval.is_finite() {
        Ok(interval)
    } else {
        Err(interval_out_of_range())
    }
}

/// `interval_um`.
pub(crate) fn interval_negate(interval: Interval) -> Result<Interval> {
    if interval.is_nobegin() {
        return Ok(Interval::NOEND);
    }
    if interval.is_noend() {
        return Ok(Interval::NOBEGIN);
    }
    finite(Interval {
        month: 0i32
            .checked_sub(interval.month)
            .ok_or_else(interval_out_of_range)?,
        day: 0i32
            .checked_sub(interval.day)
            .ok_or_else(interval_out_of_range)?,
        time: 0i64
            .checked_sub(interval.time)
            .ok_or_else(interval_out_of_range)?,
    })
}

/// `interval_pl`.
pub(crate) fn interval_plus(left: Interval, right: Interval) -> Result<Interval> {
    if left.is_nobegin() {
        return if right.is_noend() {
            Err(interval_out_of_range())
        } else {
            Ok(Interval::NOBEGIN)
        };
    }
    if left.is_noend() {
        return if right.is_nobegin() {
            Err(interval_out_of_range())
        } else {
            Ok(Interval::NOEND)
        };
    }
    if !right.is_finite() {
        return Ok(right);
    }
    finite(Interval {
        month: left
            .month
            .checked_add(right.month)
            .ok_or_else(interval_out_of_range)?,
        day: left
            .day
            .checked_add(right.day)
            .ok_or_else(interval_out_of_range)?,
        time: left
            .time
            .checked_add(right.time)
            .ok_or_else(interval_out_of_range)?,
    })
}

/// `interval_mi`.
pub(crate) fn interval_minus(left: Interval, right: Interval) -> Result<Interval> {
    if left.is_nobegin() {
        return if right.is_nobegin() {
            Err(interval_out_of_range())
        } else {
            Ok(Interval::NOBEGIN)
        };
    }
    if left.is_noend() {
        return if right.is_noend() {
            Err(interval_out_of_range())
        } else {
            Ok(Interval::NOEND)
        };
    }
    if right.is_nobegin() {
        return Ok(Interval::NOEND);
    }
    if right.is_noend() {
        return Ok(Interval::NOBEGIN);
    }
    finite(Interval {
        month: left
            .month
            .checked_sub(right.month)
            .ok_or_else(interval_out_of_range)?,
        day: left
            .day
            .checked_sub(right.day)
            .ok_or_else(interval_out_of_range)?,
        time: left
            .time
            .checked_sub(right.time)
            .ok_or_else(interval_out_of_range)?,
    })
}

fn fits_in_i32(value: f64) -> bool {
    value >= f64::from(i32::MIN) && value < -f64::from(i32::MIN)
}

fn fits_in_i64(value: f64) -> bool {
    value >= i64::MIN as f64 && value < -(i64::MIN as f64)
}

/// `TSROUND`: the value rounded to a microsecond.
fn round_to_microsecond(value: f64) -> f64 {
    (value * MICROSECONDS_PER_SECOND).round_ties_even() / MICROSECONDS_PER_SECOND
}

/// `interval_mul`.
pub(crate) fn interval_multiply(span: Interval, factor: f64) -> Result<Interval> {
    if factor.is_nan() {
        return Err(interval_out_of_range());
    }
    if !span.is_finite() {
        if factor == 0.0 {
            return Err(interval_out_of_range());
        }
        return if factor < 0.0 {
            interval_negate(span)
        } else {
            Ok(span)
        };
    }
    if factor.is_infinite() {
        let sign = span.sign();
        if sign.is_eq() {
            return Err(interval_out_of_range());
        }
        let negative = (factor < 0.0) != sign.is_lt();
        return Ok(if negative {
            Interval::NOBEGIN
        } else {
            Interval::NOEND
        });
    }
    scale(span, |value| value * factor, |time| time * factor)
}

/// `interval_div`.
pub(crate) fn interval_divide(span: Interval, factor: f64) -> Result<Interval> {
    if factor == 0.0 {
        return Err(sqlstate_error(
            SQLSTATE_DIVISION_BY_ZERO,
            "division by zero",
            None,
        ));
    }
    if factor.is_nan() {
        return Err(interval_out_of_range());
    }
    if !span.is_finite() {
        if factor.is_infinite() {
            return Err(interval_out_of_range());
        }
        return if factor < 0.0 {
            interval_negate(span)
        } else {
            Ok(span)
        };
    }
    scale(span, |value| value / factor, |time| time / factor)
}

/// What `interval_mul` and `interval_div` share: the months and days are
/// scaled, and the fraction of a month goes down to days and the fraction of a
/// day to microseconds. `by_factor` applies the factor to a number of months,
/// days or microseconds.
fn scale(
    span: Interval,
    by_factor: impl Fn(f64) -> f64,
    time_by_factor: impl Fn(f64) -> f64,
) -> Result<Interval> {
    let out_of_range = interval_out_of_range;
    let months = by_factor(f64::from(span.month));
    if months.is_nan() || !fits_in_i32(months) {
        return Err(out_of_range());
    }
    let month = months as i32;
    let days = by_factor(f64::from(span.day));
    if days.is_nan() || !fits_in_i32(days) {
        return Err(out_of_range());
    }
    let mut day = days as i32;
    let month_remainder_days =
        round_to_microsecond((months - f64::from(month)) * f64::from(DAYS_PER_MONTH));
    let mut sec_remainder = round_to_microsecond(
        (days - f64::from(day) + month_remainder_days - f64::from(month_remainder_days as i32))
            * SECS_PER_DAY,
    );
    if sec_remainder.abs() >= SECS_PER_DAY {
        day = day
            .checked_add((sec_remainder / SECS_PER_DAY) as i32)
            .ok_or_else(out_of_range)?;
        sec_remainder -= f64::from((sec_remainder / SECS_PER_DAY) as i32) * SECS_PER_DAY;
    }
    day = day
        .checked_add(month_remainder_days as i32)
        .ok_or_else(out_of_range)?;
    let time = (time_by_factor(span.time as f64) + sec_remainder * MICROSECONDS_PER_SECOND)
        .round_ties_even();
    if time.is_nan() || !fits_in_i64(time) {
        return Err(out_of_range());
    }
    finite(Interval {
        month,
        day,
        time: time as i64,
    })
}

/// `interval_justify_hours`: whole days of the time go to the days.
pub(crate) fn interval_justify_hours(span: Interval) -> Result<Interval> {
    if !span.is_finite() {
        return Ok(span);
    }
    let mut result = span;
    let whole_days = result.time / USECS_PER_DAY;
    result.time -= whole_days * USECS_PER_DAY;
    result.day = result
        .day
        .checked_add(i32::try_from(whole_days).map_err(|_| interval_out_of_range())?)
        .ok_or_else(interval_out_of_range)?;
    if result.day > 0 && result.time < 0 {
        result.time += USECS_PER_DAY;
        result.day -= 1;
    } else if result.day < 0 && result.time > 0 {
        result.time -= USECS_PER_DAY;
        result.day += 1;
    }
    Ok(result)
}

/// `interval_justify_days`: whole months of 30 days go to the months.
pub(crate) fn interval_justify_days(span: Interval) -> Result<Interval> {
    if !span.is_finite() {
        return Ok(span);
    }
    let mut result = span;
    let whole_months = result.day / DAYS_PER_MONTH;
    result.day -= whole_months * DAYS_PER_MONTH;
    result.month = result
        .month
        .checked_add(whole_months)
        .ok_or_else(interval_out_of_range)?;
    if result.month > 0 && result.day < 0 {
        result.day += DAYS_PER_MONTH;
        result.month -= 1;
    } else if result.month < 0 && result.day > 0 {
        result.day -= DAYS_PER_MONTH;
        result.month += 1;
    }
    Ok(result)
}

/// `interval_justify_interval`: the months, days and time within their
/// customary bounds, all of one sign.
pub(crate) fn interval_justify_interval(span: Interval) -> Result<Interval> {
    if !span.is_finite() {
        return Ok(span);
    }
    let mut result = span;
    if (result.day > 0 && result.time > 0) || (result.day < 0 && result.time < 0) {
        let whole_months = result.day / DAYS_PER_MONTH;
        result.day -= whole_months * DAYS_PER_MONTH;
        result.month = result
            .month
            .checked_add(whole_months)
            .ok_or_else(interval_out_of_range)?;
    }
    let whole_days = result.time / USECS_PER_DAY;
    result.time -= whole_days * USECS_PER_DAY;
    result.day += i32::try_from(whole_days).map_err(|_| interval_out_of_range())?;
    let whole_months = result.day / DAYS_PER_MONTH;
    result.day -= whole_months * DAYS_PER_MONTH;
    result.month = result
        .month
        .checked_add(whole_months)
        .ok_or_else(interval_out_of_range)?;
    if result.month > 0 && (result.day < 0 || (result.day == 0 && result.time < 0)) {
        result.day += DAYS_PER_MONTH;
        result.month -= 1;
    } else if result.month < 0 && (result.day > 0 || (result.day == 0 && result.time > 0)) {
        result.day -= DAYS_PER_MONTH;
        result.month += 1;
    }
    if result.day > 0 && result.time < 0 {
        result.time += USECS_PER_DAY;
        result.day -= 1;
    } else if result.day < 0 && result.time > 0 {
        result.time -= USECS_PER_DAY;
        result.day += 1;
    }
    Ok(result)
}

/// `timestamp_mi` and `timestamptz_mi`: the difference of two timestamps, with
/// the whole days of the time moved to the days.
pub(crate) fn interval_difference(first: i64, second: i64) -> Result<Interval> {
    let nobegin = |timestamp: i64| timestamp == i64::MIN;
    let noend = |timestamp: i64| timestamp == i64::MAX;
    if is_infinite_timestamp(first) || is_infinite_timestamp(second) {
        if nobegin(first) {
            return if nobegin(second) {
                Err(interval_out_of_range())
            } else {
                Ok(Interval::NOBEGIN)
            };
        }
        if noend(first) {
            return if noend(second) {
                Err(interval_out_of_range())
            } else {
                Ok(Interval::NOEND)
            };
        }
        return Ok(if nobegin(second) {
            Interval::NOEND
        } else {
            Interval::NOBEGIN
        });
    }
    let time = first
        .checked_sub(second)
        .ok_or_else(interval_out_of_range)?;
    interval_justify_hours(Interval {
        month: 0,
        day: 0,
        time,
    })
}

/// `timestamp_pl_interval` and `timestamptz_pl_interval` in the time zone UTC.
pub(crate) fn timestamp_plus_interval_of(timestamp: i64, span: Interval) -> Result<i64> {
    if span.is_nobegin() {
        return if timestamp == i64::MAX {
            Err(timestamp_out_of_range())
        } else {
            Ok(i64::MIN)
        };
    }
    if span.is_noend() {
        return if timestamp == i64::MIN {
            Err(timestamp_out_of_range())
        } else {
            Ok(i64::MAX)
        };
    }
    timestamp_plus_interval(
        timestamp,
        i64::from(span.month),
        i64::from(span.day),
        span.time,
    )
}

/// `timestamp_mi_interval` and `timestamptz_mi_interval`.
pub(crate) fn timestamp_minus_interval(timestamp: i64, span: Interval) -> Result<i64> {
    timestamp_plus_interval_of(timestamp, interval_negate(span)?)
}

/// `date_pl_interval`: the date as a timestamp, plus the interval.
pub(crate) fn date_plus_interval(days: i32, span: Interval) -> Result<i64> {
    timestamp_plus_interval_of(date_to_timestamp(days)?, span)
}

/// `date_mi_interval`.
pub(crate) fn date_minus_interval(days: i32, span: Interval) -> Result<i64> {
    timestamp_minus_interval(date_to_timestamp(days)?, span)
}

/// `make_interval`: an interval from years, months, weeks, days, hours,
/// minutes and seconds.
pub(crate) fn make_interval(
    years: i32,
    months: i32,
    weeks: i32,
    days: i32,
    hours: i32,
    mins: i32,
    secs: f64,
) -> Result<Interval> {
    if secs.is_nan() {
        return Err(interval_out_of_range());
    }
    if secs.is_infinite() {
        return Err(interval_out_of_range());
    }
    let month = years
        .checked_mul(12)
        .and_then(|months_of_years| months_of_years.checked_add(months))
        .ok_or_else(interval_out_of_range)?;
    let day = weeks
        .checked_mul(7)
        .and_then(|days_of_weeks| days_of_weeks.checked_add(days))
        .ok_or_else(interval_out_of_range)?;
    let micros = secs * MICROSECONDS_PER_SECOND;
    let time = i64::from(hours)
        .checked_mul(3_600_000_000)
        .and_then(|time| time.checked_add(i64::from(mins) * 60_000_000))
        .ok_or_else(interval_out_of_range)?;
    if !fits_in_i64(micros.round_ties_even()) {
        return Err(interval_out_of_range());
    }
    let time = time
        .checked_add(micros.round_ties_even() as i64)
        .ok_or_else(interval_out_of_range)?;
    finite(Interval { month, day, time })
}

/// `timestamp_age` and `timestamptz_age`: the difference of two timestamps in
/// years, months, days and time, borrowing the length of a month from the
/// calendar.
pub(crate) fn timestamp_age(first: i64, second: i64) -> Result<Interval> {
    if first == i64::MIN {
        return if second == i64::MIN {
            Err(interval_out_of_range())
        } else {
            Ok(Interval::NOBEGIN)
        };
    }
    if first == i64::MAX {
        return if second == i64::MAX {
            Err(interval_out_of_range())
        } else {
            Ok(Interval::NOEND)
        };
    }
    if second == i64::MIN {
        return Ok(Interval::NOEND);
    }
    if second == i64::MAX {
        return Ok(Interval::NOBEGIN);
    }
    let (tm1, fsec1) = timestamp_to_tm(first).ok_or_else(timestamp_out_of_range)?;
    let (tm2, fsec2) = timestamp_to_tm(second).ok_or_else(timestamp_out_of_range)?;
    let flipped = first < second;
    let sign = if flipped { -1 } else { 1 };
    let mut usec = sign * (fsec1 - fsec2);
    let mut sec = sign * (tm1.sec - tm2.sec);
    let mut min = sign * (tm1.min - tm2.min);
    let mut hour = sign * (tm1.hour - tm2.hour);
    let mut mday = sign * (tm1.mday - tm2.mday);
    let mut mon = sign * (tm1.mon - tm2.mon);
    let mut year = sign * (tm1.year - tm2.year);
    while usec < 0 {
        usec += USECS_PER_SEC as i32;
        sec -= 1;
    }
    while sec < 0 {
        sec += SECS_PER_MINUTE;
        min -= 1;
    }
    while min < 0 {
        min += 60;
        hour -= 1;
    }
    while hour < 0 {
        hour += HOURS_PER_DAY;
        mday -= 1;
    }
    while mday < 0 {
        let month_of = if flipped { &tm1 } else { &tm2 };
        mday += days_in_month(month_of.year, month_of.mon);
        mon -= 1;
    }
    while mon < 0 {
        mon += 12;
        year -= 1;
    }
    let total_months = i64::from(sign) * (i64::from(year) * 12 + i64::from(mon));
    let time = i64::from(sign)
        * (i64::from(hour) * USECS_PER_HOUR
            + i64::from(min) * USECS_PER_MINUTE
            + i64::from(sec) * USECS_PER_SEC
            + i64::from(usec));
    finite(Interval {
        month: i32::try_from(total_months).map_err(|_| interval_out_of_range())?,
        day: sign * mday,
        time,
    })
}

fn infinite_interval_with_time(message: &str) -> turso_core::LimboError {
    sqlstate_error(SQLSTATE_DATETIME_FIELD_OVERFLOW, message, None)
}

/// The time of day of `time` plus `micros`, wrapped into a day.
fn wrap_time(time: i64, micros: i64) -> i64 {
    let sum = time.wrapping_add(micros);
    let wrapped = sum - sum / USECS_PER_DAY * USECS_PER_DAY;
    if wrapped < 0 {
        wrapped + USECS_PER_DAY
    } else {
        wrapped
    }
}

/// `time_pl_interval`.
pub(crate) fn time_plus_interval(time: i64, span: Interval) -> Result<i64> {
    if !span.is_finite() {
        return Err(infinite_interval_with_time(
            "cannot add infinite interval to time",
        ));
    }
    Ok(wrap_time(time, span.time))
}

/// `time_mi_interval`.
pub(crate) fn time_minus_interval(time: i64, span: Interval) -> Result<i64> {
    if !span.is_finite() {
        return Err(infinite_interval_with_time(
            "cannot subtract infinite interval from time",
        ));
    }
    Ok(wrap_time(time, span.time.wrapping_neg()))
}

/// `time_mi_time`.
pub(crate) fn time_difference(first: i64, second: i64) -> Result<Interval> {
    Ok(Interval {
        month: 0,
        day: 0,
        time: first
            .checked_sub(second)
            .ok_or_else(interval_out_of_range)?,
    })
}

/// `time_interval`: the interval of the time since midnight.
pub(crate) fn time_to_interval(time: i64) -> Interval {
    Interval {
        month: 0,
        day: 0,
        time,
    }
}

/// `interval_time`: the fraction of a day of the interval, as a time.
pub(crate) fn interval_to_time(span: Interval) -> Result<i64> {
    if !span.is_finite() {
        return Err(infinite_interval_with_time(
            "cannot convert infinite interval to time",
        ));
    }
    Ok(span.time.rem_euclid(USECS_PER_DAY))
}

/// `datetime_timestamp`: the date at midnight plus the time.
pub(crate) fn date_plus_time(days: i32, time: i64) -> Result<i64> {
    let midnight = date_to_timestamp(days)?;
    if is_infinite_timestamp(midnight) {
        return Ok(midnight);
    }
    midnight
        .checked_add(time)
        .filter(|timestamp| is_valid_timestamp(*timestamp))
        .ok_or_else(timestamp_out_of_range)
}

/// `interval_trunc`: the interval cut down to `unit`. `name` is the unit as
/// the statement wrote it, for the error of a unit that an interval cannot be
/// cut to.
pub(crate) fn interval_truncate(
    unit: DatetimeUnit,
    name: &str,
    span: Interval,
) -> Result<Interval> {
    use DatetimeUnit::*;
    let unsupported = || {
        sqlstate_error(
            SQLSTATE_FEATURE_NOT_SUPPORTED,
            format!("unit \"{name}\" not supported for type interval"),
            (unit == Week).then(|| "Months usually have fractional weeks.".to_string()),
        )
    };
    // The units that cut the fields below them, from the largest to the
    // smallest: each one also does the cuts of the units after it.
    const CUTS: [DatetimeUnit; 10] = [
        Millennium, Century, Decade, Year, Quarter, Month, Day, Hour, Minute, Second,
    ];
    let start = CUTS.iter().position(|cut| *cut == unit);
    if !matches!(unit, Millisecond | Microsecond) && start.is_none() {
        return Err(unsupported());
    }
    if !span.is_finite() {
        return Ok(span);
    }
    let mut fields = Fields::of(span);
    for (index, cut) in CUTS.iter().enumerate() {
        if start.is_none_or(|start| index < start) {
            continue;
        }
        match cut {
            Millennium => fields.year = fields.year / 1000 * 1000,
            Century => fields.year = fields.year / 100 * 100,
            Decade => fields.year = fields.year / 10 * 10,
            Year => fields.mon = 0,
            Quarter => fields.mon = 3 * (fields.mon / 3),
            Month => fields.mday = 0,
            Day => fields.hour = 0,
            Hour => fields.min = 0,
            Minute => fields.sec = 0,
            _ => fields.usec = 0,
        }
    }
    if unit == Millisecond {
        fields.usec = fields.usec / 1000 * 1000;
    }
    let months = i64::from(fields.year) * 12 + i64::from(fields.mon);
    let time = fields
        .hour
        .checked_mul(USECS_PER_HOUR)
        .and_then(|time| time.checked_add(i64::from(fields.min) * USECS_PER_MINUTE))
        .and_then(|time| time.checked_add(i64::from(fields.sec) * USECS_PER_SEC))
        .and_then(|time| time.checked_add(i64::from(fields.usec)))
        .ok_or_else(interval_out_of_range)?;
    finite(Interval {
        month: i32::try_from(months).map_err(|_| interval_out_of_range())?,
        day: fields.mday,
        time,
    })
}
