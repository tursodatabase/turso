//! What PostgreSQL computes with dates and timestamps: the conversions between
//! them, adding days and intervals, and truncation. The functions take and
//! give the stored forms.

use super::calendar::{
    date2j, days_in_month, is_valid_date, is_valid_timestamp, j2date, timestamp_to_tm,
    tm_to_timestamp, Tm, DATE_NOBEGIN, DATE_NOEND, POSTGRES_EPOCH_JDATE, TIMESTAMP_END_JULIAN,
    TIMESTAMP_NOBEGIN, TIMESTAMP_NOEND, UNIX_EPOCH_JDATE, USECS_PER_DAY, USECS_PER_SEC,
};
use crate::error::sqlstate_error;
use turso_core::{LimboError, Result};
use turso_pg_parser::datetime_unit::DatetimeUnit;
use turso_pg_parser::sqlstate::SQLSTATE_DATETIME_FIELD_OVERFLOW;

pub(crate) fn is_infinite_timestamp(micros: i64) -> bool {
    micros == TIMESTAMP_NOBEGIN || micros == TIMESTAMP_NOEND
}

pub(crate) fn date_out_of_range() -> LimboError {
    out_of_range("date out of range")
}

pub(crate) fn timestamp_out_of_range() -> LimboError {
    out_of_range("timestamp out of range")
}

pub(crate) fn time_out_of_range() -> LimboError {
    out_of_range("time out of range")
}

fn out_of_range(message: &str) -> LimboError {
    sqlstate_error(SQLSTATE_DATETIME_FIELD_OVERFLOW, message, None)
}

/// The timestamp of a reading of the clock, `secs` since 1970-01-01 and
/// `micros` more.
pub(crate) fn timestamp_from_unix(secs: i64, micros: i64) -> i64 {
    let epoch_offset = i64::from(POSTGRES_EPOCH_JDATE - UNIX_EPOCH_JDATE) * USECS_PER_DAY;
    secs * USECS_PER_SEC + micros - epoch_offset
}

/// The date at midnight of `days`, as a timestamp or a timestamptz in UTC.
pub(crate) fn date_to_timestamp(days: i32) -> Result<i64> {
    match days {
        DATE_NOBEGIN => Ok(TIMESTAMP_NOBEGIN),
        DATE_NOEND => Ok(TIMESTAMP_NOEND),
        days if i64::from(days) >= TIMESTAMP_END_JULIAN - i64::from(POSTGRES_EPOCH_JDATE) => {
            Err(out_of_range("date out of range for timestamp"))
        }
        days => Ok(i64::from(days) * USECS_PER_DAY),
    }
}

/// The time of day of a timestamp or a timestamptz in UTC, or None for an
/// infinite one.
pub(crate) fn timestamp_to_time(micros: i64) -> Result<Option<i64>> {
    if is_infinite_timestamp(micros) {
        return Ok(None);
    }
    let (tm, fsec) =
        timestamp_to_tm(micros).ok_or_else(|| out_of_range("timestamp out of range"))?;
    Ok(Some(
        ((i64::from(tm.hour) * 60 + i64::from(tm.min)) * 60 + i64::from(tm.sec)) * USECS_PER_SEC
            + i64::from(fsec),
    ))
}

/// The date of a timestamp or a timestamptz in UTC.
pub(crate) fn timestamp_to_date(micros: i64) -> Result<i32> {
    match micros {
        TIMESTAMP_NOBEGIN => Ok(DATE_NOBEGIN),
        TIMESTAMP_NOEND => Ok(DATE_NOEND),
        micros => {
            let (tm, _) = timestamp_to_tm(micros).ok_or_else(timestamp_out_of_range)?;
            let days = date2j(tm.year, tm.mon, tm.mday) - POSTGRES_EPOCH_JDATE;
            if is_valid_date(days) {
                Ok(days)
            } else {
                Err(date_out_of_range())
            }
        }
    }
}

/// `date_pli`: `days` more than the date.
pub(crate) fn date_plus_days(date: i32, days: i32) -> Result<i32> {
    if matches!(date, DATE_NOBEGIN | DATE_NOEND) {
        return Ok(date);
    }
    date.checked_add(days)
        .filter(|result| is_valid_date(*result))
        .ok_or_else(date_out_of_range)
}

/// `date_mii`: `days` fewer than the date.
pub(crate) fn date_minus_days(date: i32, days: i32) -> Result<i32> {
    if matches!(date, DATE_NOBEGIN | DATE_NOEND) {
        return Ok(date);
    }
    date.checked_sub(days)
        .filter(|result| is_valid_date(*result))
        .ok_or_else(date_out_of_range)
}

/// `date_mi`: the days from `second` to `first`.
pub(crate) fn date_difference(first: i32, second: i32) -> Result<i32> {
    if matches!(first, DATE_NOBEGIN | DATE_NOEND) || matches!(second, DATE_NOBEGIN | DATE_NOEND) {
        return Err(out_of_range("cannot subtract infinite dates"));
    }
    Ok(first - second)
}

fn fields_of(timestamp: i64) -> Result<(Tm, i32)> {
    timestamp_to_tm(timestamp).ok_or_else(timestamp_out_of_range)
}

fn timestamp_of(tm: &Tm, fsec: i32) -> Result<i64> {
    tm_to_timestamp(tm, fsec, None).ok_or_else(timestamp_out_of_range)
}

/// `timestamp_pl_interval`: the timestamp plus an interval of `months`, `days`
/// and `micros`, added in that order. A day past the end of the month moves
/// back to the last day of the month.
pub(crate) fn timestamp_plus_interval(
    timestamp: i64,
    months: i64,
    days: i64,
    micros: i64,
) -> Result<i64> {
    let months = i32::try_from(months).map_err(|_| timestamp_out_of_range())?;
    let days = i32::try_from(days).map_err(|_| timestamp_out_of_range())?;
    if is_infinite_timestamp(timestamp) {
        return Ok(timestamp);
    }
    let mut timestamp = timestamp;
    if months != 0 {
        let (mut tm, fsec) = fields_of(timestamp)?;
        tm.mon = tm
            .mon
            .checked_add(months)
            .ok_or_else(timestamp_out_of_range)?;
        if tm.mon > 12 {
            tm.year += (tm.mon - 1) / 12;
            tm.mon = (tm.mon - 1) % 12 + 1;
        } else if tm.mon < 1 {
            tm.year += tm.mon / 12 - 1;
            tm.mon = tm.mon % 12 + 12;
        }
        tm.mday = tm.mday.min(days_in_month(tm.year, tm.mon));
        timestamp = timestamp_of(&tm, fsec)?;
    }
    if days != 0 {
        let (mut tm, fsec) = fields_of(timestamp)?;
        let julian = date2j(tm.year, tm.mon, tm.mday)
            .checked_add(days)
            .filter(|julian| *julian >= 0)
            .ok_or_else(timestamp_out_of_range)?;
        (tm.year, tm.mon, tm.mday) = j2date(julian);
        timestamp = timestamp_of(&tm, fsec)?;
    }
    timestamp
        .checked_add(micros)
        .filter(|timestamp| is_valid_timestamp(*timestamp))
        .ok_or_else(timestamp_out_of_range)
}

/// `timestamp_trunc`: the timestamp cut down to `unit`. A unit of
/// `TimeZone` is not a unit of truncation.
pub(crate) fn truncate_timestamp(unit: DatetimeUnit, timestamp: i64) -> Result<Option<i64>> {
    if is_infinite_timestamp(timestamp) {
        return Ok((unit != DatetimeUnit::TimeZone).then_some(timestamp));
    }
    let (tm, fsec) = fields_of(timestamp)?;
    truncate_fields(unit, tm, fsec)
        .map(|truncation| timestamp_of(&truncation.tm, truncation.fsec))
        .transpose()
}

/// Whether the offset of a time zone is looked up again for the local time that
/// a truncation gives.
#[derive(Clone, Copy)]
pub(super) enum OffsetAfterTruncation {
    Keep,
    LookUp,
}

/// The fields of a truncated time.
pub(super) struct Truncation {
    pub(super) tm: Tm,
    pub(super) fsec: i32,
    pub(super) offset: OffsetAfterTruncation,
}

/// The fields `tm` and `fsec` cut down to `unit`, or `None` for a unit that is
/// not one of truncation.
pub(super) fn truncate_fields(unit: DatetimeUnit, mut tm: Tm, mut fsec: i32) -> Option<Truncation> {
    let offset = match unit {
        DatetimeUnit::TimeZone => return None,
        DatetimeUnit::Week => {
            let week = iso_week(tm.year, tm.mon, tm.mday);
            if week >= 52 && tm.mon == 1 {
                tm.year -= 1;
            }
            if week <= 1 && tm.mon == 12 {
                tm.year += 1;
            }
            (tm.year, tm.mon, tm.mday) = j2date(iso_week_to_julian(tm.year, week));
            tm.hour = 0;
            tm.min = 0;
            tm.sec = 0;
            fsec = 0;
            OffsetAfterTruncation::LookUp
        }
        DatetimeUnit::Millennium | DatetimeUnit::Century | DatetimeUnit::Decade => {
            tm.year = match unit {
                DatetimeUnit::Millennium if tm.year > 0 => (tm.year + 999) / 1000 * 1000 - 999,
                DatetimeUnit::Millennium => -((999 - (tm.year - 1)) / 1000) * 1000 + 1,
                DatetimeUnit::Century if tm.year > 0 => (tm.year + 99) / 100 * 100 - 99,
                DatetimeUnit::Century => -((99 - (tm.year - 1)) / 100) * 100 + 1,
                _ if tm.year > 0 => tm.year / 10 * 10,
                _ => -((8 - (tm.year - 1)) / 10) * 10,
            };
            start_of_year(&mut tm);
            fsec = 0;
            OffsetAfterTruncation::LookUp
        }
        DatetimeUnit::Year => {
            start_of_year(&mut tm);
            fsec = 0;
            OffsetAfterTruncation::LookUp
        }
        DatetimeUnit::Quarter => {
            tm.mon = 3 * ((tm.mon - 1) / 3) + 1;
            start_of_month(&mut tm);
            fsec = 0;
            OffsetAfterTruncation::LookUp
        }
        DatetimeUnit::Month => {
            start_of_month(&mut tm);
            fsec = 0;
            OffsetAfterTruncation::LookUp
        }
        DatetimeUnit::Day => {
            start_of_day(&mut tm);
            fsec = 0;
            OffsetAfterTruncation::LookUp
        }
        DatetimeUnit::Hour => {
            tm.min = 0;
            tm.sec = 0;
            fsec = 0;
            OffsetAfterTruncation::Keep
        }
        DatetimeUnit::Minute => {
            tm.sec = 0;
            fsec = 0;
            OffsetAfterTruncation::Keep
        }
        DatetimeUnit::Second => {
            fsec = 0;
            OffsetAfterTruncation::Keep
        }
        DatetimeUnit::Millisecond => {
            fsec = fsec / 1000 * 1000;
            OffsetAfterTruncation::Keep
        }
        DatetimeUnit::Microsecond => OffsetAfterTruncation::Keep,
    };
    Some(Truncation { tm, fsec, offset })
}

fn start_of_year(tm: &mut Tm) {
    tm.mon = 1;
    start_of_month(tm);
}

fn start_of_month(tm: &mut Tm) {
    tm.mday = 1;
    start_of_day(tm);
}

fn start_of_day(tm: &mut Tm) {
    tm.hour = 0;
    tm.min = 0;
    tm.sec = 0;
}

/// The day of the week of a Julian day, 0 for Sunday.
pub(super) fn weekday(julian: i32) -> i32 {
    julian.wrapping_add(1).rem_euclid(7)
}

/// The Monday that starts the ISO week of the year that `day4`, the Julian
/// day of its January 4th, is in. The arithmetic of this function and of the
/// ones below wraps as the C `int` arithmetic does, because the fields of an
/// interval can hold any `int`.
fn week_start(day4: i32) -> i32 {
    day4.wrapping_sub(weekday(day4.wrapping_sub(1)))
}

/// `date2isoweek`: the ISO 8601 week of a date.
pub(super) fn iso_week(year: i32, mon: i32, mday: i32) -> i32 {
    let day = date2j(year, mon, mday);
    let mut start = week_start(date2j(year, 1, 4));
    if day < start {
        start = week_start(date2j(year.wrapping_sub(1), 1, 4));
    }
    let mut week = day.wrapping_sub(start) / 7 + 1;
    if week >= 52 {
        let next = week_start(date2j(year.wrapping_add(1), 1, 4));
        if day >= next {
            week = day.wrapping_sub(next) / 7 + 1;
        }
    }
    week
}

/// `date2isoyear`: the ISO 8601 year of a date.
pub(super) fn iso_year(year: i32, mon: i32, mday: i32) -> i32 {
    let day = date2j(year, mon, mday);
    let mut year = year;
    let mut start = week_start(date2j(year, 1, 4));
    if day < start {
        year = year.wrapping_sub(1);
        start = week_start(date2j(year, 1, 4));
    }
    let week = day.wrapping_sub(start) / 7 + 1;
    if week >= 52 && day >= week_start(date2j(year.wrapping_add(1), 1, 4)) {
        year = year.wrapping_add(1);
    }
    year
}

/// `isoweek2j`: the Julian day of the Monday of ISO week `week` of `year`.
pub(super) fn iso_week_to_julian(year: i32, week: i32) -> i32 {
    week.wrapping_sub(1)
        .wrapping_mul(7)
        .wrapping_add(week_start(date2j(year, 1, 4)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_iso_year_of_a_date_can_differ_from_its_year() {
        assert_eq!(iso_year(2020, 12, 31), 2020);
        assert_eq!(iso_year(2021, 1, 1), 2020);
        assert_eq!(iso_year(2018, 12, 31), 2019);
        assert_eq!(iso_year(2024, 6, 15), 2024);
        assert_eq!(iso_year(44, 3, 15), 44);
    }

    #[test]
    fn the_julian_day_wraps_for_fields_that_hold_any_int() {
        assert_eq!(date2j(178_000_000, 0, 0), 590_376_588);
        assert_eq!(date2j(5_965_233, 0, 0), -2_114_489_653);
        assert_eq!(date2j(0, 0, i32::MAX), -2_145_762_621);
        let _ = (
            iso_week_to_julian(i32::MAX, i32::MAX),
            iso_year(i32::MAX, 12, i32::MAX),
            iso_week(i32::MIN, 1, i32::MIN),
        );
    }
}
