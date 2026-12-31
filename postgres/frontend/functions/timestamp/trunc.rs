//! `date_bin` and `date_trunc` of `timestamp.c`, and its functions of the
//! weeks of ISO 8601.

use turso_core::{LimboError, Result, Value};
use turso_pg_tz::Zone;

use super::{
    downcase_truncate_identifier, get_interval, interval2itm, interval_datum,
    interval_out_of_range, is_valid_timestamp, itm2interval, lookup_timezone, timestamp2tm,
    timestamp2tm_zone, timestamp_not_finite, tm2timestamp, unit_not_recognized, unit_not_supported,
    INTERVAL_NAME, TIMESTAMPTZ_NAME, TIMESTAMP_NAME,
};
use crate::functions::call::Call;
use crate::functions::datetime::*;
use crate::functions::datum;
use crate::functions::error::{
    ereport, Report, ERRCODE_DATETIME_VALUE_OUT_OF_RANGE, ERRCODE_FEATURE_NOT_SUPPORTED,
};

/// `timestamp_bin`: the start of the bin of a timestamp. The bins have the
/// length of the interval `stride`, and one of them starts at `origin`.
pub(super) fn timestamp_bin(call: &Call<'_>) -> Result<Value> {
    bin(call)
}

/// `timestamp_trunc`: a timestamp with each field smaller than the unit at
/// its first value.
pub(super) fn timestamp_trunc(call: &Call<'_>) -> Result<Value> {
    let timestamp = call.int64(1);
    let lowunits = downcase_truncate_identifier(call.text(0));

    let (ty, val) = decode_units(lowunits.as_bytes());
    if ty != UNITS {
        return Err(unit_not_recognized(&lowunits, TIMESTAMP_NAME));
    }

    if timestamp_not_finite(timestamp) {
        // An infinite timestamp has the errors of a finite one.
        return if is_trunc_unit(val) {
            Ok(datum::int64(timestamp))
        } else {
            Err(unit_not_supported(&lowunits, TIMESTAMP_NAME))
        };
    }

    let (mut tm, mut fsec) = timestamp2tm(timestamp).ok_or_else(timestamp_out_of_range)?;
    trunc_tm(val, &mut tm, &mut fsec)
        .ok_or_else(|| unit_not_supported(&lowunits, TIMESTAMP_NAME))?;
    let result = tm2timestamp(&tm, fsec, None).ok_or_else(timestamp_out_of_range)?;
    Ok(datum::int64(result))
}

/// `timestamptz_bin`: [timestamp_bin] for `timestamptz`.
pub(super) fn timestamptz_bin(call: &Call<'_>) -> Result<Value> {
    bin(call)
}

/// `timestamptz_trunc`: [timestamp_trunc] of the local time in the time
/// zone of the session.
pub(super) fn timestamptz_trunc(call: &Call<'_>) -> Result<Value> {
    let zone = call.session().time_zone();
    let result = timestamptz_trunc_internal(call.text(0), call.int64(1), zone.zone())?;
    Ok(datum::int64(result))
}

/// `timestamptz_trunc_zone`: [timestamp_trunc] of the local time in the
/// time zone that the third argument names.
pub(super) fn timestamptz_trunc_zone(call: &Call<'_>) -> Result<Value> {
    let tzp = lookup_timezone(call.text(2), call.session())?;
    let result = timestamptz_trunc_internal(call.text(0), call.int64(1), tzp.zone())?;
    Ok(datum::int64(result))
}

/// `interval_trunc`: an interval with each field smaller than the unit at
/// zero.
pub(super) fn interval_trunc(call: &Call<'_>) -> Result<Value> {
    let interval = get_interval(call.datum(1));
    let lowunits = downcase_truncate_identifier(call.text(0));

    let (ty, val) = decode_units(lowunits.as_bytes());
    if ty != UNITS {
        return Err(unit_not_recognized(&lowunits, INTERVAL_NAME));
    }

    // An infinite interval has the errors of a finite one.
    let depth = TRUNC_UNITS.iter().position(|unit| *unit == val);
    if depth.is_none() && !matches!(val, DTK_MILLISEC | DTK_MICROSEC) {
        let report = Report::new(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            format!("unit \"{lowunits}\" not supported for type {INTERVAL_NAME}"),
        );
        return Err(if val == DTK_WEEK {
            report
                .detail("Months usually have fractional weeks.")
                .into()
        } else {
            report.into()
        });
    }
    if interval.not_finite() {
        return Ok(interval_datum(&interval));
    }

    let mut tm = interval2itm(interval);
    match depth {
        // Each unit clears the fields of all the smaller units also. A
        // division of C and of Rust rounds to zero, so a negative field
        // stays negative.
        Some(depth) => {
            if depth == 0 {
                tm.tm_year = (tm.tm_year / 1000) * 1000;
            }
            if depth <= 1 {
                tm.tm_year = (tm.tm_year / 100) * 100;
            }
            if depth <= 2 {
                tm.tm_year = (tm.tm_year / 10) * 10;
            }
            if depth <= 3 {
                tm.tm_mon = 0;
            }
            if depth <= 4 {
                tm.tm_mon = 3 * (tm.tm_mon / 3);
            }
            if depth <= 5 {
                tm.tm_mday = 0;
            }
            if depth <= 6 {
                tm.tm_hour = 0;
            }
            if depth <= 7 {
                tm.tm_min = 0;
            }
            if depth <= 8 {
                tm.tm_sec = 0;
            }
            tm.tm_usec = 0;
        }
        None if val == DTK_MILLISEC => tm.tm_usec = (tm.tm_usec / 1000) * 1000,
        None => {}
    }

    let result = itm2interval(&tm).ok_or_else(interval_out_of_range)?;
    Ok(interval_datum(&result))
}

/// `isoweek2j`: the Julian day of the Monday of the week `week` of the ISO
/// 8601 year `year`.
///
/// The arithmetic wraps on overflow, as PostgreSQL's does (it is compiled
/// with `-fwrapv`): `to_date` gives numbers of the user to this function.
pub(crate) fn isoweek2j(year: i32, week: i32) -> i32 {
    // The fourth day of the year is in the first week.
    let day4 = date2j(year, 1, 4);
    // The days from the Monday of that week.
    let day0 = j2day(day4.wrapping_sub(1));
    week.wrapping_sub(1)
        .wrapping_mul(7)
        .wrapping_add(day4.wrapping_sub(day0))
}

/// `isoweek2date`: the year, the month and the day of the Monday of the
/// week `woy` of the ISO 8601 year `year`.
pub(crate) fn isoweek2date(woy: i32, year: i32) -> (i32, i32, i32) {
    j2date(isoweek2j(year, woy))
}

/// `isoweekdate2date`: the year, the month and the day of the day `wday`
/// of the week `isoweek` of the ISO 8601 year `year`. `wday` counts from 1
/// for Sunday.
pub(crate) fn isoweekdate2date(isoweek: i32, wday: i32, year: i32) -> (i32, i32, i32) {
    let mut jday = isoweek2j(year, isoweek);
    // From a week that starts on Sunday to a week that starts on Monday.
    if wday > 1 {
        jday = jday.wrapping_add(wday - 2);
    } else {
        jday = jday.wrapping_add(6);
    }
    j2date(jday)
}

/// `date2isoweek`: the number of the ISO 8601 week of a date.
pub(crate) fn date2isoweek(year: i32, mon: i32, mday: i32) -> i32 {
    let dayn = date2j(year, mon, mday);

    // The fourth day of the year is in the first week.
    let mut day4 = date2j(year, 1, 4);
    // The days from the Monday of that week.
    let mut day0 = j2day(day4 - 1);

    // A day before the first week is in the last week of the year before.
    if dayn < day4 - day0 {
        day4 = date2j(year - 1, 1, 4);
        day0 = j2day(day4 - 1);
    }

    let mut result = (dayn - (day4 - day0)) / 7 + 1;

    // The last days of a year can be in the first week of the next year.
    if result >= 52 {
        day4 = date2j(year + 1, 1, 4);
        day0 = j2day(day4 - 1);
        if dayn >= day4 - day0 {
            result = (dayn - (day4 - day0)) / 7 + 1;
        }
    }

    result
}

/// `date2isoyear`: the ISO 8601 year of a date. A result of zero or less
/// counts with a year 0.
pub(crate) fn date2isoyear(year: i32, mon: i32, mday: i32) -> i32 {
    let mut year = year;
    let dayn = date2j(year, mon, mday);

    // The fourth day of the year is in the first week.
    let mut day4 = date2j(year, 1, 4);
    // The days from the Monday of that week.
    let mut day0 = j2day(day4 - 1);

    // A day before the first week is in the last week of the year before.
    if dayn < day4 - day0 {
        day4 = date2j(year - 1, 1, 4);
        day0 = j2day(day4 - 1);
        year -= 1;
    }

    let result = (dayn - (day4 - day0)) / 7 + 1;

    // The last days of a year can be in the first week of the next year.
    if result >= 52 {
        day4 = date2j(year + 1, 1, 4);
        day0 = j2day(day4 - 1);
        if dayn >= day4 - day0 {
            year += 1;
        }
    }

    year
}

/// `date2isoyearday`: the day of the ISO 8601 year of a date, from 1 to
/// 371.
pub(crate) fn date2isoyearday(year: i32, mon: i32, mday: i32) -> i32 {
    date2j(year, mon, mday) - isoweek2j(date2isoyear(year, mon, mday), 1) + 1
}

/// The code of `timestamp_bin` and of `timestamptz_bin`, which C has
/// twice.
fn bin(call: &Call<'_>) -> Result<Value> {
    let stride = get_interval(call.datum(0));
    let timestamp = call.int64(1);
    let origin = call.int64(2);

    if timestamp_not_finite(timestamp) {
        return Ok(datum::int64(timestamp));
    }

    if timestamp_not_finite(origin) {
        return Err(out_of_range("origin out of range"));
    }

    if stride.not_finite() {
        return Err(out_of_range(
            "timestamps cannot be binned into infinite intervals",
        ));
    }

    if stride.month != 0 {
        return Err(ereport(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            "timestamps cannot be binned into intervals containing months or years",
        ));
    }

    let stride_usecs = i64::from(stride.day)
        .checked_mul(USECS_PER_DAY)
        .and_then(|usecs| usecs.checked_add(stride.time))
        .ok_or_else(interval_out_of_range)?;

    if stride_usecs <= 0 {
        return Err(out_of_range("stride must be greater than zero"));
    }

    let tm_diff = timestamp
        .checked_sub(origin)
        .ok_or_else(interval_out_of_range)?;

    // These cannot overflow: the result is between the origin and the
    // timestamp.
    let tm_modulo = tm_diff % stride_usecs;
    let tm_delta = tm_diff - tm_modulo;
    let mut result = origin + tm_delta;

    // A timestamp before the origin is in the bin that starts before it.
    // The division rounded to zero, so the start is one stride earlier.
    // That can be out of range.
    if tm_modulo < 0 {
        result = result
            .checked_sub(stride_usecs)
            .filter(|result| is_valid_timestamp(*result))
            .ok_or_else(timestamp_out_of_range)?;
    }

    Ok(datum::int64(result))
}

fn out_of_range(message: &str) -> LimboError {
    ereport(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE, message)
}

/// `timestamptz_trunc_internal`: the common code of [timestamptz_trunc] and
/// [timestamptz_trunc_zone]. `tzp` is the zone of the local time.
fn timestamptz_trunc_internal(units: &str, timestamp: i64, tzp: &Zone) -> Result<i64> {
    let lowunits = downcase_truncate_identifier(units);

    let (ty, val) = decode_units(lowunits.as_bytes());
    if ty != UNITS {
        return Err(unit_not_recognized(&lowunits, TIMESTAMPTZ_NAME));
    }

    if timestamp_not_finite(timestamp) {
        // An infinite timestamp has the errors of a finite one.
        return if is_trunc_unit(val) {
            Ok(timestamp)
        } else {
            Err(unit_not_supported(&lowunits, TIMESTAMPTZ_NAME))
        };
    }

    let (mut tm, mut fsec, mut tz, _) =
        timestamp2tm_zone(timestamp, tzp).ok_or_else(timestamp_out_of_range)?;
    let redotz = trunc_tm(val, &mut tm, &mut fsec)
        .ok_or_else(|| unit_not_supported(&lowunits, TIMESTAMPTZ_NAME))?;

    // The start of a day or of a longer unit can have another offset from
    // UTC than the timestamp has.
    if redotz {
        tz = determine_time_zone_offset(&mut tm, tzp);
    }

    tm2timestamp(&tm, fsec, Some(tz)).ok_or_else(timestamp_out_of_range)
}

/// The units of `date_trunc` that clear all the smaller units, from the
/// largest to the smallest. In C, each one is a case that falls through to
/// the next one.
const TRUNC_UNITS: [i32; 10] = [
    DTK_MILLENNIUM,
    DTK_CENTURY,
    DTK_DECADE,
    DTK_YEAR,
    DTK_QUARTER,
    DTK_MONTH,
    DTK_DAY,
    DTK_HOUR,
    DTK_MINUTE,
    DTK_SECOND,
];

/// Whether `date_trunc` of a timestamp has the unit `val`.
fn is_trunc_unit(val: i32) -> bool {
    matches!(val, DTK_WEEK | DTK_MILLISEC | DTK_MICROSEC) || TRUNC_UNITS.contains(&val)
}

/// The switch of `timestamp_trunc` and of `timestamptz_trunc_internal`:
/// truncates the fields of a timestamp to the unit `val`. The result is
/// whether the unit is a day or longer. None when `date_trunc` does not
/// have the unit.
fn trunc_tm(val: i32, tm: &mut PgTm, fsec: &mut Fsec) -> Option<bool> {
    match val {
        DTK_WEEK => {
            let woy = date2isoweek(tm.tm_year, tm.tm_mon, tm.tm_mday);

            // The week 52 or 53 in January is a week of the year before,
            // and the week 1 in December is a week of the next year.
            if woy >= 52 && tm.tm_mon == 1 {
                tm.tm_year -= 1;
            }
            if woy <= 1 && tm.tm_mon == MONTHS_PER_YEAR {
                tm.tm_year += 1;
            }
            (tm.tm_year, tm.tm_mon, tm.tm_mday) = isoweek2date(woy, tm.tm_year);
            tm.tm_hour = 0;
            tm.tm_min = 0;
            tm.tm_sec = 0;
            *fsec = 0;
            return Some(true);
        }
        DTK_MILLISEC => {
            *fsec = (*fsec / 1000) * 1000;
            return Some(false);
        }
        DTK_MICROSEC => return Some(false),
        _ => {}
    }

    let depth = TRUNC_UNITS.iter().position(|unit| *unit == val)?;
    if depth == 0 {
        // The first year of the millennium: -1000, 1, 1001, 2001.
        if tm.tm_year > 0 {
            tm.tm_year = ((tm.tm_year + 999) / 1000) * 1000 - 999;
        } else {
            tm.tm_year = -((999 - (tm.tm_year - 1)) / 1000) * 1000 + 1;
        }
    }
    if depth <= 1 {
        // The first year of the century: -100, 1, 101.
        if tm.tm_year > 0 {
            tm.tm_year = ((tm.tm_year + 99) / 100) * 100 - 99;
        } else {
            tm.tm_year = -((99 - (tm.tm_year - 1)) / 100) * 100 + 1;
        }
    }
    if depth == 2 {
        // The first year of the decade. Not for a year that is the first
        // of a century, because that year is not the first of a decade.
        if tm.tm_year > 0 {
            tm.tm_year = (tm.tm_year / 10) * 10;
        } else {
            tm.tm_year = -((8 - (tm.tm_year - 1)) / 10) * 10;
        }
    }
    if depth <= 3 {
        tm.tm_mon = 1;
    }
    if depth <= 4 {
        tm.tm_mon = (3 * ((tm.tm_mon - 1) / 3)) + 1;
    }
    if depth <= 5 {
        tm.tm_mday = 1;
    }
    if depth <= 6 {
        tm.tm_hour = 0;
    }
    if depth <= 7 {
        tm.tm_min = 0;
    }
    if depth <= 8 {
        tm.tm_sec = 0;
    }
    *fsec = 0;
    Some(depth <= 6)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A date, then what PostgreSQL 18 gives for it: `to_char` with
    /// `IYYY`, `IW`, `ID` and `IDDD`, and `date_trunc('week', ..)`.
    /// `to_date` with `IYYY IW ID` gives the date again.
    type IsoCase = (i32, i32, i32, i32, i32, i32, i32, (i32, i32, i32));

    #[rustfmt::skip]
    const ISO_WEEKS: &[IsoCase] = &[
        (2024, 2, 29, 2024, 9, 4, 60, (2024, 2, 26)),
        (2021, 1, 3, 2020, 53, 7, 371, (2020, 12, 28)),
        (2020, 12, 28, 2020, 53, 1, 365, (2020, 12, 28)),
        (2019, 12, 30, 2020, 1, 1, 1, (2019, 12, 30)),
        (2016, 1, 1, 2015, 53, 5, 369, (2015, 12, 28)),
        (2010, 1, 3, 2009, 53, 7, 371, (2009, 12, 28)),
        (2012, 12, 31, 2013, 1, 1, 1, (2012, 12, 31)),
        (2000, 1, 1, 1999, 52, 6, 363, (1999, 12, 27)),
        (1999, 12, 31, 1999, 52, 5, 362, (1999, 12, 27)),
        (1970, 1, 1, 1970, 1, 4, 4, (1969, 12, 29)),
        (1, 1, 1, 1, 1, 1, 1, (1, 1, 1)),
        (1, 12, 31, 2, 1, 1, 1, (1, 12, 31)),
        (4, 1, 1, 4, 1, 4, 4, (3, 12, 29)),
        (2008, 12, 29, 2009, 1, 1, 1, (2008, 12, 29)),
        (2009, 12, 31, 2009, 53, 4, 368, (2009, 12, 28)),
        (2015, 12, 31, 2015, 53, 4, 368, (2015, 12, 28)),
        (2026, 1, 1, 2026, 1, 4, 4, (2025, 12, 29)),
        (9999, 12, 31, 9999, 52, 5, 362, (9999, 12, 27)),
        (294276, 12, 31, 294276, 52, 7, 364, (294276, 12, 25)),
        (1582, 10, 15, 1582, 41, 5, 285, (1582, 10, 11)),
    ];

    #[test]
    fn iso_weeks() {
        for &(year, mon, mday, isoyear, isoweek, isodow, isoyearday, monday) in ISO_WEEKS {
            let date = (year, mon, mday);
            assert_eq!(date2isoyear(year, mon, mday), isoyear, "{date:?}");
            assert_eq!(date2isoweek(year, mon, mday), isoweek, "{date:?}");
            assert_eq!(date2isoyearday(year, mon, mday), isoyearday, "{date:?}");
            assert_eq!(isoweek2date(isoweek, isoyear), monday, "{date:?}");
            assert_eq!(
                isoweek2j(isoyear, isoweek),
                date2j(monday.0, monday.1, monday.2)
            );
            // `to_date` counts the days of a week from 1 for Sunday.
            let wday = isodow % 7 + 1;
            assert_eq!(isoweekdate2date(isoweek, wday, isoyear), date, "{date:?}");
        }
    }
}
