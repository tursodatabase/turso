//! The calendar of PostgreSQL's date and timestamp types: Julian day numbers,
//! the broken-down time, and the stored forms. A date is stored as the number
//! of days and a timestamp as the number of microseconds since 2000-01-01.

pub(super) const USECS_PER_SEC: i64 = 1_000_000;
pub(super) const USECS_PER_MINUTE: i64 = 60 * USECS_PER_SEC;
pub(super) const USECS_PER_HOUR: i64 = 60 * USECS_PER_MINUTE;
pub(super) const USECS_PER_DAY: i64 = 24 * USECS_PER_HOUR;
pub(super) const SECS_PER_MINUTE: i32 = 60;
pub(super) const HOURS_PER_DAY: i32 = 24;

pub(super) const POSTGRES_EPOCH_JDATE: i32 = 2_451_545;
pub(super) const UNIX_EPOCH_JDATE: i32 = 2_440_588;
pub(super) const UNIX_TO_POSTGRES_SECONDS: i64 =
    (POSTGRES_EPOCH_JDATE - UNIX_EPOCH_JDATE) as i64 * 86_400;

const JULIAN_MINYEAR: i32 = -4713;
const JULIAN_MINMONTH: i32 = 11;
const JULIAN_MAXYEAR: i32 = 5_874_898;
const JULIAN_MAXMONTH: i32 = 6;
const DATE_END_JULIAN: i32 = 2_147_483_494;
pub(super) const TIMESTAMP_END_JULIAN: i64 = 109_203_528;

pub(super) const DATE_NOBEGIN: i32 = i32::MIN;
pub(super) const DATE_NOEND: i32 = i32::MAX;
pub(super) const TIMESTAMP_NOBEGIN: i64 = i64::MIN;
pub(super) const TIMESTAMP_NOEND: i64 = i64::MAX;

const MIN_TIMESTAMP: i64 = -211_813_488_000_000_000;
const END_TIMESTAMP: i64 = (TIMESTAMP_END_JULIAN - POSTGRES_EPOCH_JDATE as i64) * USECS_PER_DAY;

/// A time broken into fields. The year is the full year with 1 BC as year
/// 0, 2 BC as year -1, and so on.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct Tm {
    pub(super) year: i32,
    pub(super) mon: i32,
    pub(super) mday: i32,
    pub(super) hour: i32,
    pub(super) min: i32,
    pub(super) sec: i32,
    pub(super) yday: i32,
}

pub(super) fn is_leap(year: i32) -> bool {
    year % 4 == 0 && (year % 100 != 0 || year % 400 == 0)
}

pub(super) fn days_in_month(year: i32, month: i32) -> i32 {
    const DAYS: [[i32; 12]; 2] = [
        [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31],
        [31, 29, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31],
    ];
    DAYS[usize::from(is_leap(year))][(month - 1) as usize]
}

/// `date2j`. The arithmetic wraps as the C `int` arithmetic does, because the
/// fields of an interval can hold any `int`.
pub(super) fn date2j(year: i32, month: i32, day: i32) -> i32 {
    let (month, year) = if month > 2 {
        (month + 1, year.wrapping_add(4800))
    } else {
        (month + 13, year.wrapping_add(4799))
    };
    let century = year / 100;
    let mut julian = year.wrapping_mul(365).wrapping_sub(32167);
    julian = julian.wrapping_add(year / 4 - century + century / 4);
    julian = julian.wrapping_add((7834 * month / 256).wrapping_add(day));
    julian
}

pub(super) fn j2date(jd: i32) -> (i32, i32, i32) {
    let mut julian = jd as u32;
    julian = julian.wrapping_add(32044);
    let mut quad = julian / 146_097;
    let extra = (julian - quad * 146_097) * 4 + 3;
    julian = julian
        .wrapping_add(60)
        .wrapping_add(quad * 3)
        .wrapping_add(extra / 146_097);
    quad = julian / 1461;
    julian -= quad * 1461;
    let mut y = (julian * 4 / 1461) as i32;
    julian = (if y != 0 {
        (julian + 305) % 365
    } else {
        (julian + 306) % 366
    }) + 123;
    y += (quad * 4) as i32;
    let year = y - 4800;
    let quad = julian * 2141 / 65536;
    let day = (julian - 7834 * quad / 256) as i32;
    let month = ((quad + 10) % 12 + 1) as i32;
    (year, month, day)
}

pub(super) fn is_valid_julian(year: i32, month: i32) -> bool {
    (year > JULIAN_MINYEAR || (year == JULIAN_MINYEAR && month >= JULIAN_MINMONTH))
        && (year < JULIAN_MAXYEAR || (year == JULIAN_MAXYEAR && month < JULIAN_MAXMONTH))
}

pub(super) fn is_valid_date(days: i32) -> bool {
    (-POSTGRES_EPOCH_JDATE..DATE_END_JULIAN - POSTGRES_EPOCH_JDATE).contains(&days)
}

pub(super) fn is_valid_timestamp(micros: i64) -> bool {
    (MIN_TIMESTAMP..END_TIMESTAMP).contains(&micros)
}

/// The days since 2000-01-01 of a date that has all its fields, or `None`
/// when it is outside the range of the type.
pub(super) fn tm_to_days(tm: &Tm) -> Option<i32> {
    if !is_valid_julian(tm.year, tm.mon) {
        return None;
    }
    let days = date2j(tm.year, tm.mon, tm.mday) - POSTGRES_EPOCH_JDATE;
    is_valid_date(days).then_some(days)
}

/// `tm2timestamp`: the microseconds since 2000-01-01 of `tm` and `fsec`, moved
/// by `tz` seconds (west of UTC is positive) when it is given.
pub(super) fn tm_to_timestamp(tm: &Tm, fsec: i32, tz: Option<i32>) -> Option<i64> {
    let mut result = tm_to_local(tm, fsec)?;
    if let Some(tz) = tz {
        result = result.checked_add(i64::from(tz) * USECS_PER_SEC)?;
    }
    is_valid_timestamp(result).then_some(result)
}

/// `timestamp2tm` without a time zone conversion: the fields of a finite
/// timestamp and its microseconds.
pub(super) fn timestamp_to_tm(micros: i64) -> Option<(Tm, i32)> {
    let date = micros.div_euclid(USECS_PER_DAY) + i64::from(POSTGRES_EPOCH_JDATE);
    i32::try_from(date)
        .is_ok_and(|date| date >= 0)
        .then(|| local_to_tm(micros))
}

/// The fields of a local time, `micros` since 2000-01-01 as if it were UTC. A
/// local time can be before the first timestamp, so the range of the type is
/// not checked.
pub(super) fn local_to_tm(micros: i64) -> (Tm, i32) {
    let (year, mon, mday) = date_of_days(micros.div_euclid(USECS_PER_DAY));
    let (hour, min, sec, fsec) = split_time(micros.rem_euclid(USECS_PER_DAY));
    (
        Tm {
            year,
            mon,
            mday,
            hour,
            min,
            sec,
            yday: 0,
        },
        fsec,
    )
}

/// The date of a day count since 2000-01-01, which can be before the first
/// Julian day: the days are moved by whole 400-year cycles of the Gregorian
/// calendar, which have the same number of days, to where `j2date` works.
fn date_of_days(days: i64) -> (i32, i32, i32) {
    const DAYS_PER_CYCLE: i64 = 146_097;
    let julian = days + i64::from(POSTGRES_EPOCH_JDATE);
    let cycles = if julian < 0 {
        -julian / DAYS_PER_CYCLE + 1
    } else {
        0
    };
    let (year, mon, mday) = j2date((julian + cycles * DAYS_PER_CYCLE) as i32);
    (year - 400 * cycles as i32, mon, mday)
}

/// The microseconds since 2000-01-01 of a local time, or `None` when its
/// month is outside the Julian range or the number overflows. The range of the
/// type is not checked.
pub(super) fn tm_to_local(tm: &Tm, fsec: i32) -> Option<i64> {
    if !is_valid_julian(tm.year, tm.mon) {
        return None;
    }
    let days = i64::from(date2j(tm.year, tm.mon, tm.mday) - POSTGRES_EPOCH_JDATE);
    let time = ((i64::from(tm.hour) * 60 + i64::from(tm.min)) * 60 + i64::from(tm.sec))
        * USECS_PER_SEC
        + i64::from(fsec);
    days.checked_mul(USECS_PER_DAY)?.checked_add(time)
}

pub(super) fn days_to_tm(days: i32) -> Tm {
    let (year, mon, mday) = j2date(days + POSTGRES_EPOCH_JDATE);
    Tm {
        year,
        mon,
        mday,
        ..Tm::default()
    }
}

fn split_time(time: i64) -> (i32, i32, i32, i32) {
    let hour = time / USECS_PER_HOUR;
    let time = time - hour * USECS_PER_HOUR;
    let min = time / USECS_PER_MINUTE;
    let time = time - min * USECS_PER_MINUTE;
    let sec = time / USECS_PER_SEC;
    let fsec = time - sec * USECS_PER_SEC;
    (hour as i32, min as i32, sec as i32, fsec as i32)
}

/// `float_time_overflows`: the hour and minute are in range, the seconds are
/// not NaN, and the whole time is at most 24:00:00.
pub(super) fn float_time_overflows(hour: i32, min: i32, sec: f64) -> bool {
    if !(0..=HOURS_PER_DAY).contains(&hour) || !(0..SECS_PER_MINUTE).contains(&min) || sec.is_nan()
    {
        return true;
    }
    let micros = (sec * USECS_PER_SEC as f64).round_ties_even();
    if !(0.0..=(SECS_PER_MINUTE as i64 * USECS_PER_SEC) as f64).contains(&micros) {
        return true;
    }
    ((i64::from(hour) * 60 + i64::from(min)) * 60 * USECS_PER_SEC) + micros as i64 > USECS_PER_DAY
}

/// `time_overflows`: every field is in range and the whole time is at most
/// 24:00:00.
pub(super) fn time_overflows(hour: i32, min: i32, sec: i32, fsec: i32) -> bool {
    if !(0..=HOURS_PER_DAY).contains(&hour)
        || !(0..SECS_PER_MINUTE).contains(&min)
        || !(0..=SECS_PER_MINUTE).contains(&sec)
        || !(0..=USECS_PER_SEC as i32).contains(&fsec)
    {
        return true;
    }
    let time = ((i64::from(hour) * 60 + i64::from(min)) * 60 + i64::from(sec)) * USECS_PER_SEC
        + i64::from(fsec);
    time > USECS_PER_DAY
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_local_time_has_the_fields_that_a_timestamp_has() {
        for micros in [
            MIN_TIMESTAMP,
            -USECS_PER_DAY,
            -1,
            0,
            USECS_PER_DAY * 366 + 123_456,
            END_TIMESTAMP - 1,
        ] {
            let (tm, fsec) = local_to_tm(micros);
            let (expected, expected_fsec) = timestamp_to_tm(micros).unwrap();
            assert_eq!(
                (tm.year, tm.mon, tm.mday, tm.hour, tm.min, tm.sec, fsec),
                (
                    expected.year,
                    expected.mon,
                    expected.mday,
                    expected.hour,
                    expected.min,
                    expected.sec,
                    expected_fsec
                )
            );
            assert_eq!(tm_to_local(&tm, fsec), Some(micros));
        }
    }

    #[test]
    fn a_local_time_can_be_the_day_before_the_first_timestamp() {
        let (tm, fsec) = local_to_tm(MIN_TIMESTAMP - 5 * USECS_PER_HOUR);
        assert_eq!(
            (tm.year, tm.mon, tm.mday, tm.hour, fsec),
            (-4713, 11, 23, 19, 0)
        );
        assert!(timestamp_to_tm(MIN_TIMESTAMP - 5 * USECS_PER_HOUR).is_none());
        assert_eq!(
            tm_to_local(&tm, fsec),
            Some(MIN_TIMESTAMP - 5 * USECS_PER_HOUR)
        );
    }
}
