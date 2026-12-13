//! `to_char` of timestamps, timestamptz and intervals: `DCH_to_char`,
//! `timestamp_to_char`, `timestamptz_to_char` and `interval_to_char` of
//! formatting.c. The time zone is UTC and the names of days and months are
//! those of the C locale.

use super::arithmetic::{is_infinite_timestamp, iso_week, iso_week_to_julian, iso_year, weekday};
use super::calendar::{date2j, timestamp_to_tm};
use super::formatting::{
    has_suffix, has_th, parse_format, with_ordinal, Action, Dch, Node, SUFFIX_FM, SUFFIX_TM,
};
use super::interval::{Fields, Interval};
use crate::error::{sqlstate_error, sqlstate_error_with_hint};
use turso_core::Result;
use turso_pg_parser::sqlstate::{
    SQLSTATE_DATETIME_FIELD_OVERFLOW, SQLSTATE_INVALID_DATETIME_FORMAT,
};

const MONTHS_FULL: [&str; 12] = [
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
    "July",
    "August",
    "September",
    "October",
    "November",
    "December",
];
const MONTHS_SHORT: [&str; 12] = [
    "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
];
const DAYS_FULL: [&str; 7] = [
    "Sunday",
    "Monday",
    "Tuesday",
    "Wednesday",
    "Thursday",
    "Friday",
    "Saturday",
];
const DAYS_SHORT: [&str; 7] = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
const ROMAN_MONTHS_UPPER: [&str; 12] = [
    "XII", "XI", "X", "IX", "VIII", "VII", "VI", "V", "IV", "III", "II", "I",
];
const ROMAN_MONTHS_LOWER: [&str; 12] = [
    "xii", "xi", "x", "ix", "viii", "vii", "vi", "v", "iv", "iii", "ii", "i",
];

/// `struct fmt_tm` and the fields of `TmToChar` around it.
struct TmToChar {
    sec: i32,
    min: i32,
    hour: i64,
    mday: i32,
    mon: i32,
    year: i32,
    wday: i32,
    yday: i32,
    gmtoff: i32,
    fsec: i32,
    tzn: Option<&'static str>,
}

/// `timestamp_to_char` and `timestamptz_to_char`: NULL for an empty format
/// and for an infinite timestamp.
pub(crate) fn timestamp_to_char(
    micros: i64,
    format: &str,
    with_zone: bool,
) -> Result<Option<String>> {
    if format.is_empty() || is_infinite_timestamp(micros) {
        return Ok(None);
    }
    let (tm, fsec) = timestamp_to_tm(micros).ok_or_else(|| {
        sqlstate_error(
            SQLSTATE_DATETIME_FIELD_OVERFLOW,
            "timestamp out of range",
            None,
        )
    })?;
    let thisdate = date2j(tm.year, tm.mon, tm.mday);
    let tmtc = TmToChar {
        sec: tm.sec,
        min: tm.min,
        hour: i64::from(tm.hour),
        mday: tm.mday,
        mon: tm.mon,
        year: tm.year,
        wday: weekday(thisdate),
        yday: thisdate - date2j(tm.year, 1, 1) + 1,
        gmtoff: 0,
        fsec,
        tzn: with_zone.then_some("UTC"),
    };
    datetime_to_char_body(&tmtc, format, false).map(Some)
}

/// `interval_to_char`.
pub(crate) fn interval_to_char(interval: Interval, format: &str) -> Result<Option<String>> {
    if format.is_empty() || !interval.is_finite() {
        return Ok(None);
    }
    let fields = Fields::of(interval);
    let tmtc = TmToChar {
        sec: fields.sec,
        min: fields.min,
        hour: fields.hour,
        mday: fields.mday,
        mon: fields.mon,
        year: fields.year,
        wday: 0,
        yday: fields
            .year
            .wrapping_mul(12)
            .wrapping_add(fields.mon)
            .wrapping_mul(30)
            .wrapping_add(fields.mday),
        gmtoff: 0,
        fsec: fields.usec,
        tzn: None,
    };
    datetime_to_char_body(&tmtc, format, true).map(Some)
}

fn datetime_to_char_body(tmtc: &TmToChar, format: &str, is_interval: bool) -> Result<String> {
    let nodes = parse_format(format)?;
    dch_to_char(&nodes, is_interval, tmtc)
}

fn invalid_for_interval() -> turso_core::LimboError {
    sqlstate_error_with_hint(
        SQLSTATE_INVALID_DATETIME_FORMAT,
        "invalid format specification for an interval value",
        "Intervals are not tied to specific calendar dates.",
    )
}

/// `ADJUST_YEAR`.
fn adjust_year(year: i32, is_interval: bool) -> i32 {
    if is_interval || year > 0 {
        year
    } else {
        -(year - 1)
    }
}

/// `%0*d` with a width of 0 when the suffix has FM.
fn number(value: i64, width: usize, suffix: u8) -> String {
    let width = if has_suffix(suffix, SUFFIX_FM) {
        0
    } else {
        width
    };
    format!("{value:0width$}")
}

/// The width of a field that is signed: 2, or 3 for a negative value.
fn signed_width(value: i64, width: usize) -> usize {
    if value >= 0 {
        width
    } else {
        width + 1
    }
}

fn with_th(text: String, suffix: u8) -> Result<String> {
    if has_th(suffix) {
        with_ordinal(text, suffix)
    } else {
        Ok(text)
    }
}

/// A name of a day or month: the word as it is, in upper, lower or initial
/// capital letters. The names are padded to 9 unless FM or TM is given.
fn name_of(name: &str, kind: Dch, suffix: u8, padded: bool, upper: Dch, lower: Dch) -> String {
    let text = if kind == upper {
        name.to_ascii_uppercase()
    } else if kind == lower {
        name.to_ascii_lowercase()
    } else {
        name.to_string()
    };
    if padded && !has_suffix(suffix, SUFFIX_FM) && !has_suffix(suffix, SUFFIX_TM) {
        format!("{text:<9}")
    } else {
        text
    }
}

fn dch_to_char(nodes: &[Node], is_interval: bool, tm: &TmToChar) -> Result<String> {
    let mut out = String::new();
    for node in nodes {
        let Action { key, suffix } = match node {
            Node::Action(action) => action,
            Node::Char(text) => {
                out.push_str(text);
                continue;
            }
        };
        let suffix = *suffix;
        let id = key.id;
        let pm = tm.hour % 24 >= 12;
        let fraction = |digits: usize, value: i32| -> Result<String> {
            with_th(format!("{value:0digits$}"), suffix)
        };
        let not_for_interval = || -> Result<()> {
            if is_interval {
                Err(invalid_for_interval())
            } else {
                Ok(())
            }
        };
        let text = match id {
            Dch::AUpperM | Dch::PUpperM => (if pm { "P.M." } else { "A.M." }).to_string(),
            Dch::AmUpper | Dch::PmUpper => (if pm { "PM" } else { "AM" }).to_string(),
            Dch::ALowerM | Dch::PLowerM => (if pm { "p.m." } else { "a.m." }).to_string(),
            Dch::AmLower | Dch::PmLower => (if pm { "pm" } else { "am" }).to_string(),
            Dch::Hh | Dch::Hh12 => {
                let hour = if tm.hour % 12 == 0 { 12 } else { tm.hour % 12 };
                with_th(number(hour, signed_width(tm.hour, 2), suffix), suffix)?
            }
            Dch::Hh24 => with_th(number(tm.hour, signed_width(tm.hour, 2), suffix), suffix)?,
            Dch::Mi => with_th(
                number(
                    i64::from(tm.min),
                    signed_width(i64::from(tm.min), 2),
                    suffix,
                ),
                suffix,
            )?,
            Dch::Ss => with_th(
                number(
                    i64::from(tm.sec),
                    signed_width(i64::from(tm.sec), 2),
                    suffix,
                ),
                suffix,
            )?,
            Dch::Ff1 => fraction(1, tm.fsec / 100_000)?,
            Dch::Ff2 => fraction(2, tm.fsec / 10_000)?,
            Dch::Ff3 | Dch::Ms => fraction(3, tm.fsec / 1000)?,
            Dch::Ff4 => fraction(4, tm.fsec / 100)?,
            Dch::Ff5 => fraction(5, tm.fsec / 10)?,
            Dch::Ff6 | Dch::Us => fraction(6, tm.fsec)?,
            Dch::Ssss => with_th(
                (tm.hour * 3600 + i64::from(tm.min) * 60 + i64::from(tm.sec)).to_string(),
                suffix,
            )?,
            Dch::TzLower => {
                not_for_interval()?;
                tm.tzn.map(str::to_ascii_lowercase).unwrap_or_default()
            }
            Dch::TzUpper => {
                not_for_interval()?;
                tm.tzn.map(str::to_string).unwrap_or_default()
            }
            Dch::Tzh => {
                not_for_interval()?;
                format!(
                    "{}{:02}",
                    if tm.gmtoff >= 0 { '+' } else { '-' },
                    tm.gmtoff.abs() / 3600
                )
            }
            Dch::Tzm => {
                not_for_interval()?;
                format!("{:02}", (tm.gmtoff.abs() % 3600) / 60)
            }
            Dch::Of => {
                not_for_interval()?;
                let width = if has_suffix(suffix, SUFFIX_FM) { 0 } else { 2 };
                let mut text = format!(
                    "{}{:0width$}",
                    if tm.gmtoff >= 0 { '+' } else { '-' },
                    tm.gmtoff.abs() / 3600
                );
                if tm.gmtoff.abs() % 3600 != 0 {
                    text.push_str(&format!(":{:02}", (tm.gmtoff.abs() % 3600) / 60));
                }
                text
            }
            Dch::AUpperD | Dch::BUpperC => {
                not_for_interval()?;
                (if tm.year <= 0 { "B.C." } else { "A.D." }).to_string()
            }
            Dch::AdUpper | Dch::BcUpper => {
                not_for_interval()?;
                (if tm.year <= 0 { "BC" } else { "AD" }).to_string()
            }
            Dch::ALowerD | Dch::BLowerC => {
                not_for_interval()?;
                (if tm.year <= 0 { "b.c." } else { "a.d." }).to_string()
            }
            Dch::AdLower | Dch::BcLower => {
                not_for_interval()?;
                (if tm.year <= 0 { "bc" } else { "ad" }).to_string()
            }
            Dch::MonthUpper | Dch::MonthMixed | Dch::MonthLower => {
                not_for_interval()?;
                if tm.mon == 0 {
                    continue;
                }
                name_of(
                    MONTHS_FULL[(tm.mon - 1) as usize],
                    id,
                    suffix,
                    true,
                    Dch::MonthUpper,
                    Dch::MonthLower,
                )
            }
            Dch::MonUpper | Dch::MonMixed | Dch::MonLower => {
                not_for_interval()?;
                if tm.mon == 0 {
                    continue;
                }
                name_of(
                    MONTHS_SHORT[(tm.mon - 1) as usize],
                    id,
                    suffix,
                    false,
                    Dch::MonUpper,
                    Dch::MonLower,
                )
            }
            Dch::Mm => with_th(
                number(
                    i64::from(tm.mon),
                    signed_width(i64::from(tm.mon), 2),
                    suffix,
                ),
                suffix,
            )?,
            Dch::DayUpper | Dch::DayMixed | Dch::DayLower => {
                not_for_interval()?;
                name_of(
                    DAYS_FULL[tm.wday as usize],
                    id,
                    suffix,
                    true,
                    Dch::DayUpper,
                    Dch::DayLower,
                )
            }
            Dch::DyUpper | Dch::DyMixed | Dch::DyLower => {
                not_for_interval()?;
                name_of(
                    DAYS_SHORT[tm.wday as usize],
                    id,
                    suffix,
                    false,
                    Dch::DyUpper,
                    Dch::DyLower,
                )
            }
            Dch::Ddd | Dch::Iddd => {
                let day = if id == Dch::Ddd {
                    tm.yday
                } else {
                    iso_year_day(tm.year, tm.mon, tm.mday)
                };
                with_th(number(i64::from(day), 3, suffix), suffix)?
            }
            Dch::Dd => with_th(number(i64::from(tm.mday), 2, suffix), suffix)?,
            Dch::D => {
                not_for_interval()?;
                with_th((tm.wday + 1).to_string(), suffix)?
            }
            Dch::Id => {
                not_for_interval()?;
                with_th((if tm.wday == 0 { 7 } else { tm.wday }).to_string(), suffix)?
            }
            Dch::Ww => with_th(
                number(i64::from(tm.yday.wrapping_sub(1) / 7 + 1), 2, suffix),
                suffix,
            )?,
            Dch::Iw => with_th(
                number(i64::from(iso_week(tm.year, tm.mon, tm.mday)), 2, suffix),
                suffix,
            )?,
            Dch::Q => {
                if tm.mon == 0 {
                    continue;
                }
                with_th(((tm.mon - 1) / 3 + 1).to_string(), suffix)?
            }
            Dch::Cc => {
                let century = if is_interval {
                    tm.year / 100
                } else if tm.year > 0 {
                    (tm.year - 1) / 100 + 1
                } else {
                    tm.year / 100 - 1
                };
                let text = if (-99..=99).contains(&century) {
                    number(
                        i64::from(century),
                        signed_width(i64::from(century), 2),
                        suffix,
                    )
                } else {
                    century.to_string()
                };
                with_th(text, suffix)?
            }
            Dch::YYyy => {
                let year = adjust_year(tm.year, is_interval);
                let thousands = year / 1000;
                with_th(
                    format!("{thousands},{:03}", year - thousands * 1000),
                    suffix,
                )?
            }
            Dch::Yyyy | Dch::Iyyy => {
                let year = adjusted(id == Dch::Yyyy, tm, is_interval);
                with_th(
                    number(
                        i64::from(year),
                        signed_width(i64::from(adjust_year(tm.year, is_interval)), 4),
                        suffix,
                    ),
                    suffix,
                )?
            }
            Dch::Yyy | Dch::Iyy => {
                let year = adjusted(id == Dch::Yyy, tm, is_interval);
                with_th(
                    number(
                        i64::from(year % 1000),
                        signed_width(i64::from(adjust_year(tm.year, is_interval)), 3),
                        suffix,
                    ),
                    suffix,
                )?
            }
            Dch::Yy | Dch::Iy => {
                let year = adjusted(id == Dch::Yy, tm, is_interval);
                with_th(
                    number(
                        i64::from(year % 100),
                        signed_width(i64::from(adjust_year(tm.year, is_interval)), 2),
                        suffix,
                    ),
                    suffix,
                )?
            }
            Dch::Y | Dch::I => {
                let year = adjusted(id == Dch::Y, tm, is_interval);
                with_th(format!("{:1}", year % 10), suffix)?
            }
            Dch::RmUpper | Dch::RmLower => {
                if tm.mon == 0 && tm.year == 0 {
                    continue;
                }
                let months = if id == Dch::RmUpper {
                    &ROMAN_MONTHS_UPPER
                } else {
                    &ROMAN_MONTHS_LOWER
                };
                let position = if tm.mon == 0 {
                    if tm.year >= 0 {
                        0
                    } else {
                        11
                    }
                } else if tm.mon < 0 {
                    -(tm.mon + 1)
                } else {
                    12 - tm.mon
                };
                let numeral = months[position as usize];
                if has_suffix(suffix, SUFFIX_FM) {
                    numeral.to_string()
                } else {
                    format!("{numeral:<4}")
                }
            }
            Dch::W => with_th((tm.mday.wrapping_sub(1) / 7 + 1).to_string(), suffix)?,
            Dch::J => with_th(date2j(tm.year, tm.mon, tm.mday).to_string(), suffix)?,
            Dch::Fx => continue,
        };
        out.push_str(&text);
    }
    Ok(out)
}

/// The year of the field, or the ISO year for the ISO keyword, as the
/// calendar year of `ADJUST_YEAR`.
fn adjusted(calendar: bool, tm: &TmToChar, is_interval: bool) -> i32 {
    if calendar {
        adjust_year(tm.year, is_interval)
    } else {
        adjust_year(iso_year(tm.year, tm.mon, tm.mday), is_interval)
    }
}

/// `date2isoyearday`.
fn iso_year_day(year: i32, mon: i32, mday: i32) -> i32 {
    date2j(year, mon, mday)
        .wrapping_sub(iso_week_to_julian(iso_year(year, mon, mday), 1))
        .wrapping_add(1)
}
