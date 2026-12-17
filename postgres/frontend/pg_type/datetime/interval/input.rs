//! Reads the text of an interval: PostgreSQL's `interval_in`,
//! `DecodeInterval`, `DecodeTimeForInterval` and `DecodeISO8601Interval`, with
//! the IntervalStyle `postgres` and no fields or precision.

use super::super::calendar::{USECS_PER_DAY, USECS_PER_HOUR, USECS_PER_MINUTE, USECS_PER_SEC};
use super::super::input::{
    parse_fields, parse_fraction, parse_fractional_second, special_word, strtoi64, strtoint,
    DateTimeError, Field, FieldType, Special,
};
use super::arithmetic::{interval_out_of_range, DAYS_PER_MONTH};
use super::Interval;
use crate::error::sqlstate_error;
use turso_core::{Result, Value};
use turso_pg_parser::datetime_unit::DatetimeUnit;
use turso_pg_parser::sqlstate::{
    SQLSTATE_DATETIME_FIELD_OVERFLOW, SQLSTATE_FEATURE_NOT_SUPPORTED,
    SQLSTATE_INVALID_DATETIME_FORMAT, SQLSTATE_INVALID_PARAMETER_VALUE,
    SQLSTATE_INVALID_TIME_ZONE_DISPLACEMENT_VALUE,
};

const WORK_BUFFER_LEN: usize = 256;
const MONTHS_PER_YEAR: i32 = 12;
const SQLSTATE_INTERVAL_FIELD_OVERFLOW: &str = "22015";

type Parsed<T> = std::result::Result<T, DateTimeError>;

pub(super) fn interval_input(text: &str) -> Result<Value> {
    let decoded = parse_fields(text, WORK_BUFFER_LEN)
        .and_then(|fields| decode_interval(&fields))
        .or_else(|error| match error {
            DateTimeError::BadFormat => decode_iso8601_interval(text),
            other => Err(other),
        });
    let (kind, itm) = decoded.map_err(|error| parse_error(error, text))?;
    let interval = match kind {
        Kind::Late => Interval::NOEND,
        Kind::Early => Interval::NOBEGIN,
        Kind::Delta => {
            let months = i64::from(itm.year) * i64::from(MONTHS_PER_YEAR) + i64::from(itm.mon);
            Interval {
                month: i32::try_from(months).map_err(|_| interval_out_of_range())?,
                day: itm.mday,
                time: itm.usec,
            }
        }
    };
    Ok(interval.to_value())
}

fn parse_error(error: DateTimeError, text: &str) -> turso_core::LimboError {
    match error {
        DateTimeError::FieldOverflow => sqlstate_error(
            SQLSTATE_INTERVAL_FIELD_OVERFLOW,
            format!("interval field value out of range: \"{text}\""),
            None,
        ),
        DateTimeError::MonthDayFieldOverflow => sqlstate_error(
            SQLSTATE_DATETIME_FIELD_OVERFLOW,
            format!("date/time field value out of range: \"{text}\""),
            None,
        ),
        DateTimeError::TimeZoneDisplacementOverflow => sqlstate_error(
            SQLSTATE_INVALID_TIME_ZONE_DISPLACEMENT_VALUE,
            format!("time zone displacement out of range: \"{text}\""),
            None,
        ),
        DateTimeError::BadTimeZone(zone) => sqlstate_error(
            SQLSTATE_INVALID_PARAMETER_VALUE,
            format!("time zone \"{zone}\" not recognized"),
            None,
        ),
        DateTimeError::NotSupported(message) => {
            sqlstate_error(SQLSTATE_FEATURE_NOT_SUPPORTED, message, None)
        }
        DateTimeError::BadFormat => sqlstate_error(
            SQLSTATE_INVALID_DATETIME_FORMAT,
            format!("invalid input syntax for type interval: \"{text}\""),
            None,
        ),
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Delta,
    Late,
    Early,
}

/// `pg_itm_in`: the fields as they are read, before the years are made months.
#[derive(Default)]
struct Itm {
    year: i32,
    mon: i32,
    mday: i32,
    usec: i64,
}

/// What a unit word stands for, `DTK_MICROSEC` to `DTK_MILLENNIUM`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Unit {
    Microsecond,
    Millisecond,
    Second,
    Minute,
    Hour,
    Day,
    Week,
    Month,
    Year,
    Decade,
    Century,
    Millennium,
    /// A unit that is a word but names no field of an interval: `quarter`,
    /// `timezone`, `timezone_h` and `timezone_m`. And the type that `ago`
    /// leaves, which a number cannot follow.
    Unusable,
}

enum Word {
    Unit(Unit),
    Ago,
    Ignore,
}

/// What a word of `deltatktbl` stands for. The units are those of
/// `DatetimeUnit::parse`, which reads the same table.
fn lookup_unit(word: &str) -> Option<Word> {
    match word {
        "@" => return Some(Word::Ignore),
        "ago" => return Some(Word::Ago),
        _ => {}
    }
    Some(Word::Unit(match DatetimeUnit::parse(word)? {
        DatetimeUnit::Microsecond => Unit::Microsecond,
        DatetimeUnit::Millisecond => Unit::Millisecond,
        DatetimeUnit::Second => Unit::Second,
        DatetimeUnit::Minute => Unit::Minute,
        DatetimeUnit::Hour => Unit::Hour,
        DatetimeUnit::Day => Unit::Day,
        DatetimeUnit::Week => Unit::Week,
        DatetimeUnit::Month => Unit::Month,
        DatetimeUnit::Year => Unit::Year,
        DatetimeUnit::Decade => Unit::Decade,
        DatetimeUnit::Century => Unit::Century,
        DatetimeUnit::Millennium => Unit::Millennium,
        DatetimeUnit::Quarter | DatetimeUnit::TimeZone => Unit::Unusable,
    }))
}

const BIT_YEAR: u32 = 1 << 2;
const BIT_DAY: u32 = 1 << 3;
const BIT_HOUR: u32 = 1 << 10;
const BIT_MINUTE: u32 = 1 << 11;
const BIT_SECOND: u32 = 1 << 12;
const BIT_MILLISECOND: u32 = 1 << 13;
const BIT_MICROSECOND: u32 = 1 << 14;
const BIT_MONTH: u32 = 1 << 1;
const BIT_WEEK: u32 = 1 << 24;
const BIT_DECADE: u32 = 1 << 25;
const BIT_CENTURY: u32 = 1 << 26;
const BIT_MILLENNIUM: u32 = 1 << 27;
const ALL_SECONDS: u32 = BIT_SECOND | BIT_MILLISECOND | BIT_MICROSECOND;
const TIME: u32 = BIT_HOUR | BIT_MINUTE | ALL_SECONDS;
const DATE_AND_TIME: u32 = BIT_YEAR | BIT_MONTH | BIT_DAY | TIME;

fn overflow<T>() -> Parsed<T> {
    Err(DateTimeError::FieldOverflow)
}

/// `AdjustFractMicroseconds`.
fn adjust_fract_microseconds(frac: f64, scale: i64, itm: &mut Itm) -> bool {
    if frac == 0.0 {
        return true;
    }
    let frac = frac * scale as f64;
    let mut usec = frac as i64;
    let rest = frac - usec as f64;
    if rest > 0.5 {
        usec += 1;
    } else if rest < -0.5 {
        usec -= 1;
    }
    match itm.usec.checked_add(usec) {
        Some(sum) => {
            itm.usec = sum;
            true
        }
        None => false,
    }
}

/// `AdjustFractDays`.
fn adjust_fract_days(frac: f64, scale: i32, itm: &mut Itm) -> bool {
    if frac == 0.0 {
        return true;
    }
    let frac = frac * f64::from(scale);
    let extra_days = frac as i32;
    let Some(mday) = itm.mday.checked_add(extra_days) else {
        return false;
    };
    itm.mday = mday;
    adjust_fract_microseconds(frac - f64::from(extra_days), USECS_PER_DAY, itm)
}

/// `AdjustFractYears`.
fn adjust_fract_years(frac: f64, scale: i32, itm: &mut Itm) -> bool {
    let extra_months =
        (frac * f64::from(scale) * f64::from(MONTHS_PER_YEAR)).round_ties_even() as i32;
    match itm.mon.checked_add(extra_months) {
        Some(mon) => {
            itm.mon = mon;
            true
        }
        None => false,
    }
}

/// `AdjustMicroseconds`.
fn adjust_microseconds(val: i64, fval: f64, scale: i64, itm: &mut Itm) -> bool {
    let Some(sum) = val
        .checked_mul(scale)
        .and_then(|product| itm.usec.checked_add(product))
    else {
        return false;
    };
    itm.usec = sum;
    adjust_fract_microseconds(fval, scale, itm)
}

/// `AdjustDays`.
fn adjust_days(val: i64, scale: i32, itm: &mut Itm) -> bool {
    let Ok(val) = i32::try_from(val) else {
        return false;
    };
    match val
        .checked_mul(scale)
        .and_then(|days| itm.mday.checked_add(days))
    {
        Some(mday) => {
            itm.mday = mday;
            true
        }
        None => false,
    }
}

/// `AdjustMonths`.
fn adjust_months(val: i64, itm: &mut Itm) -> bool {
    let Ok(val) = i32::try_from(val) else {
        return false;
    };
    match itm.mon.checked_add(val) {
        Some(mon) => {
            itm.mon = mon;
            true
        }
        None => false,
    }
}

/// `AdjustYears`.
fn adjust_years(val: i64, scale: i32, itm: &mut Itm) -> bool {
    let Ok(val) = i32::try_from(val) else {
        return false;
    };
    match val
        .checked_mul(scale)
        .and_then(|years| itm.year.checked_add(years))
    {
        Some(year) => {
            itm.year = year;
            true
        }
        None => false,
    }
}

/// `DecodeTimeCommon` and `DecodeTimeForInterval`: the microseconds of the
/// time `hh:mm`, `hh:mm:ss`, or `mm:ss.ff`.
fn decode_time_for_interval(text: &str) -> Parsed<i64> {
    let hours = strtoi64(text);
    if hours.overflow {
        return overflow();
    }
    let Some(rest) = hours.rest.strip_prefix(':') else {
        return Err(DateTimeError::BadFormat);
    };
    let mut hour = hours.value;
    let minutes = strtoint(rest);
    if minutes.overflow {
        return overflow();
    }
    let mut min = minutes.value;
    let (sec, fsec);
    if minutes.rest.is_empty() {
        sec = 0;
        fsec = 0;
    } else if minutes.rest.starts_with('.') {
        fsec = parse_fractional_second(minutes.rest)?;
        let moved = i32::try_from(hour).or_else(|_| overflow())?;
        sec = min;
        min = moved;
        hour = 0;
    } else if let Some(rest) = minutes.rest.strip_prefix(':') {
        let seconds = strtoint(rest);
        if seconds.overflow {
            return overflow();
        }
        sec = seconds.value;
        if seconds.rest.starts_with('.') {
            fsec = parse_fractional_second(seconds.rest)?;
        } else if seconds.rest.is_empty() {
            fsec = 0;
        } else {
            return Err(DateTimeError::BadFormat);
        }
    } else {
        return Err(DateTimeError::BadFormat);
    }
    if hour < 0
        || !(0..=59).contains(&min)
        || !(0..=60).contains(&sec)
        || !(0..=1_000_000).contains(&fsec)
    {
        return overflow();
    }
    let mut usec = i64::from(fsec);
    for (value, scale) in [
        (hour, USECS_PER_HOUR),
        (i64::from(min), USECS_PER_MINUTE),
        (i64::from(sec), USECS_PER_SEC),
    ] {
        usec = value
            .checked_mul(scale)
            .and_then(|product| usec.checked_add(product))
            .map_or_else(overflow, Ok)?;
    }
    Ok(usec)
}

/// `DecodeInterval`: the fields of an interval from the fields of its text,
/// read from the last to the first, so that a unit is known before its number.
fn decode_interval(fields: &[Field]) -> Parsed<(Kind, Itm)> {
    let mut kind = Kind::Delta;
    let mut itm = Itm::default();
    let mut is_before = false;
    let mut parsing_unit_value = false;
    let mut fmask = 0u32;
    // `None` is IGNORE_DTF: no unit has been seen yet.
    let mut unit: Option<Unit> = None;
    let last = fields.len().wrapping_sub(1);
    for (index, field) in fields.iter().enumerate().rev() {
        let mut tmask = 0u32;
        let is_time = field.kind == FieldType::Time;
        let signed_time = if field.kind == FieldType::Tz && field.text[1..].contains(':') {
            decode_time_for_interval(&field.text[1..]).ok()
        } else {
            None
        };
        if is_time || signed_time.is_some() {
            let usec = match signed_time {
                Some(usec) if field.text.starts_with('-') => {
                    usec.checked_neg().map_or_else(overflow, Ok)?
                }
                Some(usec) => usec,
                None => decode_time_for_interval(&field.text)?,
            };
            itm.usec = usec;
            tmask = TIME;
            unit = Some(Unit::Day);
            parsing_unit_value = false;
        } else if matches!(
            field.kind,
            FieldType::Tz | FieldType::Date | FieldType::Number
        ) {
            let unit_of_number = *unit.get_or_insert(Unit::Second);
            let mut unit_now = unit_of_number;
            let scanned = strtoi64(&field.text);
            if scanned.overflow {
                return overflow();
            }
            let mut val = scanned.value;
            let negative = field.text.starts_with('-');
            let fval;
            if let Some(rest) = scanned.rest.strip_prefix('-') {
                let months = strtoint(rest);
                if months.overflow || months.value < 0 || months.value >= MONTHS_PER_YEAR {
                    return overflow();
                }
                if !months.rest.is_empty() {
                    return Err(DateTimeError::BadFormat);
                }
                unit_now = Unit::Month;
                let months = if negative {
                    -months.value
                } else {
                    months.value
                };
                val = val
                    .checked_mul(i64::from(MONTHS_PER_YEAR))
                    .and_then(|years| years.checked_add(i64::from(months)))
                    .map_or_else(overflow, Ok)?;
                fval = 0.0;
            } else if scanned.rest.starts_with('.') {
                let fraction = parse_fraction(scanned.rest)?;
                fval = if negative { -fraction } else { fraction };
            } else if scanned.rest.is_empty() {
                fval = 0.0;
            } else {
                return Err(DateTimeError::BadFormat);
            }
            let adjusted = match unit_now {
                Unit::Microsecond => {
                    tmask = BIT_MICROSECOND;
                    adjust_microseconds(val, fval, 1, &mut itm)
                }
                Unit::Millisecond => {
                    tmask = BIT_MILLISECOND;
                    adjust_microseconds(val, fval, 1000, &mut itm)
                }
                Unit::Second => {
                    tmask = if fval == 0.0 { BIT_SECOND } else { ALL_SECONDS };
                    adjust_microseconds(val, fval, USECS_PER_SEC, &mut itm)
                }
                Unit::Minute => {
                    tmask = BIT_MINUTE;
                    adjust_microseconds(val, fval, USECS_PER_MINUTE, &mut itm)
                }
                Unit::Hour => {
                    tmask = BIT_HOUR;
                    unit_now = Unit::Day;
                    adjust_microseconds(val, fval, USECS_PER_HOUR, &mut itm)
                }
                Unit::Day => {
                    tmask = BIT_DAY;
                    adjust_days(val, 1, &mut itm)
                        && adjust_fract_microseconds(fval, USECS_PER_DAY, &mut itm)
                }
                Unit::Week => {
                    tmask = BIT_WEEK;
                    adjust_days(val, 7, &mut itm) && adjust_fract_days(fval, 7, &mut itm)
                }
                Unit::Month => {
                    tmask = BIT_MONTH;
                    adjust_months(val, &mut itm)
                        && adjust_fract_days(fval, DAYS_PER_MONTH, &mut itm)
                }
                Unit::Year => {
                    tmask = BIT_YEAR;
                    adjust_years(val, 1, &mut itm) && adjust_fract_years(fval, 1, &mut itm)
                }
                Unit::Decade => {
                    tmask = BIT_DECADE;
                    adjust_years(val, 10, &mut itm) && adjust_fract_years(fval, 10, &mut itm)
                }
                Unit::Century => {
                    tmask = BIT_CENTURY;
                    adjust_years(val, 100, &mut itm) && adjust_fract_years(fval, 100, &mut itm)
                }
                Unit::Millennium => {
                    tmask = BIT_MILLENNIUM;
                    adjust_years(val, 1000, &mut itm) && adjust_fract_years(fval, 1000, &mut itm)
                }
                Unit::Unusable => return Err(DateTimeError::BadFormat),
            };
            if !adjusted {
                return overflow();
            }
            unit = Some(unit_now);
            parsing_unit_value = false;
        } else if matches!(field.kind, FieldType::String | FieldType::Special) {
            if parsing_unit_value {
                return Err(DateTimeError::BadFormat);
            }
            match lookup_unit(&field.text) {
                Some(Word::Ignore) => {
                    unit = None;
                    continue;
                }
                Some(Word::Unit(found)) => {
                    unit = Some(found);
                    parsing_unit_value = true;
                }
                Some(Word::Ago) => {
                    if index != last {
                        return Err(DateTimeError::BadFormat);
                    }
                    is_before = true;
                    unit = Some(Unit::Unusable);
                }
                None => match special_word(&field.text) {
                    Some(Special::Ignore) => {
                        unit = None;
                        continue;
                    }
                    Some(special @ (Special::Late | Special::Early)) => {
                        tmask = DATE_AND_TIME;
                        if index != last {
                            return Err(DateTimeError::BadFormat);
                        }
                        kind = if matches!(special, Special::Late) {
                            Kind::Late
                        } else {
                            Kind::Early
                        };
                        unit = Some(Unit::Unusable);
                    }
                    _ => return Err(DateTimeError::BadFormat),
                },
            }
        } else {
            return Err(DateTimeError::BadFormat);
        }
        if tmask & fmask != 0 {
            return Err(DateTimeError::BadFormat);
        }
        fmask |= tmask;
    }
    if fmask == 0 || parsing_unit_value {
        return Err(DateTimeError::BadFormat);
    }
    if is_before {
        if itm.usec == i64::MIN
            || itm.mday == i32::MIN
            || itm.mon == i32::MIN
            || itm.year == i32::MIN
        {
            return overflow();
        }
        itm.usec = -itm.usec;
        itm.mday = -itm.mday;
        itm.mon = -itm.mon;
        itm.year = -itm.year;
    }
    Ok((kind, itm))
}

/// `ParseISO8601Number`: the number at the start of `text` as its integer and
/// its fractional part, and the text after it.
fn parse_iso8601_number(text: &str) -> Parsed<(i64, f64, &str)> {
    let bytes = text.as_bytes();
    if !matches!(bytes.first(), Some(b'0'..=b'9' | b'-' | b'.')) {
        return Err(DateTimeError::BadFormat);
    }
    let (value, length) = scan_double(text).ok_or(DateTimeError::BadFormat)?;
    if value.is_nan() || !(-1.0e15..=1.0e15).contains(&value) {
        return overflow();
    }
    let integer = if value >= 0.0 {
        value.floor()
    } else {
        -(-value).floor()
    };
    Ok((integer as i64, value - integer, &text[length..]))
}

/// C's `strtod` on the digits, with an optional sign, fraction and exponent,
/// and `inf` and `nan`. None when the text holds no number, or one that is
/// too large for a double.
fn scan_double(text: &str) -> Option<(f64, usize)> {
    let bytes = text.as_bytes();
    let mut i = 0;
    if matches!(bytes.first(), Some(b'-' | b'+')) {
        i += 1;
    }
    let lower = text[i..].to_ascii_lowercase();
    for (word, value) in [
        ("infinity", f64::INFINITY),
        ("inf", f64::INFINITY),
        ("nan", f64::NAN),
    ] {
        if lower.starts_with(word) {
            let signed = if bytes[0] == b'-' { -value } else { value };
            return Some((signed, i + word.len()));
        }
    }
    let digits_start = i;
    while bytes.get(i).is_some_and(u8::is_ascii_digit) {
        i += 1;
    }
    let mut digits = i - digits_start;
    if bytes.get(i) == Some(&b'.') {
        i += 1;
        let fraction_start = i;
        while bytes.get(i).is_some_and(u8::is_ascii_digit) {
            i += 1;
        }
        digits += i - fraction_start;
    }
    if digits == 0 {
        return None;
    }
    if matches!(bytes.get(i), Some(b'e' | b'E')) {
        let mut j = i + 1;
        if matches!(bytes.get(j), Some(b'-' | b'+')) {
            j += 1;
        }
        if bytes.get(j).is_some_and(u8::is_ascii_digit) {
            while bytes.get(j).is_some_and(u8::is_ascii_digit) {
                j += 1;
            }
            i = j;
        }
    }
    let value: f64 = text[..i].parse().ok()?;
    value.is_finite().then_some((value, i))
}

/// `ISO8601IntegerWidth`: the number of digits before a fraction.
fn iso8601_integer_width(text: &str) -> usize {
    text.strip_prefix('-')
        .unwrap_or(text)
        .bytes()
        .take_while(u8::is_ascii_digit)
        .count()
}

/// `DecodeISO8601Interval`: `P1Y2M3DT4H5M6S`, `P0001-02-03T04:05:06`.
fn decode_iso8601_interval(text: &str) -> Parsed<(Kind, Itm)> {
    let mut itm = Itm::default();
    if text.len() < 2 || !text.starts_with('P') {
        return Err(DateTimeError::BadFormat);
    }
    let mut rest = &text[1..];
    let mut date_part = true;
    let mut have_field = false;
    while !rest.is_empty() {
        if let Some(after) = rest.strip_prefix('T') {
            date_part = false;
            have_field = false;
            rest = after;
            continue;
        }
        let field_start = rest;
        let (val, fval, after) = parse_iso8601_number(rest)?;
        let unit = after.chars().next();
        rest = unit.map_or(after, |unit| &after[unit.len_utf8()..]);
        let adjusted = if date_part {
            match unit {
                Some('Y') => {
                    adjust_years(val, 1, &mut itm) && adjust_fract_years(fval, 1, &mut itm)
                }
                Some('M') => {
                    adjust_months(val, &mut itm)
                        && adjust_fract_days(fval, DAYS_PER_MONTH, &mut itm)
                }
                Some('W') => adjust_days(val, 7, &mut itm) && adjust_fract_days(fval, 7, &mut itm),
                Some('D') => {
                    adjust_days(val, 1, &mut itm)
                        && adjust_fract_microseconds(fval, USECS_PER_DAY, &mut itm)
                }
                Some('T') | None | Some('-') => {
                    let basic = matches!(unit, Some('T') | None)
                        && iso8601_integer_width(field_start) == 8
                        && !have_field;
                    if basic {
                        let adjusted = adjust_years(val / 10000, 1, &mut itm)
                            && adjust_months((val / 100) % 100, &mut itm)
                            && adjust_days(val % 100, 1, &mut itm)
                            && adjust_fract_microseconds(fval, USECS_PER_DAY, &mut itm);
                        if !adjusted {
                            return overflow();
                        }
                        if unit.is_none() {
                            return Ok((Kind::Delta, itm));
                        }
                    } else {
                        if have_field {
                            return Err(DateTimeError::BadFormat);
                        }
                        let adjusted =
                            adjust_years(val, 1, &mut itm) && adjust_fract_years(fval, 1, &mut itm);
                        if !adjusted {
                            return overflow();
                        }
                        if unit.is_none() {
                            return Ok((Kind::Delta, itm));
                        }
                        if unit == Some('-') {
                            match decode_extended_date(&mut itm, rest)? {
                                Some(time) => rest = time,
                                None => return Ok((Kind::Delta, itm)),
                            }
                        }
                    }
                    date_part = false;
                    have_field = false;
                    continue;
                }
                Some(_) => return Err(DateTimeError::BadFormat),
            }
        } else {
            match unit {
                Some('H') => adjust_microseconds(val, fval, USECS_PER_HOUR, &mut itm),
                Some('M') => adjust_microseconds(val, fval, USECS_PER_MINUTE, &mut itm),
                Some('S') => adjust_microseconds(val, fval, USECS_PER_SEC, &mut itm),
                None | Some(':') => {
                    if unit.is_none() && iso8601_integer_width(field_start) == 6 && !have_field {
                        let adjusted =
                            adjust_microseconds(val / 10000, 0.0, USECS_PER_HOUR, &mut itm)
                                && adjust_microseconds(
                                    (val / 100) % 100,
                                    0.0,
                                    USECS_PER_MINUTE,
                                    &mut itm,
                                )
                                && adjust_microseconds(val % 100, 0.0, USECS_PER_SEC, &mut itm)
                                && adjust_fract_microseconds(fval, 1, &mut itm);
                        if !adjusted {
                            return overflow();
                        }
                        return Ok((Kind::Delta, itm));
                    }
                    if have_field {
                        return Err(DateTimeError::BadFormat);
                    }
                    if !adjust_microseconds(val, fval, USECS_PER_HOUR, &mut itm) {
                        return overflow();
                    }
                    if unit.is_none() {
                        return Ok((Kind::Delta, itm));
                    }
                    decode_extended_time(&mut itm, rest)?;
                    return Ok((Kind::Delta, itm));
                }
                Some(_) => return Err(DateTimeError::BadFormat),
            }
        };
        if !adjusted {
            return overflow();
        }
        have_field = true;
    }
    Ok((Kind::Delta, itm))
}

/// The rest of the extended alternative format of the date part, `0001-02-03`,
/// after its year and the `-` that follows. Gives the text after a `T` when
/// the time part follows, and `None` when the interval ends here.
fn decode_extended_date<'a>(itm: &mut Itm, text: &'a str) -> Parsed<Option<&'a str>> {
    let (val, fval, rest) = parse_iso8601_number(text)?;
    if !(adjust_months(val, itm) && adjust_fract_days(fval, DAYS_PER_MONTH, itm)) {
        return overflow();
    }
    if rest.is_empty() {
        return Ok(None);
    }
    if let Some(time) = rest.strip_prefix('T') {
        return Ok(Some(time));
    }
    let Some(day) = rest.strip_prefix('-') else {
        return Err(DateTimeError::BadFormat);
    };
    let (val, fval, rest) = parse_iso8601_number(day)?;
    if !(adjust_days(val, 1, itm) && adjust_fract_microseconds(fval, USECS_PER_DAY, itm)) {
        return overflow();
    }
    if rest.is_empty() {
        return Ok(None);
    }
    match rest.strip_prefix('T') {
        Some(time) => Ok(Some(time)),
        None => Err(DateTimeError::BadFormat),
    }
}

/// The rest of the extended alternative format of the time part, `04:05:06`,
/// after its hours and the `:` that follows.
fn decode_extended_time(itm: &mut Itm, text: &str) -> Parsed<()> {
    let (val, fval, rest) = parse_iso8601_number(text)?;
    if !adjust_microseconds(val, fval, USECS_PER_MINUTE, itm) {
        return overflow();
    }
    if rest.is_empty() {
        return Ok(());
    }
    let Some(seconds) = rest.strip_prefix(':') else {
        return Err(DateTimeError::BadFormat);
    };
    let (val, fval, rest) = parse_iso8601_number(seconds)?;
    if !adjust_microseconds(val, fval, USECS_PER_SEC, itm) {
        return overflow();
    }
    if rest.is_empty() {
        Ok(())
    } else {
        Err(DateTimeError::BadFormat)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pg_type::datetime::interval::output::interval_text;

    fn read(text: &str) -> Result<String, String> {
        match interval_input(text) {
            Ok(value) => Ok(interval_text(
                Interval::from_value(&value).expect("an interval"),
            )),
            Err(error) => Err(error.to_string()),
        }
    }

    #[test]
    fn the_formats_of_postgres_are_read() {
        for (text, expected) in [
            ("1 day", "1 day"),
            (
                "1 year 2 months 3 days 04:05:06.789",
                "1 year 2 mons 3 days 04:05:06.789",
            ),
            ("@ 1 minute ago", "-00:01:00"),
            ("1-2", "1 year 2 mons"),
            ("-1 2:03:04", "-1 days +02:03:04"),
            ("P1Y2M3DT4H5M6S", "1 year 2 mons 3 days 04:05:06"),
            ("P0001-02-03T04:05:06", "1 year 2 mons 3 days 04:05:06"),
            ("1.5 months", "1 mon 15 days"),
            ("infinity", "infinity"),
            ("-infinity", "-infinity"),
            ("2 weeks 3 hrs", "14 days 03:00:00"),
        ] {
            assert_eq!(read(text), Ok(expected.to_string()), "{text}");
        }
    }

    #[test]
    fn a_text_that_is_not_an_interval_is_refused() {
        for text in [
            "",
            "day",
            "1 day day",
            "1 foo",
            "5 days ago 1 day",
            "1 quarter",
        ] {
            assert!(read(text).is_err(), "{text}");
        }
    }
}
