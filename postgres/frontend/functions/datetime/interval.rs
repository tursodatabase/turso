//! The parser and the writer of intervals: `DecodeInterval`,
//! `DecodeISO8601Interval` and `EncodeInterval`.

use std::fmt::Write;

use super::cstring::{at, cstr, strchr, strspn_digits, strtod, strtoint, strtol};
use super::decode::{decode_time_common, parse_fraction, ParsedDateTime};
use super::encode::append_seconds;
use super::tokens::{decode_special, decode_units};
use super::*;
use crate::functions::timestamp::interval_mask;

/// `DecodeInterval`: reads the fields of [parse_date_time] as an interval.
///
/// `range` is the range of the type modifier of the interval
/// (`INTERVAL_RANGE`): it says which unit a number without a unit has.
/// `interval_style` is `IntervalStyle`. The result is `DTK_DELTA` and the
/// fields, or `DTK_LATE` or `DTK_EARLY` for an infinite interval, whose
/// fields mean nothing.
///
/// A number of days can be before an `hh:mm:ss` field without its unit.
pub(crate) fn decode_interval(
    fields: &mut ParsedDateTime,
    range: i32,
    interval_style: i32,
) -> Result<(i32, PgItmIn), DtErr> {
    let (buf, field, ftype) = fields.parts();
    let nf = field.len();
    let mut force_negative = false;
    let mut is_before = false;
    let mut parsing_unit_val = false;
    let mut fmask: i32 = 0;
    let mut tmask: i32;

    let mut dtype = DTK_DELTA;
    let mut ty = IGNORE_DTF;
    let mut itm_in = PgItmIn::default();

    // The SQL standard says that '-1 1:00:00' is a negative day and a
    // negative hour. PostgreSQL's own style says a negative day and a
    // positive hour. In the style `sql_standard`, the sign at the start
    // applies to all the fields when no other field has a sign. Other signs
    // show the output of PostgreSQL's own style, which gives each field
    // after a negative field its sign.
    if interval_style == INTSTYLE_SQL_STANDARD && nf > 0 && at(buf, field[0]) == b'-' {
        force_negative = true;
        for &start in &field[1..] {
            if matches!(at(buf, start), b'-' | b'+') {
                force_negative = false;
                break;
            }
        }
    }

    // From the last field to the first: a unit is after its value.
    for i in (0..nf).rev() {
        // `DTK_TZ` is a sign and digits, also with ':', '.' and '-'. With a
        // colon it is a signed hh:mm or hh:mm:ss, when it reads as one. If
        // not, it is a signed number, as below.
        let mut signed_time = false;
        if ftype[i] == DTK_TZ {
            assert!(matches!(at(buf, field[i]), b'-' | b'+'));
            signed_time = strchr(buf, field[i] + 1, b':').is_some()
                && decode_time_for_interval(buf, field[i] + 1, range, &mut itm_in).is_ok();
        }

        match ftype[i] {
            DTK_TIME | DTK_TZ if ftype[i] == DTK_TIME || signed_time => {
                if ftype[i] == DTK_TIME {
                    decode_time_for_interval(buf, field[i], range, &mut itm_in)?;
                } else if at(buf, field[i]) == b'-' {
                    // The sign of the time.
                    itm_in.tm_usec = itm_in.tm_usec.checked_neg().ok_or(DtErr::FieldOverflow)?;
                }
                tmask = DTK_TIME_M;
                if force_negative && itm_in.tm_usec > 0 {
                    itm_in.tm_usec = -itm_in.tm_usec;
                }
                // A number before the time, without a unit, is days:
                // '1 +02:03'.
                ty = DTK_DAY;
                parsing_unit_val = false;
            }

            DTK_TZ | DTK_DATE | DTK_NUMBER => {
                if ty == IGNORE_DTF {
                    // The type modifier says what the last field is.
                    const YEAR_M: i32 = interval_mask(YEAR);
                    const MONTH_M: i32 = interval_mask(MONTH);
                    const DAY_M: i32 = interval_mask(DAY);
                    const HOUR_M: i32 = interval_mask(HOUR);
                    const MINUTE_M: i32 = interval_mask(MINUTE);
                    ty = match range {
                        YEAR_M => DTK_YEAR,
                        MONTH_M => DTK_MONTH,
                        r if r == YEAR_M | MONTH_M => DTK_MONTH,
                        DAY_M => DTK_DAY,
                        HOUR_M => DTK_HOUR,
                        r if r == DAY_M | HOUR_M => DTK_HOUR,
                        MINUTE_M => DTK_MINUTE,
                        r if r == HOUR_M | MINUTE_M => DTK_MINUTE,
                        r if r == DAY_M | HOUR_M | MINUTE_M => DTK_MINUTE,
                        _ => DTK_SECOND,
                    };
                }

                let (mut val, cp, erange) = strtol(buf, field[i]);
                if erange {
                    return Err(DtErr::FieldOverflow);
                }

                let mut fval;
                if at(buf, cp) == b'-' {
                    // The form "years-months" of SQL.
                    let (mut val2, cp, erange) = strtoint(buf, cp + 1);
                    if erange || !(0..MONTHS_PER_YEAR).contains(&val2) {
                        return Err(DtErr::FieldOverflow);
                    }
                    if at(buf, cp) != 0 {
                        return Err(DtErr::BadFormat);
                    }
                    ty = DTK_MONTH;
                    if at(buf, field[i]) == b'-' {
                        val2 = -val2;
                    }
                    val = val
                        .checked_mul(i64::from(MONTHS_PER_YEAR))
                        .and_then(|val| val.checked_add(i64::from(val2)))
                        .ok_or(DtErr::FieldOverflow)?;
                    fval = 0.0;
                } else if at(buf, cp) == b'.' {
                    fval = parse_fraction(buf, cp)?;
                    if at(buf, field[i]) == b'-' {
                        fval = -fval;
                    }
                } else if at(buf, cp) == 0 {
                    fval = 0.0;
                } else {
                    return Err(DtErr::BadFormat);
                }

                if force_negative {
                    // The two have one sign already.
                    if val > 0 {
                        val = -val;
                    }
                    if fval > 0.0 {
                        fval = -fval;
                    }
                }

                let ok;
                (ok, tmask) = match ty {
                    DTK_MICROSEC => (
                        adjust_microseconds(val, fval, 1, &mut itm_in),
                        dtk_m(MICROSECOND),
                    ),
                    DTK_MILLISEC => (
                        adjust_microseconds(val, fval, 1000, &mut itm_in),
                        dtk_m(MILLISECOND),
                    ),
                    DTK_SECOND => (
                        adjust_microseconds(val, fval, USECS_PER_SEC, &mut itm_in),
                        // A fraction of a second is also the milliseconds
                        // and the microseconds.
                        if fval == 0.0 {
                            dtk_m(SECOND)
                        } else {
                            DTK_ALL_SECS_M
                        },
                    ),
                    DTK_MINUTE => (
                        adjust_microseconds(val, fval, USECS_PER_MINUTE, &mut itm_in),
                        dtk_m(MINUTE),
                    ),
                    DTK_HOUR => {
                        let ok = adjust_microseconds(val, fval, USECS_PER_HOUR, &mut itm_in);
                        // The field before this one is days.
                        if ok {
                            ty = DTK_DAY;
                        }
                        (ok, dtk_m(HOUR))
                    }
                    DTK_DAY => (
                        adjust_days(val, 1, &mut itm_in)
                            && adjust_fract_microseconds(fval, USECS_PER_DAY, &mut itm_in),
                        dtk_m(DAY),
                    ),
                    DTK_WEEK => (
                        adjust_days(val, 7, &mut itm_in) && adjust_fract_days(fval, 7, &mut itm_in),
                        dtk_m(WEEK),
                    ),
                    DTK_MONTH => (
                        adjust_months(val, &mut itm_in)
                            && adjust_fract_days(fval, DAYS_PER_MONTH, &mut itm_in),
                        dtk_m(MONTH),
                    ),
                    DTK_YEAR => (
                        adjust_years(val, 1, &mut itm_in)
                            && adjust_fract_years(fval, 1, &mut itm_in),
                        dtk_m(YEAR),
                    ),
                    DTK_DECADE => (
                        adjust_years(val, 10, &mut itm_in)
                            && adjust_fract_years(fval, 10, &mut itm_in),
                        dtk_m(DECADE),
                    ),
                    DTK_CENTURY => (
                        adjust_years(val, 100, &mut itm_in)
                            && adjust_fract_years(fval, 100, &mut itm_in),
                        dtk_m(CENTURY),
                    ),
                    DTK_MILLENNIUM => (
                        adjust_years(val, 1000, &mut itm_in)
                            && adjust_fract_years(fval, 1000, &mut itm_in),
                        dtk_m(MILLENNIUM),
                    ),
                    _ => return Err(DtErr::BadFormat),
                };
                if !ok {
                    return Err(DtErr::FieldOverflow);
                }
                parsing_unit_val = false;
            }

            DTK_STRING | DTK_SPECIAL => {
                // Two units, one after the other.
                if parsing_unit_val {
                    return Err(DtErr::BadFormat);
                }
                let token = cstr(buf, field[i]);
                let mut uval;
                (ty, uval) = decode_units(token);
                if ty == UNKNOWN_FIELD {
                    (ty, uval) = decode_special(token);
                }
                if ty == IGNORE_DTF {
                    continue;
                }

                tmask = 0;
                match ty {
                    UNITS => {
                        ty = uval;
                        parsing_unit_val = true;
                    }
                    AGO => {
                        // "ago" is at the end of the interval only.
                        if i != nf - 1 {
                            return Err(DtErr::BadFormat);
                        }
                        is_before = true;
                        ty = uval;
                    }
                    RESERV => {
                        tmask = DTK_DATE_M | DTK_TIME_M;

                        // Only the words of the infinite intervals.
                        if uval != DTK_LATE && uval != DTK_EARLY {
                            return Err(DtErr::BadFormat);
                        }

                        // Nothing is after infinity. "ago" could change its
                        // sign, but a signed infinity is clearer.
                        if i != nf - 1 {
                            return Err(DtErr::BadFormat);
                        }

                        dtype = uval;
                    }
                    _ => return Err(DtErr::BadFormat),
                }
            }

            _ => return Err(DtErr::BadFormat),
        }

        if (tmask & fmask) != 0 {
            return Err(DtErr::BadFormat);
        }
        fmask |= tmask;
    }

    // At least one field of time.
    if fmask == 0 {
        return Err(DtErr::BadFormat);
    }

    // A unit that no value used.
    if parsing_unit_val {
        return Err(DtErr::BadFormat);
    }

    // "ago" negates all the fields.
    if is_before {
        if itm_in.tm_usec == i64::MIN
            || itm_in.tm_mday == i32::MIN
            || itm_in.tm_mon == i32::MIN
            || itm_in.tm_year == i32::MIN
        {
            return Err(DtErr::FieldOverflow);
        }
        itm_in.tm_usec = -itm_in.tm_usec;
        itm_in.tm_mday = -itm_in.tm_mday;
        itm_in.tm_mon = -itm_in.tm_mon;
        itm_in.tm_year = -itm_in.tm_year;
    }

    Ok((dtype, itm_in))
}

/// `DecodeISO8601Interval`: reads an interval of ISO 8601, in the "format
/// with designators" or in the "alternative format":
///
/// ```text
/// P1D                     1 day
/// PT1H                    1 hour
/// P2Y6M7DT1H30M           2 years 6 months 7 days 1 hour 30 minutes
/// P0002-06-07T01:30:00    the same value in the alternative format
/// ```
///
/// Other than the standard says, a week field ('W') can be with other
/// units, and each field can have a fraction. A text that is not of ISO
/// 8601 gives [DtErr::BadFormat], so that the caller reports the right
/// error.
pub(crate) fn decode_iso8601_interval(str: &str) -> Result<(i32, PgItmIn), DtErr> {
    let s = str.as_bytes();
    let mut datepart = true;
    let mut havefield = false;
    let mut itm_in = PgItmIn::default();
    let done = |itm_in: PgItmIn| Ok((DTK_DELTA, itm_in));
    let overflow = |ok: bool| {
        if ok {
            Ok(())
        } else {
            Err(DtErr::FieldOverflow)
        }
    };

    if s.len() < 2 || s[0] != b'P' {
        return Err(DtErr::BadFormat);
    }

    let mut str = 1;
    while at(s, str) != 0 {
        if at(s, str) == b'T' {
            // The time part starts.
            datepart = false;
            havefield = false;
            str += 1;
            continue;
        }

        let fieldstart = str;
        let (mut val, mut fval);
        (str, val, fval) = parse_iso8601_number(s, str)?;

        // This can read the NUL at the end. Each arm below returns then.
        let unit = at(s, str);
        str += 1;

        if datepart {
            match unit {
                b'Y' => overflow(
                    adjust_years(val, 1, &mut itm_in) && adjust_fract_years(fval, 1, &mut itm_in),
                )?,
                b'M' => overflow(
                    adjust_months(val, &mut itm_in)
                        && adjust_fract_days(fval, DAYS_PER_MONTH, &mut itm_in),
                )?,
                b'W' => overflow(
                    adjust_days(val, 7, &mut itm_in) && adjust_fract_days(fval, 7, &mut itm_in),
                )?,
                b'D' => overflow(
                    adjust_days(val, 1, &mut itm_in)
                        && adjust_fract_microseconds(fval, USECS_PER_DAY, &mut itm_in),
                )?,
                b'T' | 0 | b'-' => {
                    // The alternative format of ISO 8601 4.4.3.3. Eight
                    // digits are the basic form, yyyymmdd.
                    if unit != b'-' && iso8601_integer_width(s, fieldstart) == 8 && !havefield {
                        overflow(
                            adjust_years(val / 10000, 1, &mut itm_in)
                                && adjust_months((val / 100) % 100, &mut itm_in)
                                && adjust_days(val % 100, 1, &mut itm_in)
                                && adjust_fract_microseconds(fval, USECS_PER_DAY, &mut itm_in),
                        )?;
                        if unit == 0 {
                            return done(itm_in);
                        }
                        datepart = false;
                        havefield = false;
                        continue;
                    }

                    // The extended form, yyyy-mm-dd.
                    if havefield {
                        return Err(DtErr::BadFormat);
                    }

                    overflow(
                        adjust_years(val, 1, &mut itm_in)
                            && adjust_fract_years(fval, 1, &mut itm_in),
                    )?;
                    if unit == 0 {
                        return done(itm_in);
                    }
                    if unit == b'T' {
                        datepart = false;
                        havefield = false;
                        continue;
                    }

                    (str, val, fval) = parse_iso8601_number(s, str)?;
                    overflow(
                        adjust_months(val, &mut itm_in)
                            && adjust_fract_days(fval, DAYS_PER_MONTH, &mut itm_in),
                    )?;
                    if at(s, str) == 0 {
                        return done(itm_in);
                    }
                    if at(s, str) == b'T' {
                        datepart = false;
                        havefield = false;
                        continue;
                    }
                    if at(s, str) != b'-' {
                        return Err(DtErr::BadFormat);
                    }
                    str += 1;

                    (str, val, fval) = parse_iso8601_number(s, str)?;
                    overflow(
                        adjust_days(val, 1, &mut itm_in)
                            && adjust_fract_microseconds(fval, USECS_PER_DAY, &mut itm_in),
                    )?;
                    if at(s, str) == 0 {
                        return done(itm_in);
                    }
                    if at(s, str) == b'T' {
                        datepart = false;
                        havefield = false;
                        continue;
                    }
                    return Err(DtErr::BadFormat);
                }
                // Not a unit of a date.
                _ => return Err(DtErr::BadFormat),
            }
        } else {
            match unit {
                b'H' => overflow(adjust_microseconds(val, fval, USECS_PER_HOUR, &mut itm_in))?,
                b'M' => overflow(adjust_microseconds(
                    val,
                    fval,
                    USECS_PER_MINUTE,
                    &mut itm_in,
                ))?,
                b'S' => overflow(adjust_microseconds(val, fval, USECS_PER_SEC, &mut itm_in))?,
                0 | b':' => {
                    // The alternative format. Six digits are the basic
                    // form, hhmmss.
                    if unit == 0 && iso8601_integer_width(s, fieldstart) == 6 && !havefield {
                        overflow(
                            adjust_microseconds(val / 10000, 0.0, USECS_PER_HOUR, &mut itm_in)
                                && adjust_microseconds(
                                    (val / 100) % 100,
                                    0.0,
                                    USECS_PER_MINUTE,
                                    &mut itm_in,
                                )
                                && adjust_microseconds(val % 100, 0.0, USECS_PER_SEC, &mut itm_in)
                                && adjust_fract_microseconds(fval, 1, &mut itm_in),
                        )?;
                        return done(itm_in);
                    }

                    // The extended form, hh:mm:ss.
                    if havefield {
                        return Err(DtErr::BadFormat);
                    }

                    overflow(adjust_microseconds(val, fval, USECS_PER_HOUR, &mut itm_in))?;
                    if unit == 0 {
                        return done(itm_in);
                    }

                    (str, val, fval) = parse_iso8601_number(s, str)?;
                    overflow(adjust_microseconds(
                        val,
                        fval,
                        USECS_PER_MINUTE,
                        &mut itm_in,
                    ))?;
                    if at(s, str) == 0 {
                        return done(itm_in);
                    }
                    if at(s, str) != b':' {
                        return Err(DtErr::BadFormat);
                    }
                    str += 1;

                    (str, val, fval) = parse_iso8601_number(s, str)?;
                    overflow(adjust_microseconds(val, fval, USECS_PER_SEC, &mut itm_in))?;
                    if at(s, str) == 0 {
                        return done(itm_in);
                    }
                    return Err(DtErr::BadFormat);
                }
                // Not a unit of a time.
                _ => return Err(DtErr::BadFormat),
            }
        }

        havefield = true;
    }

    done(itm_in)
}

/// `EncodeInterval`: writes the interval `itm` in the style `style`, a
/// value of `IntervalStyle`.
///
/// The style `iso_8601` is the "format with designators", such as
/// `P1Y1M1DT1H1M1.12345S`. The style `sql_standard` writes a "year-month
/// literal" such as `2-3` or a "day-time literal" such as `4 5:6:7`.
pub(crate) fn encode_interval(itm: &PgItm, style: i32, str: &mut String) {
    let mut year = itm.tm_year;
    let mut mon = itm.tm_mon;
    // `tm_mday` can be the least `int`, which has no negation in `int`.
    let mut mday = i64::from(itm.tm_mday);
    let mut hour = itm.tm_hour;
    let mut min = itm.tm_min;
    let mut sec = itm.tm_sec;
    let mut fsec = itm.tm_usec;
    let mut is_before = false;
    let mut is_zero = true;

    // The year and the month have one sign, because the stored interval
    // has them in one number of months.
    match style {
        INTSTYLE_SQL_STANDARD => {
            let has_negative =
                year < 0 || mon < 0 || mday < 0 || hour < 0 || min < 0 || sec < 0 || fsec < 0;
            let has_positive =
                year > 0 || mon > 0 || mday > 0 || hour > 0 || min > 0 || sec > 0 || fsec > 0;
            let has_year_month = year != 0 || mon != 0;
            let has_day_time = mday != 0 || hour != 0 || min != 0 || sec != 0 || fsec != 0;
            let has_day = mday != 0;
            let sql_standard_value =
                !(has_negative && has_positive || has_year_month && has_day_time);

            // The standard has one sign before the interval. That is not
            // possible when the fields have two signs.
            if has_negative && sql_standard_value {
                str.push('-');
                year = -year;
                mon = -mon;
                mday = -mday;
                hour = -hour;
                min = -min;
                sec = -sec;
                fsec = -fsec;
            }

            if !has_negative && !has_positive {
                str.push('0');
            } else if !sql_standard_value {
                // Not a value of the standard: each part has its sign, so
                // that fields of two signs are clear.
                let year_sign = if year < 0 || mon < 0 { '-' } else { '+' };
                let day_sign = if mday < 0 { '-' } else { '+' };
                let sec_sign = if hour < 0 || min < 0 || sec < 0 || fsec < 0 {
                    '-'
                } else {
                    '+'
                };
                let _ = write!(
                    str,
                    "{year_sign}{}-{} {day_sign}{} {sec_sign}{}:{:02}:",
                    year.unsigned_abs(),
                    mon.unsigned_abs(),
                    mday.unsigned_abs(),
                    hour.unsigned_abs(),
                    min.unsigned_abs()
                );
                append_seconds(str, sec, fsec, MAX_INTERVAL_PRECISION, true);
            } else if has_year_month {
                let _ = write!(str, "{year}-{mon}");
            } else if has_day {
                let _ = write!(str, "{mday} {hour}:{min:02}:");
                append_seconds(str, sec, fsec, MAX_INTERVAL_PRECISION, true);
            } else {
                let _ = write!(str, "{hour}:{min:02}:");
                append_seconds(str, sec, fsec, MAX_INTERVAL_PRECISION, true);
            }
        }

        INTSTYLE_ISO_8601 => {
            // Zero has one field, so that the text is not empty.
            if year == 0 && mon == 0 && mday == 0 && hour == 0 && min == 0 && sec == 0 && fsec == 0
            {
                str.push_str("PT0S");
                return;
            }
            str.push('P');
            add_iso8601_int_part(str, i64::from(year), 'Y');
            add_iso8601_int_part(str, i64::from(mon), 'M');
            add_iso8601_int_part(str, mday, 'D');
            if hour != 0 || min != 0 || sec != 0 || fsec != 0 {
                str.push('T');
            }
            add_iso8601_int_part(str, hour, 'H');
            add_iso8601_int_part(str, i64::from(min), 'M');
            if sec != 0 || fsec != 0 {
                if sec < 0 || fsec < 0 {
                    str.push('-');
                }
                append_seconds(str, sec, fsec, MAX_INTERVAL_PRECISION, false);
                str.push('S');
            }
        }

        // As PostgreSQL before 8.4 wrote with the date style ISO.
        INTSTYLE_POSTGRES => {
            add_postgres_int_part(str, i64::from(year), "year", &mut is_zero, &mut is_before);
            // "mon" and not "month": the text is as it always was.
            add_postgres_int_part(str, i64::from(mon), "mon", &mut is_zero, &mut is_before);
            add_postgres_int_part(str, mday, "day", &mut is_zero, &mut is_before);
            if is_zero || hour != 0 || min != 0 || sec != 0 || fsec != 0 {
                let minus = hour < 0 || min < 0 || sec < 0 || fsec < 0;
                let _ = write!(
                    str,
                    "{}{}{:02}:{:02}:",
                    if is_zero { "" } else { " " },
                    if minus {
                        "-"
                    } else if is_before {
                        "+"
                    } else {
                        ""
                    },
                    hour.unsigned_abs(),
                    min.unsigned_abs()
                );
                append_seconds(str, sec, fsec, MAX_INTERVAL_PRECISION, true);
            }
        }

        // `INTSTYLE_POSTGRES_VERBOSE`: as PostgreSQL before 8.4 wrote with
        // another date style.
        _ => {
            str.push('@');
            add_verbose_int_part(str, i64::from(year), "year", &mut is_zero, &mut is_before);
            add_verbose_int_part(str, i64::from(mon), "mon", &mut is_zero, &mut is_before);
            add_verbose_int_part(str, mday, "day", &mut is_zero, &mut is_before);
            add_verbose_int_part(str, hour, "hour", &mut is_zero, &mut is_before);
            add_verbose_int_part(str, i64::from(min), "min", &mut is_zero, &mut is_before);
            if sec != 0 || fsec != 0 {
                str.push(' ');
                if sec < 0 || (sec == 0 && fsec < 0) {
                    if is_zero {
                        is_before = true;
                    } else if !is_before {
                        str.push('-');
                    }
                } else if is_before {
                    str.push('-');
                }
                append_seconds(str, sec, fsec, MAX_INTERVAL_PRECISION, false);
                // The text has "ago" and no negative numbers.
                let plural = sec.unsigned_abs() != 1 || fsec != 0;
                str.push_str(if plural { " secs" } else { " sec" });
                is_zero = false;
            }
            // Zero is a zero without a unit.
            if is_zero {
                str.push_str(" 0");
            }
            if is_before {
                str.push_str(" ago");
            }
        }
    }
}

/// `DecodeTimeForInterval`: adds a time with delimiters to
/// `itm_in.tm_usec`. On an error, `tm_usec` can have a part of the time.
fn decode_time_for_interval(
    s: &[u8],
    str: usize,
    range: i32,
    itm_in: &mut PgItmIn,
) -> Result<(), DtErr> {
    let itm = decode_time_common(s, str, range)?;

    itm_in.tm_usec = i64::from(itm.tm_usec);
    if !int64_multiply_add(itm.tm_hour, USECS_PER_HOUR, &mut itm_in.tm_usec)
        || !int64_multiply_add(i64::from(itm.tm_min), USECS_PER_MINUTE, &mut itm_in.tm_usec)
        || !int64_multiply_add(i64::from(itm.tm_sec), USECS_PER_SEC, &mut itm_in.tm_usec)
    {
        return Err(DtErr::FieldOverflow);
    }
    Ok(())
}

/// `ParseISO8601Number`: reads a decimal number at `str`. The result is
/// the position after it, its integer part and its fraction.
///
/// The number is each text that `strtod` reads, also with an exponent.
/// A `double` is not exact above 2^53, so the number must be at most 1e15:
/// the integer part is then exact, and the fraction is less than 1.
fn parse_iso8601_number(s: &[u8], str: usize) -> Result<(usize, i64, f64), DtErr> {
    if !(at(s, str).is_ascii_digit() || at(s, str) == b'-' || at(s, str) == b'.') {
        return Err(DtErr::BadFormat);
    }
    let (val, end, erange) = strtod(s, str);
    // Nothing that looks like a number.
    if end == str || erange {
        return Err(DtErr::BadFormat);
    }
    // Too large, infinite, or not a number.
    if val.is_nan() || !(-1.0e15..=1.0e15).contains(&val) {
        return Err(DtErr::FieldOverflow);
    }
    // Toward zero.
    let ipart = if val >= 0.0 {
        val.floor() as i64
    } else {
        -((-val).floor()) as i64
    };
    let fpart = val - ipart as f64;
    assert!(fpart > -1.0 && fpart < 1.0);
    Ok((end, ipart, fpart))
}

/// `ISO8601IntegerWidth`: the number of digits of the integer part of the
/// field at `fieldstart`, without its sign.
fn iso8601_integer_width(s: &[u8], fieldstart: usize) -> usize {
    let start = if at(s, fieldstart) == b'-' {
        fieldstart + 1
    } else {
        fieldstart
    };
    strspn_digits(s, start, false)
}

/// `int64_multiply_add`: adds `val * multiplier` to `sum`. False on
/// overflow.
fn int64_multiply_add(val: i64, multiplier: i64, sum: &mut i64) -> bool {
    match val
        .checked_mul(multiplier)
        .and_then(|product| sum.checked_add(product))
    {
        Some(total) => {
            *sum = total;
            true
        }
        None => false,
    }
}

/// `AdjustFractMicroseconds`: adds `frac * scale` microseconds, rounded,
/// to `itm_in.tm_usec`. `frac` is less than 1. False on overflow.
fn adjust_fract_microseconds(frac: f64, scale: i64, itm_in: &mut PgItmIn) -> bool {
    if frac == 0.0 {
        return true;
    }

    let mut frac = frac * scale as f64;
    let mut usec = frac as i64;

    // Round the fraction of a microsecond.
    frac -= usec as f64;
    if frac > 0.5 {
        usec += 1;
    } else if frac < -0.5 {
        usec -= 1;
    }

    match itm_in.tm_usec.checked_add(usec) {
        Some(total) => {
            itm_in.tm_usec = total;
            true
        }
        None => false,
    }
}

/// `AdjustFractDays`: adds the days of `frac * scale` to `itm_in.tm_mday`
/// and the rest to `itm_in.tm_usec`. False on overflow.
fn adjust_fract_days(frac: f64, scale: i32, itm_in: &mut PgItmIn) -> bool {
    if frac == 0.0 {
        return true;
    }

    let mut frac = frac * f64::from(scale);
    let extra_days = frac as i32;

    let Some(mday) = itm_in.tm_mday.checked_add(extra_days) else {
        return false;
    };
    itm_in.tm_mday = mday;

    frac -= f64::from(extra_days);
    adjust_fract_microseconds(frac, USECS_PER_DAY, itm_in)
}

/// `AdjustFractYears`: adds the months of `frac * scale` years, rounded,
/// to `itm_in.tm_mon`. False on overflow.
fn adjust_fract_years(frac: f64, scale: i32, itm_in: &mut PgItmIn) -> bool {
    let extra_months =
        (frac * f64::from(scale) * f64::from(MONTHS_PER_YEAR)).round_ties_even() as i32;
    match itm_in.tm_mon.checked_add(extra_months) {
        Some(mon) => {
            itm_in.tm_mon = mon;
            true
        }
        None => false,
    }
}

/// `AdjustMicroseconds`: adds `(val + fval) * scale` to `itm_in.tm_usec`.
/// False on overflow.
fn adjust_microseconds(val: i64, fval: f64, scale: i64, itm_in: &mut PgItmIn) -> bool {
    int64_multiply_add(val, scale, &mut itm_in.tm_usec)
        && adjust_fract_microseconds(fval, scale, itm_in)
}

/// `AdjustDays`: adds `val * scale` days to `itm_in.tm_mday`. False on
/// overflow.
fn adjust_days(val: i64, scale: i32, itm_in: &mut PgItmIn) -> bool {
    let days = i32::try_from(val)
        .ok()
        .and_then(|val| val.checked_mul(scale))
        .and_then(|days| itm_in.tm_mday.checked_add(days));
    match days {
        Some(days) => {
            itm_in.tm_mday = days;
            true
        }
        None => false,
    }
}

/// `AdjustMonths`: adds `val` months to `itm_in.tm_mon`. False on
/// overflow.
fn adjust_months(val: i64, itm_in: &mut PgItmIn) -> bool {
    let months = i32::try_from(val)
        .ok()
        .and_then(|val| itm_in.tm_mon.checked_add(val));
    match months {
        Some(months) => {
            itm_in.tm_mon = months;
            true
        }
        None => false,
    }
}

/// `AdjustYears`: adds `val * scale` years to `itm_in.tm_year`. False on
/// overflow.
fn adjust_years(val: i64, scale: i32, itm_in: &mut PgItmIn) -> bool {
    let years = i32::try_from(val)
        .ok()
        .and_then(|val| val.checked_mul(scale))
        .and_then(|years| itm_in.tm_year.checked_add(years));
    match years {
        Some(years) => {
            itm_in.tm_year = years;
            true
        }
        None => false,
    }
}

/// `AddISO8601IntPart`: writes a field of the style `iso_8601` when it is
/// not zero.
fn add_iso8601_int_part(str: &mut String, value: i64, units: char) {
    if value != 0 {
        let _ = write!(str, "{value}{units}");
    }
}

/// `AddPostgresIntPart`: writes a field of the style `postgres` when it is
/// not zero. Each field that is written says whether the next one needs a
/// plus sign.
fn add_postgres_int_part(
    str: &mut String,
    value: i64,
    units: &str,
    is_zero: &mut bool,
    is_before: &mut bool,
) {
    if value == 0 {
        return;
    }
    let _ = write!(
        str,
        "{}{}{value} {units}{}",
        if *is_zero { "" } else { " " },
        if *is_before && value > 0 { "+" } else { "" },
        if value != 1 { "s" } else { "" }
    );
    *is_before = value < 0;
    *is_zero = false;
}

/// `AddVerboseIntPart`: writes a field of the style `postgres_verbose`
/// when it is not zero. The first field that is written says whether the
/// interval is "ago".
fn add_verbose_int_part(
    str: &mut String,
    value: i64,
    units: &str,
    is_zero: &mut bool,
    is_before: &mut bool,
) {
    if value == 0 {
        return;
    }
    let mut value = value;
    if *is_zero {
        *is_before = value < 0;
        value = value.abs();
    } else if *is_before {
        value = -value;
    }
    let _ = write!(str, " {value} {units}{}", if value == 1 { "" } else { "s" });
    *is_zero = false;
}
