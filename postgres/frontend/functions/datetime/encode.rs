//! The functions that write a date and a time: `EncodeDateOnly`,
//! `EncodeTimeOnly` and `EncodeDateTime`.
//!
//! Each function appends to a `String`, where the C function writes at a
//! pointer. `style` is a value of `DateStyle` and `date_order` a value of
//! `DateOrder`: see [date_style].

use std::fmt::Write;

use super::*;

/// `EncodeDateOnly`: writes the date of `tm`.
pub(crate) fn encode_date_only(tm: &PgTm, style: i32, date_order: i32, str: &mut String) {
    assert!(tm.tm_mon >= 1 && tm.tm_mon <= MONTHS_PER_YEAR);

    match style {
        USE_ISO_DATES | USE_XSD_DATES => {
            zeropad(str, year_of_era(tm), 4);
            str.push('-');
            zeropad(str, tm.tm_mon, 2);
            str.push('-');
            zeropad(str, tm.tm_mday, 2);
        }
        USE_SQL_DATES => {
            // As Oracle and Ingres write it.
            if date_order == DATEORDER_DMY {
                zeropad(str, tm.tm_mday, 2);
                str.push('/');
                zeropad(str, tm.tm_mon, 2);
            } else {
                zeropad(str, tm.tm_mon, 2);
                str.push('/');
                zeropad(str, tm.tm_mday, 2);
            }
            str.push('/');
            zeropad(str, year_of_era(tm), 4);
        }
        USE_GERMAN_DATES => {
            zeropad(str, tm.tm_mday, 2);
            str.push('.');
            zeropad(str, tm.tm_mon, 2);
            str.push('.');
            zeropad(str, year_of_era(tm), 4);
        }
        // `USE_POSTGRES_DATES`: the traditional style for a date only.
        _ => {
            if date_order == DATEORDER_DMY {
                zeropad(str, tm.tm_mday, 2);
                str.push('-');
                zeropad(str, tm.tm_mon, 2);
            } else {
                zeropad(str, tm.tm_mon, 2);
                str.push('-');
                zeropad(str, tm.tm_mday, 2);
            }
            str.push('-');
            zeropad(str, year_of_era(tm), 4);
        }
    }

    if tm.tm_year <= 0 {
        str.push_str(" BC");
    }
}

/// `EncodeTimeOnly`: writes the time of `tm` and `fsec`, and the time zone
/// offset `tz` (in seconds, positive west of Greenwich) when `print_tz`.
pub(crate) fn encode_time_only(
    tm: &PgTm,
    fsec: Fsec,
    print_tz: bool,
    tz: i32,
    style: i32,
    str: &mut String,
) {
    zeropad(str, tm.tm_hour, 2);
    str.push(':');
    zeropad(str, tm.tm_min, 2);
    str.push(':');
    append_seconds(str, tm.tm_sec, fsec, MAX_TIME_PRECISION, true);
    if print_tz {
        encode_timezone(str, tz, style);
    }
}

/// `EncodeDateTime`: writes the date and the time of `tm` and `fsec`.
///
/// `print_tz` says whether to write a time zone (`timestamptz` has one and
/// `timestamp` has none). `tz` is the offset in seconds, positive west of
/// Greenwich, and `tzn` the abbreviation of the zone, which some styles
/// write and not the offset. Sets `tm.tm_wday` in the style Postgres.
///
/// The styles are:
/// ```text
/// Postgres    day mon dd hh:mm:ss yyyy tz
/// SQL         mm/dd/yyyy hh:mm:ss.ss tz
/// ISO         yyyy-mm-dd hh:mm:ss+/-tz
/// German      dd.mm.yyyy hh:mm:ss tz
/// XSD         yyyy-mm-ddThh:mm:ss.ss+/-tz
/// ```
#[expect(clippy::too_many_arguments)]
pub(crate) fn encode_date_time(
    tm: &mut PgTm,
    fsec: Fsec,
    print_tz: bool,
    tz: i32,
    tzn: Option<&str>,
    style: i32,
    date_order: i32,
    str: &mut String,
) {
    assert!(tm.tm_mon >= 1 && tm.tm_mon <= MONTHS_PER_YEAR);

    // A negative `tm_isdst` means that the time has no time zone.
    let print_tz = print_tz && tm.tm_isdst >= 0;

    // The name of the zone, or else its offset.
    let zone_name = |str: &mut String, numeric: &dyn Fn(&mut String)| match tzn {
        Some(tzn) => {
            str.push(' ');
            str.push_str(clip(tzn, MAXTZLEN));
        }
        None => numeric(str),
    };

    match style {
        USE_ISO_DATES | USE_XSD_DATES => {
            zeropad(str, year_of_era(tm), 4);
            str.push('-');
            zeropad(str, tm.tm_mon, 2);
            str.push('-');
            zeropad(str, tm.tm_mday, 2);
            str.push(if style == USE_ISO_DATES { ' ' } else { 'T' });
            append_time(str, tm, fsec);
            if print_tz {
                encode_timezone(str, tz, style);
            }
        }
        USE_SQL_DATES => {
            if date_order == DATEORDER_DMY {
                zeropad(str, tm.tm_mday, 2);
                str.push('/');
                zeropad(str, tm.tm_mon, 2);
            } else {
                zeropad(str, tm.tm_mon, 2);
                str.push('/');
                zeropad(str, tm.tm_mday, 2);
            }
            str.push('/');
            zeropad(str, year_of_era(tm), 4);
            str.push(' ');
            append_time(str, tm, fsec);
            if print_tz {
                zone_name(str, &|str| encode_timezone(str, tz, style));
            }
        }
        USE_GERMAN_DATES => {
            zeropad(str, tm.tm_mday, 2);
            str.push('.');
            zeropad(str, tm.tm_mon, 2);
            str.push('.');
            zeropad(str, year_of_era(tm), 4);
            str.push(' ');
            append_time(str, tm, fsec);
            if print_tz {
                zone_name(str, &|str| encode_timezone(str, tz, style));
            }
        }
        // `USE_POSTGRES_DATES`: as the old type abstime wrote it.
        _ => {
            let day = date2j(tm.tm_year, tm.tm_mon, tm.tm_mday);
            tm.tm_wday = j2day(day);
            str.push_str(&DAYS[tm.tm_wday as usize][..3]);
            str.push(' ');
            if date_order == DATEORDER_DMY {
                zeropad(str, tm.tm_mday, 2);
                str.push(' ');
                str.push_str(MONTHS[(tm.tm_mon - 1) as usize]);
            } else {
                str.push_str(MONTHS[(tm.tm_mon - 1) as usize]);
                str.push(' ');
                zeropad(str, tm.tm_mday, 2);
            }
            str.push(' ');
            append_time(str, tm, fsec);
            str.push(' ');
            zeropad(str, year_of_era(tm), 4);
            if print_tz {
                // The offset has a space before it, so that the parser can
                // read the text again.
                zone_name(str, &|str| {
                    str.push(' ');
                    encode_timezone(str, tz, style);
                });
            }
        }
    }

    if tm.tm_year <= 0 {
        str.push_str(" BC");
    }
}

/// `EncodeSpecialTimestamp`: the text of an infinite timestamp.
pub(crate) fn encode_special_timestamp(dt: i64) -> &'static str {
    match dt {
        i64::MIN => EARLY,
        i64::MAX => LATE,
        _ => panic!("invalid argument for EncodeSpecialTimestamp"),
    }
}

/// `EncodeSpecialDate` of `date.c`: the text of an infinite date.
pub(crate) fn encode_special_date(dt: i32) -> &'static str {
    match dt {
        i32::MIN => EARLY,
        i32::MAX => LATE,
        _ => panic!("invalid argument for EncodeSpecialDate"),
    }
}

/// `AppendSeconds`: writes the seconds `sec`, with two digits when
/// `fillzeros`, and the fraction `fsec` in microseconds when it is not
/// zero, with at most `precision` digits and no zeros at the end. The
/// signs of `sec` and `fsec` are not written.
pub(super) fn append_seconds(
    str: &mut String,
    sec: i32,
    fsec: Fsec,
    precision: i32,
    fillzeros: bool,
) {
    assert!(precision >= 0);
    let sec = sec.unsigned_abs();
    if fillzeros {
        let _ = write!(str, "{sec:02}");
    } else {
        let _ = write!(str, "{sec}");
    }

    if fsec != 0 {
        let value = fsec.unsigned_abs();
        str.push('.');
        if u64::from(value) >= 10u64.pow(precision as u32) {
            // The value has more digits than the precision: all of them
            // are written, as an integer.
            let _ = write!(str, "{value}");
            return;
        }
        let start = str.len();
        let _ = write!(str, "{value:0width$}", width = precision as usize);
        let digits = str[start..].trim_end_matches('0').len();
        str.truncate(start + digits);
    }
}

/// The hour, the minute and the seconds of a timestamp:
/// `AppendTimestampSeconds` after the hour and the minute.
fn append_time(str: &mut String, tm: &PgTm, fsec: Fsec) {
    zeropad(str, tm.tm_hour, 2);
    str.push(':');
    zeropad(str, tm.tm_min, 2);
    str.push(':');
    append_seconds(str, tm.tm_sec, fsec, MAX_TIMESTAMP_PRECISION, true);
}

/// `EncodeTimezone`: writes the offset `tz`, in seconds and positive west
/// of Greenwich, with the sign of ISO: `+hh`, `+hh:mm` or `+hh:mm:ss`.
fn encode_timezone(str: &mut String, tz: i32, style: i32) {
    // `abs` of the least `int` is that number on the reference server, so
    // the fields are negative then, and C writes them as unsigned numbers.
    // A `timetz` can have this offset: `timetz_izone` makes it from an
    // interval of 2^31 seconds.
    let mut sec = tz.wrapping_abs();
    let mut min = sec / SECS_PER_MINUTE;
    sec -= min * SECS_PER_MINUTE;
    let hour = min / MINS_PER_HOUR;
    min -= hour * MINS_PER_HOUR;

    str.push(if tz <= 0 { '+' } else { '-' });
    zeropad(str, hour, 2);
    if sec != 0 {
        str.push(':');
        zeropad(str, min, 2);
        str.push(':');
        zeropad(str, sec, 2);
    } else if min != 0 || style == USE_XSD_DATES {
        str.push(':');
        zeropad(str, min, 2);
    }
}

/// The year as it is written: `tm_year` 0 is the year 1 BC.
fn year_of_era(tm: &PgTm) -> i32 {
    if tm.tm_year > 0 {
        tm.tm_year
    } else {
        -(tm.tm_year - 1)
    }
}

/// `pg_ultostr_zeropad`: writes `value` with at least `minwidth` digits.
/// The argument of the C function is unsigned.
fn zeropad(str: &mut String, value: i32, minwidth: usize) {
    let _ = write!(str, "{:0minwidth$}", value as u32);
}

/// The first `max` bytes of `text`: `%.*s`. The abbreviations of the time
/// zone database are ASCII.
fn clip(text: &str, max: usize) -> &str {
    let mut end = text.len().min(max);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}
