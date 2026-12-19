//! Dates and times: `DCH_to_char` writes the fields of a timestamp or of an
//! interval as a format says, `DCH_from_char` reads the fields from a text,
//! and `do_to_timestamp` makes a date and a time of the fields that were
//! read.

use std::fmt::Write;

use turso_core::{LimboError, Result};
use turso_pg_catalog::Oid;

use super::get_th;
use super::parse::{
    is_separator_char, parse_dch_format, DCH_S_th, DateMode, Dch, FormatNode, KeyWord, DCH_S_FM,
    DCH_S_TH, DCH_S_TM, TM_SUFFIX_LEN,
};
use crate::functions::datetime::cstring::strtol;
use crate::functions::datetime::{
    date2j, date_time_parse_error, decode_timezone_abbrev, determine_time_zone_abbrev_offset,
    dtk_m, isleap, j2date, validate_date, DtErr, Fsec, PgTm, PgTz, DAY, DAYS, DTK_DATE_M,
    HOURS_PER_DAY, MAX_TZDISP_HOUR, MINS_PER_HOUR, MONTH, MONTHS, MONTHS_PER_YEAR, SECS_PER_HOUR,
    SECS_PER_MINUTE, TOKMAXLEN, UNKNOWN_FIELD, USECS_PER_SEC, YEAR,
};
use crate::functions::error::{
    ereport, Report, ERRCODE_DATETIME_FIELD_OVERFLOW, ERRCODE_DATETIME_VALUE_OUT_OF_RANGE,
    ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_INVALID_DATETIME_FORMAT,
};
use crate::functions::numutils::isspace;
use crate::functions::pg_locale::{
    asc_tolower, asc_toupper, pg_newlocale_from_collation, pg_strlower, pg_strupper, str_initcap,
    str_tolower, str_toupper, PgLocale,
};
use crate::functions::session::Session;
use crate::functions::timestamp::{
    date2isoweek, date2isoyear, date2isoyearday, isoweek2date, isoweek2j, isoweekdate2date,
};
use crate::functions::varlena::pg_mblen;

/// `DCH_MAX_ITEM_SIZ`: the most bytes that one keyword writes.
const DCH_MAX_ITEM_SIZ: usize = 12;

/// `months_full`.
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

/// `days_short`.
const DAYS_SHORT: [&str; 7] = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];

// The texts of the era and of the half of the day. In an array, a text at
// an even position is AD or AM, and a text at an odd position is BC or PM.
const ADBC_STRINGS: [&str; 4] = ["ad", "bc", "AD", "BC"];
const ADBC_STRINGS_LONG: [&str; 4] = ["a.d.", "b.c.", "A.D.", "B.C."];
const AMPM_STRINGS: [&str; 4] = ["am", "pm", "AM", "PM"];
const AMPM_STRINGS_LONG: [&str; 4] = ["a.m.", "p.m.", "A.M.", "P.M."];

/// `rm_months_upper`: the months in Roman numerals, from December to
/// January. A search finds `VIII` before `V`.
const RM_MONTHS_UPPER: [&str; 12] = [
    "XII", "XI", "X", "IX", "VIII", "VII", "VI", "V", "IV", "III", "II", "I",
];

/// `rm_months_lower`.
const RM_MONTHS_LOWER: [&str; 12] = [
    "xii", "xi", "x", "ix", "viii", "vii", "vi", "v", "iv", "iii", "ii", "i",
];

/// `struct fmt_tm`: `struct pg_tm` with an hour of 64 bits, which the hours
/// of an interval need.
#[derive(Debug, Clone, Copy)]
pub(super) struct FmtTm {
    pub(super) tm_sec: i32,
    pub(super) tm_min: i32,
    pub(super) tm_hour: i64,
    pub(super) tm_mday: i32,
    pub(super) tm_mon: i32,
    pub(super) tm_year: i32,
    pub(super) tm_wday: i32,
    pub(super) tm_yday: i32,
    pub(super) tm_gmtoff: i64,
}

/// `TmToChar`: what `to_char` writes.
#[derive(Debug, Clone, Copy)]
pub(super) struct TmToChar<'a> {
    pub(super) tm: FmtTm,
    /// The fraction of the second, in microseconds.
    pub(super) fsec: Fsec,
    /// The abbreviation of the time zone.
    pub(super) tzn: Option<&'a str>,
}

/// The names of the days and of the months in the locale of `lc_time`:
/// `localized_abbrev_days` and the three arrays like it of `pg_locale.c`.
struct LocaleTime {
    abbrev_days: &'static [&'static str; 7],
    full_days: &'static [&'static str; 7],
    abbrev_months: &'static [&'static str; 12],
    full_months: &'static [&'static str; 12],
}

/// What `to_timestamp` and `to_date` read: the result of
/// [do_to_timestamp].
#[derive(Debug)]
pub(super) struct ParsedTimestamp {
    pub(super) tm: PgTm,
    pub(super) fsec: Fsec,
    /// `struct fmt_tz`: the offset from UTC in seconds, positive west of
    /// Greenwich, when the text has a time zone.
    pub(super) tz: Option<i32>,
    /// The count of digits of the `FF` keyword of the format, or 0.
    pub(super) fprec: i32,
}

/// `TmFromChar`: the fields that `DCH_from_char` reads. A field is 0 when
/// the text does not have it.
#[derive(Debug, Default)]
struct TmFromChar {
    mode: Option<DateMode>,
    hh: i32,
    pm: i32,
    mi: i32,
    ss: i32,
    ssss: i32,
    /// The day of the week, from 1 for Sunday to 7.
    d: i32,
    dd: i32,
    ddd: i32,
    mm: i32,
    ms: i32,
    year: i32,
    bc: i32,
    ww: i32,
    w: i32,
    cc: i32,
    j: i32,
    us: i32,
    /// The count of digits of the year keyword.
    yysz: i32,
    /// Whether the hour is of the 12-hour clock (`CLOCK_12_HOUR`).
    clock_12_hour: bool,
    /// +1 or -1, or 0 when the text has no `TZH` and no `TZM` field.
    tzsign: i32,
    tzh: i32,
    tzm: i32,
    /// The count of digits of the fraction of the second.
    ff: i32,
    /// Whether the text has a `TZ` field.
    has_tz: bool,
    /// The offset of an abbreviation that has one offset, positive east of
    /// Greenwich.
    gmtoffset: i32,
    /// The zone that says what an abbreviation with more than one meaning
    /// means.
    tzp: Option<PgTz>,
    /// That abbreviation.
    abbrev: Option<String>,
}

/// One keyword of a format and its place: what the functions that read a
/// field need of a `FormatNode *`.
#[derive(Clone, Copy)]
struct Field<'a> {
    key: &'static KeyWord<Dch>,
    suffix: u8,
    /// The nodes after the keyword.
    rest: &'a [FormatNode<Dch>],
}

/// `datetime_to_char_body`: the text of the fields `tmtc` in the format
/// `fmt`.
pub(super) fn datetime_to_char_body(
    tmtc: &TmToChar<'_>,
    fmt: &str,
    is_interval: bool,
    collid: Oid,
    session: &dyn Session,
) -> Result<String> {
    let format = parse_dch_format(fmt, false)?;
    dch_to_char(&format, is_interval, tmtc, collid, session)
}

/// `DCH_to_char`: writes the fields `input` as the nodes say.
fn dch_to_char(
    node: &[FormatNode<Dch>],
    is_interval: bool,
    input: &TmToChar<'_>,
    collid: Oid,
    session: &dyn Session,
) -> Result<String> {
    let tm = &input.tm;
    let mut s = String::with_capacity(node.len() * 4);

    for n in node {
        let (key, suffix) = match *n {
            FormatNode::Action { key, suffix } => (key, suffix),
            FormatNode::Char(ch) | FormatNode::Separator(ch) | FormatNode::Space(ch) => {
                s.push(ch);
                continue;
            }
        };
        // Where the text of this keyword starts: `TH` reads the number.
        let start = s.len();
        let fm = s_fm(suffix);
        // `sprintf(s, "%0*d", ...)`: the width of a number that fill mode
        // does not pad, and that a minus sign makes one longer.
        let width = |digits: usize, negative: bool| {
            if fm {
                0
            } else {
                digits + usize::from(negative)
            }
        };
        // The width of a name, which is padded with spaces to 9 bytes.
        let name_width = if fm { 0 } else { 9 };
        // A name of the locale, when it is not too long.
        let localized = |s: &mut String, name: String| {
            if name.len() <= (key.name.len() + TM_SUFFIX_LEN) * DCH_MAX_ITEM_SIZ {
                s.push_str(&name);
                Ok(())
            } else {
                Err(ereport(
                    ERRCODE_DATETIME_VALUE_OUT_OF_RANGE,
                    "localized string format value too long",
                ))
            }
        };
        let pm = tm.tm_hour % i64::from(HOURS_PER_DAY) >= i64::from(HOURS_PER_DAY / 2);
        let bc = tm.tm_year <= 0;
        // Whether the keyword writes a number, which `TH` gives an ending.
        let mut number = true;

        match key.id {
            Dch::A_M | Dch::P_M => {
                number = false;
                s.push_str(if pm { "P.M." } else { "A.M." });
            }
            Dch::AM | Dch::PM => {
                number = false;
                s.push_str(if pm { "PM" } else { "AM" });
            }
            Dch::a_m | Dch::p_m => {
                number = false;
                s.push_str(if pm { "p.m." } else { "a.m." });
            }
            Dch::am | Dch::pm => {
                number = false;
                s.push_str(if pm { "pm" } else { "am" });
            }
            Dch::HH | Dch::HH12 => {
                // The hour of a 12-hour clock, also for an interval.
                let half = i64::from(HOURS_PER_DAY / 2);
                let hour = if tm.tm_hour % half == 0 {
                    half
                } else {
                    tm.tm_hour % half
                };
                let width = width(2, tm.tm_hour < 0);
                let _ = write!(s, "{hour:0width$}");
            }
            Dch::HH24 => {
                let width = width(2, tm.tm_hour < 0);
                let _ = write!(s, "{:0width$}", tm.tm_hour);
            }
            Dch::MI => {
                let width = width(2, tm.tm_min < 0);
                let _ = write!(s, "{:0width$}", tm.tm_min);
            }
            Dch::SS => {
                let width = width(2, tm.tm_sec < 0);
                let _ = write!(s, "{:0width$}", tm.tm_sec);
            }
            Dch::FF1 => {
                let _ = write!(s, "{:01}", input.fsec / 100_000);
            }
            Dch::FF2 => {
                let _ = write!(s, "{:02}", input.fsec / 10_000);
            }
            Dch::FF3 | Dch::MS => {
                let _ = write!(s, "{:03}", input.fsec / 1000);
            }
            Dch::FF4 => {
                let _ = write!(s, "{:04}", input.fsec / 100);
            }
            Dch::FF5 => {
                let _ = write!(s, "{:05}", input.fsec / 10);
            }
            Dch::FF6 | Dch::US => {
                let _ = write!(s, "{:06}", input.fsec);
            }
            Dch::SSSS => {
                let seconds = tm.tm_hour * i64::from(SECS_PER_HOUR)
                    + i64::from(tm.tm_min) * i64::from(SECS_PER_MINUTE)
                    + i64::from(tm.tm_sec);
                let _ = write!(s, "{seconds}");
            }
            Dch::tz | Dch::TZ => {
                number = false;
                invalid_for_interval(is_interval)?;
                if let Some(tzn) = input.tzn {
                    if tzn.len() > key.name.len() * DCH_MAX_ITEM_SIZ {
                        return Err(ereport(
                            ERRCODE_DATETIME_VALUE_OUT_OF_RANGE,
                            "time zone format value too long",
                        ));
                    }
                    if key.id == Dch::tz {
                        // An abbreviation of a time zone is ASCII.
                        s.push_str(&asc_tolower(tzn));
                    } else {
                        s.push_str(tzn);
                    }
                }
            }
            Dch::TZH => {
                number = false;
                invalid_for_interval(is_interval)?;
                let sign = if tm.tm_gmtoff >= 0 { '+' } else { '-' };
                let _ = write!(s, "{sign}{:02}", gmtoff_abs(tm) / SECS_PER_HOUR);
            }
            Dch::TZM => {
                number = false;
                invalid_for_interval(is_interval)?;
                let minutes = (gmtoff_abs(tm) % SECS_PER_HOUR) / SECS_PER_MINUTE;
                let _ = write!(s, "{minutes:02}");
            }
            Dch::OF => {
                number = false;
                invalid_for_interval(is_interval)?;
                let sign = if tm.tm_gmtoff >= 0 { '+' } else { '-' };
                let width = if fm { 0 } else { 2 };
                let _ = write!(s, "{sign}{:0width$}", gmtoff_abs(tm) / SECS_PER_HOUR);
                if gmtoff_abs(tm) % SECS_PER_HOUR != 0 {
                    let minutes = (gmtoff_abs(tm) % SECS_PER_HOUR) / SECS_PER_MINUTE;
                    let _ = write!(s, ":{minutes:02}");
                }
            }
            Dch::A_D | Dch::B_C => {
                number = false;
                invalid_for_interval(is_interval)?;
                s.push_str(if bc { "B.C." } else { "A.D." });
            }
            Dch::AD | Dch::BC => {
                number = false;
                invalid_for_interval(is_interval)?;
                s.push_str(if bc { "BC" } else { "AD" });
            }
            Dch::a_d | Dch::b_c => {
                number = false;
                invalid_for_interval(is_interval)?;
                s.push_str(if bc { "b.c." } else { "a.d." });
            }
            Dch::ad | Dch::bc => {
                number = false;
                invalid_for_interval(is_interval)?;
                s.push_str(if bc { "bc" } else { "ad" });
            }
            Dch::MONTH | Dch::Month | Dch::month => {
                number = false;
                invalid_for_interval(is_interval)?;
                if tm.tm_mon == 0 {
                    continue;
                }
                let month = (tm.tm_mon - 1) as usize;
                if s_tm(suffix) {
                    let name = locale_time(session)?.full_months[month];
                    let name = match key.id {
                        Dch::MONTH => str_toupper(name, collid)?,
                        Dch::Month => str_initcap(name, collid)?,
                        _ => str_tolower(name, collid)?,
                    };
                    localized(&mut s, name)?;
                } else {
                    let name = MONTHS_FULL[month];
                    let _ = match key.id {
                        Dch::MONTH => write!(s, "{:<name_width$}", asc_toupper(name)),
                        Dch::Month => write!(s, "{name:<name_width$}"),
                        _ => write!(s, "{:<name_width$}", asc_tolower(name)),
                    };
                }
            }
            Dch::MON | Dch::Mon | Dch::mon => {
                number = false;
                invalid_for_interval(is_interval)?;
                if tm.tm_mon == 0 {
                    continue;
                }
                let month = (tm.tm_mon - 1) as usize;
                if s_tm(suffix) {
                    let name = locale_time(session)?.abbrev_months[month];
                    let name = match key.id {
                        Dch::MON => str_toupper(name, collid)?,
                        Dch::Mon => str_initcap(name, collid)?,
                        _ => str_tolower(name, collid)?,
                    };
                    localized(&mut s, name)?;
                } else {
                    let name = MONTHS[month];
                    match key.id {
                        Dch::MON => s.push_str(&asc_toupper(name)),
                        Dch::Mon => s.push_str(name),
                        _ => s.push_str(&asc_tolower(name)),
                    }
                }
            }
            Dch::MM => {
                let width = width(2, tm.tm_mon < 0);
                let _ = write!(s, "{:0width$}", tm.tm_mon);
            }
            Dch::DAY | Dch::Day | Dch::day => {
                number = false;
                invalid_for_interval(is_interval)?;
                let wday = tm.tm_wday as usize;
                if s_tm(suffix) {
                    let name = locale_time(session)?.full_days[wday];
                    let name = match key.id {
                        Dch::DAY => str_toupper(name, collid)?,
                        Dch::Day => str_initcap(name, collid)?,
                        _ => str_tolower(name, collid)?,
                    };
                    localized(&mut s, name)?;
                } else {
                    let name = DAYS[wday];
                    let _ = match key.id {
                        Dch::DAY => write!(s, "{:<name_width$}", asc_toupper(name)),
                        Dch::Day => write!(s, "{name:<name_width$}"),
                        _ => write!(s, "{:<name_width$}", asc_tolower(name)),
                    };
                }
            }
            Dch::DY | Dch::Dy | Dch::dy => {
                number = false;
                invalid_for_interval(is_interval)?;
                let wday = tm.tm_wday as usize;
                if s_tm(suffix) {
                    let name = locale_time(session)?.abbrev_days[wday];
                    let name = match key.id {
                        Dch::DY => str_toupper(name, collid)?,
                        Dch::Dy => str_initcap(name, collid)?,
                        _ => str_tolower(name, collid)?,
                    };
                    localized(&mut s, name)?;
                } else {
                    let name = DAYS_SHORT[wday];
                    match key.id {
                        Dch::DY => s.push_str(&asc_toupper(name)),
                        Dch::Dy => s.push_str(name),
                        _ => s.push_str(&asc_tolower(name)),
                    }
                }
            }
            Dch::DDD | Dch::IDDD => {
                let day = if key.id == Dch::DDD {
                    tm.tm_yday
                } else {
                    date2isoyearday(tm.tm_year, tm.tm_mon, tm.tm_mday)
                };
                let width = if fm { 0 } else { 3 };
                let _ = write!(s, "{day:0width$}");
            }
            Dch::DD => {
                let width = if fm { 0 } else { 2 };
                let _ = write!(s, "{:0width$}", tm.tm_mday);
            }
            Dch::D => {
                invalid_for_interval(is_interval)?;
                let _ = write!(s, "{}", tm.tm_wday + 1);
            }
            Dch::ID => {
                invalid_for_interval(is_interval)?;
                let _ = write!(s, "{}", if tm.tm_wday == 0 { 7 } else { tm.tm_wday });
            }
            Dch::WW => {
                let width = if fm { 0 } else { 2 };
                // PostgreSQL is built with -fwrapv, so the subtraction
                // wraps for the day -2147483648 of an interval.
                let _ = write!(s, "{:0width$}", tm.tm_yday.wrapping_sub(1) / 7 + 1);
            }
            Dch::IW => {
                let width = if fm { 0 } else { 2 };
                let week = date2isoweek(tm.tm_year, tm.tm_mon, tm.tm_mday);
                let _ = write!(s, "{week:0width$}");
            }
            Dch::Q => {
                if tm.tm_mon == 0 {
                    continue;
                }
                let _ = write!(s, "{}", (tm.tm_mon - 1) / 3 + 1);
            }
            Dch::CC => {
                let i = if is_interval {
                    // The plain quotient.
                    tm.tm_year / 100
                } else if tm.tm_year > 0 {
                    // The century 20 is 1901 to 2000.
                    (tm.tm_year - 1) / 100 + 1
                } else {
                    // The century 6 BC is 600 BC to 501 BC.
                    tm.tm_year / 100 - 1
                };
                if (-99..=99).contains(&i) {
                    let width = width(2, i < 0);
                    let _ = write!(s, "{i:0width$}");
                } else {
                    let _ = write!(s, "{i}");
                }
            }
            Dch::Y_YYY => {
                let year = adjust_year(tm.tm_year, is_interval);
                let i = year / 1000;
                let _ = write!(s, "{i},{:03}", year - i * 1000);
            }
            Dch::YYYY | Dch::IYYY | Dch::YYY | Dch::IYY | Dch::YY | Dch::IY | Dch::Y | Dch::I => {
                let iso = matches!(key.id, Dch::IYYY | Dch::IYY | Dch::IY | Dch::I);
                let year = if iso {
                    adjust_year(date2isoyear(tm.tm_year, tm.tm_mon, tm.tm_mday), is_interval)
                } else {
                    adjust_year(tm.tm_year, is_interval)
                };
                // The sign of the Gregorian year decides the width, also
                // for an ISO year.
                let negative = adjust_year(tm.tm_year, is_interval) < 0;
                match key.id {
                    Dch::YYYY | Dch::IYYY => {
                        let width = width(4, negative);
                        let _ = write!(s, "{year:0width$}");
                    }
                    Dch::YYY | Dch::IYY => {
                        let width = width(3, negative);
                        let _ = write!(s, "{:0width$}", year % 1000);
                    }
                    Dch::YY | Dch::IY => {
                        let width = width(2, negative);
                        let _ = write!(s, "{:0width$}", year % 100);
                    }
                    _ => {
                        let _ = write!(s, "{}", year % 10);
                    }
                }
            }
            Dch::RM | Dch::rm => {
                number = false;
                // An interval of whole years has the month 0, and writes
                // a month too.
                if tm.tm_mon == 0 && tm.tm_year == 0 {
                    continue;
                }
                let months = if key.id == Dch::RM {
                    &RM_MONTHS_UPPER
                } else {
                    &RM_MONTHS_LOWER
                };
                // The array is from December to January.
                let mon = if tm.tm_mon == 0 {
                    // Whole years of an interval.
                    if tm.tm_year >= 0 {
                        0
                    } else {
                        MONTHS_PER_YEAR - 1
                    }
                } else if tm.tm_mon < 0 {
                    // -1 is December, -2 is November, and so on.
                    -(tm.tm_mon + 1)
                } else {
                    MONTHS_PER_YEAR - tm.tm_mon
                };
                let width = if fm { 0 } else { 4 };
                let _ = write!(s, "{:<width$}", months[mon as usize]);
            }
            Dch::W => {
                // As for WW, the subtraction wraps.
                let _ = write!(s, "{}", tm.tm_mday.wrapping_sub(1) / 7 + 1);
            }
            Dch::J => {
                let _ = write!(s, "{}", date2j(tm.tm_year, tm.tm_mon, tm.tm_mday));
            }
            Dch::FX => number = false,
        }

        if number && s_thth(suffix) {
            // `str_numth`.
            let th = get_th(&s[start..], s_th(suffix))?;
            s.push_str(th);
        }
    }
    Ok(s)
}

/// `do_to_timestamp`: the date and the time that the text `date_txt` has in
/// the format `fmt`. `std` is the standard mode, which a jsonpath asks for:
/// the text must match the format exactly.
pub(super) fn do_to_timestamp(
    date_txt: &str,
    fmt: &str,
    collid: Oid,
    std: bool,
    session: &dyn Session,
) -> Result<ParsedTimestamp> {
    let field_overflow = || date_time_parse_error(DtErr::FieldOverflow, date_txt, "timestamp");

    let mut tmfc = TmFromChar::default();
    // `ZERO_tm`.
    let mut tm = PgTm {
        tm_mday: 1,
        tm_mon: 1,
        ..PgTm::default()
    };
    let mut fsec: Fsec = 0;
    // Which fields of the date `validate_date` checks.
    let mut fmask = 0;

    if !fmt.is_empty() {
        let format = parse_dch_format(fmt, std)?;
        dch_from_char(&format, date_txt, &mut tmfc, collid, std, session)?;
    }

    // From the fields of the text to the fields of a `PgTm`.
    if tmfc.ssss != 0 {
        let mut x = tmfc.ssss;
        tm.tm_hour = x / SECS_PER_HOUR;
        x %= SECS_PER_HOUR;
        tm.tm_min = x / SECS_PER_MINUTE;
        x %= SECS_PER_MINUTE;
        tm.tm_sec = x;
    }

    if tmfc.ss != 0 {
        tm.tm_sec = tmfc.ss;
    }
    if tmfc.mi != 0 {
        tm.tm_min = tmfc.mi;
    }
    if tmfc.hh != 0 {
        tm.tm_hour = tmfc.hh;
    }

    if tmfc.clock_12_hour {
        if tm.tm_hour < 1 || tm.tm_hour > HOURS_PER_DAY / 2 {
            return Err(Report::new(
                ERRCODE_INVALID_DATETIME_FORMAT,
                format!("hour \"{}\" is invalid for the 12-hour clock", tm.tm_hour),
            )
            .hint("Use the 24-hour clock, or give an hour between 1 and 12.")
            .into());
        }

        if tmfc.pm != 0 && tm.tm_hour < HOURS_PER_DAY / 2 {
            tm.tm_hour += HOURS_PER_DAY / 2;
        } else if tmfc.pm == 0 && tm.tm_hour == HOURS_PER_DAY / 2 {
            tm.tm_hour = 0;
        }
    }

    if tmfc.year != 0 {
        // With CC and YY (or Y), YY is the two last digits of the year in
        // that century. The 21st century is 2001 to 2100, and the 6th
        // century BC is 600 BC to 501 BC.
        if tmfc.cc != 0 && tmfc.yysz <= 2 {
            if tmfc.bc != 0 {
                tmfc.cc = tmfc.cc.wrapping_neg();
            }
            tm.tm_year = tmfc.year % 100;
            if tm.tm_year != 0 {
                if tmfc.cc >= 0 {
                    // tm_year += (cc - 1) * 100
                    tm.tm_year = (tmfc.cc - 1)
                        .checked_mul(100)
                        .and_then(|tmp| tm.tm_year.checked_add(tmp))
                        .ok_or_else(field_overflow)?;
                } else {
                    // tm_year = (cc + 1) * 100 - tm_year + 1
                    tm.tm_year = (tmfc.cc + 1)
                        .checked_mul(100)
                        .and_then(|tmp| tmp.checked_sub(tm.tm_year))
                        .and_then(|tmp| tmp.checked_add(1))
                        .ok_or_else(field_overflow)?;
                }
            } else {
                // The year of a century that ends in "00". PostgreSQL does
                // not check this product, which wraps there.
                tm.tm_year = tmfc
                    .cc
                    .wrapping_mul(100)
                    .wrapping_add(i32::from(tmfc.cc < 0));
            }
        } else {
            // A year of 4 digits is the year, and CC does not count.
            tm.tm_year = tmfc.year;
            if tmfc.bc != 0 {
                tm.tm_year = tm.tm_year.wrapping_neg();
            }
            // The year 0 stands for 1 BC.
            if tm.tm_year < 0 {
                tm.tm_year += 1;
            }
        }
        fmask |= dtk_m(YEAR);
    } else if tmfc.cc != 0 {
        // The first year of the century.
        if tmfc.bc != 0 {
            tmfc.cc = tmfc.cc.wrapping_neg();
        }
        tm.tm_year = if tmfc.cc >= 0 {
            // The 21st century started in 2001: (cc - 1) * 100 + 1.
            (tmfc.cc - 1)
                .checked_mul(100)
                .and_then(|year| year.checked_add(1))
        } else {
            // The year -599 is 600 BC: cc * 100 + 1.
            tmfc.cc
                .checked_mul(100)
                .and_then(|year| year.checked_add(1))
        }
        .ok_or_else(field_overflow)?;
        fmask |= dtk_m(YEAR);
    }

    if tmfc.j != 0 {
        (tm.tm_year, tm.tm_mon, tm.tm_mday) = j2date(tmfc.j);
        fmask |= DTK_DATE_M;
    }

    if tmfc.ww != 0 {
        if tmfc.mode == Some(DateMode::IsoWeek) {
            // Without a day of the week, the date is the Monday of the ISO
            // week.
            (tm.tm_year, tm.tm_mon, tm.tm_mday) = if tmfc.d != 0 {
                isoweekdate2date(tmfc.ww, tmfc.d, tm.tm_year)
            } else {
                isoweek2date(tmfc.ww, tm.tm_year)
            };
            fmask |= DTK_DATE_M;
        } else {
            // ddd = (ww - 1) * 7 + 1
            tmfc.ddd = tmfc
                .ww
                .checked_sub(1)
                .and_then(|ddd| ddd.checked_mul(7))
                .and_then(|ddd| ddd.checked_add(1))
                .ok_or_else(field_overflow)?;
        }
    }

    if tmfc.w != 0 {
        // dd = (w - 1) * 7 + 1
        tmfc.dd = tmfc
            .w
            .checked_sub(1)
            .and_then(|dd| dd.checked_mul(7))
            .and_then(|dd| dd.checked_add(1))
            .ok_or_else(field_overflow)?;
    }
    if tmfc.dd != 0 {
        tm.tm_mday = tmfc.dd;
        fmask |= dtk_m(DAY);
    }
    if tmfc.mm != 0 {
        tm.tm_mon = tmfc.mm;
        fmask |= dtk_m(MONTH);
    }

    if tmfc.ddd != 0 && (tm.tm_mon <= 1 || tm.tm_mday <= 1) {
        // The text has no month or no day, so the day of the year gives
        // them. It is a day of the Gregorian year or of the ISO year.
        if tm.tm_year == 0 && tmfc.bc == 0 {
            return Err(ereport(
                ERRCODE_INVALID_DATETIME_FORMAT,
                "cannot calculate day of year without year information",
            ));
        }

        if tmfc.mode == Some(DateMode::IsoWeek) {
            // The Julian day before the first day of the ISO year.
            let j0 = isoweek2j(tm.tm_year, 1).wrapping_sub(1);
            (tm.tm_year, tm.tm_mon, tm.tm_mday) = j2date(j0.wrapping_add(tmfc.ddd));
            fmask |= DTK_DATE_M;
        } else {
            const YSUM: [[i32; 13]; 2] = [
                [0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334, 365],
                [0, 31, 60, 91, 121, 152, 182, 213, 244, 274, 305, 335, 366],
            ];
            let y = &YSUM[usize::from(isleap(tm.tm_year))];
            // The month of the day. After the last month, `i` is 13, as in
            // the loop of PostgreSQL.
            let mut i = 1;
            while i <= MONTHS_PER_YEAR as usize && tmfc.ddd > y[i] {
                i += 1;
            }
            if tm.tm_mon <= 1 {
                tm.tm_mon = i as i32;
            }
            if tm.tm_mday <= 1 {
                tm.tm_mday = tmfc.ddd.wrapping_sub(y[i - 1]);
            }
            fmask |= dtk_m(MONTH) | dtk_m(DAY);
        }
    }

    if tmfc.ms != 0 {
        // fsec += ms * 1000
        fsec = tmfc
            .ms
            .checked_mul(1000)
            .and_then(|tmp| fsec.checked_add(tmp))
            .ok_or_else(field_overflow)?;
    }
    if tmfc.us != 0 {
        // PostgreSQL does not check this sum, which wraps there.
        fsec = fsec.wrapping_add(tmfc.us);
    }

    if fmask != 0 {
        // AD and BC are in the year already, so the date is as a Julian
        // date for the check. An error is a field overflow also when the
        // check says that the month or the day is wrong: the hint about
        // the date style has no use here.
        validate_date(fmask, true, false, false, &mut tm).map_err(|_| field_overflow())?;
    }

    if tm.tm_hour < 0
        || tm.tm_hour >= HOURS_PER_DAY
        || tm.tm_min < 0
        || tm.tm_min >= MINS_PER_HOUR
        || tm.tm_sec < 0
        || tm.tm_sec >= SECS_PER_MINUTE
        || fsec < 0
        || i64::from(fsec) >= USECS_PER_SEC
    {
        return Err(field_overflow());
    }

    // The time zone as an offset from UTC. An offset that changes with the
    // time needs all the fields of the date, so this is the last step.
    let tz = if tmfc.tzsign != 0 {
        // TZH, TZM or both.
        if tmfc.tzh < 0 || tmfc.tzh > MAX_TZDISP_HOUR || tmfc.tzm < 0 || tmfc.tzm >= MINS_PER_HOUR {
            return Err(date_time_parse_error(
                DtErr::TzDispOverflow,
                date_txt,
                "timestamp",
            ));
        }
        let gmtoffset = (tmfc.tzh * MINS_PER_HOUR + tmfc.tzm) * SECS_PER_MINUTE;
        // The result is positive west of Greenwich.
        Some(if tmfc.tzsign > 0 {
            -gmtoffset
        } else {
            gmtoffset
        })
    } else if tmfc.has_tz {
        Some(match &tmfc.tzp {
            // An abbreviation with one offset.
            None => -tmfc.gmtoffset,
            // An abbreviation whose offset is that of the zone at the time.
            Some(tzp) => {
                let abbrev = tmfc
                    .abbrev
                    .as_deref()
                    .expect("the abbreviation of the zone");
                determine_time_zone_abbrev_offset(&mut tm, abbrev.as_bytes(), tzp.zone())
            }
        })
    } else {
        None
    };

    Ok(ParsedTimestamp {
        tm,
        fsec,
        tz,
        fprec: tmfc.ff,
    })
}

/// `DCH_from_char`: reads the text `input` as the nodes say, into `out`.
fn dch_from_char(
    node: &[FormatNode<Dch>],
    input: &str,
    out: &mut TmFromChar,
    collid: Oid,
    std: bool,
    session: &dyn Session,
) -> Result<()> {
    let bytes = input.as_bytes();
    // The byte at a position, or the NUL that ends a C string.
    let at = |s: usize| bytes.get(s).copied().unwrap_or(0);
    let mut s = 0;
    let mut fx_mode = std;
    // How many characters more than the format has were skipped.
    let mut extra_skip: i32 = 0;
    let mut ni = 0;

    while ni < node.len() && at(s) != 0 {
        let n = &node[ni];
        let is_action = matches!(n, FormatNode::Action { .. });
        let is_fx = matches!(n, FormatNode::Action { key, .. } if key.id == Dch::FX);
        ni += 1;

        // Outside the fixed mode, the spaces at the start of the text and
        // before a field do not count.
        if !fx_mode && !is_fx && (is_action || ni == 1) {
            while at(s) != 0 && isspace(at(s)) {
                s += 1;
                extra_skip += 1;
            }
        }

        let (key, suffix) = match *n {
            FormatNode::Space(ch) | FormatNode::Separator(ch) => {
                if std {
                    // The standard mode needs the same separator in the
                    // text.
                    if at(s) == ch as u8 {
                        s += 1;
                    } else {
                        return Err(ereport(
                            ERRCODE_INVALID_DATETIME_FORMAT,
                            format!("unmatched format separator \"{ch}\""),
                        ));
                    }
                } else if !fx_mode {
                    // One space or separator of the format matches one
                    // space or separator of the text, or nothing.
                    extra_skip -= 1;
                    if isspace(at(s)) || is_separator_char(at(s)) {
                        s += 1;
                        extra_skip += 1;
                    }
                } else {
                    // The fixed mode skips one character, which can be any
                    // character.
                    s += pg_mblen(input, s);
                }
                continue;
            }
            FormatNode::Char(ch) => {
                // One character of the text, which can be any character.
                if !fx_mode {
                    // A character that was skipped before counts for this
                    // one: the next character can be a part of a field.
                    if extra_skip > 0 {
                        extra_skip -= 1;
                    } else {
                        s += pg_mblen(input, s);
                    }
                } else {
                    let chlen = pg_mblen(input, s);
                    // The standard mode needs the same character.
                    if std && !input[s..].starts_with(ch) {
                        return Err(ereport(
                            ERRCODE_INVALID_DATETIME_FORMAT,
                            format!("unmatched format character \"{ch}\""),
                        ));
                    }
                    s += chlen;
                }
                continue;
            }
            FormatNode::Action { key, suffix } => (key, suffix),
        };
        let field = Field {
            key,
            suffix,
            rest: &node[ni..],
        };

        from_char_set_mode(out, key.date_mode)?;

        match key.id {
            Dch::FX => fx_mode = true,
            Dch::A_M | Dch::P_M | Dch::a_m | Dch::p_m => {
                let value = from_char_seq_search(input, &mut s, &AMPM_STRINGS_LONG, None, &field)?;
                from_char_set_int(&mut out.pm, value % 2, key)?;
                out.clock_12_hour = true;
            }
            Dch::AM | Dch::PM | Dch::am | Dch::pm => {
                let value = from_char_seq_search(input, &mut s, &AMPM_STRINGS, None, &field)?;
                from_char_set_int(&mut out.pm, value % 2, key)?;
                out.clock_12_hour = true;
            }
            Dch::HH | Dch::HH12 => {
                from_char_parse_int_len(Some(&mut out.hh), bytes, &mut s, 2, &field)?;
                out.clock_12_hour = true;
                skip_thth(input, &mut s, suffix);
            }
            Dch::HH24 => {
                from_char_parse_int_len(Some(&mut out.hh), bytes, &mut s, 2, &field)?;
                skip_thth(input, &mut s, suffix);
            }
            Dch::MI => {
                from_char_parse_int(Some(&mut out.mi), bytes, &mut s, &field)?;
                skip_thth(input, &mut s, suffix);
            }
            Dch::SS => {
                from_char_parse_int(Some(&mut out.ss), bytes, &mut s, &field)?;
                skip_thth(input, &mut s, suffix);
            }
            Dch::MS => {
                let len = from_char_parse_int_len(Some(&mut out.ms), bytes, &mut s, 3, &field)?;
                // 25 is 0.25 and 250 is 0.25 too. 025 is 0.025.
                out.ms = out.ms.wrapping_mul(match len {
                    1 => 100,
                    2 => 10,
                    _ => 1,
                });
                skip_thth(input, &mut s, suffix);
            }
            Dch::FF1 | Dch::FF2 | Dch::FF3 | Dch::FF4 | Dch::FF5 | Dch::FF6 | Dch::US => {
                let digits = match key.id {
                    Dch::FF1 => 1,
                    Dch::FF2 => 2,
                    Dch::FF3 => 3,
                    Dch::FF4 => 4,
                    Dch::FF5 => 5,
                    _ => 6,
                };
                if key.id != Dch::US {
                    out.ff = digits;
                }
                let len = from_char_parse_int_len(
                    Some(&mut out.us),
                    bytes,
                    &mut s,
                    digits as usize,
                    &field,
                )?;
                out.us = out.us.wrapping_mul(match len {
                    1 => 100_000,
                    2 => 10_000,
                    3 => 1000,
                    4 => 100,
                    5 => 10,
                    _ => 1,
                });
                skip_thth(input, &mut s, suffix);
            }
            Dch::SSSS => {
                from_char_parse_int(Some(&mut out.ssss), bytes, &mut s, &field)?;
                skip_thth(input, &mut s, suffix);
            }
            Dch::tz | Dch::TZ | Dch::OF => {
                let mut abbreviation = false;
                if key.id != Dch::OF {
                    match decode_timezone_abbrev_prefix(&bytes[s..], session) {
                        Some((tzlen, gmtoffset, tzp)) => {
                            out.has_tz = true;
                            out.gmtoffset = gmtoffset;
                            // Only a zone needs its abbreviation.
                            if tzp.is_some() {
                                out.abbrev = Some(input[s..s + tzlen].to_string());
                            }
                            out.tzp = tzp;
                            // An abbreviation replaces TZH and TZM fields
                            // that were read before.
                            out.tzsign = 0;
                            s += tzlen;
                            abbreviation = true;
                        }
                        None => {
                            out.gmtoffset = 0;
                            out.tzp = None;
                            if at(s).is_ascii_alphabetic() {
                                // A letter cannot start an offset, so the
                                // text is an abbreviation that is not
                                // known.
                                return Err(Report::new(
                                    ERRCODE_INVALID_DATETIME_FORMAT,
                                    format!(
                                        "invalid value \"{}\" for \"{}\"",
                                        &input[s..],
                                        key.name
                                    ),
                                )
                                .detail("Time zone abbreviation is not recognized.")
                                .into());
                            }
                        }
                    }
                }
                if !abbreviation {
                    // `OF` is `TZH` or `TZH:TZM`.
                    out.tzsign = tzh_sign(bytes, &mut s, extra_skip);
                    from_char_parse_int_len(Some(&mut out.tzh), bytes, &mut s, 2, &field)?;
                    if at(s) == b':' {
                        s += 1;
                        from_char_parse_int_len(Some(&mut out.tzm), bytes, &mut s, 2, &field)?;
                    }
                }
            }
            Dch::TZH => {
                out.tzsign = tzh_sign(bytes, &mut s, extra_skip);
                from_char_parse_int_len(Some(&mut out.tzh), bytes, &mut s, 2, &field)?;
            }
            Dch::TZM => {
                // The sign is positive when no TZH was before.
                if out.tzsign == 0 {
                    out.tzsign = 1;
                }
                from_char_parse_int_len(Some(&mut out.tzm), bytes, &mut s, 2, &field)?;
            }
            Dch::A_D | Dch::B_C | Dch::a_d | Dch::b_c => {
                let value = from_char_seq_search(input, &mut s, &ADBC_STRINGS_LONG, None, &field)?;
                from_char_set_int(&mut out.bc, value % 2, key)?;
            }
            Dch::AD | Dch::BC | Dch::ad | Dch::bc => {
                let value = from_char_seq_search(input, &mut s, &ADBC_STRINGS, None, &field)?;
                from_char_set_int(&mut out.bc, value % 2, key)?;
            }
            Dch::MONTH | Dch::Month | Dch::month => {
                let localized = if s_tm(suffix) {
                    Some((&locale_time(session)?.full_months[..], collid))
                } else {
                    None
                };
                let value = from_char_seq_search(input, &mut s, &MONTHS_FULL, localized, &field)?;
                from_char_set_int(&mut out.mm, value + 1, key)?;
            }
            Dch::MON | Dch::Mon | Dch::mon => {
                let localized = if s_tm(suffix) {
                    Some((&locale_time(session)?.abbrev_months[..], collid))
                } else {
                    None
                };
                let value = from_char_seq_search(input, &mut s, &MONTHS, localized, &field)?;
                from_char_set_int(&mut out.mm, value + 1, key)?;
            }
            Dch::MM => {
                from_char_parse_int(Some(&mut out.mm), bytes, &mut s, &field)?;
                skip_thth(input, &mut s, suffix);
            }
            Dch::DAY | Dch::Day | Dch::day => {
                let localized = if s_tm(suffix) {
                    Some((&locale_time(session)?.full_days[..], collid))
                } else {
                    None
                };
                let value = from_char_seq_search(input, &mut s, &DAYS, localized, &field)?;
                from_char_set_int(&mut out.d, value, key)?;
                out.d += 1;
            }
            Dch::DY | Dch::Dy | Dch::dy => {
                let localized = if s_tm(suffix) {
                    Some((&locale_time(session)?.abbrev_days[..], collid))
                } else {
                    None
                };
                let value = from_char_seq_search(input, &mut s, &DAYS_SHORT, localized, &field)?;
                from_char_set_int(&mut out.d, value, key)?;
                out.d += 1;
            }
            Dch::DDD => {
                from_char_parse_int(Some(&mut out.ddd), bytes, &mut s, &field)?;
                skip_thth(input, &mut s, suffix);
            }
            Dch::IDDD => {
                from_char_parse_int_len(Some(&mut out.ddd), bytes, &mut s, 3, &field)?;
                skip_thth(input, &mut s, suffix);
            }
            Dch::DD => {
                from_char_parse_int(Some(&mut out.dd), bytes, &mut s, &field)?;
                skip_thth(input, &mut s, suffix);
            }
            Dch::D => {
                from_char_parse_int(Some(&mut out.d), bytes, &mut s, &field)?;
                skip_thth(input, &mut s, suffix);
            }
            Dch::ID => {
                from_char_parse_int_len(Some(&mut out.d), bytes, &mut s, 1, &field)?;
                // ID counts from Monday = 1. D counts from Sunday = 1.
                out.d = out.d.wrapping_add(1);
                if out.d > 7 {
                    out.d = 1;
                }
                skip_thth(input, &mut s, suffix);
            }
            Dch::WW | Dch::IW => {
                from_char_parse_int(Some(&mut out.ww), bytes, &mut s, &field)?;
                skip_thth(input, &mut s, suffix);
            }
            Dch::Q => {
                // The quarter does not say which date in it, and a text
                // can have the month too. So the number is read and not
                // kept.
                from_char_parse_int(None, bytes, &mut s, &field)?;
                skip_thth(input, &mut s, suffix);
            }
            Dch::CC => {
                from_char_parse_int(Some(&mut out.cc), bytes, &mut s, &field)?;
                skip_thth(input, &mut s, suffix);
            }
            Dch::Y_YYY => {
                let Some((millennia, years, nch)) = scan_y_yyy(&bytes[s..]) else {
                    return Err(ereport(
                        ERRCODE_INVALID_DATETIME_FORMAT,
                        format!("invalid value \"{}\" for \"Y,YYY\"", &input[s..]),
                    ));
                };
                // years += millennia * 1000
                let years = millennia
                    .checked_mul(1000)
                    .and_then(|millennia| years.checked_add(millennia))
                    .ok_or_else(|| {
                        ereport(
                            ERRCODE_DATETIME_FIELD_OVERFLOW,
                            "value for \"Y,YYY\" in source string is out of range",
                        )
                    })?;
                from_char_set_int(&mut out.year, years, key)?;
                out.yysz = 4;
                s += nch;
                skip_thth(input, &mut s, suffix);
            }
            Dch::YYYY | Dch::IYYY => {
                from_char_parse_int(Some(&mut out.year), bytes, &mut s, &field)?;
                out.yysz = 4;
                skip_thth(input, &mut s, suffix);
            }
            Dch::YYY | Dch::IYY | Dch::YY | Dch::IY | Dch::Y | Dch::I => {
                let len = from_char_parse_int(Some(&mut out.year), bytes, &mut s, &field)?;
                if len < 4 {
                    out.year = adjust_partial_year_to_2020(out.year);
                }
                out.yysz = match key.id {
                    Dch::YYY | Dch::IYY => 3,
                    Dch::YY | Dch::IY => 2,
                    _ => 1,
                };
                skip_thth(input, &mut s, suffix);
            }
            Dch::RM | Dch::rm => {
                let value = from_char_seq_search(input, &mut s, &RM_MONTHS_LOWER, None, &field)?;
                from_char_set_int(&mut out.mm, MONTHS_PER_YEAR - value, key)?;
            }
            Dch::W => {
                from_char_parse_int(Some(&mut out.w), bytes, &mut s, &field)?;
                skip_thth(input, &mut s, suffix);
            }
            Dch::J => {
                from_char_parse_int(Some(&mut out.j), bytes, &mut s, &field)?;
                skip_thth(input, &mut s, suffix);
            }
        }

        // The spaces after a field do not count.
        if !fx_mode {
            extra_skip = 0;
            while at(s) != 0 && isspace(at(s)) {
                s += 1;
                extra_skip += 1;
            }
        }
    }

    // The standard mode needs all the format and all the text.
    if std {
        if ni < node.len() {
            return Err(ereport(
                ERRCODE_INVALID_DATETIME_FORMAT,
                "input string is too short for datetime format",
            ));
        }
        while at(s) != 0 && isspace(at(s)) {
            s += 1;
        }
        if at(s) != 0 {
            return Err(ereport(
                ERRCODE_INVALID_DATETIME_FORMAT,
                "trailing characters remain in input string after datetime format",
            ));
        }
    }
    Ok(())
}

/// `INVALID_FOR_INTERVAL`: refuses a keyword that an interval cannot have.
/// `to_char` of a time is `to_char` of an interval.
fn invalid_for_interval(is_interval: bool) -> Result<()> {
    if is_interval {
        return Err(Report::new(
            ERRCODE_INVALID_DATETIME_FORMAT,
            "invalid format specification for an interval value",
        )
        .hint("Intervals are not tied to specific calendar dates.")
        .into());
    }
    Ok(())
}

/// `abs((int) tm->tm_gmtoff)`.
fn gmtoff_abs(tm: &FmtTm) -> i32 {
    (tm.tm_gmtoff as i32).wrapping_abs()
}

/// `ADJUST_YEAR`: the year of an era, which has no year 0. The year 0 is
/// 1 BC, and the year -1 is 2 BC. The year of an interval is as it is.
fn adjust_year(year: i32, is_interval: bool) -> i32 {
    if is_interval || year > 0 {
        year
    } else {
        year.wrapping_sub(1).wrapping_neg()
    }
}

/// `cache_locale_time`: the names of the days and of the months of the
/// setting `lc_time`.
fn locale_time(session: &dyn Session) -> Result<&'static LocaleTime> {
    // The names that `strftime` gives in the locale `C`.
    const C: LocaleTime = LocaleTime {
        abbrev_days: &DAYS_SHORT,
        full_days: &DAYS,
        abbrev_months: &MONTHS,
        full_months: &MONTHS_FULL,
    };
    let lc_time = session
        .setting("lc_time")
        .expect("the session has the setting lc_time");
    if lc_time == "C" || lc_time == "POSIX" {
        return Ok(&C);
    }
    // FIXME(pg-locale): PostgreSQL reads the names of the days and of the
    // months of the locale of `lc_time` from the C library (`strftime` in
    // `cache_locale_time`). There is no table of the locales here, so only
    // the locale `C` has names. A table of the names of each locale
    // replaces this refusal.
    Err(ereport(
        ERRCODE_FEATURE_NOT_SUPPORTED,
        format!("names of days and months of the locale \"{lc_time}\" are not supported"),
    ))
}

fn s_fm(suffix: u8) -> bool {
    suffix & DCH_S_FM != 0
}

fn s_th(suffix: u8) -> bool {
    suffix & DCH_S_TH != 0
}

fn s_thth(suffix: u8) -> bool {
    suffix & (DCH_S_TH | DCH_S_th) != 0
}

fn s_tm(suffix: u8) -> bool {
    suffix & DCH_S_TM != 0
}

/// `DecodeTimezoneAbbrevPrefix` of `datetime.c`: the time zone abbreviation
/// that `str` starts with. The result is the length of the abbreviation,
/// its offset from UTC in seconds (positive east of Greenwich) when it has
/// one offset, and else the zone that says what it means. The longest
/// abbreviation wins.
fn decode_timezone_abbrev_prefix(
    str: &[u8],
    session: &dyn Session,
) -> Option<(usize, i32, Option<PgTz>)> {
    // As much of the text in lowercase as an abbreviation can have.
    let mut lowtoken = [0u8; TOKMAXLEN];
    let mut len = 0;
    while len < TOKMAXLEN && str.get(len).is_some_and(u8::is_ascii_alphabetic) {
        lowtoken[len] = str[len].to_ascii_lowercase();
        len += 1;
    }

    while len > 0 {
        // The session's zone first, then the table of abbreviations. An
        // abbreviation of the table whose zone does not exist is not an
        // abbreviation here.
        if let Ok(found) = decode_timezone_abbrev(&lowtoken[..len], session) {
            if found.ftype != UNKNOWN_FIELD {
                let offset = if found.tz.is_some() { 0 } else { found.offset };
                return Some((len, offset, found.tz));
            }
        }
        len -= 1;
    }
    None
}

/// The sign of a `TZH` field: +1 or -1.
///
/// The value of TZH can be negative, and the minus sign can be gone as a
/// separator. So when more characters were skipped than the format has,
/// and the last one is a minus sign, the sign is negative.
fn tzh_sign(bytes: &[u8], s: &mut usize, extra_skip: i32) -> i32 {
    match bytes.get(*s) {
        Some(sign @ (b'+' | b'-' | b' ')) => {
            *s += 1;
            if *sign == b'-' {
                -1
            } else {
                1
            }
        }
        _ => {
            if extra_skip > 0 && *s > 0 && bytes[*s - 1] == b'-' {
                -1
            } else {
                1
            }
        }
    }
}

/// `SKIP_THth`: skips the two characters of an ordinal ending, when the
/// keyword has the `TH` postfix and the text has two characters more.
fn skip_thth(input: &str, s: &mut usize, suffix: u8) {
    if s_thth(suffix) {
        for _ in 0..2 {
            if *s < input.len() {
                *s += pg_mblen(input, *s);
            }
        }
    }
}

/// `sscanf(s, "%d,%03d%n", ..)` of glibc: the millennia, the years and the
/// count of bytes that were read. None when the text does not have both
/// numbers.
fn scan_y_yyy(s: &[u8]) -> Option<(i32, i32, usize)> {
    // `%d`: spaces, a sign and digits. glibc reads the digits as a `long`
    // and keeps the low 32 bits.
    let (millennia, end, _) = strtol(s, 0);
    if end == 0 {
        return None;
    }
    if s.get(end) != Some(&b',') {
        return None;
    }
    // `%03d`: spaces, then a sign and digits in at most 3 bytes.
    let mut at = end + 1;
    while s.get(at).is_some_and(|&byte| isspace(byte)) {
        at += 1;
    }
    let field = &s[at..s.len().min(at + 3)];
    let (negative, digits) = match field.first() {
        Some(b'-') => (true, &field[1..]),
        Some(b'+') => (false, &field[1..]),
        _ => (false, field),
    };
    let count = digits
        .iter()
        .take_while(|byte| byte.is_ascii_digit())
        .count();
    if count == 0 {
        return None;
    }
    let mut years: i32 = 0;
    for digit in &digits[..count] {
        years = years * 10 + i32::from(digit - b'0');
    }
    if negative {
        years = -years;
    }
    let nch = at + (field.len() - digits.len()) + count;
    Some((millennia as i32, years, nch))
}

/// `adjust_partial_year_to_2020`: the year that a year of less than 4
/// digits stands for. It is the year near 2020: 70 is 1970 and 69 is 2069.
fn adjust_partial_year_to_2020(year: i32) -> i32 {
    if year < 70 {
        // 0 to 69 are in the 2000s.
        year.wrapping_add(2000)
    } else if year < 100 {
        // 70 to 99 are in the 1900s.
        year + 1900
    } else if year < 520 {
        // 100 to 519 are in the 2000s.
        year + 2000
    } else if year < 1000 {
        // 520 to 999 are in the 1000s.
        year + 1000
    } else {
        year
    }
}

/// `from_char_set_mode`: sets the convention of the dates of a text.
/// Refuses a keyword of the other convention.
fn from_char_set_mode(tmfc: &mut TmFromChar, mode: DateMode) -> Result<()> {
    if mode != DateMode::None {
        match tmfc.mode {
            None => tmfc.mode = Some(mode),
            Some(set) if set != mode => {
                return Err(Report::new(
                    ERRCODE_INVALID_DATETIME_FORMAT,
                    "invalid combination of date conventions",
                )
                .hint(
                    "Do not mix Gregorian and ISO week date conventions in a formatting template.",
                )
                .into());
            }
            Some(_) => {}
        }
    }
    Ok(())
}

/// `from_char_parse_int`: [from_char_parse_int_len] for a field that is as
/// long as its keyword, such as DD and MI.
fn from_char_parse_int(
    dest: Option<&mut i32>,
    bytes: &[u8],
    src: &mut usize,
    field: &Field<'_>,
) -> Result<i32> {
    from_char_parse_int_len(dest, bytes, src, field.key.name.len(), field)
}

/// `from_char_parse_int_len`: reads one integer at `src` into `dest`, and
/// moves `src` to the byte after it. The result is the count of bytes that
/// were read, with the spaces before the integer.
///
/// A field that has the `FM` prefix, or that a keyword of digits does not
/// follow, is all the digits that the text has there. Any other field is
/// `len` bytes.
fn from_char_parse_int_len(
    dest: Option<&mut i32>,
    bytes: &[u8],
    src: &mut usize,
    len: usize,
    field: &Field<'_>,
) -> Result<i32> {
    let init = *src;
    let name = field.key.name;

    // The spaces before the integer.
    while bytes.get(*src).is_some_and(|&byte| isspace(byte)) {
        *src += 1;
    }

    assert!(len <= DCH_MAX_ITEM_SIZ);
    // `strlcpy`: the first `len` bytes, and the length of all the text.
    let remain = bytes.len() - *src;
    let copy = &bytes[*src..*src + remain.min(len)];
    let copy_text = || String::from_utf8_lossy(copy).into_owned();

    let result;
    let erange;
    if s_fm(field.suffix) || is_next_separator(field) {
        // All the digits that are here. `strtol` skips the spaces again.
        let end;
        (result, end, erange) = strtol(bytes, init);
        *src = end;
    } else {
        // Exactly `len` bytes.
        if remain < len {
            return Err(Report::new(
                ERRCODE_INVALID_DATETIME_FORMAT,
                format!("source string too short for \"{name}\" formatting field"),
            )
            .detail(format!(
                "Field requires {len} characters, but only {remain} remain."
            ))
            .hint("If your source string is not fixed-width, try using the \"FM\" modifier.")
            .into());
        }

        let used;
        (result, used, erange) = strtol(copy, 0);
        if used > 0 && used < len {
            return Err(Report::new(
                ERRCODE_INVALID_DATETIME_FORMAT,
                format!("invalid value \"{}\" for \"{name}\"", copy_text()),
            )
            .detail(format!(
                "Field requires {len} characters, but only {used} could be parsed."
            ))
            .hint("If your source string is not fixed-width, try using the \"FM\" modifier.")
            .into());
        }
        *src += used;
    }

    if *src == init {
        return Err(Report::new(
            ERRCODE_INVALID_DATETIME_FORMAT,
            format!("invalid value \"{}\" for \"{name}\"", copy_text()),
        )
        .detail("Value must be an integer.")
        .into());
    }

    let value = i32::try_from(result)
        .ok()
        .filter(|_| !erange)
        .ok_or_else(|| {
            LimboError::from(
                Report::new(
                    ERRCODE_DATETIME_VALUE_OUT_OF_RANGE,
                    format!("value for \"{name}\" in source string is out of range"),
                )
                .detail(format!(
                    "Value must be in the range {} to {}.",
                    i32::MIN,
                    i32::MAX
                )),
            )
        })?;

    if let Some(dest) = dest {
        from_char_set_int(dest, value, field.key)?;
    }
    Ok((*src - init) as i32)
}

/// `is_next_separator`: whether the text after the field of this keyword
/// is not a digit, as far as the format says.
fn is_next_separator(field: &Field<'_>) -> bool {
    if s_thth(field.suffix) {
        return true;
    }
    match field.rest.first() {
        // The end of the format is as a separator.
        None => true,
        Some(FormatNode::Action { key, .. }) => !key.is_digit,
        Some(FormatNode::Char(ch) | FormatNode::Separator(ch) | FormatNode::Space(ch)) => {
            !ch.is_ascii_digit()
        }
    }
}

/// `from_char_set_int`: sets a field. Refuses a value when the field has
/// another value that is not 0.
fn from_char_set_int(dest: &mut i32, value: i32, key: &KeyWord<Dch>) -> Result<()> {
    if *dest != 0 && *dest != value {
        return Err(Report::new(
            ERRCODE_INVALID_DATETIME_FORMAT,
            format!(
                "conflicting values for \"{}\" field in formatting string",
                key.name
            ),
        )
        .detail("This value contradicts a previous setting for the same field type.")
        .into());
    }
    *dest = value;
    Ok(())
}

/// `from_char_seq_search`: the position in `array` (or in the array of
/// `localized`, with its collation) of the word that the text at `src`
/// starts with, in any letter case. Moves `src` to the byte after the
/// word.
fn from_char_seq_search(
    input: &str,
    src: &mut usize,
    array: &[&str],
    localized: Option<(&[&str], Oid)>,
    field: &Field<'_>,
) -> Result<i32> {
    let name = &input[*src..];
    let found = match localized {
        None => seq_search_ascii(name.as_bytes(), array),
        Some((localized_array, collid)) => seq_search_localized(name, localized_array, collid)?,
    };
    let Some((index, len)) = found else {
        // The error has the text up to the next space only.
        let copy = name
            .split([' ', '\t', '\n', '\r', '\x0b', '\x0c'])
            .next()
            .expect("split gives at least one part");
        return Err(Report::new(
            ERRCODE_INVALID_DATETIME_FORMAT,
            format!("invalid value \"{copy}\" for \"{}\"", field.key.name),
        )
        .detail("The given value did not match any of the allowed values for this field.")
        .into());
    };
    *src += len;
    Ok(index as i32)
}

/// `seq_search_ascii`: the position of the first word of `array` that
/// `name` starts with, and the length of the word. Only the ASCII letters
/// match in both letter cases.
fn seq_search_ascii(name: &[u8], array: &[&str]) -> Option<(usize, usize)> {
    array
        .iter()
        .position(|word| {
            name.len() >= word.len() && name[..word.len()].eq_ignore_ascii_case(word.as_bytes())
        })
        .map(|index| (index, array[index].len()))
}

/// `seq_search_localized`: [seq_search_ascii] for words that are maybe not
/// English. The letter case is that of the collation `collid`. The result
/// has the length of the start of `name` that matches.
fn seq_search_localized(name: &str, array: &[&str], collid: Oid) -> Result<Option<(usize, usize)>> {
    // An empty text matches no word.
    if name.is_empty() {
        return Ok(None);
    }

    // The mapping of the letter case costs much, so an exact match comes
    // first.
    if let Some(index) = array.iter().position(|word| name.starts_with(word)) {
        return Ok(Some((index, array[index].len())));
    }

    let mylocale = pg_newlocale_from_collation(collid)?;

    // To uppercase and then to lowercase, so that the match is right also
    // in a language where two letters have one uppercase letter.
    let lower_name = str_tolower(&str_toupper(name, collid)?, collid)?;

    for (index, word) in array.iter().enumerate() {
        let lower_element = pg_strlower(&pg_strupper(word, &mylocale)?, &mylocale)?;
        if !lower_name.starts_with(&lower_element) {
            continue;
        }

        // The word matches. The mapping can change the length of a text,
        // so the length of the match in `name` is not known yet. First,
        // all of `name` matches.
        if lower_name.len() == lower_element.len() {
            return Ok(Some((index, name.len())));
        }

        // Then, the start of `name` with as many characters as the word.
        let element_nchars = lower_element.chars().count();
        let substr_len = name
            .char_indices()
            .nth(element_nchars)
            .map_or(name.len(), |(offset, _)| offset);
        if casefold_str_cmp(&name[..substr_len], &lower_element, &mylocale)? {
            return Ok(Some((index, substr_len)));
        }

        // At last, each start of `name`, from the shortest.
        for (offset, ch) in name.char_indices() {
            let substr_len = offset + ch.len_utf8();
            if casefold_str_cmp(&name[..substr_len], &lower_element, &mylocale)? {
                return Ok(Some((index, substr_len)));
            }
        }
    }
    Ok(None)
}

/// `casefold_str_cmp`: whether `name`, in uppercase and then in lowercase,
/// is `element`, which is in that form already.
fn casefold_str_cmp(name: &str, element: &str, mylocale: &PgLocale) -> Result<bool> {
    /// `MAX_L10N_DATA`: the buffer of a name of the locale, with its NUL.
    const MAX_L10N_DATA: usize = 80;
    let upper_substr = pg_strupper(name, mylocale)?;
    if upper_substr.len() > MAX_L10N_DATA - 1 {
        return Ok(false);
    }
    let lower_substr = pg_strlower(&upper_substr, mylocale)?;
    if lower_substr.len() > MAX_L10N_DATA - 1 {
        return Ok(false);
    }
    Ok(lower_substr == element)
}
