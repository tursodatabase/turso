//! Ports of the functions of `src/backend/utils/adt/datetime.c` that other ports call.
//!
//! `datetime.c` is the core of the date and time types: the parser of
//! dates, times and intervals, the functions that write them, the Julian
//! day arithmetic and the functions that ask a time zone for its offset.
//! The types themselves are in other modules ([crate::functions::timestamp] has
//! `timestamp`, `timestamptz` and `interval`).
//!
//! A function here has the name of its C function in snake case, and its
//! documentation starts with the C name. The global variables of PostgreSQL
//! that the C functions read are arguments here: `DateStyle` and `DateOrder`
//! ([date_style]), `IntervalStyle` ([interval_style]), `session_timezone`
//! and the time of the transaction (the [Session]).
//!
//! The parser works as in C: [parse_date_time] breaks a text into fields,
//! and [decode_date_time], [decode_time_only] or [decode_interval] reads
//! the fields. An error of the parser is a [DtErr], PostgreSQL's `DTERR_`
//! codes, which [date_time_parse_error] makes into the error of the type
//! that is read.
//!
//! Not here:
//! - `TemporalSimplify`, which only PostgreSQL's planner calls.
//! - The caches of the token tables (`datecache`, `deltacache`,
//!   `tzabbrevcache`). They do not change a result.
//! - `ConvertTimeZoneAbbrevs` and `InstallTimeZoneAbbrevs`, which load the
//!   file of the setting `timezone_abbreviations`. The table of the file
//!   `Default` is compiled in.

mod abbrevs;
pub(super) mod cstring;
mod decode;
mod encode;
mod interval;
mod tokens;
mod zone;

use turso_core::{LimboError, Result, Value};
use turso_pg_tz::Zone;

use crate::functions::call::Call;
use crate::functions::datum;
use crate::functions::error::{
    ereport, Report, ERRCODE_CONFIG_FILE_ERROR, ERRCODE_DATETIME_FIELD_OVERFLOW,
    ERRCODE_DATETIME_VALUE_OUT_OF_RANGE, ERRCODE_INTERVAL_FIELD_OVERFLOW,
    ERRCODE_INVALID_DATETIME_FORMAT, ERRCODE_INVALID_PARAMETER_VALUE,
    ERRCODE_INVALID_TIME_ZONE_DISPLACEMENT_VALUE,
};
use crate::functions::session::Session;
use crate::functions::timestamp::{
    interval_datum, itmin2interval, timestamp2tm_zone, timestamptz_to_time_t,
};
use crate::functions::Rows;

pub(crate) use decode::{
    decode_date_time, decode_time_only, decode_timezone, get_current_date_time,
    get_current_time_usec, parse_date_time, validate_date,
};
pub(crate) use encode::{
    encode_date_only, encode_date_time, encode_special_date, encode_special_timestamp,
    encode_time_only,
};
pub(crate) use interval::{decode_interval, decode_iso8601_interval, encode_interval};
pub(crate) use tokens::{decode_special, decode_timezone_abbrev, decode_units, TOKMAXLEN};
pub(crate) use zone::{
    decode_timezone_name, decode_timezone_name_to_tz, determine_time_zone_abbrev_offset,
    determine_time_zone_abbrev_offset_ts, determine_time_zone_offset, session_timezone, PgTz,
    TimezoneName,
};

// The words that the output functions write. The token tables have other
// forms of them.
const DAGO: &str = "ago";
const EPOCH: &str = "epoch";
pub(super) const EARLY: &str = "-infinity";
pub(super) const LATE: &str = "infinity";
const NOW: &str = "now";
const TODAY: &str = "today";
const TOMORROW: &str = "tomorrow";
const YESTERDAY: &str = "yesterday";

const DMICROSEC: &str = "usecond";
const DMILLISEC: &str = "msecond";
const DSECOND: &str = "second";
const DMINUTE: &str = "minute";
const DHOUR: &str = "hour";
const DDAY: &str = "day";
const DWEEK: &str = "week";
const DMONTH: &str = "month";
const DQUARTER: &str = "quarter";
const DYEAR: &str = "year";
const DDECADE: &str = "decade";
const DCENTURY: &str = "century";
const DMILLENNIUM: &str = "millennium";
const DA_D: &str = "ad";
const DB_C: &str = "bc";
const DTIMEZONE: &str = "timezone";

// The meridian: am, pm or the 24 hour form.
const AM: i32 = 0;
const PM: i32 = 1;
const HR24: i32 = 2;

const AD: i32 = 0;
const BC: i32 = 1;

// The field types of the decoders. A bit mask has one bit for each of
// them, so no value is more than 31. The values of YEAR, MONTH, DAY, HOUR,
// MINUTE and SECOND are in the type modifier of an interval.
pub(super) const RESERV: i32 = 0;
pub(super) const MONTH: i32 = 1;
pub(super) const YEAR: i32 = 2;
pub(super) const DAY: i32 = 3;
/// A time zone abbreviation with a fixed offset.
const TZ: i32 = 5;
/// A time zone abbreviation with a fixed offset, of a daylight-saving time.
const DTZ: i32 = 6;
/// A time zone abbreviation whose meaning depends on the time.
const DYNTZ: i32 = 7;
const IGNORE_DTF: i32 = 8;
const AMPM: i32 = 9;
pub(super) const HOUR: i32 = 10;
pub(super) const MINUTE: i32 = 11;
pub(super) const SECOND: i32 = 12;
const MILLISECOND: i32 = 13;
const MICROSECOND: i32 = 14;
const DOY: i32 = 15;
const DOW: i32 = 16;
pub(super) const UNITS: i32 = 17;
const ADBC: i32 = 18;
// Only for relative dates.
const AGO: i32 = 19;
// Fields that help the parser.
const ISOTIME: i32 = 23;
// Only for intervals.
const WEEK: i32 = 24;
const DECADE: i32 = 25;
const CENTURY: i32 = 26;
const MILLENNIUM: i32 = 27;
/// "DST" as a word of its own, as in "MET DST".
const DTZMOD: i32 = 28;
/// A text that is no keyword.
pub(super) const UNKNOWN_FIELD: i32 = 31;

// The token values: the value of a keyword in the token tables, the type
// of a field of `parse_date_time`, and the units of `date_part`.
const DTK_NUMBER: i32 = 0;
const DTK_STRING: i32 = 1;
pub(super) const DTK_DATE: i32 = 2;
const DTK_TIME: i32 = 3;
pub(super) const DTK_TZ: i32 = 4;
const DTK_SPECIAL: i32 = 6;
pub(super) const DTK_EARLY: i32 = 9;
pub(super) const DTK_LATE: i32 = 10;
pub(super) const DTK_EPOCH: i32 = 11;
const DTK_NOW: i32 = 12;
const DTK_YESTERDAY: i32 = 13;
const DTK_TODAY: i32 = 14;
const DTK_TOMORROW: i32 = 15;
const DTK_ZULU: i32 = 16;
pub(super) const DTK_DELTA: i32 = 17;
pub(super) const DTK_SECOND: i32 = 18;
pub(super) const DTK_MINUTE: i32 = 19;
pub(super) const DTK_HOUR: i32 = 20;
pub(super) const DTK_DAY: i32 = 21;
pub(super) const DTK_WEEK: i32 = 22;
pub(super) const DTK_MONTH: i32 = 23;
pub(super) const DTK_QUARTER: i32 = 24;
pub(super) const DTK_YEAR: i32 = 25;
pub(super) const DTK_DECADE: i32 = 26;
pub(super) const DTK_CENTURY: i32 = 27;
pub(super) const DTK_MILLENNIUM: i32 = 28;
pub(super) const DTK_MILLISEC: i32 = 29;
pub(super) const DTK_MICROSEC: i32 = 30;
pub(super) const DTK_JULIAN: i32 = 31;
pub(super) const DTK_DOW: i32 = 32;
pub(super) const DTK_DOY: i32 = 33;
pub(super) const DTK_TZ_HOUR: i32 = 34;
pub(super) const DTK_TZ_MINUTE: i32 = 35;
pub(super) const DTK_ISOYEAR: i32 = 36;
pub(super) const DTK_ISODOW: i32 = 37;

/// `DTK_M`: the bit of the field type `t` in a mask.
pub(super) const fn dtk_m(t: i32) -> i32 {
    1 << t
}

/// A second and its fractions.
const DTK_ALL_SECS_M: i32 = dtk_m(SECOND) | dtk_m(MILLISECOND) | dtk_m(MICROSECOND);
pub(super) const DTK_DATE_M: i32 = dtk_m(YEAR) | dtk_m(MONTH) | dtk_m(DAY);
const DTK_TIME_M: i32 = dtk_m(HOUR) | dtk_m(MINUTE) | DTK_ALL_SECS_M;

/// The size of the work buffer for the input and the output of a
/// date/time value. A longer input is refused.
pub(super) const MAXDATELEN: usize = 128;
/// The most fields that a date/time text can have.
pub(super) const MAXDATEFIELDS: usize = 25;

// The values of `DateStyle`.
const USE_POSTGRES_DATES: i32 = 0;
const USE_ISO_DATES: i32 = 1;
const USE_SQL_DATES: i32 = 2;
const USE_GERMAN_DATES: i32 = 3;
pub(super) const USE_XSD_DATES: i32 = 4;

// The values of `DateOrder`.
pub(super) const DATEORDER_YMD: i32 = 0;
const DATEORDER_DMY: i32 = 1;
const DATEORDER_MDY: i32 = 2;

// The values of `IntervalStyle`.
const INTSTYLE_POSTGRES: i32 = 0;
const INTSTYLE_POSTGRES_VERBOSE: i32 = 1;
const INTSTYLE_SQL_STANDARD: i32 = 2;
const INTSTYLE_ISO_8601: i32 = 3;

/// The most characters of the name of a time zone that the output writes.
const MAXTZLEN: usize = 10;

pub(super) const MAX_TIMESTAMP_PRECISION: i32 = 6;
pub(super) const MAX_INTERVAL_PRECISION: i32 = 6;
/// Of `utils/date.h`.
pub(super) const MAX_TIME_PRECISION: i32 = 6;

/// A year of 365.25 days: a leap year each four years.
pub(super) const DAYS_PER_YEAR: f64 = 365.25;
pub(super) const MONTHS_PER_YEAR: i32 = 12;
/// A month of 30 days, as ISO 8601 suggests.
pub(super) const DAYS_PER_MONTH: i32 = 30;
pub(super) const DAYS_PER_WEEK: i32 = 7;
/// A day without a change of daylight-saving time.
pub(super) const HOURS_PER_DAY: i32 = 24;
pub(super) const SECS_PER_DAY: i32 = 86400;
pub(super) const SECS_PER_HOUR: i32 = 3600;
pub(super) const SECS_PER_MINUTE: i32 = 60;
pub(super) const MINS_PER_HOUR: i32 = 60;
pub(super) const USECS_PER_DAY: i64 = 86_400_000_000;
pub(super) const USECS_PER_HOUR: i64 = 3_600_000_000;
pub(super) const USECS_PER_MINUTE: i64 = 60_000_000;
pub(super) const USECS_PER_SEC: i64 = 1_000_000;

/// The largest hour of a numeric time zone offset. Zones had offsets of
/// almost 16 hours: Asia/Manila until 1844 and America/Metlakatla until
/// 1867.
pub(super) const MAX_TZDISP_HOUR: i32 = 15;
pub(super) const TZDISP_LIMIT: i32 = (MAX_TZDISP_HOUR + 1) * SECS_PER_HOUR;

// The first and the last month of the Julian dates that `date2j` and
// `j2date` accept. `JULIAN_MINYEAR` is -4713 and not -4714 because year 0
// stands for 1 BC.
const JULIAN_MINYEAR: i32 = -4713;
const JULIAN_MINMONTH: i32 = 11;
const JULIAN_MAXYEAR: i32 = 5874898;
const JULIAN_MAXMONTH: i32 = 6;

/// `date2j(1970, 1, 1)`.
pub(super) const UNIX_EPOCH_JDATE: i32 = 2440588;
/// `date2j(2000, 1, 1)`.
pub(super) const POSTGRES_EPOCH_JDATE: i32 = 2451545;

/// The first Julian day of a date and of a timestamp.
pub(super) const DATETIME_MIN_JULIAN: i32 = 0;
/// The first Julian day that is not a date: `date2j(JULIAN_MAXYEAR, 1, 1)`.
pub(super) const DATE_END_JULIAN: i32 = 2147483494;
/// The first Julian day that is not a timestamp: `date2j(294277, 1, 1)`.
pub(super) const TIMESTAMP_END_JULIAN: i32 = 109203528;

/// The days of each month, of a year that is not a leap year and of a
/// leap year.
pub(super) const DAY_TAB: [[i32; 13]; 2] = [
    [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31, 0],
    [31, 29, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31, 0],
];

/// `months`.
pub(super) const MONTHS: [&str; 12] = [
    "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
];

/// `days`.
pub(super) const DAYS: [&str; 7] = [
    "Sunday",
    "Monday",
    "Tuesday",
    "Wednesday",
    "Thursday",
    "Friday",
    "Saturday",
];

/// `fsec_t`: a fraction of a second in microseconds.
pub(super) type Fsec = i32;

/// `struct pg_tm`: a date and a time in fields.
///
/// `tm_mon` counts from 1, and `tm_year` is the year itself, with 0 for
/// 1 BC. The name of the time zone (`tm_zone`) is not here: the functions
/// that find it return it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct PgTm {
    pub(super) tm_sec: i32,
    pub(super) tm_min: i32,
    pub(super) tm_hour: i32,
    pub(super) tm_mday: i32,
    pub(super) tm_mon: i32,
    pub(super) tm_year: i32,
    pub(super) tm_wday: i32,
    pub(super) tm_yday: i32,
    pub(super) tm_isdst: i32,
    pub(super) tm_gmtoff: i64,
}

/// `struct pg_itm`: an interval in fields. A field can be negative.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct PgItm {
    pub(super) tm_usec: i32,
    pub(super) tm_sec: i32,
    pub(super) tm_min: i32,
    pub(super) tm_hour: i64,
    pub(super) tm_mday: i32,
    pub(super) tm_mon: i32,
    pub(super) tm_year: i32,
}

/// `struct pg_itm_in`: the fields that the decoders of an interval fill.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct PgItmIn {
    pub(super) tm_usec: i64,
    pub(super) tm_mday: i32,
    pub(super) tm_mon: i32,
    pub(super) tm_year: i32,
}

/// The error of a decoder: PostgreSQL's `DTERR_` codes.
#[derive(Debug)]
pub(super) enum DtErr {
    /// `DTERR_BAD_FORMAT`.
    BadFormat,
    /// The result 1 of `DecodeDateTime`: a time and no date. Each caller
    /// reports it as `BadFormat`.
    OnlyTime,
    /// `DTERR_FIELD_OVERFLOW`.
    FieldOverflow,
    /// `DTERR_MD_FIELD_OVERFLOW`: the month or the day is out of range,
    /// maybe because of the order of the fields.
    MdFieldOverflow,
    /// `DTERR_INTERVAL_OVERFLOW`.
    IntervalOverflow,
    /// `DTERR_TZDISP_OVERFLOW`.
    TzDispOverflow,
    /// `DTERR_BAD_TIMEZONE`, with the name that is not a time zone.
    BadTimezone(String),
    /// `DTERR_BAD_ZONE_ABBREV`: the table of abbreviations names a zone
    /// that does not exist.
    BadZoneAbbrev { timezone: String, abbrev: String },
    /// An error that the C function raises with `ereport(ERROR)`.
    Raised(LimboError),
}

/// `DateTimeParseError`: the error of the code `dterr` for the input `str`
/// of the type with the name `datatype`.
pub(super) fn date_time_parse_error(dterr: DtErr, str: &str, datatype: &str) -> LimboError {
    match dterr {
        DtErr::FieldOverflow => ereport(
            ERRCODE_DATETIME_FIELD_OVERFLOW,
            format!("date/time field value out of range: \"{str}\""),
        ),
        DtErr::MdFieldOverflow => Report::new(
            ERRCODE_DATETIME_FIELD_OVERFLOW,
            format!("date/time field value out of range: \"{str}\""),
        )
        .hint("Perhaps you need a different \"DateStyle\" setting.")
        .into(),
        DtErr::IntervalOverflow => ereport(
            ERRCODE_INTERVAL_FIELD_OVERFLOW,
            format!("interval field value out of range: \"{str}\""),
        ),
        DtErr::TzDispOverflow => ereport(
            ERRCODE_INVALID_TIME_ZONE_DISPLACEMENT_VALUE,
            format!("time zone displacement out of range: \"{str}\""),
        ),
        DtErr::BadTimezone(timezone) => ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            format!("time zone \"{timezone}\" not recognized"),
        ),
        DtErr::BadZoneAbbrev { timezone, abbrev } => Report::new(
            ERRCODE_CONFIG_FILE_ERROR,
            format!("time zone \"{timezone}\" not recognized"),
        )
        .detail(format!(
            "This time zone name appears in the configuration file for time zone abbreviation \"{abbrev}\"."
        ))
        .into(),
        DtErr::BadFormat | DtErr::OnlyTime => ereport(
            ERRCODE_INVALID_DATETIME_FORMAT,
            format!("invalid input syntax for type {datatype}: \"{str}\""),
        ),
        DtErr::Raised(error) => error,
    }
}

/// `DateStyle` and `DateOrder`: the style in which a date is written, and
/// the order of the fields of a date that does not say it. Both are in the
/// setting `datestyle`, such as `ISO, MDY`.
pub(super) fn date_style(session: &dyn Session) -> (i32, i32) {
    let setting = session
        .setting("datestyle")
        .expect("the session has the setting datestyle");
    let (style, order) = setting
        .split_once(',')
        .unwrap_or_else(|| panic!("{setting:?} is not a value of datestyle"));
    let style = match style.trim().to_ascii_lowercase().as_str() {
        "iso" => USE_ISO_DATES,
        "sql" => USE_SQL_DATES,
        "postgres" => USE_POSTGRES_DATES,
        "german" => USE_GERMAN_DATES,
        _ => panic!("{setting:?} is not a value of datestyle"),
    };
    let order = match order.trim().to_ascii_lowercase().as_str() {
        "ymd" => DATEORDER_YMD,
        "dmy" => DATEORDER_DMY,
        "mdy" => DATEORDER_MDY,
        _ => panic!("{setting:?} is not a value of datestyle"),
    };
    (style, order)
}

/// `DateOrder`.
fn date_order(session: &dyn Session) -> i32 {
    date_style(session).1
}

/// `IntervalStyle`: the setting `intervalstyle`.
pub(super) fn interval_style(session: &dyn Session) -> i32 {
    let setting = session
        .setting("intervalstyle")
        .expect("the session has the setting intervalstyle");
    match setting.to_ascii_lowercase().as_str() {
        "postgres" => INTSTYLE_POSTGRES,
        "postgres_verbose" => INTSTYLE_POSTGRES_VERBOSE,
        "sql_standard" => INTSTYLE_SQL_STANDARD,
        "iso_8601" => INTSTYLE_ISO_8601,
        _ => panic!("{setting:?} is not a value of intervalstyle"),
    }
}

/// `isleap`: the rule of the Gregorian calendar, also for the years before
/// it began.
pub(super) const fn isleap(y: i32) -> bool {
    y % 4 == 0 && (y % 100 != 0 || y % 400 == 0)
}

/// `IS_VALID_JULIAN`: whether `date2j` accepts the date. The check is to
/// the month only. The exact limits of a type are `IS_VALID_DATE` and
/// `IS_VALID_TIMESTAMP`.
pub(super) const fn is_valid_julian(y: i32, m: i32, _d: i32) -> bool {
    (y > JULIAN_MINYEAR || (y == JULIAN_MINYEAR && m >= JULIAN_MINMONTH))
        && (y < JULIAN_MAXYEAR || (y == JULIAN_MAXYEAR && m < JULIAN_MAXMONTH))
}

/// `date2j`: the Julian day of a date.
///
/// The result is right for each Julian day from 0 (4714-11-24 BC), and for
/// the days before it back to 4714-11-01 BC. PostgreSQL computes in `int`,
/// which wraps on overflow (-fwrapv), so this function does too.
pub(super) const fn date2j(year: i32, month: i32, day: i32) -> i32 {
    let (year, month) = if month > 2 {
        (year.wrapping_add(4800), month.wrapping_add(1))
    } else {
        (year.wrapping_add(4799), month.wrapping_add(13))
    };

    let century = year / 100;
    let mut julian = year.wrapping_mul(365).wrapping_sub(32167);
    julian = julian.wrapping_add(year / 4 - century + century / 4);
    julian = julian.wrapping_add((7834i32.wrapping_mul(month) / 256).wrapping_add(day));
    julian
}

/// `j2date`: the year, the month and the day of a Julian day that is not
/// negative.
pub(super) const fn j2date(jd: i32) -> (i32, i32, i32) {
    let mut julian = jd as u32;
    julian = julian.wrapping_add(32044);
    let mut quad = julian / 146097;
    let extra = (julian - quad * 146097) * 4 + 3;
    julian = julian.wrapping_add(60 + quad * 3 + extra / 146097);
    quad = julian / 1461;
    julian -= quad * 1461;
    let mut y = (julian * 4 / 1461) as i32;
    julian = if y != 0 {
        (julian + 305) % 365
    } else {
        (julian + 306) % 366
    } + 123;
    y = y.wrapping_add((quad * 4) as i32);
    let year = y.wrapping_sub(4800);
    quad = julian * 2141 / 65536;
    let day = (julian - 7834 * quad / 256) as i32;
    let month = ((quad + 10) % MONTHS_PER_YEAR as u32 + 1) as i32;
    (year, month, day)
}

/// `j2day`: the day of the week of a Julian day, 0 for Sunday to 6 for
/// Saturday. `j2day(date - 1)` gives 0 for Monday to 6 for Sunday.
pub(super) const fn j2day(date: i32) -> i32 {
    let date = date.wrapping_add(1) % 7;
    if date < 0 {
        date + 7
    } else {
        date
    }
}

/// The error of a timestamp that is not in the range of the type.
pub(super) fn timestamp_out_of_range() -> LimboError {
    ereport(
        ERRCODE_DATETIME_VALUE_OUT_OF_RANGE,
        "timestamp out of range",
    )
}

/// `pg_timezone_abbrevs_zone`: the rows of the abbreviations of the time
/// zone of the session: the abbreviation, the offset from UTC that it has
/// at the time of the transaction as an interval, and whether it is a
/// daylight-saving time.
///
/// The list of the ports of `timestamp.c` has the three ports of this
/// module that return rows, because `lib.rs` has no list for this module.
pub(super) fn pg_timezone_abbrevs_zone(call: &Call<'_>) -> Result<Rows> {
    let session = call.session();
    let t = timestamptz_to_time_t(session.transaction_timestamp());
    let session_timezone = session.time_zone();
    let zone = session_timezone.zone();
    let rows = zone
        .abbreviations()
        // An abbreviation such as "+03" is not a row.
        .filter(|abbrev| abbrev.bytes().all(|byte| byte.is_ascii_uppercase()))
        .filter_map(|abbrev| {
            // The zone can have an abbreviation that none of its types
            // uses. Such an abbreviation has no meaning.
            let offset = zone.offset_of_abbreviation(abbrev, t)?;
            Some(Ok(vec![
                datum::text(abbrev),
                offset_interval(offset.utc_offset),
                datum::bool(offset.is_dst),
            ]))
        })
        .collect::<Vec<Result<Vec<Value>>>>();
    Ok(Box::new(rows.into_iter()))
}

/// `pg_timezone_abbrevs_abbrevs`: the rows of the abbreviations of the
/// setting `timezone_abbreviations`: the abbreviation, its offset from UTC
/// as an interval, and whether it is a daylight-saving time.
pub(super) fn pg_timezone_abbrevs_abbrevs(call: &Call<'_>) -> Result<Rows> {
    let rows = tokens::zone_abbrevs(call.session())
        .map(|row| {
            let (abbrev, gmtoffset, is_dst) =
                row.map_err(|dterr| date_time_parse_error(dterr, "", ""))?;
            Ok(vec![
                datum::text(abbrev),
                offset_interval(gmtoffset),
                datum::bool(is_dst),
            ])
        })
        .collect::<Vec<Result<Vec<Value>>>>();
    Ok(Box::new(rows.into_iter()))
}

/// `pg_timezone_names`: a row for each zone of the time zone database: its
/// name, and the abbreviation, the offset from UTC as an interval and the
/// daylight-saving status that it has at the time of the transaction.
///
/// PostgreSQL gives the rows in the order in which the file system lists
/// the files of the zones. Here the order is that of `turso_pg_tz`.
pub(super) fn pg_timezone_names(call: &Call<'_>) -> Result<Rows> {
    let now = call.session().transaction_timestamp();
    // `pg_tzenumerate_next` leaves out a zone that is not acceptable.
    let rows = turso_pg_tz::zones()
        .filter(|named| pg_tz_acceptable(named.zone))
        .filter_map(|named| {
            let (tm, _, tzoff, tzn) = timestamp2tm_zone(now, named.zone)?;
            // Some packages of the time zone database give the zone
            // "Factory" a sentence as its abbreviation.
            if tzn.len() > 31 {
                return None;
            }
            Some(Ok(vec![
                datum::text(named.name),
                datum::text(tzn),
                offset_interval(-tzoff),
                datum::bool(tm.tm_isdst > 0),
            ]))
        })
        .collect::<Vec<Result<Vec<Value>>>>();
    Ok(Box::new(rows.into_iter()))
}

/// An offset from UTC in seconds as an `interval`.
fn offset_interval(gmtoff: i32) -> Value {
    let itm_in = PgItmIn {
        tm_usec: i64::from(gmtoff) * USECS_PER_SEC,
        ..PgItmIn::default()
    };
    interval_datum(&itmin2interval(&itm_in).expect("an offset has no months"))
}

/// `pg_tz_acceptable`: whether PostgreSQL can use the zone. A zone that
/// counts leap seconds is not acceptable: its local time at the start of
/// the year 2000 in UTC does not have 0 seconds.
fn pg_tz_acceptable(tz: &Zone) -> bool {
    // The timestamp 0 is 2000-01-01 00:00:00 UTC.
    timestamp2tm_zone(0, tz).is_some_and(|(tm, ..)| tm.tm_sec == 0)
}

#[cfg(test)]
mod cases;
#[cfg(test)]
mod tests;
