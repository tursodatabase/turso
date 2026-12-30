//! Time zones: PostgreSQL's `pg_tz` and the functions of `datetime.c` that
//! find the offset of a zone or of an abbreviation at a time.

use std::sync::Arc;

use turso_core::Result;
use turso_pg_tz::{AbbreviationMeaning, FoundZone, Zone};

use super::cstring::cstr;
use super::tokens::decode_timezone_abbrev;
use super::*;
use crate::functions::error::{ereport, ERRCODE_INVALID_PARAMETER_VALUE};
use crate::functions::session::Session;
use crate::functions::timestamp::{timestamp2tm_zone, timestamptz_to_time_t};

/// The longest name of a time zone: `TZ_STRLEN_MAX`.
const TZ_STRLEN_MAX: usize = 255;

/// A time zone: PostgreSQL's `pg_tz *`.
#[derive(Debug)]
pub(crate) enum PgTz {
    /// The zone of the session.
    Shared(Arc<FoundZone>),
    /// A zone that a name stands for.
    Found(FoundZone),
}

impl PgTz {
    /// The rules of the zone.
    pub(in crate::functions) fn zone(&self) -> &Zone {
        match self {
            PgTz::Shared(found) => found.zone(),
            PgTz::Found(found) => found.zone(),
        }
    }
}

/// `session_timezone`.
pub(crate) fn session_timezone(session: &dyn Session) -> PgTz {
    PgTz::Shared(session.time_zone())
}

/// `pg_tzset`: the zone with the name `tzname` in the time zone database,
/// in any letter case, or else the zone of the POSIX specification
/// `tzname`. None when the name is neither.
pub(super) fn pg_tzset(tzname: &str) -> Option<PgTz> {
    if tzname.len() > TZ_STRLEN_MAX {
        return None;
    }
    // A name that is not in the database and starts with a colon is not a
    // POSIX specification.
    let found = turso_pg_tz::lookup(tzname)?;
    if matches!(found, FoundZone::Posix { .. }) && tzname.starts_with(':') {
        return None;
    }
    Some(PgTz::Found(found))
}

/// `pg_get_timezone_offset`: the offset from UTC in seconds of a zone
/// whose types all have one offset, positive east of Greenwich. None for a
/// zone that has two offsets.
pub(super) fn pg_get_timezone_offset(tz: &Zone) -> Option<i32> {
    tz.single_utc_offset()
}

/// `DetermineTimeZoneOffset`: the offset from UTC of the local time `tm`
/// in the zone `tzp`, in seconds, positive west of Greenwich. Sets
/// `tm.tm_isdst`.
///
/// When the date is out of range, the offset is 0 and `tm_isdst` is 0.
pub(crate) fn determine_time_zone_offset(tm: &mut PgTm, tzp: &Zone) -> i32 {
    determine_time_zone_offset_internal(tm, tzp).0
}

/// `DetermineTimeZoneAbbrevOffset`: the offset from UTC of the abbreviation
/// `abbr` in the zone `tzp` at the local time `tm`, positive west of
/// Greenwich. Sets `tm.tm_isdst`.
///
/// The offset is that of the abbreviation also when the zone was then in
/// the other one of standard time and daylight-saving time. When the zone
/// never used the abbreviation, the offset is that of the zone at the time.
pub(crate) fn determine_time_zone_abbrev_offset(tm: &mut PgTm, abbr: &[u8], tzp: &Zone) -> i32 {
    // The time to look at. When the date is out of range, this is the
    // epoch.
    let (zone_offset, t) = determine_time_zone_offset_internal(tm, tzp);
    if let Some((abbr_offset, abbr_isdst)) =
        determine_time_zone_abbrev_offset_internal(t, abbr, tzp)
    {
        tm.tm_isdst = abbr_isdst;
        return abbr_offset;
    }
    zone_offset
}

/// `DetermineTimeZoneAbbrevOffsetTS`: as [determine_time_zone_abbrev_offset]
/// for the instant `ts`. The result is the offset and `isdst`.
pub(crate) fn determine_time_zone_abbrev_offset_ts(
    ts: i64,
    abbr: &[u8],
    tzp: &Zone,
) -> Result<(i32, i32)> {
    let t = timestamptz_to_time_t(ts);
    if let Some(found) = determine_time_zone_abbrev_offset_internal(t, abbr, tzp) {
        return Ok(found);
    }
    let (mut tm, ..) = timestamp2tm_zone(ts, tzp).ok_or_else(timestamp_out_of_range)?;
    let zone_offset = determine_time_zone_offset(&mut tm, tzp);
    Ok((zone_offset, tm.tm_isdst))
}

/// What a name of a time zone is: the result of [decode_timezone_name].
#[derive(Debug)]
pub(crate) enum TimezoneName {
    /// `TZNAME_FIXED_OFFSET`: an abbreviation with a fixed offset from UTC,
    /// in seconds, positive east of Greenwich.
    FixedOffset(i32),
    /// `TZNAME_DYNTZ`: an abbreviation that means what it means in this
    /// zone at the time in question.
    DynTz(PgTz),
    /// `TZNAME_ZONE`: the name of a zone.
    Zone(PgTz),
}

/// `DecodeTimezoneName`: the abbreviation or the zone that `tzname` names.
/// The abbreviations come first, as for the input of a timestamp, because
/// the time zone database has zones whose names are abbreviations.
pub(crate) fn decode_timezone_name(tzname: &str, session: &dyn Session) -> Result<TimezoneName> {
    // `downcase_truncate_identifier` without truncation: ASCII letters only
    // in a multibyte encoding.
    let lowzone = tzname.to_ascii_lowercase();
    let abbrev = decode_timezone_abbrev(lowzone.as_bytes(), session)
        .map_err(|dterr| date_time_parse_error(dterr, "", ""))?;
    match (abbrev.ftype, abbrev.tz) {
        (TZ | DTZ, _) => Ok(TimezoneName::FixedOffset(abbrev.offset)),
        (DYNTZ, Some(tz)) => Ok(TimezoneName::DynTz(tz)),
        _ => match pg_tzset(tzname) {
            Some(tz) => Ok(TimezoneName::Zone(tz)),
            None => Err(ereport(
                ERRCODE_INVALID_PARAMETER_VALUE,
                format!("time zone \"{tzname}\" not recognized"),
            )),
        },
    }
}

/// `DecodeTimezoneNameToTz`: [decode_timezone_name] with a zone as the
/// result for each kind of name.
pub(crate) fn decode_timezone_name_to_tz(tzname: &str, session: &dyn Session) -> Result<PgTz> {
    match decode_timezone_name(tzname, session)? {
        // `pg_tzset_offset`, with the sign of POSIX.
        TimezoneName::FixedOffset(offset) => Ok(pg_tzset_offset(-i64::from(offset))),
        TimezoneName::DynTz(tz) | TimezoneName::Zone(tz) => Ok(tz),
    }
}

/// `pg_tzset_offset`: a zone that is always `gmtoffset` seconds west of
/// Greenwich.
fn pg_tzset_offset(gmtoffset: i64) -> PgTz {
    use std::fmt::Write;

    let mut absoffset = gmtoffset.unsigned_abs();
    let mut offsetstr = String::new();
    let _ = write!(offsetstr, "{:02}", absoffset / 3600);
    absoffset %= 3600;
    if absoffset != 0 {
        let _ = write!(offsetstr, ":{:02}", absoffset / 60);
        absoffset %= 60;
        if absoffset != 0 {
            let _ = write!(offsetstr, ":{absoffset:02}");
        }
    }
    // The abbreviation has the sign of ISO, and the offset the sign of
    // POSIX.
    let tzname = if gmtoffset > 0 {
        format!("<-{offsetstr}>+{offsetstr}")
    } else {
        format!("<+{offsetstr}>-{offsetstr}")
    };
    // PostgreSQL's callers give an offset that a time zone can have.
    pg_tzset(&tzname).unwrap_or_else(|| panic!("{tzname} is a POSIX time zone specification"))
}

/// What a zone says about an abbreviation: the result of
/// [time_zone_abbrev_is_known].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum KnownAbbrev {
    /// The zone does not have the abbreviation.
    Unknown,
    /// The abbreviation always had this offset (in seconds, positive west
    /// of Greenwich) and this daylight-saving status in the zone.
    Fixed { offset: i32, isdst: bool },
    /// The abbreviation had more than one meaning in the zone.
    Dynamic,
}

/// `TimeZoneAbbrevIsKnown`: whether `abbr`, in any letter case, is an
/// abbreviation of the zone `tzp`, and whether its meaning is fixed.
pub(super) fn time_zone_abbrev_is_known(abbr: &[u8], tzp: &Zone) -> KnownAbbrev {
    let mut upabbr = [0u8; TZ_STRLEN_MAX];
    let Some(upabbr) = uppercase(abbr, &mut upabbr) else {
        return KnownAbbrev::Unknown;
    };
    match tzp.abbreviation_meaning(upabbr) {
        None => KnownAbbrev::Unknown,
        // The sign of `DetermineTimeZoneOffset`.
        Some(AbbreviationMeaning::Fixed { utc_offset, is_dst }) => KnownAbbrev::Fixed {
            offset: -utc_offset,
            isdst: is_dst,
        },
        Some(AbbreviationMeaning::Varying) => KnownAbbrev::Dynamic,
    }
}

/// `DetermineTimeZoneOffsetInternal`: the offset, and the instant that the
/// local time `tm` stands for, in seconds since 1970-01-01 00:00:00 UTC.
/// When the date is out of range, both are 0.
///
/// A local time that the zone skipped has the offset of the time before
/// the transition, and a local time that the zone had twice has the offset
/// of the time after it.
fn determine_time_zone_offset_internal(tm: &mut PgTm, tzp: &Zone) -> (i32, i64) {
    if !is_valid_julian(tm.tm_year, tm.tm_mon, tm.tm_mday) {
        tm.tm_isdst = 0;
        return (0, 0);
    }
    let date = date2j(tm.tm_year, tm.tm_mon, tm.tm_mday) - UNIX_EPOCH_JDATE;
    let day = i64::from(date) * i64::from(SECS_PER_DAY);
    // PostgreSQL computes this in `int`, which wraps on overflow (-fwrapv).
    let sec = tm
        .tm_hour
        .wrapping_mul(MINS_PER_HOUR)
        .wrapping_add(tm.tm_min);
    let sec = sec.wrapping_mul(SECS_PER_MINUTE).wrapping_add(tm.tm_sec);
    // The local time as if it were UTC. An `i64` holds it for each valid
    // Julian date.
    let mytime = day + i64::from(sec);
    // `turso_pg_tz` has the rules of this function for the transition that
    // is next to the local time: PostgreSQL's `pg_next_dst_boundary` and
    // the choice between the offset before it and the offset after it.
    let resolved = tzp.resolve_local(mytime);
    tm.tm_isdst = i32::from(resolved.offset.is_dst);
    (-resolved.offset.utc_offset, resolved.utc)
}

/// `DetermineTimeZoneAbbrevOffsetInternal`: the offset (positive west of
/// Greenwich) and `isdst` of the abbreviation `abbr` in the zone at the
/// instant `t`, in seconds since 1970-01-01 00:00:00 UTC. None when the
/// zone never used the abbreviation.
fn determine_time_zone_abbrev_offset_internal(
    t: i64,
    abbr: &[u8],
    tzp: &Zone,
) -> Option<(i32, i32)> {
    let mut upabbr = [0u8; TZ_STRLEN_MAX];
    let upabbr = uppercase(abbr, &mut upabbr)?;
    let offset = tzp.offset_of_abbreviation(upabbr, t)?;
    Some((-offset.utc_offset, i32::from(offset.is_dst)))
}

/// `abbr` in uppercase, in `buffer`. None when it does not fit or is not
/// ASCII: no zone has such an abbreviation.
fn uppercase<'a>(abbr: &[u8], buffer: &'a mut [u8; TZ_STRLEN_MAX]) -> Option<&'a str> {
    let abbr = cstr(abbr, 0);
    let upper = buffer.get_mut(..abbr.len())?;
    upper.copy_from_slice(abbr);
    upper.make_ascii_uppercase();
    std::str::from_utf8(upper)
        .ok()
        .filter(|text| text.is_ascii())
}
