//! The time zone that a function takes as an argument, as `AT TIME ZONE` does: `DecodeTimezoneName` and `timestamp_zone` of PostgreSQL.

use super::arithmetic::{is_infinite_timestamp, truncate_fields, OffsetAfterTruncation};
use super::calendar::{
    is_valid_timestamp, local_to_tm, tm_to_local, UNIX_TO_POSTGRES_SECONDS, USECS_PER_SEC,
};
use super::zones::{abbreviation, Abbreviation, AbbreviationZone};
use crate::error::sqlstate_error;
use turso_core::Result;
use turso_pg_parser::datetime_unit::DatetimeUnit;
use turso_pg_parser::sqlstate::SQLSTATE_INVALID_PARAMETER_VALUE;
use turso_pg_tz::FoundZone;

/// A zone as a function argument names it.
pub(crate) enum ZoneArgument {
    /// An abbreviation of a fixed offset, in seconds east of UTC.
    Fixed(i32),
    /// An abbreviation that PostgreSQL resolves with the rules of a zone.
    Abbreviation(AbbreviationZone),
    Zone(FoundZone),
}

/// The zone that `name` stands for: an abbreviation first, because the database has a few zone names that are also abbreviations, and then a zone.
pub(crate) fn zone_argument(name: &str) -> Result<ZoneArgument> {
    match abbreviation(&name.to_ascii_lowercase()) {
        Some(Abbreviation::Fixed { offset, .. }) => return Ok(ZoneArgument::Fixed(offset)),
        Some(Abbreviation::Zone(zone_name)) => {
            return Ok(ZoneArgument::Abbreviation(AbbreviationZone::new(
                zone_name, name,
            )))
        }
        None => {}
    }
    turso_pg_tz::lookup(name)
        .map(ZoneArgument::Zone)
        .ok_or_else(|| {
            sqlstate_error(
                SQLSTATE_INVALID_PARAMETER_VALUE,
                format!("time zone \"{name}\" not recognized"),
                None,
            )
        })
}

/// The zone that `date_trunc` cuts in: an abbreviation of the rules of a zone stands for the whole zone, as `DecodeTimezoneNameToTz` reads it.
pub(crate) fn truncation_zone_argument(name: &str) -> Result<ZoneArgument> {
    if let Some(Abbreviation::Zone(zone_name)) = abbreviation(&name.to_ascii_lowercase()) {
        if let Some(found) = turso_pg_tz::lookup(zone_name) {
            return Ok(ZoneArgument::Zone(found));
        }
    }
    zone_argument(name)
}

impl ZoneArgument {
    /// The offset east of UTC that the zone has at the UTC instant `instant`.
    fn offset_at(&self, instant: i64) -> i32 {
        match self {
            ZoneArgument::Fixed(offset) => *offset,
            ZoneArgument::Abbreviation(zone) => {
                zone.offset_at_instant(instant.div_euclid(USECS_PER_SEC) + UNIX_TO_POSTGRES_SECONDS)
            }
            ZoneArgument::Zone(found) => {
                let unix_seconds = instant.div_euclid(USECS_PER_SEC) + UNIX_TO_POSTGRES_SECONDS;
                found.zone().offset_at(unix_seconds).utc_offset
            }
        }
    }

    /// The offset east of UTC that the zone has at the local time `local`.
    fn offset_for_local(&self, local: i64) -> i32 {
        match self {
            ZoneArgument::Fixed(offset) => *offset,
            ZoneArgument::Abbreviation(zone) => {
                zone.offset_at_local(local.div_euclid(USECS_PER_SEC) + UNIX_TO_POSTGRES_SECONDS)
            }
            ZoneArgument::Zone(found) => {
                let local_seconds = local.div_euclid(USECS_PER_SEC) + UNIX_TO_POSTGRES_SECONDS;
                found.zone().resolve_local(local_seconds).offset.utc_offset
            }
        }
    }
}

fn checked_timestamp(stored: Option<i64>) -> Result<i64> {
    stored
        .filter(|stored| is_valid_timestamp(*stored))
        .ok_or_else(super::timestamp_out_of_range)
}

/// The timestamp that the timestamptz `instant` is in the zone `name`: `timestamptz_zone`. An infinity is returned before the zone is looked up.
pub(crate) fn timestamptz_at_zone(instant: i64, name: &str) -> Result<i64> {
    if is_infinite_timestamp(instant) {
        return Ok(instant);
    }
    let zone = zone_argument(name)?;
    checked_timestamp(instant.checked_add(i64::from(zone.offset_at(instant)) * USECS_PER_SEC))
}

/// The timestamptz that the timestamp `local` is in the zone `name`: `timestamp_zone`. An infinity is returned before the zone is looked up.
pub(crate) fn timestamp_at_zone(local: i64, name: &str) -> Result<i64> {
    if is_infinite_timestamp(local) {
        return Ok(local);
    }
    let zone = zone_argument(name)?;
    checked_timestamp(local.checked_sub(i64::from(zone.offset_for_local(local)) * USECS_PER_SEC))
}

/// The timestamptz `instant` cut down to `unit` in the zone, or `None` for a unit that is not one of truncation: `timestamptz_trunc_zone`.
pub(crate) fn truncate_timestamptz_in_zone(
    unit: DatetimeUnit,
    instant: i64,
    zone: &ZoneArgument,
) -> Result<Option<i64>> {
    if is_infinite_timestamp(instant) {
        return super::truncate_timestamp(unit, instant);
    }
    let offset = zone.offset_at(instant);
    let local = instant
        .checked_add(i64::from(offset) * USECS_PER_SEC)
        .ok_or_else(super::timestamp_out_of_range)?;
    let (tm, fsec) = local_to_tm(local);
    let Some(truncation) = truncate_fields(unit, tm, fsec) else {
        return Ok(None);
    };
    let truncated =
        tm_to_local(&truncation.tm, truncation.fsec).ok_or_else(super::timestamp_out_of_range)?;
    let offset = match truncation.offset {
        OffsetAfterTruncation::Keep => offset,
        OffsetAfterTruncation::LookUp => zone.offset_for_local(truncated),
    };
    checked_timestamp(truncated.checked_sub(i64::from(offset) * USECS_PER_SEC)).map(Some)
}

#[cfg(test)]
mod tests {
    use super::super::calendar::TIMESTAMP_NOEND;
    use super::*;

    fn micros(seconds_since_2000: i64) -> i64 {
        seconds_since_2000 * USECS_PER_SEC
    }

    #[test]
    fn an_abbreviation_takes_precedence_over_a_zone_of_the_same_name() {
        assert!(matches!(
            zone_argument("EST"),
            Ok(ZoneArgument::Fixed(-18000))
        ));
        assert!(matches!(
            zone_argument("America/New_York"),
            Ok(ZoneArgument::Zone(_))
        ));
        assert!(zone_argument("Nowhere").is_err());
    }

    #[test]
    fn a_timestamp_is_the_timestamptz_that_it_is_in_the_zone() {
        let helsinki = "Europe/Helsinki";
        let local = micros(10 * 3600);
        let instant = timestamp_at_zone(local, helsinki).unwrap();
        assert_eq!(instant, micros(8 * 3600));
        assert_eq!(timestamptz_at_zone(instant, helsinki).unwrap(), local);
    }

    #[test]
    fn a_truncation_in_a_zone_cuts_the_local_time() {
        let tokyo = zone_argument("Asia/Tokyo").unwrap();
        let instant = micros(26 * 365 * 86400 + 600 * 86400 + 3600);
        let local = timestamptz_at_zone(instant, "Asia/Tokyo").unwrap();
        let day = truncate_timestamptz_in_zone(DatetimeUnit::Day, instant, &tokyo)
            .unwrap()
            .unwrap();
        assert_eq!(
            timestamptz_at_zone(day, "Asia/Tokyo").unwrap(),
            local - local.rem_euclid(86_400 * USECS_PER_SEC)
        );
        assert!(
            truncate_timestamptz_in_zone(DatetimeUnit::TimeZone, instant, &tokyo)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn an_infinity_stays_one_and_an_out_of_range_result_fails() {
        assert_eq!(
            timestamp_at_zone(TIMESTAMP_NOEND, "Nowhere").unwrap(),
            TIMESTAMP_NOEND
        );
        assert!(timestamptz_at_zone(TIMESTAMP_NOEND - 1, "Asia/Tokyo").is_err());
    }
}
