//! The time zone that a function takes as an argument, as `AT TIME ZONE` does: `DecodeTimezoneName` and `timestamp_zone` of PostgreSQL.

use super::arithmetic::is_infinite_timestamp;
use super::calendar::{is_valid_timestamp, USECS_PER_SEC};
use super::zones::{abbreviation, Abbreviation};
use crate::error::sqlstate_error;
use turso_core::Result;
use turso_pg_parser::sqlstate::{SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INVALID_PARAMETER_VALUE};
use turso_pg_tz::FoundZone;

const UNIX_TO_POSTGRES_SECONDS: i64 = 946_684_800;

/// A zone as a function argument names it.
pub(crate) enum ZoneArgument {
    /// An abbreviation of a fixed offset, in seconds east of UTC.
    Fixed(i32),
    Zone(FoundZone),
}

/// The zone that `name` stands for: an abbreviation first, because the database has a few zone names that are also abbreviations, and then a zone.
pub(crate) fn zone_argument(name: &str) -> Result<ZoneArgument> {
    match abbreviation(&name.to_ascii_lowercase()) {
        Some(Abbreviation::Fixed { offset, .. }) => return Ok(ZoneArgument::Fixed(offset)),
        Some(Abbreviation::Zone(_)) => {
            return Err(sqlstate_error(
                SQLSTATE_FEATURE_NOT_SUPPORTED,
                format!("time zone abbreviation \"{name}\" is not supported"),
                None,
            ))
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

/// The timestamp that the timestamptz `instant` is in the zone: `timestamptz_zone`.
pub(crate) fn timestamptz_at_zone(instant: i64, zone: &ZoneArgument) -> Result<i64> {
    if is_infinite_timestamp(instant) {
        return Ok(instant);
    }
    let offset = match zone {
        ZoneArgument::Fixed(offset) => *offset,
        ZoneArgument::Zone(found) => {
            let unix_seconds = instant.div_euclid(USECS_PER_SEC) + UNIX_TO_POSTGRES_SECONDS;
            found.zone().offset_at(unix_seconds).utc_offset
        }
    };
    instant
        .checked_add(i64::from(offset) * USECS_PER_SEC)
        .filter(|local| is_valid_timestamp(*local))
        .ok_or_else(super::timestamp_out_of_range)
}

/// The timestamptz that the timestamp `local` is in the zone: `timestamp_zone`.
pub(crate) fn timestamp_at_zone(local: i64, zone: &ZoneArgument) -> Result<i64> {
    if is_infinite_timestamp(local) {
        return Ok(local);
    }
    let offset = match zone {
        ZoneArgument::Fixed(offset) => *offset,
        ZoneArgument::Zone(found) => {
            let local_seconds = local.div_euclid(USECS_PER_SEC) + UNIX_TO_POSTGRES_SECONDS;
            found.zone().resolve_local(local_seconds).offset.utc_offset
        }
    };
    local
        .checked_sub(i64::from(offset) * USECS_PER_SEC)
        .filter(|instant| is_valid_timestamp(*instant))
        .ok_or_else(super::timestamp_out_of_range)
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
        let helsinki = zone_argument("Europe/Helsinki").unwrap();
        let local = micros(10 * 3600);
        let instant = timestamp_at_zone(local, &helsinki).unwrap();
        assert_eq!(instant, micros(8 * 3600));
        assert_eq!(timestamptz_at_zone(instant, &helsinki).unwrap(), local);
    }

    #[test]
    fn an_infinity_stays_one_and_an_out_of_range_result_fails() {
        let tokyo = zone_argument("Asia/Tokyo").unwrap();
        assert_eq!(
            timestamp_at_zone(TIMESTAMP_NOEND, &tokyo).unwrap(),
            TIMESTAMP_NOEND
        );
        assert!(timestamptz_at_zone(TIMESTAMP_NOEND - 1, &tokyo).is_err());
    }
}
