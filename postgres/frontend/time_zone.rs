//! The `TimeZone` setting of a session.

use std::sync::Arc;

use turso_core::{Connection, LimboError};
use turso_pg_parser::sqlstate::{SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INVALID_PARAMETER_VALUE};
use turso_pg_tz::FoundZone;

use crate::error::sqlstate_error;
use crate::settings::PgSessionState;

pub(crate) const DEFAULT_TIME_ZONE: &str = "Etc/UTC";

/// The time zone of the session of `connection`: UTC when there is no session.
pub(crate) fn session_zone(connection: Option<&Connection>) -> Arc<FoundZone> {
    connection
        .and_then(|connection| connection.context::<PgSessionState>())
        .map_or_else(default_zone, PgSessionState::time_zone)
}

pub(crate) fn default_zone() -> Arc<FoundZone> {
    static DEFAULT: std::sync::OnceLock<Arc<FoundZone>> = std::sync::OnceLock::new();
    DEFAULT
        .get_or_init(|| {
            Arc::new(
                turso_pg_tz::lookup(DEFAULT_TIME_ZONE).expect("the database has the default zone"),
            )
        })
        .clone()
}

/// Whether the session can have the time zone `value`, as a connection that asks for it needs.
pub fn check_time_zone(value: &str) -> crate::error::Result<()> {
    checked_setting(Some(value))?;
    Ok(())
}

/// The name that `SHOW TimeZone` gives for the value of a SET, or `None` for the default, as PostgreSQL's `check_timezone` accepts it.
pub(crate) fn checked_setting(value: Option<&str>) -> turso_core::Result<Option<String>> {
    let Some(value) = value else {
        return Ok(None);
    };
    let invalid = || {
        sqlstate_error(
            SQLSTATE_INVALID_PARAMETER_VALUE,
            format!("invalid value for parameter \"TimeZone\": \"{value}\""),
            None,
        )
    };
    if value
        .get(..8)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("interval"))
    {
        return Err(unsupported(value));
    }
    let found = match value.trim_start().parse::<f64>() {
        Ok(hours) if hours.is_finite() => {
            turso_pg_tz::lookup(&offset_zone_name((-hours * 3600.0) as i64)).ok_or_else(invalid)?
        }
        _ => {
            let found = turso_pg_tz::lookup(value).ok_or_else(invalid)?;
            if has_seconds_in_offset(found.zone()) {
                return Err(sqlstate_error(
                    SQLSTATE_INVALID_PARAMETER_VALUE,
                    format!("time zone \"{value}\" appears to use leap seconds"),
                    None,
                ));
            }
            found
        }
    };
    if found.zone().fixed_offset().map(|offset| offset.utc_offset) != Some(0) {
        return Err(unsupported(found.name()));
    }
    Ok(Some(found.name().to_owned()))
}

/// Whether the local time of the zone at 2000-01-01 00:00 UTC has seconds, which PostgreSQL's `tz_acceptable` refuses.
fn has_seconds_in_offset(zone: &turso_pg_tz::Zone) -> bool {
    const UNIX_SECONDS_AT_2000: i64 = 946_684_800;
    zone.offset_at(UNIX_SECONDS_AT_2000).utc_offset % 60 != 0
}

fn unsupported(name: &str) -> LimboError {
    sqlstate_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        format!("time zone \"{name}\" is not supported; tursopg supports only UTC"),
        None,
    )
}

/// The POSIX name of the zone that is `west_seconds` west of UTC, as PostgreSQL's pg_tzset_offset makes it.
fn offset_zone_name(west_seconds: i64) -> String {
    let mut remaining = west_seconds.abs();
    let mut text = format!("{:02}", remaining / 3600);
    remaining %= 3600;
    if remaining != 0 {
        text.push_str(&format!(":{:02}", remaining / 60));
        remaining %= 60;
        if remaining != 0 {
            text.push_str(&format!(":{remaining:02}"));
        }
    }
    if west_seconds > 0 {
        format!("<-{text}>+{text}")
    } else {
        format!("<+{text}>-{text}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_number_of_hours_is_a_posix_zone() {
        assert_eq!(offset_zone_name(-3600), "<+01>-01");
        assert_eq!(offset_zone_name(18000), "<-05>+05");
        assert_eq!(offset_zone_name(-19800), "<+05:30>-05:30");
        assert_eq!(offset_zone_name(0), "<+00>-00");
    }

    #[test]
    fn only_a_zone_that_stays_at_utc_is_accepted() {
        for accepted in ["UTC", "utc", "Etc/UTC", "GMT", "Zulu", "0", "+0", "UTC0"] {
            assert!(checked_setting(Some(accepted)).is_ok(), "{accepted}");
        }
        assert_eq!(checked_setting(None).unwrap(), None);
        assert_eq!(
            checked_setting(Some("etc/utc")).unwrap().as_deref(),
            Some("Etc/UTC")
        );
        for refused in ["Europe/Helsinki", "3", "EST5EDT", "interval '+02:00'"] {
            assert_eq!(
                code_of(checked_setting(Some(refused))),
                "0A000",
                "{refused}"
            );
        }
    }

    #[test]
    fn a_value_that_is_no_zone_is_invalid() {
        assert_eq!(code_of(checked_setting(Some("bogus"))), "22023");
        assert_eq!(code_of(checked_setting(Some("abc-1:30:15"))), "22023");
        assert_eq!(code_of(checked_setting(Some("1000"))), "22023");
    }

    fn code_of(result: turso_core::Result<Option<String>>) -> String {
        match result {
            Err(LimboError::Dialect(error)) => error.code.to_string(),
            other => panic!("{other:?}"),
        }
    }
}
