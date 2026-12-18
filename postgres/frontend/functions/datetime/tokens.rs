//! The keyword tables of `datetime.c` and the functions that search them.

use super::abbrevs::{Abbrev, ZONE_ABBREVS};
use super::zone::{pg_tzset, time_zone_abbrev_is_known, KnownAbbrev, PgTz};
use super::*;
use crate::functions::session::Session;

/// Only this many characters of a token are in the tables: `TOKMAXLEN`.
pub(crate) const TOKMAXLEN: usize = 10;

/// `datetkn`: a token, the type of its field and its value.
type DateToken = (&'static str, i32, i32);

/// `datetktbl`: the keywords of dates and times, in alphabetical order.
/// The time zone abbreviations are not here: see [ZONE_ABBREVS].
const DATETKTBL: &[DateToken] = &[
    ("+infinity", RESERV, DTK_LATE),
    (EARLY, RESERV, DTK_EARLY),
    (DA_D, ADBC, AD),
    ("allballs", RESERV, DTK_ZULU),
    ("am", AMPM, AM),
    ("apr", MONTH, 4),
    ("april", MONTH, 4),
    ("at", IGNORE_DTF, 0),
    ("aug", MONTH, 8),
    ("august", MONTH, 8),
    (DB_C, ADBC, BC),
    ("d", UNITS, DTK_DAY),
    ("dec", MONTH, 12),
    ("december", MONTH, 12),
    ("dow", UNITS, DTK_DOW),
    ("doy", UNITS, DTK_DOY),
    ("dst", DTZMOD, SECS_PER_HOUR),
    (EPOCH, RESERV, DTK_EPOCH),
    ("feb", MONTH, 2),
    ("february", MONTH, 2),
    ("fri", DOW, 5),
    ("friday", DOW, 5),
    ("h", UNITS, DTK_HOUR),
    (LATE, RESERV, DTK_LATE),
    ("isodow", UNITS, DTK_ISODOW),
    ("isoyear", UNITS, DTK_ISOYEAR),
    ("j", UNITS, DTK_JULIAN),
    ("jan", MONTH, 1),
    ("january", MONTH, 1),
    ("jd", UNITS, DTK_JULIAN),
    ("jul", MONTH, 7),
    ("julian", UNITS, DTK_JULIAN),
    ("july", MONTH, 7),
    ("jun", MONTH, 6),
    ("june", MONTH, 6),
    ("m", UNITS, DTK_MONTH),
    ("mar", MONTH, 3),
    ("march", MONTH, 3),
    ("may", MONTH, 5),
    ("mm", UNITS, DTK_MINUTE),
    ("mon", DOW, 1),
    ("monday", DOW, 1),
    ("nov", MONTH, 11),
    ("november", MONTH, 11),
    (NOW, RESERV, DTK_NOW),
    ("oct", MONTH, 10),
    ("october", MONTH, 10),
    ("on", IGNORE_DTF, 0),
    ("pm", AMPM, PM),
    ("s", UNITS, DTK_SECOND),
    ("sat", DOW, 6),
    ("saturday", DOW, 6),
    ("sep", MONTH, 9),
    ("sept", MONTH, 9),
    ("september", MONTH, 9),
    ("sun", DOW, 0),
    ("sunday", DOW, 0),
    ("t", ISOTIME, DTK_TIME),
    ("thu", DOW, 4),
    ("thur", DOW, 4),
    ("thurs", DOW, 4),
    ("thursday", DOW, 4),
    (TODAY, RESERV, DTK_TODAY),
    (TOMORROW, RESERV, DTK_TOMORROW),
    ("tue", DOW, 2),
    ("tues", DOW, 2),
    ("tuesday", DOW, 2),
    ("wed", DOW, 3),
    ("wednesday", DOW, 3),
    ("weds", DOW, 3),
    ("y", UNITS, DTK_YEAR),
    (YESTERDAY, RESERV, DTK_YESTERDAY),
];

/// `deltatktbl`: the keywords of the units of time, for intervals and for
/// `EXTRACT`.
const DELTATKTBL: &[DateToken] = &[
    ("@", IGNORE_DTF, 0),
    (DAGO, AGO, 0),
    ("c", UNITS, DTK_CENTURY),
    ("cent", UNITS, DTK_CENTURY),
    ("centuries", UNITS, DTK_CENTURY),
    (DCENTURY, UNITS, DTK_CENTURY),
    ("d", UNITS, DTK_DAY),
    (DDAY, UNITS, DTK_DAY),
    ("days", UNITS, DTK_DAY),
    ("dec", UNITS, DTK_DECADE),
    (DDECADE, UNITS, DTK_DECADE),
    ("decades", UNITS, DTK_DECADE),
    ("decs", UNITS, DTK_DECADE),
    ("h", UNITS, DTK_HOUR),
    (DHOUR, UNITS, DTK_HOUR),
    ("hours", UNITS, DTK_HOUR),
    ("hr", UNITS, DTK_HOUR),
    ("hrs", UNITS, DTK_HOUR),
    ("m", UNITS, DTK_MINUTE),
    ("microsecon", UNITS, DTK_MICROSEC),
    ("mil", UNITS, DTK_MILLENNIUM),
    ("millennia", UNITS, DTK_MILLENNIUM),
    (DMILLENNIUM, UNITS, DTK_MILLENNIUM),
    ("millisecon", UNITS, DTK_MILLISEC),
    ("mils", UNITS, DTK_MILLENNIUM),
    ("min", UNITS, DTK_MINUTE),
    ("mins", UNITS, DTK_MINUTE),
    (DMINUTE, UNITS, DTK_MINUTE),
    ("minutes", UNITS, DTK_MINUTE),
    ("mon", UNITS, DTK_MONTH),
    ("mons", UNITS, DTK_MONTH),
    (DMONTH, UNITS, DTK_MONTH),
    ("months", UNITS, DTK_MONTH),
    ("ms", UNITS, DTK_MILLISEC),
    ("msec", UNITS, DTK_MILLISEC),
    (DMILLISEC, UNITS, DTK_MILLISEC),
    ("mseconds", UNITS, DTK_MILLISEC),
    ("msecs", UNITS, DTK_MILLISEC),
    ("qtr", UNITS, DTK_QUARTER),
    (DQUARTER, UNITS, DTK_QUARTER),
    ("s", UNITS, DTK_SECOND),
    ("sec", UNITS, DTK_SECOND),
    (DSECOND, UNITS, DTK_SECOND),
    ("seconds", UNITS, DTK_SECOND),
    ("secs", UNITS, DTK_SECOND),
    (DTIMEZONE, UNITS, DTK_TZ),
    ("timezone_h", UNITS, DTK_TZ_HOUR),
    ("timezone_m", UNITS, DTK_TZ_MINUTE),
    ("us", UNITS, DTK_MICROSEC),
    ("usec", UNITS, DTK_MICROSEC),
    (DMICROSEC, UNITS, DTK_MICROSEC),
    ("useconds", UNITS, DTK_MICROSEC),
    ("usecs", UNITS, DTK_MICROSEC),
    ("w", UNITS, DTK_WEEK),
    (DWEEK, UNITS, DTK_WEEK),
    ("weeks", UNITS, DTK_WEEK),
    ("y", UNITS, DTK_YEAR),
    (DYEAR, UNITS, DTK_YEAR),
    ("years", UNITS, DTK_YEAR),
    ("yr", UNITS, DTK_YEAR),
    ("yrs", UNITS, DTK_YEAR),
];

/// What [decode_timezone_abbrev] found.
#[derive(Debug)]
pub(in crate::functions) struct TimezoneAbbrev {
    /// `TZ`, `DTZ` or `DYNTZ`, or `UNKNOWN_FIELD` when the text is not an
    /// abbreviation.
    pub(in crate::functions) ftype: i32,
    /// The offset from UTC in seconds, positive east of Greenwich, for `TZ`
    /// and `DTZ`.
    pub(in crate::functions) offset: i32,
    /// The zone that says what the abbreviation means, for `DYNTZ`.
    pub(in crate::functions) tz: Option<PgTz>,
}

/// `DecodeTimezoneAbbrev`: what `lowtoken`, in lowercase, means as a time
/// zone abbreviation. A text that is not an abbreviation is not an error.
///
/// PostgreSQL keeps the last result of each field in a cache. The cache
/// does not change a result, so it is not here.
pub(crate) fn decode_timezone_abbrev(
    lowtoken: &[u8],
    session: &dyn Session,
) -> Result<TimezoneAbbrev, DtErr> {
    // The session's zone comes first, so that an abbreviation whose meaning
    // is not the same in all zones, such as "LMT", has the meaning of that
    // zone.
    let session_timezone = session.time_zone();
    match time_zone_abbrev_is_known(lowtoken, session_timezone.zone()) {
        KnownAbbrev::Fixed { offset, isdst } => {
            return Ok(TimezoneAbbrev {
                ftype: if isdst { DTZ } else { TZ },
                // The table of abbreviations has the other sign.
                offset: -offset,
                tz: None,
            });
        }
        KnownAbbrev::Dynamic => {
            return Ok(TimezoneAbbrev {
                ftype: DYNTZ,
                offset: 0,
                tz: Some(PgTz::Shared(session_timezone)),
            });
        }
        KnownAbbrev::Unknown => {}
    }

    let unknown = TimezoneAbbrev {
        ftype: UNKNOWN_FIELD,
        offset: 0,
        tz: None,
    };
    let Some(index) = search(lowtoken, ZONE_ABBREVS, |entry| entry.0) else {
        return Ok(unknown);
    };
    Ok(match ZONE_ABBREVS[index].1 {
        Abbrev::Standard(offset) => TimezoneAbbrev {
            ftype: TZ,
            offset,
            ..unknown
        },
        Abbrev::Daylight(offset) => TimezoneAbbrev {
            ftype: DTZ,
            offset,
            ..unknown
        },
        Abbrev::Dynamic(zone) => TimezoneAbbrev {
            ftype: DYNTZ,
            tz: Some(fetch_dynamic_time_zone(ZONE_ABBREVS[index].0, zone)?),
            ..unknown
        },
    })
}

/// `DecodeSpecial`: the field type and the value of the keyword `lowtoken`
/// of [DATETKTBL], or `UNKNOWN_FIELD` and 0.
pub(crate) fn decode_special(lowtoken: &[u8]) -> (i32, i32) {
    match datebsearch(lowtoken, DATETKTBL) {
        Some((_, ftype, value)) => (ftype, value),
        None => (UNKNOWN_FIELD, 0),
    }
}

/// `DecodeUnits`: the field type and the value of the keyword `lowtoken`
/// of [DELTATKTBL], or `UNKNOWN_FIELD` and 0.
pub(crate) fn decode_units(lowtoken: &[u8]) -> (i32, i32) {
    match datebsearch(lowtoken, DELTATKTBL) {
        Some((_, ftype, value)) => (ftype, value),
        None => (UNKNOWN_FIELD, 0),
    }
}

/// Whether `lowtoken` is a keyword of [DATETKTBL]. `ParseDateTime` asks.
pub(super) fn is_date_keyword(lowtoken: &[u8]) -> bool {
    datebsearch(lowtoken, DATETKTBL).is_some()
}

/// `pg_timezone_abbrevs_abbrevs`: each abbreviation of `zoneabbrevtbl`, in
/// uppercase, with the offset from UTC in seconds that it has now and
/// whether it is a daylight-saving time.
pub(super) fn zone_abbrevs(
    session: &dyn Session,
) -> impl Iterator<Item = Result<(String, i32, bool), DtErr>> + '_ {
    ZONE_ABBREVS.iter().map(move |&(token, abbrev)| {
        let (gmtoffset, is_dst) = match abbrev {
            Abbrev::Standard(offset) => (offset, false),
            Abbrev::Daylight(offset) => (offset, true),
            Abbrev::Dynamic(zone) => {
                let tzp = fetch_dynamic_time_zone(token, zone)?;
                let now = session.transaction_timestamp();
                let (offset, isdst) =
                    zone::determine_time_zone_abbrev_offset_ts(now, token.as_bytes(), tzp.zone())
                        .map_err(DtErr::Raised)?;
                (-offset, isdst != 0)
            }
        };
        Ok((token.to_ascii_uppercase(), gmtoffset, is_dst))
    })
}

/// `FetchDynamicTimeZone`: the zone `zone` that the abbreviation `token`
/// of the table refers to.
fn fetch_dynamic_time_zone(token: &'static str, zone: &'static str) -> Result<PgTz, DtErr> {
    pg_tzset(zone).ok_or_else(|| DtErr::BadZoneAbbrev {
        timezone: zone.to_string(),
        abbrev: token.to_string(),
    })
}

/// `datebsearch`: the entry of `base` whose token is `key`. Only the first
/// [TOKMAXLEN] characters of `key` count, as with `strncmp`.
fn datebsearch(key: &[u8], base: &'static [DateToken]) -> Option<DateToken> {
    search(key, base, |entry| entry.0).map(|index| base[index])
}

fn search<T>(key: &[u8], base: &[T], token: impl Fn(&T) -> &str) -> Option<usize> {
    let key = &key[..key.len().min(TOKMAXLEN)];
    base.binary_search_by(|entry| token(entry).as_bytes().cmp(key))
        .ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `CheckDateTokenTables`.
    #[test]
    fn the_tables_are_in_order() {
        fn check<T>(base: &[T], token: impl Fn(&T) -> &str) {
            for pair in base.windows(2) {
                assert!(token(&pair[0]) < token(&pair[1]), "{}", token(&pair[1]));
            }
            assert!(base.iter().all(|entry| token(entry).len() <= TOKMAXLEN));
        }
        check(DATETKTBL, |entry| entry.0);
        check(DELTATKTBL, |entry| entry.0);
        check(ZONE_ABBREVS, |entry| entry.0);
        assert_eq!(date2j(1970, 1, 1), UNIX_EPOCH_JDATE);
        assert_eq!(date2j(2000, 1, 1), POSTGRES_EPOCH_JDATE);
    }

    #[test]
    fn a_long_token_matches_on_its_first_characters() {
        assert_eq!(decode_units(b"microseconds"), (UNITS, DTK_MICROSEC));
        assert_eq!(decode_units(b"microsecon"), (UNITS, DTK_MICROSEC));
        assert_eq!(decode_units(b"microseco"), (UNKNOWN_FIELD, 0));
        assert_eq!(decode_special(b"septemberx"), (UNKNOWN_FIELD, 0));
        assert_eq!(decode_special(b"september"), (MONTH, 9));
        assert_eq!(decode_special(b"-infinity"), (RESERV, DTK_EARLY));
        assert_eq!(decode_special(b""), (UNKNOWN_FIELD, 0));
    }

    /// Each zone that a dynamic abbreviation of the table names is in the
    /// time zone database.
    #[test]
    fn the_zones_of_the_dynamic_abbreviations_exist() {
        for (token, abbrev) in ZONE_ABBREVS {
            if let Abbrev::Dynamic(zone) = abbrev {
                assert!(pg_tzset(zone).is_some(), "{token}: {zone}");
            }
        }
    }
}
