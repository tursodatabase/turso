//! The functions that let a foreign key compare a date with a timestamp or a
//! timestamptz. PostgreSQL compares them as the timestamp at midnight of the
//! date (`date_eq_timestamp` and the other equality operators of the btree
//! operator family `datetime_ops`). A date stores days and a timestamp stores
//! microseconds, so the engine converts a key value to the stored form of the
//! other column before it looks for the rows of that column.

use super::super::operator_function::{native_function, Step};
use super::arithmetic::{date_to_timestamp, is_infinite_timestamp, timestamp_to_date};
use super::calendar::{is_valid_date, is_valid_timestamp, DATE_NOBEGIN, DATE_NOEND, USECS_PER_DAY};
use super::{not_stored, DateTime};
use std::sync::{Arc, LazyLock};
use turso_core::dialect::ForeignKeyConversion;
use turso_core::native_ext::FunctionArity;
use turso_core::{Func, Numeric, Register, Value};

/// The conversion of a foreign key whose child key column has the type with
/// the oid `child` and whose parent key column has the type with the oid
/// `parent`, or None when the two types store equal values alike. A
/// timestamp and a timestamptz store the same number, because the session
/// time zone is UTC.
///
/// FIXME(pg-catalog): This hand-codes the cross-type equality of the btree
/// operator family `datetime_ops`, whose support functions
/// `date_cmp_timestamp`, `timestamp_cmp_date`, `date_cmp_timestamptz` and
/// `timestamptz_cmp_date` (pg_amproc) compare a date with a timestamp in an
/// index search. The engine compares only values of one stored form when it
/// searches an index, so it converts the key first. Index searches that compare
/// two types through the support functions of pg_amproc replace this.
pub(crate) fn foreign_key_conversion(child: i64, parent: i64) -> Option<ForeignKeyConversion> {
    let is_timestamp = |oid| matches!(oid, TIMESTAMP_OID | TIMESTAMPTZ_OID);
    let [to_timestamp, to_date] = &*CONVERSION_FUNCTIONS;
    let (to_parent, to_child) = match (child, parent) {
        (DATE_OID, parent) if is_timestamp(parent) => (to_timestamp, to_date),
        (child, DATE_OID) if is_timestamp(child) => (to_date, to_timestamp),
        _ => return None,
    };

    Some(ForeignKeyConversion {
        to_parent: to_parent.clone(),
        to_child: to_child.clone(),
    })
}

/// The pg_type oids of date, timestamp and timestamptz.
const DATE_OID: i64 = 1082;
const TIMESTAMP_OID: i64 = 1114;
const TIMESTAMPTZ_OID: i64 = 1184;

/// The functions of [KeyConversion::DateToTimestamp] and
/// [KeyConversion::TimestampToDate]. They are not registered by name, so SQL
/// cannot call them.
static CONVERSION_FUNCTIONS: LazyLock<[Func; 2]> = LazyLock::new(|| {
    [
        KeyConversion::DateToTimestamp,
        KeyConversion::TimestampToDate,
    ]
    .map(|conversion| {
        let step: Step<Option<i64>> = Arc::new(move |args: &[Register]| {
            let [arg] = args else {
                unreachable!("FunctionArity::Exact(1) gives a key conversion one argument");
            };

            match arg.get_value() {
                Value::Numeric(Numeric::Integer(stored)) => conversion.run(*stored),
                Value::Null => Ok(None),
                other => Err(not_stored(other, conversion.source())),
            }
        });
        let function = native_function(
            conversion.name().to_string(),
            FunctionArity::Exact(1),
            true,
            step,
        );

        Func::External(Arc::new(function))
    })
});

/// A conversion of a stored key value between a date and a timestamp or a
/// timestamptz.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KeyConversion {
    DateToTimestamp,
    TimestampToDate,
}

impl KeyConversion {
    /// The name that EXPLAIN shows.
    fn name(self) -> &'static str {
        match self {
            Self::DateToTimestamp => "foreign_key_date_to_timestamp",
            Self::TimestampToDate => "foreign_key_timestamp_to_date",
        }
    }

    /// The type whose stored values the conversion reads.
    fn source(self) -> DateTime {
        match self {
            Self::DateToTimestamp => DateTime::Date,
            Self::TimestampToDate => DateTime::Timestamp,
        }
    }

    /// The stored value of the other type that is equal to `stored`, or None
    /// when no value of the other type is equal to it. Fails when `stored` is
    /// not a stored value of the type that the conversion reads, as the
    /// operators of that type do.
    fn run(self, stored: i64) -> turso_core::Result<Option<i64>> {
        let not_stored = || not_stored(&Value::from_i64(stored), self.source());

        match self {
            Self::DateToTimestamp => {
                let days = i32::try_from(stored)
                    .ok()
                    .filter(|&days| {
                        matches!(days, DATE_NOBEGIN | DATE_NOEND) || is_valid_date(days)
                    })
                    .ok_or_else(not_stored)?;

                // A date after the last timestamp is equal to no timestamp, as
                // in PostgreSQL's date2timestamp_opt_overflow.
                Ok(date_to_timestamp(days).ok())
            }
            Self::TimestampToDate => {
                let is_infinite = is_infinite_timestamp(stored);

                if !is_infinite && !is_valid_timestamp(stored) {
                    return Err(not_stored());
                }

                // Only the timestamp at midnight of a date is equal to it.
                if !is_infinite && stored % USECS_PER_DAY != 0 {
                    return Ok(None);
                }

                Ok(Some(i64::from(timestamp_to_date(stored)?)))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::calendar::{
        POSTGRES_EPOCH_JDATE, TIMESTAMP_END_JULIAN, TIMESTAMP_NOBEGIN, TIMESTAMP_NOEND,
    };
    use super::*;

    fn run(conversion: KeyConversion, stored: i64) -> Option<i64> {
        conversion.run(stored).unwrap()
    }

    #[test]
    fn a_date_and_the_timestamp_at_its_midnight_convert_to_each_other() {
        for days in [8766, 0, -8766] {
            let midnight = days * USECS_PER_DAY;
            assert_eq!(run(KeyConversion::DateToTimestamp, days), Some(midnight));
            assert_eq!(run(KeyConversion::TimestampToDate, midnight), Some(days));
        }
    }

    #[test]
    fn a_timestamp_after_midnight_is_equal_to_no_date() {
        let noon = 8766 * USECS_PER_DAY + USECS_PER_DAY / 2;
        assert_eq!(run(KeyConversion::TimestampToDate, noon), None);
        assert_eq!(run(KeyConversion::TimestampToDate, -1), None);
    }

    #[test]
    fn a_date_after_the_last_timestamp_is_equal_to_no_timestamp() {
        let first_day_after = TIMESTAMP_END_JULIAN - i64::from(POSTGRES_EPOCH_JDATE);
        assert_eq!(run(KeyConversion::DateToTimestamp, first_day_after), None);
    }

    #[test]
    fn an_infinite_date_and_timestamp_convert_to_each_other() {
        for (date, timestamp) in [
            (DATE_NOEND, TIMESTAMP_NOEND),
            (DATE_NOBEGIN, TIMESTAMP_NOBEGIN),
        ] {
            let date = i64::from(date);
            assert_eq!(run(KeyConversion::DateToTimestamp, date), Some(timestamp));
            assert_eq!(run(KeyConversion::TimestampToDate, timestamp), Some(date));
        }
    }

    #[test]
    fn a_number_that_is_not_a_stored_date_fails() {
        let micros = 8766 * USECS_PER_DAY;
        assert!(KeyConversion::DateToTimestamp.run(micros).is_err());
        // Fits in 32 bits, but is before the first date, so its timestamp
        // would overflow.
        assert!(KeyConversion::DateToTimestamp.run(-1_800_000_000).is_err());
    }

    #[test]
    fn a_number_that_is_not_a_stored_timestamp_fails() {
        // The midnight five days after the last timestamp, and a microsecond
        // later: neither is a timestamp, so neither may become "no date".
        let after_end =
            (TIMESTAMP_END_JULIAN - i64::from(POSTGRES_EPOCH_JDATE) + 5) * USECS_PER_DAY;
        assert!(KeyConversion::TimestampToDate.run(after_end).is_err());
        assert!(KeyConversion::TimestampToDate.run(after_end + 1).is_err());
    }
}
