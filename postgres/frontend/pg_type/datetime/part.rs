//! `extract` and `date_part` of dates, timestamps, timestamptz and intervals:
//! `extract_date`, `timestamp_part_common`, `timestamptz_part_common` and
//! `interval_part_common`. `extract` gives a numeric and `date_part` a float8.
//! The session time zone is UTC, so timestamptz has the fields of timestamp.

use super::arithmetic::{date_to_timestamp, iso_week, iso_year, weekday};
use super::calendar::{
    date2j, days_to_tm, timestamp_to_tm, POSTGRES_EPOCH_JDATE, UNIX_EPOCH_JDATE, USECS_PER_DAY,
    USECS_PER_SEC,
};
use super::interval::{Fields, Interval};
use super::stored_integer;
use crate::error::sqlstate_error;
use turso_core::{
    fit_stored_numeric, numeric_arithmetic, stored_numeric_from_text, NumericOperator, Result,
    Value,
};
use turso_pg_parser::datetime_unit::DatetimeUnit;
use turso_pg_parser::sqlstate::{
    SQLSTATE_DATETIME_FIELD_OVERFLOW, SQLSTATE_FEATURE_NOT_SUPPORTED,
    SQLSTATE_INVALID_PARAMETER_VALUE,
};
use turso_pg_parser::translator::clip_to_identifier_length;

const SECS_PER_DAY: i64 = 86_400;
const NUMERIC_MAX_PRECISION: i64 = 1000;

/// The type of the value that a field is taken from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Source {
    Date,
    Timestamp,
    Timestamptz,
    Interval,
}

impl Source {
    /// `format_type_be` of the type.
    fn type_name(self) -> &'static str {
        match self {
            Self::Date => "date",
            Self::Timestamp => "timestamp without time zone",
            Self::Timestamptz => "timestamp with time zone",
            Self::Interval => "interval",
        }
    }
}

/// What `DecodeUnits` and `DecodeSpecial` make of a unit name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Unit {
    Microsecond,
    Millisecond,
    Second,
    Minute,
    Hour,
    Day,
    Week,
    Month,
    Quarter,
    Year,
    Decade,
    Century,
    Millennium,
    Dow,
    IsoDow,
    Doy,
    IsoYear,
    Julian,
    Epoch,
    TimeZone,
    /// A reserved word that is not a unit: `now`, `infinity` and the like.
    Reserved,
    Unknown,
}

fn decode_unit(lowunits: &str) -> Unit {
    if let Some(unit) = DatetimeUnit::parse(lowunits) {
        return match unit {
            DatetimeUnit::Microsecond => Unit::Microsecond,
            DatetimeUnit::Millisecond => Unit::Millisecond,
            DatetimeUnit::Second => Unit::Second,
            DatetimeUnit::Minute => Unit::Minute,
            DatetimeUnit::Hour => Unit::Hour,
            DatetimeUnit::Day => Unit::Day,
            DatetimeUnit::Week => Unit::Week,
            DatetimeUnit::Month => Unit::Month,
            DatetimeUnit::Quarter => Unit::Quarter,
            DatetimeUnit::Year => Unit::Year,
            DatetimeUnit::Decade => Unit::Decade,
            DatetimeUnit::Century => Unit::Century,
            DatetimeUnit::Millennium => Unit::Millennium,
            DatetimeUnit::TimeZone => Unit::TimeZone,
        };
    }
    match lowunits {
        "dow" => Unit::Dow,
        "isodow" => Unit::IsoDow,
        "doy" => Unit::Doy,
        "isoyear" => Unit::IsoYear,
        "j" | "jd" | "julian" => Unit::Julian,
        "mm" => Unit::Minute,
        "epoch" => Unit::Epoch,
        "infinity" | "+infinity" | "-infinity" | "now" | "today" | "tomorrow" | "yesterday"
        | "allballs" => Unit::Reserved,
        _ => Unit::Unknown,
    }
}

/// The value of a field: a numeric for `extract`, a float8 for `date_part`.
#[derive(Debug)]
pub(crate) enum Part {
    Null,
    Numeric(Value),
    Float(f64),
}

/// `extract(units FROM value)` when `numeric`, and `date_part(units, value)`
/// otherwise. `value` is the stored value of `source`.
pub(crate) fn part_of(source: Source, units: &str, value: &Value, numeric: bool) -> Result<Part> {
    let lowunits = lower_identifier(units);
    let unit = decode_unit(&lowunits);
    if source == Source::Date && !numeric {
        let days = i32::try_from(stored_integer(value)?).map_err(|_| {
            sqlstate_error(SQLSTATE_DATETIME_FIELD_OVERFLOW, "date out of range", None)
        })?;
        let micros = date_to_timestamp(days)?;
        return part_of(Source::Timestamp, units, &Value::from_i64(micros), false);
    }
    let context = Context {
        source,
        lowunits: &lowunits,
        unit,
        numeric,
    };
    match source {
        Source::Date => context.date(stored_integer(value)?),
        Source::Timestamp | Source::Timestamptz => context.timestamp(stored_integer(value)?),
        Source::Interval => context.interval(Interval::from_value(value)?),
    }
}

/// `downcase_truncate_identifier`.
fn lower_identifier(units: &str) -> String {
    clip_to_identifier_length(&units.to_ascii_lowercase()).to_string()
}

struct Context<'a> {
    source: Source,
    lowunits: &'a str,
    unit: Unit,
    numeric: bool,
}

impl Context<'_> {
    fn not_supported(&self) -> turso_core::LimboError {
        sqlstate_error(
            SQLSTATE_FEATURE_NOT_SUPPORTED,
            format!(
                "unit \"{}\" not supported for type {}",
                self.lowunits,
                self.source.type_name()
            ),
            None,
        )
    }

    fn not_recognized(&self) -> turso_core::LimboError {
        sqlstate_error(
            SQLSTATE_INVALID_PARAMETER_VALUE,
            format!(
                "unit \"{}\" not recognized for type {}",
                self.lowunits,
                self.source.type_name()
            ),
            None,
        )
    }

    fn integer(&self, value: i64) -> Result<Part> {
        if self.numeric {
            numeric_text(i128::from(value), 0)
        } else {
            Ok(Part::Float(value as f64))
        }
    }

    fn infinity(&self, negative: bool) -> Result<Part> {
        if self.numeric {
            let text = if negative { "-Infinity" } else { "Infinity" };
            Ok(Part::Numeric(stored_numeric_from_text(text)?))
        } else {
            Ok(Part::Float(if negative {
                f64::NEG_INFINITY
            } else {
                f64::INFINITY
            }))
        }
    }

    /// `NonFiniteTimestampTzPart`, and the date and interval versions.
    fn non_finite(&self, negative: bool) -> Result<Part> {
        if self.unit == Unit::Unknown {
            return Err(self.not_recognized());
        }
        let oscillating = match self.source {
            Source::Interval => matches!(
                self.unit,
                Unit::Microsecond
                    | Unit::Millisecond
                    | Unit::Second
                    | Unit::Minute
                    | Unit::Week
                    | Unit::Month
                    | Unit::Quarter
            ),
            Source::Date => matches!(
                self.unit,
                Unit::Day
                    | Unit::Month
                    | Unit::Quarter
                    | Unit::Week
                    | Unit::Dow
                    | Unit::IsoDow
                    | Unit::Doy
            ),
            _ => matches!(
                self.unit,
                Unit::Microsecond
                    | Unit::Millisecond
                    | Unit::Second
                    | Unit::Minute
                    | Unit::Hour
                    | Unit::Day
                    | Unit::Month
                    | Unit::Quarter
                    | Unit::Week
                    | Unit::Dow
                    | Unit::IsoDow
                    | Unit::Doy
                    | Unit::TimeZone
            ),
        };
        if oscillating {
            return Ok(Part::Null);
        }
        let increasing = match self.source {
            Source::Interval => matches!(
                self.unit,
                Unit::Hour
                    | Unit::Day
                    | Unit::Year
                    | Unit::Decade
                    | Unit::Century
                    | Unit::Millennium
                    | Unit::Epoch
            ),
            _ => matches!(
                self.unit,
                Unit::Year
                    | Unit::Decade
                    | Unit::Century
                    | Unit::Millennium
                    | Unit::Julian
                    | Unit::IsoYear
                    | Unit::Epoch
            ),
        };
        if increasing {
            return self.infinity(negative);
        }
        Err(self.not_supported())
    }

    /// `extract_date`, and `timestamp_part_common` for a date turned into a
    /// timestamp as `date_part` does.
    fn date(&self, days: i64) -> Result<Part> {
        let days = i32::try_from(days).map_err(|_| {
            sqlstate_error(SQLSTATE_DATETIME_FIELD_OVERFLOW, "date out of range", None)
        })?;
        if days == i32::MIN || days == i32::MAX {
            return self.non_finite(days == i32::MIN);
        }
        let tm = days_to_tm(days);
        let julian = days + POSTGRES_EPOCH_JDATE;
        let result = match self.unit {
            Unit::Day => i64::from(tm.mday),
            Unit::Month => i64::from(tm.mon),
            Unit::Quarter => i64::from((tm.mon - 1) / 3 + 1),
            Unit::Week => i64::from(iso_week(tm.year, tm.mon, tm.mday)),
            Unit::Year => i64::from(year_ad_bc(tm.year)),
            Unit::Decade => i64::from(decade(tm.year)),
            Unit::Century => i64::from(century(tm.year)),
            Unit::Millennium => i64::from(millennium(tm.year)),
            Unit::Julian => i64::from(julian),
            Unit::IsoYear => i64::from(iso_year_ad_bc(tm.year, tm.mon, tm.mday)),
            Unit::Dow => i64::from(weekday(julian)),
            Unit::IsoDow => i64::from(iso_weekday(julian)),
            Unit::Doy => i64::from(date2j(tm.year, tm.mon, tm.mday) - date2j(tm.year, 1, 1) + 1),
            Unit::Epoch => {
                (i64::from(days) + i64::from(POSTGRES_EPOCH_JDATE - UNIX_EPOCH_JDATE))
                    * SECS_PER_DAY
            }
            Unit::Unknown => return Err(self.not_recognized()),
            _ => return Err(self.not_supported()),
        };
        self.integer(result)
    }

    /// `timestamp_part_common` and `timestamptz_part_common`.
    fn timestamp(&self, micros: i64) -> Result<Part> {
        if micros == i64::MIN || micros == i64::MAX {
            return self.non_finite(micros == i64::MIN);
        }
        let out_of_range = || {
            sqlstate_error(
                SQLSTATE_DATETIME_FIELD_OVERFLOW,
                "timestamp out of range",
                None,
            )
        };
        if matches!(self.unit, Unit::Unknown) {
            return Err(self.not_recognized());
        }
        let (tm, fsec) = timestamp_to_tm(micros).ok_or_else(out_of_range)?;
        let seconds_micros = i64::from(tm.sec) * USECS_PER_SEC + i64::from(fsec);
        let julian = date2j(tm.year, tm.mon, tm.mday);
        let result = match self.unit {
            Unit::Microsecond => seconds_micros,
            Unit::Millisecond => {
                return if self.numeric {
                    numeric_text(i128::from(seconds_micros), 3)
                } else {
                    Ok(Part::Float(
                        f64::from(tm.sec) * 1000.0 + f64::from(fsec) / 1000.0,
                    ))
                };
            }
            Unit::Second => {
                return if self.numeric {
                    numeric_text(i128::from(seconds_micros), 6)
                } else {
                    Ok(Part::Float(
                        f64::from(tm.sec) + f64::from(fsec) / 1_000_000.0,
                    ))
                };
            }
            Unit::Minute => i64::from(tm.min),
            Unit::Hour => i64::from(tm.hour),
            Unit::Day => i64::from(tm.mday),
            Unit::Month => i64::from(tm.mon),
            Unit::Quarter => i64::from((tm.mon - 1) / 3 + 1),
            Unit::Week => i64::from(iso_week(tm.year, tm.mon, tm.mday)),
            Unit::Year => i64::from(year_ad_bc(tm.year)),
            Unit::Decade => i64::from(decade(tm.year)),
            Unit::Century => i64::from(century(tm.year)),
            Unit::Millennium => i64::from(millennium(tm.year)),
            Unit::Julian => {
                let time = ((i64::from(tm.hour) * 60 + i64::from(tm.min)) * 60 + i64::from(tm.sec))
                    * USECS_PER_SEC
                    + i64::from(fsec);
                return if self.numeric {
                    let day = Value::from_i64(i64::from(julian));
                    let fraction = numeric_arithmetic(
                        NumericOperator::Divide,
                        &Value::from_i64(time),
                        Some(&Value::from_i64(SECS_PER_DAY * USECS_PER_SEC)),
                    )?;
                    Ok(Part::Numeric(numeric_arithmetic(
                        NumericOperator::Add,
                        &day,
                        Some(&fraction),
                    )?))
                } else {
                    Ok(Part::Float(
                        f64::from(julian)
                            + ((((i64::from(tm.hour) * 60 + i64::from(tm.min)) * 60
                                + i64::from(tm.sec)) as f64
                                + f64::from(fsec) / 1_000_000.0)
                                / SECS_PER_DAY as f64),
                    ))
                };
            }
            Unit::IsoYear => i64::from(iso_year_ad_bc(tm.year, tm.mon, tm.mday)),
            Unit::Dow => i64::from(weekday(julian)),
            Unit::IsoDow => i64::from(iso_weekday(julian)),
            Unit::Doy => i64::from(julian - date2j(tm.year, 1, 1) + 1),
            Unit::TimeZone if self.source == Source::Timestamptz => 0,
            Unit::Epoch => {
                let epoch = -i64::from(POSTGRES_EPOCH_JDATE - UNIX_EPOCH_JDATE) * USECS_PER_DAY;
                return if self.numeric {
                    epoch_numeric(micros, epoch)
                } else {
                    Ok(Part::Float(
                        match micros.checked_sub(epoch) {
                            Some(since) => since as f64,
                            None => micros as f64 - epoch as f64,
                        } / 1_000_000.0,
                    ))
                };
            }
            _ => return Err(self.not_supported()),
        };
        self.integer(result)
    }

    /// `interval_part_common`.
    fn interval(&self, interval: Interval) -> Result<Part> {
        if !interval.is_finite() {
            return self.non_finite(interval.is_nobegin());
        }
        let fields = Fields::of(interval);
        let seconds_micros = i64::from(fields.sec) * USECS_PER_SEC + i64::from(fields.usec);
        let result = match self.unit {
            Unit::Microsecond => seconds_micros,
            Unit::Millisecond => {
                return if self.numeric {
                    numeric_text(i128::from(seconds_micros), 3)
                } else {
                    Ok(Part::Float(
                        f64::from(fields.sec) * 1000.0 + f64::from(fields.usec) / 1000.0,
                    ))
                };
            }
            Unit::Second => {
                return if self.numeric {
                    numeric_text(i128::from(seconds_micros), 6)
                } else {
                    Ok(Part::Float(
                        f64::from(fields.sec) + f64::from(fields.usec) / 1_000_000.0,
                    ))
                };
            }
            Unit::Minute => i64::from(fields.min),
            Unit::Hour => fields.hour,
            Unit::Day => i64::from(fields.mday),
            Unit::Week => i64::from(fields.mday / 7),
            Unit::Month => i64::from(fields.mon),
            Unit::Quarter => {
                if interval.month >= 0 {
                    i64::from(fields.mon / 3 + 1)
                } else {
                    -i64::from((interval.month.wrapping_neg() % 12) / 3 + 1)
                }
            }
            Unit::Year => i64::from(fields.year),
            Unit::Decade => i64::from(fields.year / 10),
            Unit::Century => i64::from(fields.year / 100),
            Unit::Millennium => i64::from(fields.year / 1000),
            Unit::Epoch => return self.interval_epoch(interval),
            Unit::Reserved | Unit::Unknown => return Err(self.not_recognized()),
            _ => return Err(self.not_supported()),
        };
        self.integer(result)
    }

    fn interval_epoch(&self, interval: Interval) -> Result<Part> {
        let years = i64::from(interval.month / 12);
        let months = i64::from(interval.month % 12);
        let days = i64::from(interval.day);
        if self.numeric {
            let seconds = (4 * 365 + 1) * i128::from(years)
                + 4 * 30 * i128::from(months)
                + 4 * i128::from(days);
            let seconds = seconds * i128::from(SECS_PER_DAY / 4);
            return numeric_text(seconds * 1_000_000 + i128::from(interval.time), 6);
        }
        let mut result = interval.time as f64 / 1_000_000.0;
        result += (365.25 * SECS_PER_DAY as f64) * years as f64;
        result += (30.0 * SECS_PER_DAY as f64) * months as f64;
        result += SECS_PER_DAY as f64 * days as f64;
        Ok(Part::Float(result))
    }
}

fn year_ad_bc(year: i32) -> i32 {
    if year > 0 {
        year
    } else {
        year - 1
    }
}

fn decade(year: i32) -> i32 {
    if year >= 0 {
        year / 10
    } else {
        -((8 - (year - 1)) / 10)
    }
}

fn century(year: i32) -> i32 {
    if year > 0 {
        (year + 99) / 100
    } else {
        -((99 - (year - 1)) / 100)
    }
}

fn millennium(year: i32) -> i32 {
    if year > 0 {
        (year + 999) / 1000
    } else {
        -((999 - (year - 1)) / 1000)
    }
}

fn iso_year_ad_bc(year: i32, mon: i32, mday: i32) -> i32 {
    let result = iso_year(year, mon, mday);
    if result <= 0 {
        result - 1
    } else {
        result
    }
}

fn iso_weekday(julian: i32) -> i32 {
    match weekday(julian) {
        0 => 7,
        day => day,
    }
}

/// The numeric branch of `DTK_EPOCH` in `timestamp_part_common`: a timestamp
/// that makes `timestamp - epoch` overflow is divided as numeric and rounded,
/// which loses the digits that the division does not keep.
fn epoch_numeric(micros: i64, epoch: i64) -> Result<Part> {
    if micros < i64::MAX + epoch {
        return numeric_text(i128::from(micros) - i128::from(epoch), 6);
    }
    let difference = numeric_arithmetic(
        NumericOperator::Subtract,
        &Value::from_i64(micros),
        Some(&Value::from_i64(epoch)),
    )?;
    let seconds = numeric_arithmetic(
        NumericOperator::Divide,
        &difference,
        Some(&Value::from_i64(USECS_PER_SEC)),
    )?;
    Ok(Part::Numeric(fit_stored_numeric(
        &seconds,
        &Value::from_i64(NUMERIC_MAX_PRECISION),
        &Value::from_i64(6),
    )?))
}

/// `int64_div_fast_to_numeric`: `value / 10^scale` as a numeric with `scale`
/// digits after the point.
fn numeric_text(value: i128, scale: usize) -> Result<Part> {
    let digits = value.unsigned_abs().to_string();
    let digits = format!("{digits:0>width$}", width = scale + 1);
    let (whole, fraction) = digits.split_at(digits.len() - scale);
    let sign = if value < 0 { "-" } else { "" };
    let text = if scale == 0 {
        format!("{sign}{whole}")
    } else {
        format!("{sign}{whole}.{fraction}")
    };
    Ok(Part::Numeric(stored_numeric_from_text(&text)?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_unit_is_lowered_and_cut_to_an_identifier_at_a_character() {
        assert_eq!(lower_identifier("DAY"), "day");
        let long = format!("{}é", "Y".repeat(62));
        assert_eq!(lower_identifier(&long), "y".repeat(62));
        assert_eq!(lower_identifier(&"A".repeat(100)), "a".repeat(63));
    }
}
