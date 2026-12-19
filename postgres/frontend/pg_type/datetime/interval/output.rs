//! The text of an interval in the IntervalStyle `postgres`: PostgreSQL's
//! `interval2itm` and `EncodeInterval` of datetime.c.

use super::super::calendar::{USECS_PER_HOUR, USECS_PER_MINUTE, USECS_PER_SEC};
use super::Interval;
use turso_core::{Result, Value};

pub(super) fn interval_output(value: &Value) -> Result<String> {
    Interval::from_value(value).map(interval_text)
}

/// The text of an interval: `1 year 2 mons 3 days 04:05:06.789`, `infinity`.
pub(crate) fn interval_text(interval: Interval) -> String {
    if interval.is_noend() {
        return "infinity".to_string();
    }
    if interval.is_nobegin() {
        return "-infinity".to_string();
    }
    let fields = Fields::of(interval);
    let mut text = String::new();
    let mut is_zero = true;
    let mut is_before = false;
    for (value, unit) in [
        (i64::from(fields.year), "year"),
        (i64::from(fields.mon), "mon"),
        (i64::from(fields.mday), "day"),
    ] {
        if value == 0 {
            continue;
        }
        if !is_zero {
            text.push(' ');
        }
        if is_before && value > 0 {
            text.push('+');
        }
        text.push_str(&format!(
            "{value} {unit}{}",
            if value != 1 { "s" } else { "" }
        ));
        is_before = value < 0;
        is_zero = false;
    }
    let has_time = fields.hour != 0 || fields.min != 0 || fields.sec != 0 || fields.usec != 0;
    if is_zero || has_time {
        let minus = fields.hour < 0 || fields.min < 0 || fields.sec < 0 || fields.usec < 0;
        if !is_zero {
            text.push(' ');
        }
        if minus {
            text.push('-');
        } else if is_before {
            text.push('+');
        }
        text.push_str(&format!(
            "{:02}:{:02}:{:02}",
            fields.hour.unsigned_abs(),
            fields.min.unsigned_abs(),
            fields.sec.unsigned_abs()
        ));
        if fields.usec != 0 {
            text.push_str(format!(".{:06}", fields.usec.unsigned_abs()).trim_end_matches('0'));
        }
    }
    text
}

/// `interval2itm`: the fields of an interval.
pub(crate) struct Fields {
    pub(in crate::pg_type::datetime) year: i32,
    pub(in crate::pg_type::datetime) mon: i32,
    pub(in crate::pg_type::datetime) mday: i32,
    pub(in crate::pg_type::datetime) hour: i64,
    pub(in crate::pg_type::datetime) min: i32,
    pub(in crate::pg_type::datetime) sec: i32,
    pub(in crate::pg_type::datetime) usec: i32,
}

impl Fields {
    pub(in crate::pg_type::datetime) fn of(interval: Interval) -> Self {
        let mut time = interval.time;
        let hour = time / USECS_PER_HOUR;
        time -= hour * USECS_PER_HOUR;
        let min = time / USECS_PER_MINUTE;
        time -= min * USECS_PER_MINUTE;
        let sec = time / USECS_PER_SEC;
        time -= sec * USECS_PER_SEC;
        Self {
            year: interval.month / 12,
            mon: interval.month % 12,
            mday: interval.day,
            hour,
            min: min as i32,
            sec: sec as i32,
            usec: time as i32,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(month: i32, day: i32, time: i64) -> String {
        interval_text(Interval { month, day, time })
    }

    #[test]
    fn an_interval_is_written_as_postgres_does() {
        assert_eq!(text(0, 0, 0), "00:00:00");
        assert_eq!(
            text(14, 3, 14_706_789_000),
            "1 year 2 mons 3 days 04:05:06.789"
        );
        assert_eq!(
            text(-14, 3, -1),
            "-1 years -2 mons +3 days -00:00:00.000001"
        );
        assert_eq!(text(1, 0, 0), "1 mon");
        assert_eq!(text(0, -1, 0), "-1 days");
        assert_eq!(interval_text(Interval::NOEND), "infinity");
        assert_eq!(interval_text(Interval::NOBEGIN), "-infinity");
    }
}
