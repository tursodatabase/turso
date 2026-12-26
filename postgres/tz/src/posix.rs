use crate::civil::{days_from_civil, days_in_month, is_leap_year, weekday, SECONDS_PER_DAY};
use crate::zone::ZoneType;

const DEFAULT_RULES: &str = ",M3.2.0,M11.1.0";
const MAX_HOURS: i64 = 167;

/// A POSIX TZ string, such as `EST5EDT,M3.2.0,M11.1.0`.
#[derive(Debug, Clone)]
pub(crate) struct PosixRule {
    pub(crate) standard: ZoneType,
    pub(crate) daylight: Option<DaylightRule>,
}

#[derive(Debug, Clone)]
pub(crate) struct DaylightRule {
    pub(crate) zone_type: ZoneType,
    start: RuleDate,
    end: RuleDate,
}

#[derive(Debug, Clone, Copy)]
struct RuleDate {
    day: RuleDay,
    seconds: i64,
}

#[derive(Debug, Clone, Copy)]
enum RuleDay {
    Julian1(i64),
    Julian0(i64),
    NthWeekday { month: i64, week: i64, weekday: i64 },
}

impl PosixRule {
    pub(crate) fn parse(spec: &str) -> Option<PosixRule> {
        let mut input = Input(spec);
        let standard_name = input.name()?;
        if input.0.is_empty() {
            return None;
        }
        let standard_offset = -input.offset()?;
        let standard = ZoneType {
            utc_offset: i32::try_from(standard_offset).ok()?,
            is_dst: false,
            abbreviation: standard_name,
        };
        if input.0.is_empty() {
            return Some(PosixRule {
                standard,
                daylight: None,
            });
        }
        let daylight_name = input.name()?;
        if daylight_name.is_empty() {
            return None;
        }
        let daylight_offset = if input.0.is_empty() || input.0.starts_with([',', ';']) {
            standard_offset + 3600
        } else {
            -input.offset()?
        };
        let zone_type = ZoneType {
            utc_offset: i32::try_from(daylight_offset).ok()?,
            is_dst: true,
            abbreviation: daylight_name,
        };
        let mut rules = if input.0.is_empty() {
            Input(DEFAULT_RULES)
        } else {
            input
        };
        rules.0 = rules.0.strip_prefix([',', ';'])?;
        let start = rules.rule_date()?;
        rules.expect(',')?;
        let end = rules.rule_date()?;
        if !rules.0.is_empty() {
            return None;
        }
        Some(PosixRule {
            standard,
            daylight: Some(DaylightRule {
                zone_type,
                start,
                end,
            }),
        })
    }

    /// The UTC instants at which the daylight time of `year` starts and ends, in this order.
    pub(crate) fn transition_times(&self, year: i64) -> Option<(i64, i64)> {
        let daylight = self.daylight.as_ref()?;
        let starts = daylight.start.instant(year)? - i64::from(self.standard.utc_offset);
        let ends = daylight.end.instant(year)? - i64::from(daylight.zone_type.utc_offset);
        Some((starts, ends))
    }

    /// The two changes of `year` as UTC instants, in time order, with whether each starts daylight time.
    pub(crate) fn changes_in_year(&self, year: i64) -> Option<[(i64, bool); 2]> {
        let (starts, ends) = self.transition_times(year)?;
        let mut changes = [(starts, true), (ends, false)];
        changes.sort_unstable();
        Some(changes)
    }
}

impl RuleDate {
    fn instant(&self, year: i64) -> Option<i64> {
        let days = match self.day {
            RuleDay::Julian1(day) => {
                let leap_shift = i64::from(is_leap_year(year) && day >= 60);
                days_from_civil(year, 1, 1) + day - 1 + leap_shift
            }
            RuleDay::Julian0(day) => days_from_civil(year, 1, 1) + day,
            RuleDay::NthWeekday {
                month,
                week,
                weekday: wanted,
            } => {
                let first = days_from_civil(year, month, 1);
                let mut day = first + (wanted - weekday(first)).rem_euclid(7);
                day += (week - 1) * 7;
                while day >= first + days_in_month(year, month) {
                    day -= 7;
                }
                day
            }
        };
        days.checked_mul(SECONDS_PER_DAY)?.checked_add(self.seconds)
    }
}

struct Input<'a>(&'a str);

impl Input<'_> {
    fn expect(&mut self, wanted: char) -> Option<()> {
        self.0 = self.0.strip_prefix(wanted)?;
        Some(())
    }

    fn name(&mut self) -> Option<String> {
        if let Some(quoted) = self.0.strip_prefix('<') {
            let end = quoted.find('>')?;
            self.0 = &quoted[end + 1..];
            return Some(quoted[..end].to_owned());
        }
        let end = self
            .0
            .find(|c: char| c.is_ascii_digit() || matches!(c, ',' | '-' | '+'))
            .unwrap_or(self.0.len());
        let name = &self.0[..end];
        self.0 = &self.0[end..];
        Some(name.to_owned())
    }

    fn number(&mut self, min: i64, max: i64) -> Option<i64> {
        let mut number = 0i64;
        let mut digits = 0;
        for byte in self.0.bytes().take_while(u8::is_ascii_digit) {
            number = number * 10 + i64::from(byte - b'0');
            if number > max {
                return None;
            }
            digits += 1;
        }
        if digits == 0 || number < min {
            return None;
        }
        self.0 = &self.0[digits..];
        Some(number)
    }

    /// An optionally signed `hh[:mm[:ss]]`, in seconds.
    fn offset(&mut self) -> Option<i64> {
        let sign = match self.0.as_bytes().first()? {
            b'-' => {
                self.0 = &self.0[1..];
                -1
            }
            b'+' => {
                self.0 = &self.0[1..];
                1
            }
            _ => 1,
        };
        let mut seconds = self.number(0, MAX_HOURS)? * 3600;
        if self.expect(':').is_some() {
            seconds += self.number(0, 59)? * 60;
            if self.expect(':').is_some() {
                seconds += self.number(0, 60)?;
            }
        }
        Some(sign * seconds)
    }

    fn rule_date(&mut self) -> Option<RuleDate> {
        let day = if self.expect('J').is_some() {
            RuleDay::Julian1(self.number(1, 365)?)
        } else if self.expect('M').is_some() {
            let month = self.number(1, 12)?;
            self.expect('.')?;
            let week = self.number(1, 5)?;
            self.expect('.')?;
            let weekday = self.number(0, 6)?;
            RuleDay::NthWeekday {
                month,
                week,
                weekday,
            }
        } else {
            RuleDay::Julian0(self.number(0, 365)?)
        };
        let seconds = if self.expect('/').is_some() {
            self.offset()?
        } else {
            7200
        };
        Some(RuleDate { day, seconds })
    }
}
