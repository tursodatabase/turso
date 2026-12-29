use std::sync::OnceLock;

use crate::civil::{year_from_days, SECONDS_PER_DAY};
use crate::posix::PosixRule;
use crate::state::{AbbreviationMeaning, Designations, State};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ZoneType {
    pub(crate) utc_offset: i32,
    pub(crate) is_dst: bool,
    pub(crate) abbreviation: String,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct Transition {
    pub(crate) at: i64,
    pub(crate) type_index: usize,
}

/// The offset from UTC that a zone has during one period.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Offset<'a> {
    pub utc_offset: i32,
    pub is_dst: bool,
    pub abbreviation: &'a str,
}

/// The UTC instant that a local time stands for, and the offset that applies to it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Resolved<'a> {
    pub utc: i64,
    pub offset: Offset<'a>,
}

/// The rules of a time zone.
#[derive(Debug, Clone)]
pub struct Zone {
    transitions: Vec<Transition>,
    types: Vec<ZoneType>,
    default_type: usize,
    rule: Option<PosixRule>,
    /// The abbreviations of a zone of the database as its file has them. None for the zone of a POSIX TZ string.
    designations: Option<Designations>,
    /// PostgreSQL's `struct state` of the zone. It is made when a function first reads it, because most uses of a zone do not.
    state: OnceLock<State>,
}

struct Segment<'a> {
    current: &'a ZoneType,
    next: Option<(i64, &'a ZoneType)>,
}

impl ZoneType {
    fn offset(&self) -> Offset<'_> {
        Offset {
            utc_offset: self.utc_offset,
            is_dst: self.is_dst,
            abbreviation: &self.abbreviation,
        }
    }
}

impl Zone {
    pub(crate) fn new(
        transitions: Vec<Transition>,
        types: Vec<ZoneType>,
        default_type: usize,
        rule: Option<PosixRule>,
        designations: Option<Designations>,
    ) -> Zone {
        assert!(default_type < types.len());
        assert!(transitions.iter().all(|t| t.type_index < types.len()));
        assert!(designations.is_some() || (transitions.is_empty() && rule.is_some()));
        Zone {
            transitions,
            types,
            default_type,
            rule,
            designations,
            state: OnceLock::new(),
        }
    }

    /// The zone of a POSIX TZ string, such as `EST5EDT,M3.2.0,M11.1.0`.
    pub(crate) fn from_posix(spec: &str) -> Option<Zone> {
        let rule = PosixRule::parse(spec)?;
        let mut types = vec![rule.standard.clone()];
        if let Some(daylight) = &rule.daylight {
            types.push(daylight.zone_type.clone());
        }
        Some(Zone::new(Vec::new(), types, 0, Some(rule), None))
    }

    /// The offset of a zone that never changes it, which is the only kind that has one without a date.
    pub fn fixed_offset(&self) -> Option<Offset<'_>> {
        let unchanging = self.transitions.is_empty()
            && self
                .rule
                .as_ref()
                .is_none_or(|rule| rule.daylight.is_none());
        unchanging.then(|| self.types[0].offset())
    }

    /// The offset in effect at the UTC instant `utc`, in seconds since 1970-01-01.
    pub fn offset_at(&self, utc: i64) -> Offset<'_> {
        self.segment(utc).current.offset()
    }

    /// PostgreSQL's `pg_interpret_timezone_abbrev`: the offset that `abbreviation`, in uppercase, has in the zone around the UTC instant `utc`. It is the offset of the latest period at or before `utc` that uses the abbreviation, then of the time before each transition, then of the first period after `utc`. None when the zone never used the abbreviation.
    pub fn offset_of_abbreviation(&self, abbreviation: &str, utc: i64) -> Option<Offset<'_>> {
        let state = self.state();
        let (utc_offset, is_dst) = state.interpret_abbrev(abbreviation, utc)?;
        Some(Offset {
            utc_offset,
            is_dst,
            abbreviation: state
                .abbrevs()
                .find(|known| *known == abbreviation)
                .expect("the zone has the abbreviation"),
        })
    }

    /// PostgreSQL's `pg_timezone_abbrev_is_known`: what `abbreviation`, in uppercase, means in the types of the zone. None when no type of the zone has it.
    pub fn abbreviation_meaning(&self, abbreviation: &str) -> Option<AbbreviationMeaning> {
        self.state().abbrev_is_known(abbreviation)
    }

    /// PostgreSQL's `pg_get_next_timezone_abbrev` for each index: the abbreviations of the zone, in the order of its file. An abbreviation that only the rule for the years after the file has comes last.
    pub fn abbreviations(&self) -> impl Iterator<Item = &str> {
        self.state().abbrevs()
    }

    /// PostgreSQL's `pg_get_timezone_offset`: the offset from UTC in seconds, positive east of Greenwich, of a zone whose types all have one offset. Such a zone can have transitions that change only the abbreviation. None for a zone that has two offsets.
    pub fn single_utc_offset(&self) -> Option<i32> {
        self.state().single_offset()
    }

    fn state(&self) -> &State {
        self.state.get_or_init(|| match &self.designations {
            Some(designations) => State::of_file(
                &self.transitions,
                &self.types,
                designations,
                self.rule.as_ref(),
            ),
            None => State::of_rule(self.rule.as_ref().expect("a POSIX zone has a rule")),
        })
    }

    /// The UTC instant of a local time, given as seconds since 1970-01-01 as if it were UTC.
    pub fn resolve_local(&self, local: i64) -> Resolved<'_> {
        let utc_fallback = Resolved {
            utc: local,
            offset: Offset {
                utc_offset: 0,
                is_dst: false,
                abbreviation: "UTC",
            },
        };
        let Some(previous_day) = local.checked_sub(SECONDS_PER_DAY) else {
            return utc_fallback;
        };
        let segment = self.segment(previous_day);
        let before = segment.current;
        let Some((boundary, after)) = segment.next else {
            return Self::resolve_with(local, before).unwrap_or(utc_fallback);
        };
        let (Some(before_time), Some(after_time)) = (
            Self::resolve_with(local, before),
            Self::resolve_with(local, after),
        ) else {
            return utc_fallback;
        };
        if before_time.utc < boundary && after_time.utc < boundary {
            before_time
        } else if before_time.utc > boundary && after_time.utc >= boundary {
            after_time
        } else if before_time.utc > after_time.utc {
            before_time
        } else {
            after_time
        }
    }

    fn resolve_with(local: i64, zone_type: &ZoneType) -> Option<Resolved<'_>> {
        let utc = local.checked_sub(i64::from(zone_type.utc_offset))?;
        Some(Resolved {
            utc,
            offset: zone_type.offset(),
        })
    }

    fn segment(&self, utc: i64) -> Segment<'_> {
        let (Some(first), Some(last)) = (self.transitions.first(), self.transitions.last()) else {
            return self.segment_from_rule(utc, &self.types[self.default_type], i64::MIN);
        };
        if utc < first.at {
            return Segment {
                current: &self.types[self.default_type],
                next: Some((first.at, &self.types[first.type_index])),
            };
        }
        if utc >= last.at {
            return self.segment_from_rule(utc, &self.types[last.type_index], last.at);
        }
        let after = self.transitions.partition_point(|t| t.at <= utc);
        Segment {
            current: &self.types[self.transitions[after - 1].type_index],
            next: Some((
                self.transitions[after].at,
                &self.types[self.transitions[after].type_index],
            )),
        }
    }

    fn segment_from_rule<'a>(&'a self, utc: i64, base: &'a ZoneType, after: i64) -> Segment<'a> {
        let Some((rule, daylight)) = self
            .rule
            .as_ref()
            .and_then(|rule| Some((rule, rule.daylight.as_ref()?)))
        else {
            return Segment {
                current: base,
                next: None,
            };
        };
        let year = year_from_days(utc.div_euclid(SECONDS_PER_DAY));
        let mut segment = Segment {
            current: base,
            next: None,
        };
        for candidate_year in year - 1..=year + 1 {
            let Some(changes) = rule.changes_in_year(candidate_year) else {
                continue;
            };
            for (at, starts_daylight) in changes {
                if at <= after {
                    continue;
                }
                let zone_type = if starts_daylight {
                    &daylight.zone_type
                } else {
                    &rule.standard
                };
                if at <= utc {
                    segment.current = zone_type;
                } else if segment.next.is_none() {
                    segment.next = Some((at, zone_type));
                }
            }
        }
        segment
    }
}
