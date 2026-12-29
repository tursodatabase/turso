//! PostgreSQL's view of a zone: the `struct state` of
//! `src/timezone/localtime.c`, as `tzload` with `doextend` or `tzparse`
//! fills it, and the functions of that file that read the list of the
//! types and the list of the abbreviations of a zone.
//!
//! The other functions of [Zone](crate::Zone) find the offset at a time
//! from the transitions and the rule of the zone. The functions here need
//! more: PostgreSQL finds an abbreviation in the text of all abbreviations
//! of the zone, and it reads the types of the zone in the order of the
//! file, with the types of the rule after them.

use crate::civil::{is_leap_year, SECONDS_PER_DAY};
use crate::posix::PosixRule;
use crate::zone::{Transition, ZoneType};

/// `TZ_MAX_TIMES`: the most transitions that a state holds.
const TZ_MAX_TIMES: usize = 2000;
/// `TZ_MAX_TYPES`: the most types that a state holds.
const TZ_MAX_TYPES: usize = 256;
/// `TZ_MAX_CHARS`: the limit of the bytes of the abbreviations of a file
/// and its rule.
const TZ_MAX_CHARS: usize = 50;
const EPOCH_YEAR: i64 = 1970;
/// `YEARSPERREPEAT`: the years after which the Gregorian calendar repeats.
const YEARSPERREPEAT: i64 = 400;

/// `struct ttinfo`: a type of local time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TtInfo {
    /// The offset from UTC in seconds, positive east of Greenwich.
    utoff: i32,
    isdst: bool,
    /// Where the abbreviation starts in `chars`.
    desigidx: usize,
}

/// The abbreviations of the types of a TZif file as the file has them.
#[derive(Debug, Clone)]
pub(crate) struct Designations {
    /// The abbreviations, each with a NUL after it. One abbreviation can
    /// be the end of another.
    pub(crate) chars: Vec<u8>,
    /// For each type, where its abbreviation starts in `chars`.
    pub(crate) indexes: Vec<usize>,
}

/// What an abbreviation means in a zone: the result of
/// [Zone::abbreviation_meaning](crate::Zone::abbreviation_meaning).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AbbreviationMeaning {
    /// Each type of the zone that has the abbreviation has this offset
    /// from UTC, in seconds and positive east of Greenwich, and this
    /// daylight-saving status.
    Fixed { utc_offset: i32, is_dst: bool },
    /// The types of the zone that have the abbreviation do not agree.
    Varying,
}

/// `struct state`, without the leap seconds: the PostgreSQL frontend
/// accepts no zone that has them.
#[derive(Debug, Clone)]
pub(crate) struct State {
    /// The times of the transitions, in seconds since 1970-01-01 UTC.
    ats: Vec<i64>,
    /// The type that starts at each transition.
    types: Vec<usize>,
    ttis: Vec<TtInfo>,
    /// The abbreviations, each with a NUL after it.
    chars: Vec<u8>,
    /// The type of the times before the first transition.
    defaulttype: usize,
}

impl State {
    /// `tzparse`: the state of a POSIX TZ string. A string with daylight
    /// time has two transitions for each year from 1770, up to
    /// [TZ_MAX_TIMES] transitions.
    pub(crate) fn of_rule(rule: &PosixRule) -> State {
        let stdname = rule.standard.abbreviation.as_bytes();
        let mut chars = stdname.to_vec();
        chars.push(0);
        let standard = TtInfo {
            utoff: rule.standard.utc_offset,
            isdst: false,
            desigidx: 0,
        };
        let Some(daylight) = &rule.daylight else {
            return State {
                ats: Vec::new(),
                types: Vec::new(),
                ttis: vec![standard],
                chars,
                defaulttype: 0,
            };
        };
        chars.extend_from_slice(daylight.zone_type.abbreviation.as_bytes());
        chars.push(0);
        let daylight_type = TtInfo {
            utoff: daylight.zone_type.utc_offset,
            isdst: true,
            desigidx: stdname.len() + 1,
        };
        // C's `stdoffset - dstoffset`. The offsets of C are positive west
        // of Greenwich.
        let saved = i64::from(daylight.zone_type.utc_offset) - i64::from(rule.standard.utc_offset);

        let mut ats = Vec::new();
        let mut types = Vec::new();
        // C goes back from 1970 one year at a time while the year is after
        // 1770. A time of that year is in the range of `pg_time_t`.
        let yearbeg = EPOCH_YEAR - YEARSPERREPEAT / 2;
        let mut yearlim = yearbeg + YEARSPERREPEAT + 1;
        let mut year = yearbeg;
        while year < yearlim {
            let (starttime, endtime) = rule
                .transition_times(year)
                .expect("a time of these years is in the range of i64");
            let yearsecs = (if is_leap_year(year) { 366 } else { 365 }) * SECONDS_PER_DAY;
            // In the southern hemisphere the daylight time of a year
            // ends before it starts.
            let reversed = endtime < starttime;
            let (first, second) = if reversed {
                (endtime, starttime)
            } else {
                (starttime, endtime)
            };
            if reversed || (first < second && second - first < yearsecs + saved) {
                if TZ_MAX_TIMES - 2 < ats.len() {
                    break;
                }
                ats.push(first);
                types.push(usize::from(!reversed));
                ats.push(second);
                types.push(usize::from(reversed));
                yearlim = year + YEARSPERREPEAT + 1;
            }
            year += 1;
        }

        // No transition: the daylight time never ends.
        let ttis = if ats.is_empty() {
            vec![daylight_type]
        } else {
            vec![standard, daylight_type]
        };
        State {
            ats,
            types,
            ttis,
            chars,
            defaulttype: 0,
        }
    }

    /// `tzloadbody` with `doextend`: the state of a TZif file. The types
    /// and the transitions of the rule in the footer of the file come
    /// after those of the file.
    pub(crate) fn of_file(
        transitions: &[Transition],
        zone_types: &[ZoneType],
        designations: &Designations,
        rule: Option<&PosixRule>,
    ) -> State {
        let mut state = State {
            ats: transitions.iter().map(|t| t.at).collect(),
            types: transitions.iter().map(|t| t.type_index).collect(),
            ttis: zone_types
                .iter()
                .zip(&designations.indexes)
                .map(|(zone_type, desigidx)| TtInfo {
                    utoff: zone_type.utc_offset,
                    isdst: zone_type.is_dst,
                    desigidx: *desigidx,
                })
                .collect(),
            chars: designations.chars.clone(),
            defaulttype: 0,
        };
        // C puts a NUL after the abbreviations that it read.
        if state.chars.last() != Some(&0) {
            state.chars.push(0);
        }
        if let Some(rule) = rule {
            if state.ttis.len() + 2 <= TZ_MAX_TYPES {
                state.extend(State::of_rule(rule));
            }
        }
        state.defaulttype = state.inferred_default_type();
        state
    }

    /// The part of `tzloadbody` that adds the state `ts` of the rule of
    /// the footer. It adds nothing when the abbreviations of the rule do
    /// not fit.
    fn extend(&mut self, mut ts: State) {
        // An abbreviation of the rule that the file has is not added a
        // second time. As in C, it is found also at the end of a longer
        // abbreviation.
        let mut chars = self.chars.clone();
        for ttinfo in &mut ts.ttis {
            let tsabbr = cstr_at(&ts.chars, ttinfo.desigidx);
            match (0..chars.len()).find(|j| cstr_at(&chars, *j) == tsabbr) {
                Some(j) => ttinfo.desigidx = j,
                None => {
                    let j = chars.len();
                    if j + tsabbr.len() >= TZ_MAX_CHARS {
                        return;
                    }
                    chars.extend_from_slice(tsabbr);
                    chars.push(0);
                    ttinfo.desigidx = j;
                }
            }
        }
        self.chars = chars;

        // The last transitions of a file can change nothing.
        while self.ats.len() > 1
            && self.types[self.types.len() - 1] == self.types[self.types.len() - 2]
        {
            self.ats.pop();
            self.types.pop();
        }

        let typecnt = self.ttis.len();
        for (at, ts_type) in ts.ats.iter().zip(&ts.types) {
            if self.ats.len() >= TZ_MAX_TIMES {
                break;
            }
            // The file has the transitions to its last one.
            if self.ats.last().is_some_and(|last| at <= last) {
                continue;
            }
            self.ats.push(*at);
            self.types.push(typecnt + ts_type);
        }
        self.ttis.extend(ts.ttis);
    }

    /// The part of `tzloadbody` that chooses `defaulttype`, the type of the
    /// times before the first transition. A file of a recent `zic` has it
    /// as its type 0. The other rules are for older files.
    fn inferred_default_type(&self) -> usize {
        if !self.types.contains(&0) {
            return 0;
        }
        // When the first transition is to a daylight time: the standard
        // type before it that is nearest to it.
        let first = self.types[0];
        if self.ttis[first].isdst {
            if let Some(i) = (0..first).rev().find(|i| !self.ttis[*i].isdst) {
                return i;
            }
        }
        // The first standard type, or the type 0 when there is none.
        self.ttis.iter().position(|ttisp| !ttisp.isdst).unwrap_or(0)
    }

    /// `pg_interpret_timezone_abbrev`: the offset from UTC and the
    /// daylight-saving status that the abbreviation `abbrev` has in the
    /// zone at the time `t`, or when the zone last used it before `t`, or
    /// else when the zone first used it after `t`. None when the zone
    /// never used it.
    pub(crate) fn interpret_abbrev(&self, abbrev: &str, t: i64) -> Option<(i32, bool)> {
        let abbrind = self.find_abbrev(abbrev)?;
        let meaning = |type_index: usize| {
            let ttisp = &self.ttis[type_index];
            (ttisp.desigidx == abbrind).then_some((ttisp.utoff, ttisp.isdst))
        };

        // The first transition after `t`.
        let cutoff = self.ats.partition_point(|at| *at <= t);

        // The last use before the time, then the time before each
        // transition, then the first use after the time.
        self.types[..cutoff]
            .iter()
            .rev()
            .find_map(|type_index| meaning(*type_index))
            .or_else(|| meaning(self.defaulttype))
            .or_else(|| {
                self.types[cutoff..]
                    .iter()
                    .find_map(|type_index| meaning(*type_index))
            })
    }

    /// `pg_timezone_abbrev_is_known`: what the abbreviation `abbrev` means
    /// in the types of the zone. None when no type has it.
    pub(crate) fn abbrev_is_known(&self, abbrev: &str) -> Option<AbbreviationMeaning> {
        let abbrind = self.find_abbrev(abbrev)?;
        let mut uses = self
            .ttis
            .iter()
            .filter(|ttisp| ttisp.desigidx == abbrind)
            .map(|ttisp| (ttisp.utoff, ttisp.isdst));
        let (utc_offset, is_dst) = uses.next()?;
        Some(if uses.all(|other| other == (utc_offset, is_dst)) {
            AbbreviationMeaning::Fixed { utc_offset, is_dst }
        } else {
            AbbreviationMeaning::Varying
        })
    }

    /// `pg_get_next_timezone_abbrev` for each index: the abbreviations of
    /// the zone in the order of the file, and then those that only the
    /// rule has.
    pub(crate) fn abbrevs(&self) -> impl Iterator<Item = &str> {
        self.abbrev_starts().map(|abbrind| {
            std::str::from_utf8(cstr_at(&self.chars, abbrind))
                .expect("an abbreviation of a zone is UTF-8")
        })
    }

    /// `pg_get_timezone_offset`: the offset from UTC of a zone whose
    /// types all have one offset. None for another zone.
    pub(crate) fn single_offset(&self) -> Option<i32> {
        let utoff = self.ttis[0].utoff;
        self.ttis
            .iter()
            .all(|ttisp| ttisp.utoff == utoff)
            .then_some(utoff)
    }

    /// Where the abbreviation `abbrev` starts in the list of the
    /// abbreviations. An abbreviation that is only the end of another one
    /// is not found, as in C.
    fn find_abbrev(&self, abbrev: &str) -> Option<usize> {
        self.abbrev_starts()
            .find(|abbrind| cstr_at(&self.chars, *abbrind) == abbrev.as_bytes())
    }

    /// The index in `chars` of each abbreviation of the list.
    fn abbrev_starts(&self) -> impl Iterator<Item = usize> + '_ {
        let mut abbrind = 0;
        std::iter::from_fn(move || {
            if abbrind >= self.chars.len() {
                return None;
            }
            let start = abbrind;
            abbrind += cstr_at(&self.chars, start).len() + 1;
            Some(start)
        })
    }
}

/// The C string that starts at `start` in `chars`: the bytes before the
/// next NUL.
fn cstr_at(chars: &[u8], start: usize) -> &[u8] {
    let rest = &chars[start..];
    let length = rest.iter().position(|b| *b == 0).unwrap_or(rest.len());
    &rest[..length]
}
