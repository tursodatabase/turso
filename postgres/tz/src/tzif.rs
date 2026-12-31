use crate::posix::PosixRule;
use crate::reader::Reader;
use crate::state::Designations;
use crate::zone::{Transition, Zone, ZoneType};

struct Counts {
    utc_indicators: usize,
    standard_indicators: usize,
    leap_seconds: usize,
    transitions: usize,
    types: usize,
    abbreviation_bytes: usize,
}

fn header(reader: &mut Reader) -> Option<(u8, Counts)> {
    if reader.take(4)? != b"TZif" {
        return None;
    }
    let version = reader.take(1)?[0];
    reader.take(15)?;
    let mut count = || reader.u32_big_endian().map(|count| count as usize);
    Some((
        version,
        Counts {
            utc_indicators: count()?,
            standard_indicators: count()?,
            leap_seconds: count()?,
            transitions: count()?,
            types: count()?,
            abbreviation_bytes: count()?,
        },
    ))
}

impl Counts {
    fn data_size(&self, time_size: usize) -> usize {
        self.transitions * (time_size + 1)
            + self.types * 6
            + self.abbreviation_bytes
            + self.leap_seconds * (time_size + 4)
            + self.standard_indicators
            + self.utc_indicators
    }
}

/// The zone in TZif data of version 2 or later, with its POSIX footer.
pub(crate) fn parse(bytes: &[u8]) -> Option<Zone> {
    let mut reader = Reader::new(bytes);
    let (version, first_counts) = header(&mut reader)?;
    if version == 0 {
        return None;
    }
    reader.take(first_counts.data_size(4))?;
    let (_, counts) = header(&mut reader)?;
    let times = reader.take(counts.transitions * 8)?;
    let type_indexes = reader.take(counts.transitions)?;
    let type_records = reader.take(counts.types * 6)?;
    let abbreviations = reader.take(counts.abbreviation_bytes)?;
    reader.take(counts.leap_seconds * 12 + counts.standard_indicators + counts.utc_indicators)?;

    let types = type_records
        .chunks_exact(6)
        .map(|record| {
            let start = usize::from(record[5]);
            let length = abbreviations.get(start..)?.iter().position(|b| *b == 0)?;
            Some(ZoneType {
                utc_offset: i32::from_be_bytes(record[..4].try_into().ok()?),
                is_dst: record[4] != 0,
                abbreviation: String::from_utf8(abbreviations[start..start + length].to_vec())
                    .ok()?,
            })
        })
        .collect::<Option<Vec<_>>>()?;
    let transitions = times
        .chunks_exact(8)
        .zip(type_indexes)
        .map(|(time, type_index)| {
            Some(Transition {
                at: i64::from_be_bytes(time.try_into().ok()?),
                type_index: usize::from(*type_index),
            })
        })
        .collect::<Option<Vec<_>>>()?;
    if types.is_empty() || transitions.iter().any(|t| t.type_index >= types.len()) {
        return None;
    }

    let footer = reader
        .rest()
        .strip_prefix(b"\n")
        .and_then(|rest| rest.strip_suffix(b"\n"))
        .and_then(|rest| std::str::from_utf8(rest).ok())
        .filter(|footer| !footer.is_empty());
    let rule = match footer {
        Some(footer) => Some(PosixRule::parse(footer)?),
        None => None,
    };
    let default_type = default_type(&types, &transitions);
    let designations = Designations {
        chars: abbreviations.to_vec(),
        indexes: type_records
            .chunks_exact(6)
            .map(|record| usize::from(record[5]))
            .collect(),
    };
    Some(Zone::new(
        transitions,
        types,
        default_type,
        rule,
        Some(designations),
    ))
}

/// The type of the times before the first transition.
fn default_type(types: &[ZoneType], transitions: &[Transition]) -> usize {
    let type_zero_unused = transitions.iter().all(|t| t.type_index != 0);
    if type_zero_unused {
        return 0;
    }
    if let Some(first) = transitions.first().filter(|t| types[t.type_index].is_dst) {
        if let Some(standard) = (0..first.type_index).rev().find(|i| !types[*i].is_dst) {
            return standard;
        }
    }
    types.iter().position(|t| !t.is_dst).unwrap_or(0)
}
