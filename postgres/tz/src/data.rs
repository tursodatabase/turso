use std::collections::HashMap;
use std::sync::OnceLock;

use crate::reader::Reader;
use crate::tzif;
use crate::zone::Zone;

/// A zone of the database under the name that the database has for it.
#[derive(Debug, Clone, Copy)]
pub struct NamedZone {
    pub name: &'static str,
    pub zone: &'static Zone,
}

struct Database {
    entries: Vec<Entry>,
    by_lowercase_name: HashMap<String, usize>,
}

struct Entry {
    name: &'static str,
    source: Source,
}

enum Source {
    Zone {
        tzif: &'static [u8],
        zone: OnceLock<Box<Zone>>,
    },
    Link(usize),
}

fn count(reader: &mut Reader<'static>) -> usize {
    reader.u32_little_endian().expect("zones.bin is complete") as usize
}

fn take(reader: &mut Reader<'static>, count: usize) -> &'static [u8] {
    reader.take(count).expect("zones.bin is complete")
}

fn text(reader: &mut Reader<'static>) -> &'static str {
    let length = usize::from(take(reader, 1)[0]);
    std::str::from_utf8(take(reader, length)).expect("zones.bin has UTF-8 names")
}

/// A zone that a name stands for.
#[derive(Debug)]
pub enum FoundZone {
    Database(NamedZone),
    Posix { name: String, zone: Box<Zone> },
}

impl FoundZone {
    pub fn name(&self) -> &str {
        match self {
            FoundZone::Database(named) => named.name,
            FoundZone::Posix { name, .. } => name,
        }
    }

    pub fn zone(&self) -> &Zone {
        match self {
            FoundZone::Database(named) => named.zone,
            FoundZone::Posix { zone, .. } => zone,
        }
    }
}

/// The zone of the database called `name`, or else the zone of the POSIX TZ string `name` in uppercase.
pub fn lookup(name: &str) -> Option<FoundZone> {
    if let Some(named) = zone(name) {
        return Some(FoundZone::Database(named));
    }
    let name = name.to_ascii_uppercase();
    Some(FoundZone::Posix {
        zone: Box::new(Zone::from_posix(&name)?),
        name,
    })
}

/// The zone called `name`, in any letter case, or a link to it.
pub fn zone(name: &str) -> Option<NamedZone> {
    let database = database();
    let entry = &database.entries[*database.by_lowercase_name.get(&name.to_ascii_lowercase())?];
    let mut target = entry;
    while let Source::Link(index) = &target.source {
        target = &database.entries[*index];
    }
    let Source::Zone { tzif, zone } = &target.source else {
        unreachable!("a link chain ends at a zone");
    };
    Some(NamedZone {
        name: entry.name,
        zone: zone
            .get_or_init(|| Box::new(tzif::parse(tzif).expect("zones.bin has valid TZif data"))),
    })
}

/// Each zone and each link of the database under its name: what PostgreSQL's `pg_tzenumerate_next` gives for the files of its time zone directory. PostgreSQL gives them in the order of the file system. This order is that of `zones.bin`: the zones and then the links.
pub fn zones() -> impl Iterator<Item = NamedZone> {
    database()
        .entries
        .iter()
        .map(|entry| zone(entry.name).expect("the database finds each of its names"))
}

fn database() -> &'static Database {
    static DATABASE: OnceLock<Database> = OnceLock::new();
    DATABASE.get_or_init(|| load(crate::ZONES))
}

fn load(bytes: &'static [u8]) -> Database {
    let mut reader = Reader::new(bytes);
    assert_eq!(
        take(&mut reader, 4),
        crate::MAGIC,
        "zones.bin has the TZDB magic"
    );
    text(&mut reader);
    let mut entries = Vec::new();
    let mut by_lowercase_name = HashMap::new();
    for _ in 0..count(&mut reader) {
        let name = text(&mut reader);
        let length = count(&mut reader);
        let tzif = take(&mut reader, length);
        by_lowercase_name.insert(name.to_ascii_lowercase(), entries.len());
        entries.push(Entry {
            name,
            source: Source::Zone {
                tzif,
                zone: OnceLock::new(),
            },
        });
    }
    let links: Vec<_> = (0..count(&mut reader))
        .map(|_| (text(&mut reader), text(&mut reader)))
        .collect();
    let first_link = entries.len();
    for (name, _) in &links {
        by_lowercase_name.insert(name.to_ascii_lowercase(), entries.len());
        entries.push(Entry {
            name,
            source: Source::Link(0),
        });
    }
    for (offset, (_, target)) in links.iter().enumerate() {
        let target_index = by_lowercase_name
            .get(&target.to_ascii_lowercase())
            .copied()
            .expect("a link points at a zone or a link");
        entries[first_link + offset].source = Source::Link(target_index);
    }
    Database {
        entries,
        by_lowercase_name,
    }
}
