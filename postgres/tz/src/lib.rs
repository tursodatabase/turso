//! The time zone database of the PostgreSQL frontend.
//!
//! `zones.bin` is compiled into the binary. It has, in this order, all
//! integers little-endian and each text a length byte and then its bytes:
//! [`MAGIC`], the version of the data, the zone count, each zone (its name,
//! the length of its TZif data and the data), the link count, and each link
//! (its name and the name of its target).

mod civil;
mod data;
mod posix;
mod reader;
mod state;
mod tzif;
mod zone;

pub use data::{lookup, zone, zones, FoundZone, NamedZone};
pub use state::AbbreviationMeaning;
pub use zone::{Offset, Resolved, Zone};

pub const MAGIC: &[u8; 4] = b"TZDB";

static ZONES: &[u8] = include_bytes!("../zones.bin");

#[cfg(test)]
mod tests;
