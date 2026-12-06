//! Changes to a valid database file. Most changes write a page number in a
//! place that holds a page number, so that a reader that trusts it follows a
//! cycle, goes to a page of a different type or B-tree, or reads past the end
//! of the file.

use rand::seq::IndexedRandom;
use rand::Rng;
use rand_chacha::ChaCha8Rng;

use crate::dbfile::{varint9, BtreePage, DbLayout};

/// The number of cases of a seed that use only the first mutation kinds.
/// These cases keep the mutations that they had before the other kinds were
/// added, so that the pairs in `CASES_THAT_MUST_NOT_PANIC` stay valid.
pub const FIRST_GENERATION_CASES: u64 = 150;

/// The changes to the file of one case.
pub struct Case {
    pub mutations: Vec<Mutation>,
    /// Set when the case changed the root page of a B-tree in sqlite_schema
    /// to the root of a B-tree of the other kind. The case has no other
    /// mutation, so the file is valid except for this.
    pub wrong_kind_root: Option<WrongKindRoot>,
}

impl Case {
    pub fn generate(layout: &DbLayout, case: u64, rng: &mut ChaCha8Rng) -> Case {
        let single = |mutation| Case {
            mutations: vec![mutation],
            wrong_kind_root: None,
        };
        if case < FIRST_GENERATION_CASES {
            let n = rng.random_range(1..=3);
            return Case {
                mutations: (0..n).map(|_| Mutation::generate(layout, rng)).collect(),
                wrong_kind_root: None,
            };
        }
        // One mutation per case, so that no other change hides the effect of
        // the new kinds.
        loop {
            match rng.random_range(0..10) {
                0..4 => {
                    if let Some(m) = self_child(layout, rng) {
                        return single(m);
                    }
                }
                4..7 => {
                    if let Some((m, wrong)) = wrong_kind_root(layout, rng) {
                        return Case {
                            mutations: vec![m],
                            wrong_kind_root: Some(wrong),
                        };
                    }
                }
                _ => return single(Mutation::generate(layout, rng)),
            }
        }
    }
}

/// A B-tree whose root page in sqlite_schema is the root of a B-tree of the
/// other kind.
#[derive(Debug, Clone, Copy)]
pub struct WrongKindRoot {
    /// The root page that the changed row had in the valid file.
    pub original_root: u32,
}

pub struct Mutation {
    what: String,
    /// (byte offset in the file, bytes to write there)
    writes: Vec<(usize, Vec<u8>)>,
}

impl std::fmt::Debug for Mutation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.what)
    }
}

impl Mutation {
    pub fn apply(&self, _layout: &DbLayout, bytes: &mut [u8]) {
        for (at, data) in &self.writes {
            let end = (*at + data.len()).min(bytes.len());
            if *at < end {
                bytes[*at..end].copy_from_slice(&data[..end - at]);
            }
        }
    }

    pub fn generate(layout: &DbLayout, rng: &mut ChaCha8Rng) -> Mutation {
        loop {
            let m = match rng.random_range(0..100) {
                0..25 => child_pointer(layout, rng),
                25..37 => overflow_first(layout, rng),
                37..50 => overflow_next(layout, rng),
                50..60 => freelist(layout, rng),
                60..65 => header(layout, rng),
                65..80 => page_header(layout, rng),
                80..92 => payload_size(layout, rng),
                92..96 => page_type(layout, rng),
                _ => random_bytes(layout, rng),
            };
            if let Some(m) = m {
                return m;
            }
        }
    }
}

fn u32_write(at: usize, v: u32) -> (usize, Vec<u8>) {
    (at, v.to_be_bytes().to_vec())
}

fn u16_write(at: usize, v: u16) -> (usize, Vec<u8>) {
    (at, v.to_be_bytes().to_vec())
}

/// A page number to write in place of a valid pointer. `holder` is the B-tree
/// page that holds the pointer, if any.
fn target(layout: &DbLayout, rng: &mut ChaCha8Rng, holder: Option<&BtreePage>) -> (u32, String) {
    loop {
        let pick = rng.random_range(0..15);
        let (page, what) = match (pick, holder) {
            (0, Some(h)) => (h.page, "the page itself".to_string()),
            (1, Some(h)) if !h.ancestors.is_empty() => {
                (*h.ancestors.choose(rng).unwrap(), "an ancestor".to_string())
            }
            (2, Some(h)) => (h.root, "its root".to_string()),
            (3, _) => (*layout.roots.choose(rng).unwrap(), "a root".to_string()),
            (4, _) => (
                layout.leaves.choose(rng).unwrap().page,
                "a leaf page".to_string(),
            ),
            (5, _) if !layout.interior.is_empty() => (
                layout.interior.choose(rng).unwrap().page,
                "an interior page".to_string(),
            ),
            (6, _) if !layout.overflow_chains.is_empty() => {
                let chain = layout.overflow_chains.choose(rng).unwrap();
                (*chain.choose(rng).unwrap(), "an overflow page".to_string())
            }
            (7, _) if !layout.freelist.is_empty() => (
                *layout.freelist.choose(rng).unwrap(),
                "a freelist page".to_string(),
            ),
            (8, _) => (1, "page 1".to_string()),
            (9, _) => (0, "zero".to_string()),
            (10, _) => (
                layout.page_count + rng.random_range(1..10),
                "past the end".to_string(),
            ),
            (11, _) => (u32::MAX, "u32::MAX".to_string()),
            (12, _) => (0x8000_0000, "2^31".to_string()),
            (13, _) => (
                // The page of the lock byte for 1 GiB files.
                (1 << 30) / layout.page_size as u32 + 1,
                "the pending byte page".to_string(),
            ),
            (14, _) => (
                rng.random_range(1..=layout.page_count),
                "a random page".to_string(),
            ),
            _ => continue,
        };
        return (page, format!("{what} ({page})"));
    }
}

fn child_pointer(layout: &DbLayout, rng: &mut ChaCha8Rng) -> Option<Mutation> {
    let (ptr, holder) = *layout.child_ptrs.choose(rng)?;
    let holder = &layout.interior[holder];
    let (value, what) = target(layout, rng, Some(holder));
    Some(Mutation {
        what: format!(
            "child pointer at byte {} of interior page {} := {what}",
            ptr.file_offset - layout.offset(ptr.page, 0),
            ptr.page
        ),
        writes: vec![u32_write(ptr.file_offset, value)],
    })
}

fn overflow_first(layout: &DbLayout, rng: &mut ChaCha8Rng) -> Option<Mutation> {
    let ptr = *layout.overflow_ptrs.choose(rng)?;
    let holder = layout.btree_pages().find(|p| p.page == ptr.page);
    let (value, what) = target(layout, rng, holder);
    Some(Mutation {
        what: format!(
            "first overflow pointer of a cell on page {} := {what}",
            ptr.page
        ),
        writes: vec![u32_write(ptr.file_offset, value)],
    })
}

fn overflow_next(layout: &DbLayout, rng: &mut ChaCha8Rng) -> Option<Mutation> {
    let chain = layout.overflow_chains.choose(rng)?;
    let i = rng.random_range(0..chain.len());
    let page = chain[i];
    let (value, what) = if rng.random_bool(0.5) {
        // A cycle: back to this page or to an earlier page of the chain.
        let j = rng.random_range(0..=i);
        (
            chain[j],
            format!("overflow page #{j} of the same chain ({})", chain[j]),
        )
    } else {
        target(layout, rng, None)
    };
    Some(Mutation {
        what: format!("next pointer of overflow page {page} (#{i} of its chain) := {what}"),
        writes: vec![u32_write(layout.offset(page, 0), value)],
    })
}

fn freelist(layout: &DbLayout, rng: &mut ChaCha8Rng) -> Option<Mutation> {
    match rng.random_range(0..5) {
        0 => {
            let (value, what) = target(layout, rng, None);
            Some(Mutation {
                what: format!("first freelist trunk page in the header := {what}"),
                writes: vec![u32_write(32, value)],
            })
        }
        1 => {
            let trunk = *layout.freelist_trunks.choose(rng)?;
            let value = if rng.random_bool(0.5) {
                trunk
            } else {
                *layout.freelist_trunks.first()?
            };
            Some(Mutation {
                what: format!("next pointer of freelist trunk {trunk} := trunk {value}"),
                writes: vec![u32_write(layout.offset(trunk, 0), value)],
            })
        }
        2 => {
            let trunk = *layout.freelist_trunks.choose(rng)?;
            let value = *[
                u32::MAX,
                0x8000_0000,
                (layout.page_size / 4) as u32,
                1_000_000,
            ]
            .choose(rng)
            .unwrap();
            Some(Mutation {
                what: format!("leaf count of freelist trunk {trunk} := {value}"),
                writes: vec![u32_write(layout.offset(trunk, 4), value)],
            })
        }
        3 => {
            let trunk = *layout.freelist_trunks.choose(rng)?;
            let base = layout.offset(trunk, 0);
            let (value, what) = target(layout, rng, None);
            let k = rng.random_range(0..4);
            Some(Mutation {
                what: format!("leaf #{k} of freelist trunk {trunk} := {what}"),
                writes: vec![u32_write(base + 8 + 4 * k, value)],
            })
        }
        _ => {
            let value = *[u32::MAX, 0x8000_0000, layout.page_count * 4, 0]
                .choose(rng)
                .unwrap();
            Some(Mutation {
                what: format!("freelist page count in the header := {value}"),
                writes: vec![u32_write(36, value)],
            })
        }
    }
}

fn header(layout: &DbLayout, rng: &mut ChaCha8Rng) -> Option<Mutation> {
    let value = *[
        u32::MAX,
        0x8000_0000,
        layout.page_count * 1000,
        layout.page_count / 2,
        1,
        0,
    ]
    .choose(rng)
    .unwrap();
    Some(Mutation {
        what: format!("page count in the header := {value}"),
        writes: vec![u32_write(28, value)],
    })
}

fn page_header(layout: &DbLayout, rng: &mut ChaCha8Rng) -> Option<Mutation> {
    let page = layout
        .btree_pages()
        .nth(rng.random_range(0..layout.interior.len() + layout.leaves.len()))?;
    let page_start = layout.offset(page.page, 0);
    let ps = layout.page_size;
    match rng.random_range(0..6) {
        0 => {
            let value = *[0xffffu16, 0x7fff, (ps / 2) as u16, 0].choose(rng).unwrap();
            Some(Mutation {
                what: format!("cell count of page {} := {value}", page.page),
                writes: vec![u16_write(page.header + 3, value)],
            })
        }
        1 if !page.cells.is_empty() => {
            let k = rng.random_range(0..page.cells.len());
            let interior = matches!(page.page_type, 0x02 | 0x05);
            let array = page.header + if interior { 12 } else { 8 };
            let value = *[
                0u16,
                1,
                (ps - 1) as u16,
                0xffff,
                (page.header - page_start) as u16,
            ]
            .choose(rng)
            .unwrap();
            Some(Mutation {
                what: format!("cell pointer #{k} of page {} := {value}", page.page),
                writes: vec![u16_write(array + 2 * k, value)],
            })
        }
        2 => {
            // A freeblock that points to itself, written over the first cell.
            let first = *page.cells.iter().min()?;
            let in_page = (first - page_start) as u16;
            Some(Mutation {
                what: format!(
                    "first freeblock of page {} := a freeblock at {in_page} that points to itself",
                    page.page
                ),
                writes: vec![
                    u16_write(page.header + 1, in_page),
                    (first, [in_page.to_be_bytes(), 4u16.to_be_bytes()].concat()),
                ],
            })
        }
        3 => {
            let value = *[0u16, 1, 0xffff, (ps - 1) as u16].choose(rng).unwrap();
            Some(Mutation {
                what: format!("first freeblock of page {} := {value}", page.page),
                writes: vec![u16_write(page.header + 1, value)],
            })
        }
        4 => {
            let value = *[0u16, 1, 8, 0xffff, (ps - 1) as u16].choose(rng).unwrap();
            Some(Mutation {
                what: format!("cell content area start of page {} := {value}", page.page),
                writes: vec![u16_write(page.header + 5, value)],
            })
        }
        _ => Some(Mutation {
            what: format!("fragmented byte count of page {} := 255", page.page),
            writes: vec![(page.header + 7, vec![255])],
        }),
    }
}

fn payload_size(layout: &DbLayout, rng: &mut ChaCha8Rng) -> Option<Mutation> {
    let at = *layout.payload_sizes.choose(rng)?;
    let page = (at / layout.page_size) as u32 + 1;
    let db_bytes = layout.page_count as u64 * layout.page_size as u64;
    let value = *[
        u64::MAX,
        i64::MAX as u64,
        1 << 40,
        u32::MAX as u64,
        db_bytes * 2,
        db_bytes - 1,
    ]
    .choose(rng)
    .unwrap();
    Some(Mutation {
        what: format!("payload size of a cell on page {page} := {value}"),
        writes: vec![(at, varint9(value).to_vec())],
    })
}

fn page_type(layout: &DbLayout, rng: &mut ChaCha8Rng) -> Option<Mutation> {
    let page = layout
        .btree_pages()
        .nth(rng.random_range(0..layout.interior.len() + layout.leaves.len()))?;
    let value = *[0x02u8, 0x05, 0x0a, 0x0d, 0x00, 0xff].choose(rng).unwrap();
    Some(Mutation {
        what: format!(
            "type of page {} := {value:#04x} (was {:#04x})",
            page.page, page.page_type
        ),
        writes: vec![(page.header, vec![value])],
    })
}

fn random_bytes(layout: &DbLayout, rng: &mut ChaCha8Rng) -> Option<Mutation> {
    let page = rng.random_range(1..=layout.page_count);
    let n = rng.random_range(1..=8);
    let writes = (0..n)
        .map(|_| {
            let at = layout.offset(page, rng.random_range(0..layout.page_size));
            (at, vec![rng.random()])
        })
        .collect();
    Some(Mutation {
        what: format!("{n} random bytes on page {page}"),
        writes,
    })
}

/// Sets a child pointer of an interior page to the page itself: the left child
/// of a cell or the right-most pointer. Each of the four kinds of interior
/// page (table or index, root or not) has the same probability, if the file
/// has a page of that kind.
fn self_child(layout: &DbLayout, rng: &mut ChaCha8Rng) -> Option<Mutation> {
    let is_index = rng.random_bool(0.5);
    let is_root = rng.random_bool(0.5);
    let candidates: Vec<&BtreePage> = layout
        .interior
        .iter()
        .filter(|p| p.is_index() == is_index && p.is_root() == is_root)
        .collect();
    let page = *candidates.choose(rng)?;
    let (at, which) = if rng.random_bool(0.25) {
        (page.header + 8, "right-most pointer".to_string())
    } else {
        let k = rng.random_range(0..page.cells.len().min(3));
        (page.cells[k], format!("left child of cell {k}"))
    };
    Some(Mutation {
        what: format!(
            "{which} of {} {} interior page {} := the page itself",
            if is_root { "root" } else { "non-root" },
            if is_index { "index" } else { "table" },
            page.page
        ),
        writes: vec![u32_write(at, page.page)],
    })
}

/// Changes the `rootpage` of a table or index in sqlite_schema to the root of
/// a B-tree of the other kind.
fn wrong_kind_root(layout: &DbLayout, rng: &mut ChaCha8Rng) -> Option<(Mutation, WrongKindRoot)> {
    let entry = layout.schema.choose(rng)?;
    let other: Vec<_> = layout
        .schema
        .iter()
        .filter(|e| e.is_index != entry.is_index)
        .collect();
    let target = *other.choose(rng)?;
    let bytes = (target.root as u64).to_be_bytes();
    // The value is signed: the first byte must not have the sign bit.
    let start = 8 - entry.root_width;
    if bytes[..start].iter().any(|&b| b != 0) || bytes[start] & 0x80 != 0 {
        return None;
    }
    let m = Mutation {
        what: format!(
            "rootpage of {} {} in sqlite_schema := the root of {} {} ({})",
            if entry.is_index { "index" } else { "table" },
            entry.name,
            if target.is_index { "index" } else { "table" },
            target.name,
            target.root
        ),
        writes: vec![(entry.root_offset, bytes[start..].to_vec())],
    };
    let wrong = WrongKindRoot {
        original_root: entry.root,
    };
    Some((m, wrong))
}
