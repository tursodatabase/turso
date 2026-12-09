//! Builds the valid database that each case corrupts, and finds the location
//! of each page number in the file: child pointers, overflow pointers and
//! freelist pointers.

use std::collections::HashSet;
use std::path::Path;

use rand::Rng;
use rand_chacha::ChaCha8Rng;

pub const PAGE_SIZE: usize = 512;

/// Builds a database with SQLite. A small page size gives B-trees with more
/// levels. Large values give overflow chains. The deletes put pages on the
/// freelist.
pub fn build_base_db(path: &Path, rng: &mut ChaCha8Rng) {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.execute_batch(&format!(
        "PRAGMA page_size = {PAGE_SIZE};
         PRAGMA auto_vacuum = NONE;
         PRAGMA journal_mode = WAL;
         CREATE TABLE t1(a INTEGER PRIMARY KEY, b BLOB, c TEXT);
         CREATE INDEX t1_c ON t1(c);
         CREATE TABLE t2(x TEXT, y BLOB);
         CREATE INDEX t2_x ON t2(x);
         CREATE TABLE t3(p INTEGER, q TEXT UNIQUE);"
    ))
    .unwrap();
    let tx = conn.unchecked_transaction().unwrap();
    for i in 0..300 {
        let len = if rng.random_bool(0.3) {
            rng.random_range(600..6000)
        } else {
            rng.random_range(0..200)
        };
        let b: Vec<u8> = (0..len).map(|_| rng.random()).collect();
        tx.execute(
            "INSERT INTO t1(a, b, c) VALUES (?1, ?2, ?3)",
            rusqlite::params![i, b, format!("c-{i:04}")],
        )
        .unwrap();
    }
    for i in 0..150 {
        // Some keys are longer than the local payload of an index cell, so
        // the index has overflow chains too.
        let repeat = rng.random_range(3..60);
        let x = format!("key-{i:04}") + &format!("-{i:04}").repeat(repeat);
        let y: Vec<u8> = (0..rng.random_range(0..1500))
            .map(|_| rng.random())
            .collect();
        tx.execute("INSERT INTO t2 VALUES (?1, ?2)", rusqlite::params![x, y])
            .unwrap();
    }
    for i in 0..1500 {
        tx.execute(
            "INSERT INTO t3 VALUES (?1, ?2)",
            rusqlite::params![i, format!("q-{i:06}")],
        )
        .unwrap();
    }
    tx.execute("DELETE FROM t1 WHERE a % 4 = 1", []).unwrap();
    tx.execute("DELETE FROM t3 WHERE p % 3 = 0 OR p > 1200", [])
        .unwrap();
    tx.commit().unwrap();
    conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
        .unwrap();
    drop(conn);
    let _ = std::fs::remove_file(path.with_extension("db-wal"));
    let _ = std::fs::remove_file(path.with_extension("db-shm"));
}

/// The location of a 4-byte big-endian page number in the file.
#[derive(Debug, Clone, Copy)]
pub struct PagePtr {
    /// The page that holds the pointer.
    pub page: u32,
    /// Byte offset of the pointer in the file.
    pub file_offset: usize,
}

#[derive(Debug, Clone)]
pub struct BtreePage {
    pub page: u32,
    pub root: u32,
    /// Pages on the path from the root to this page, not including it.
    pub ancestors: Vec<u32>,
    pub page_type: u8,
    /// Byte offset of the page header in the file.
    pub header: usize,
    /// Byte offset in the file of each cell.
    pub cells: Vec<usize>,
}

/// A row of sqlite_schema that has a B-tree.
#[derive(Debug, Clone)]
pub struct SchemaEntry {
    pub name: String,
    pub is_index: bool,
    pub root: u32,
    /// Byte offset in the file of the `rootpage` value of the record.
    pub root_offset: usize,
    /// The number of bytes of the `rootpage` value: a big-endian signed integer.
    pub root_width: usize,
}

impl BtreePage {
    pub fn is_index(&self) -> bool {
        matches!(self.page_type, 0x02 | 0x0a)
    }

    pub fn is_root(&self) -> bool {
        self.ancestors.is_empty()
    }
}

pub struct DbLayout {
    pub page_size: usize,
    pub page_count: u32,
    pub roots: Vec<u32>,
    /// The rows of sqlite_schema that have a B-tree, in the order of `roots[1..]`.
    pub schema: Vec<SchemaEntry>,
    pub interior: Vec<BtreePage>,
    pub leaves: Vec<BtreePage>,
    /// Each child pointer of each interior page, including the right-most
    /// pointer, with the B-tree page that holds it.
    pub child_ptrs: Vec<(PagePtr, usize)>,
    /// The first overflow page pointer at the end of each cell that has one.
    pub overflow_ptrs: Vec<PagePtr>,
    /// Each overflow chain, in order.
    pub overflow_chains: Vec<Vec<u32>>,
    pub freelist_trunks: Vec<u32>,
    pub freelist_leaves: Vec<u32>,
    /// `freelist_trunks` and `freelist_leaves` together.
    pub freelist: Vec<u32>,
    /// Byte offset in the file of each payload size varint of a leaf cell.
    pub payload_sizes: Vec<usize>,
}

impl DbLayout {
    pub fn parse(bytes: &[u8]) -> Self {
        let page_size = match u16::from_be_bytes([bytes[16], bytes[17]]) {
            1 => 65536,
            n => n as usize,
        };
        assert_eq!(page_size, PAGE_SIZE);
        let usable = page_size - bytes[20] as usize;
        let page_count = be32(bytes, 28);
        assert_eq!(page_count as usize * page_size, bytes.len());
        let mut layout = DbLayout {
            page_size,
            page_count,
            roots: vec![1],
            schema: vec![],
            interior: vec![],
            leaves: vec![],
            child_ptrs: vec![],
            overflow_ptrs: vec![],
            overflow_chains: vec![],
            freelist_trunks: vec![],
            freelist_leaves: vec![],
            freelist: vec![],
            payload_sizes: vec![],
        };
        // Page 1 is the root of sqlite_schema. Walk it first: its rows give
        // the other roots.
        let mut seen = HashSet::new();
        let mut i = 0;
        while i < layout.roots.len() {
            let root = layout.roots[i];
            layout.walk_tree(bytes, usable, root, &mut seen);
            if root == 1 {
                layout.schema = schema_entries(bytes, usable, &layout);
                layout.roots.extend(layout.schema.iter().map(|e| e.root));
            }
            i += 1;
        }

        let mut trunk = be32(bytes, 32);
        while trunk != 0 && trunk <= page_count && !layout.freelist_trunks.contains(&trunk) {
            layout.freelist_trunks.push(trunk);
            let base = layout.offset(trunk, 0);
            let leaves = be32(bytes, base + 4) as usize;
            for k in 0..leaves {
                layout.freelist_leaves.push(be32(bytes, base + 8 + 4 * k));
            }
            trunk = be32(bytes, base);
        }
        layout.freelist = layout
            .freelist_trunks
            .iter()
            .chain(&layout.freelist_leaves)
            .copied()
            .collect();
        layout
    }

    pub fn offset(&self, page: u32, offset_in_page: usize) -> usize {
        (page as usize - 1) * self.page_size + offset_in_page
    }

    pub fn overflow_pages(&self) -> impl Iterator<Item = u32> + '_ {
        self.overflow_chains.iter().flatten().copied()
    }

    pub fn btree_pages(&self) -> impl Iterator<Item = &BtreePage> {
        self.interior.iter().chain(&self.leaves)
    }

    fn walk_tree(&mut self, bytes: &[u8], usable: usize, root: u32, seen: &mut HashSet<u32>) {
        let mut stack = vec![(root, Vec::<u32>::new())];
        while let Some((page, ancestors)) = stack.pop() {
            assert!(seen.insert(page), "page {page} is in two B-trees");
            let header = self.offset(page, if page == 1 { 100 } else { 0 });
            let page_type = bytes[header];
            let interior = matches!(page_type, 0x02 | 0x05);
            let cell_count = be16(bytes, header + 3);
            let ptr_array = header + if interior { 12 } else { 8 };
            let cells: Vec<usize> = (0..cell_count)
                .map(|k| self.offset(page, be16(bytes, ptr_array + 2 * k)))
                .collect();
            let btree_page = BtreePage {
                page,
                root,
                ancestors: ancestors.clone(),
                page_type,
                header,
                cells: cells.clone(),
            };
            let index_in_list = if interior {
                self.interior.len()
            } else {
                self.leaves.len()
            };
            let mut child_ancestors = ancestors;
            child_ancestors.push(page);
            for &cell in &cells {
                let mut pos = cell;
                if interior {
                    self.child_ptrs.push((
                        PagePtr {
                            page,
                            file_offset: pos,
                        },
                        index_in_list,
                    ));
                    stack.push((be32(bytes, pos), child_ancestors.clone()));
                    pos += 4;
                }
                if page_type == 0x05 {
                    continue;
                }
                if !interior {
                    self.payload_sizes.push(pos);
                }
                let (payload, n) = read_varint(&bytes[pos..]);
                pos += n;
                if page_type == 0x0d {
                    let (_, n) = read_varint(&bytes[pos..]);
                    pos += n;
                }
                let local = local_payload(usable, page_type, payload as usize);
                if local < payload as usize {
                    let first = be32(bytes, pos + local);
                    self.overflow_ptrs.push(PagePtr {
                        page,
                        file_offset: pos + local,
                    });
                    let mut chain = vec![first];
                    let mut next = be32(bytes, self.offset(first, 0));
                    while next != 0 {
                        chain.push(next);
                        next = be32(bytes, self.offset(next, 0));
                    }
                    self.overflow_chains.push(chain);
                }
            }
            if interior {
                self.child_ptrs.push((
                    PagePtr {
                        page,
                        file_offset: header + 8,
                    },
                    index_in_list,
                ));
                stack.push((be32(bytes, header + 8), child_ancestors));
                self.interior.push(btree_page);
            } else {
                self.leaves.push(btree_page);
            }
        }
    }
}

/// The rows of sqlite_schema that name a root page. The rows are short, so
/// they have no overflow pages.
fn schema_entries(bytes: &[u8], usable: usize, layout: &DbLayout) -> Vec<SchemaEntry> {
    let mut entries = vec![];
    for leaf in layout.leaves.iter().filter(|p| p.root == 1) {
        for &cell in &leaf.cells {
            let (payload, n1) = read_varint(&bytes[cell..]);
            let (_, n2) = read_varint(&bytes[cell + n1..]);
            assert_eq!(
                local_payload(usable, 0x0d, payload as usize),
                payload as usize
            );
            let record_start = cell + n1 + n2;
            let record = &bytes[record_start..record_start + payload as usize];
            // Columns: type, name, tbl_name, rootpage, sql.
            let (header_len, mut h) = read_varint(record);
            let mut body = header_len as usize;
            let mut columns = vec![];
            for _ in 0..4 {
                let (serial, n) = read_varint(&record[h..]);
                h += n;
                let len = serial_type_len(serial);
                columns.push(&record[body..body + len]);
                body += len;
            }
            let root = columns[3]
                .iter()
                .fold(0u64, |acc, b| (acc << 8) | *b as u64);
            if root != 0 {
                entries.push(SchemaEntry {
                    name: String::from_utf8_lossy(columns[1]).into_owned(),
                    is_index: columns[0] == b"index",
                    root: root as u32,
                    root_offset: record_start + body - columns[3].len(),
                    root_width: columns[3].len(),
                });
            }
        }
    }
    entries
}

fn serial_type_len(serial: u64) -> usize {
    match serial {
        0 | 8 | 9 => 0,
        1 => 1,
        2 => 2,
        3 => 3,
        4 => 4,
        5 => 6,
        6 | 7 => 8,
        n if n >= 12 => ((n - 12) / 2) as usize,
        n => panic!("serial type {n}"),
    }
}

/// The number of payload bytes that a cell keeps on its B-tree page, from the
/// file format documentation.
fn local_payload(usable: usize, page_type: u8, payload: usize) -> usize {
    let max_local = if page_type == 0x0d {
        usable - 35
    } else {
        (usable - 12) * 64 / 255 - 23
    };
    if payload <= max_local {
        return payload;
    }
    let min_local = (usable - 12) * 32 / 255 - 23;
    let k = min_local + (payload - min_local) % (usable - 4);
    if k <= max_local {
        k
    } else {
        min_local
    }
}

pub fn be16(bytes: &[u8], at: usize) -> usize {
    u16::from_be_bytes([bytes[at], bytes[at + 1]]) as usize
}

pub fn be32(bytes: &[u8], at: usize) -> u32 {
    u32::from_be_bytes(bytes[at..at + 4].try_into().unwrap())
}

pub fn read_varint(buf: &[u8]) -> (u64, usize) {
    let mut v = 0u64;
    for (i, &b) in buf.iter().take(8).enumerate() {
        v = (v << 7) | (b & 0x7f) as u64;
        if b & 0x80 == 0 {
            return (v, i + 1);
        }
    }
    ((v << 8) | buf[8] as u64, 9)
}

/// A 9-byte varint, so that any value fits in place of any varint.
pub fn varint9(mut v: u64) -> [u8; 9] {
    let mut out = [0u8; 9];
    out[8] = v as u8;
    v >>= 8;
    for b in out[..8].iter_mut().rev() {
        *b = (v & 0x7f) as u8 | 0x80;
        v >>= 7;
    }
    out
}
