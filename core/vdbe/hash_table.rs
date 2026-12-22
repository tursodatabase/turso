use crate::alloc::*;
use crate::alloc::{try_vec, vec};
use crate::turso_assert;
use crate::types::IOResultOr;
use crate::{
    error::LimboError,
    io::{Buffer, Completion, File, TempFile, IO},
    io_yield_one, return_if_io,
    storage::sqlite3_ondisk::{
        read_text, read_varint_partial, try_read_integer, varint_len, write_varint_to_vec,
    },
    sync::{
        atomic::{self, AtomicUsize},
        Arc, RwLock,
    },
    translate::collate::CollationSeq,
    types::{
        record_size, AsValueRef, IOCompletions, IOResult, RecordSize, TextRef, TextSubtype,
        ValueIterator, ValueRef,
    },
    vdbe::metrics::HashJoinMetrics,
    CompletionError, Numeric, Result,
};
use branches::{likely, mark_unlikely, unlikely};
use rapidhash::fast::RapidHasher;
use row_writer::{append_row, RowWriter};
use std::{cell::RefCell, hash::Hasher, ops::Range};
use turso_macros::{turso_assert_eq, turso_debug_assert, AtomicEnum};

const DEFAULT_SEED: u64 = 1337;

// set to a *very* small 32KB, intentionally to trigger frequent spilling during tests
#[cfg(debug_assertions)]
pub const DEFAULT_MEM_BUDGET: usize = 32 * 1024;

/// 64MB default memory budget for hash joins.
/// TODO: make configurable via PRAGMA
#[cfg(not(debug_assertions))]
pub const DEFAULT_MEM_BUDGET: usize = 64 * 1024 * 1024;
/// Minimum number of partitions for grace hash join.
const MIN_PARTITIONS: usize = 16;
/// Maximum number of partitions for adaptive partitioning.
const MAX_PARTITIONS: usize = 128;

/// Hash function for join keys using rapidhash
/// Takes collation into account when hashing text values
/// The keys can be `Value`s or `ValueRef`s, so that a caller with `Value`s
/// does not make a `Vec<ValueRef>` for each row.
fn hash_join_key<V: AsValueRef>(key_values: &[V], collations: &[CollationSeq]) -> u64 {
    turso_assert_eq!(key_values.len(), collations.len());
    let mut hasher = RapidHasher::new(DEFAULT_SEED);
    for (value, collation) in key_values.iter().zip(collations) {
        collation.hash_value(value.as_value_ref(), &mut hasher);
    }
    hasher.finish()
}

/// Check if any of the key values is NULL.
/// Rows with NULL join keys should be skipped in hash joins since NULL != NULL in SQL.
#[inline(always)]
fn has_null_key<I>(key_values: I) -> bool
where
    I: IntoIterator,
    I::Item: AsValueRef,
{
    key_values
        .into_iter()
        .any(|v| matches!(v.as_value_ref(), ValueRef::Null))
}

/// State machine states for hash table operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HashTableState {
    Building,
    Probing,
    Spilled,
    GraceProcessing,
    Closed,
}

/// Byte layout of a join row header: `[hash: 8][rowid: 8][key record length:
/// 4]`.
const ROW_HASH_RANGE: Range<usize> = 0..8;
const JOIN_ROW_ROWID_RANGE: Range<usize> = 8..16;
const JOIN_ROW_KEYS_LEN_RANGE: Range<usize> = 16..20;
const JOIN_ROW_HEADER_LEN: usize = 20;

/// Byte layout of a DISTINCT row: `[hash: 8][key record]`.
/// DISTINCT never stores a rowid or payload, saving 13 bytes per row.
const DISTINCT_ROW_HEADER_LEN: usize = 8;

/// Stored row layout in a [RowArena] or spill file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RowFormat {
    /// Join build or probe row (`[hash: 8][rowid: 8][keys_len:
    /// 4][keys][payload]`).
    Join,
    /// DISTINCT key-only row (`[hash: 8][keys]`).
    Distinct,
}

/// A join row of a hash table: the rowid of the build row, a record of the key
/// values, and a record of the payload values, both in the SQLite record format.
/// A join row is stored as `[hash: 8][rowid: 8][key record length: 4][key
/// record][payload record]`, with little-endian numbers, in memory and in a spill
/// file alike. A DISTINCT row has only the hash and the key record (see [RowFormat]).
#[derive(Debug, Clone, Copy)]
pub struct HashRow<'a> {
    hash: u64,
    rowid: i64,
    keys: &'a [u8],
    payload: &'a [u8],
}

impl<'a> HashRow<'a> {
    /// Reads a row from bytes that a spill file returned, which can be truncated.
    fn from_disk(bytes: &'a [u8]) -> Result<Self> {
        Self::parse(bytes).ok_or_else(|| LimboError::Corrupt("hash table row: truncated".into()))
    }

    /// Reads a row from its stored bytes, or returns `None` if the bytes are too
    /// short for the row that their header describes.
    #[inline]
    fn parse(bytes: &'a [u8]) -> Option<Self> {
        let (header, records) = bytes.split_at_checked(JOIN_ROW_HEADER_LEN)?;
        let keys_len =
            u32::from_le_bytes(header[JOIN_ROW_KEYS_LEN_RANGE].try_into().expect("4 bytes"));
        let (keys, payload) = records.split_at_checked(keys_len as usize)?;
        Some(Self {
            hash: read_row_hash(header),
            rowid: i64::from_le_bytes(header[JOIN_ROW_ROWID_RANGE].try_into().expect("8 bytes")),
            keys,
            payload,
        })
    }

    /// The rowid of the build row.
    pub(super) fn rowid(&self) -> i64 {
        self.rowid
    }

    /// The record of the key values.
    pub(super) fn keys_record(&self) -> &'a [u8] {
        self.keys
    }

    /// The record of the payload values.
    pub(super) fn payload_record(&self) -> &'a [u8] {
        self.payload
    }
}

#[derive(Debug, Clone, Copy)]
struct Partitioning {
    count: usize,
    mask: usize,
    shift: u32,
}

impl Partitioning {
    fn new(count: usize) -> Self {
        turso_assert!(
            count.is_power_of_two(),
            "partition count must be a power of two"
        );
        let bits = count.trailing_zeros();
        Self {
            count,
            mask: count - 1,
            shift: 64 - bits,
        }
    }

    #[inline(always)]
    fn index(&self, hash: u64) -> usize {
        ((hash >> self.shift) as usize) & self.mask
    }
}

/// Bucket index over a frozen [RowArena], with the slots of all buckets in one
/// array.
///
/// The slots of bucket `b` are `slots[starts[b]..starts[b + 1]]` in insertion
/// order so duplicate keys come out in insertion order and colliding rows share
/// a cache line.
///
/// When `track_matched` is false, `slots` stores each row's 8-byte [RowSpan]
/// directly (`[tag8 | chunk24 | start16 | len16]`), removing the
/// `RowArena::spans` indirection from every probe and `next_match`. Outer joins
/// (`track_matched == true`) store `(hash_tag: u32, entry: u32)` so matched
/// rows can mark their entry bit in [MatchedBits].
struct BucketIndex {
    starts: Vec<u32>,
    slots: BucketSlots,
}

impl Default for BucketIndex {
    fn default() -> Self {
        Self {
            starts: vec![],
            slots: BucketSlots::Direct(vec![]),
        }
    }
}

enum BucketSlots {
    Direct(Vec<RowSpan>),
    Indexed(Vec<IndexedSlot>),
}

/// Slot used by outer joins (`track_matched == true`): high 32 bits of the hash
/// plus the arena entry index for [MatchedBits].
#[derive(Clone, Copy)]
struct IndexedSlot {
    hash_tag: u32,
    entry: u32,
}

impl IndexedSlot {
    #[inline(always)]
    const fn tag(hash: u64) -> u32 {
        (hash >> 32) as u32
    }
}

/// Result of finding a matching row in a [BucketIndex].
struct BucketMatch<T> {
    row: T,
    /// Remaining range of slots in the current bucket for `next_match`.
    remaining: Range<usize>,
    /// Arena entry index of the matched row (`Some` when `track_matched` is
    /// enabled; `None` for direct-span `!track_matched` hits).
    entry_idx: Option<usize>,
    /// Direct span of the matched row, used by `next_match` to borrow its key
    /// bytes without touching `RowArena::spans`.
    span: RowSpan,
}

impl BucketIndex {
    #[turso_macros::spec(ensures: |out| out.as_ref().map_or(true, |idx| idx.mem_used() >= Self::heap_mem(rows.len())))]
    fn build(rows: &RowArena, track_matched: bool) -> Result<Self> {
        if rows.is_empty() {
            return Ok(Self::default());
        }
        let num_entries = entry_position(rows.len())?;
        let num_buckets = rows.len().next_power_of_two();
        let mask = num_buckets - 1;
        let mut starts: Vec<u32> = try_vec![0; num_buckets + 1]?;

        for &span in &rows.spans {
            starts[rows.hash_at(span) as usize & mask] += 1;
        }
        let mut end = 0;
        for start in &mut starts[..num_buckets] {
            end += *start;
            *start = end;
        }
        starts[num_buckets] = num_entries;
        let slots = if !track_matched {
            let mut direct: Vec<RowSpan> = try_vec![RowSpan::default(); num_entries as usize]?;

            for &span in rows.spans.iter().rev() {
                let hash = rows.hash_at(span);
                let start = &mut starts[hash as usize & mask];
                *start -= 1;
                direct[*start as usize] = span;
            }

            BucketSlots::Direct(direct)
        } else {
            let mut indexed: Vec<IndexedSlot> = try_vec![
                IndexedSlot {
                    hash_tag: 0,
                    entry: 0,
                };
                num_entries as usize
            ]?;

            for position in (0..num_entries).rev() {
                let hash = rows.hash(position as usize);
                let start = &mut starts[hash as usize & mask];
                *start -= 1;
                indexed[*start as usize] = IndexedSlot {
                    hash_tag: IndexedSlot::tag(hash),
                    entry: position,
                };
            }

            BucketSlots::Indexed(indexed)
        };

        Ok(Self { starts, slots })
    }

    /// The extra heap memory that [Self::build] will need when one row is added
    /// to `num_rows` rows (`heap_mem(num_rows + 1) - heap_mem(num_rows)`).
    #[turso_macros::spec(ensures: |out| *out == Self::heap_mem(num_rows + 1) - Self::heap_mem(num_rows))]
    #[inline(always)]
    fn next_row_mem(num_rows: usize) -> usize {
        if unlikely(num_rows.is_power_of_two()) {
            std::mem::size_of::<RowSpan>() + num_rows * std::mem::size_of::<u32>()
        } else if unlikely(num_rows == 0) {
            std::mem::size_of::<RowSpan>() + 2 * std::mem::size_of::<u32>()
        } else {
            std::mem::size_of::<RowSpan>()
        }
    }

    /// The heap memory that [Self::build] allocates for `num_rows` rows: an
    /// 8-byte slot per row, and a 4-byte start per bucket plus one sentinel.
    /// Both `RowSpan` and `IndexedSlot` are 8 bytes, so this is independent of
    /// `track_matched`.
    const fn heap_mem(num_rows: usize) -> usize {
        if num_rows == 0 {
            return 0;
        }

        num_rows * std::mem::size_of::<RowSpan>()
            + (num_rows.next_power_of_two() + 1) * std::mem::size_of::<u32>()
    }

    /// The heap memory of the index.
    fn mem_used(&self) -> usize {
        let slots_mem = match &self.slots {
            BucketSlots::Direct(slots) => slots.capacity() * std::mem::size_of::<RowSpan>(),
            BucketSlots::Indexed(slots) => slots.capacity() * std::mem::size_of::<IndexedSlot>(),
        };

        slots_mem + self.starts.capacity() * std::mem::size_of::<u32>()
    }

    /// Returns the first join row in `rows` whose hash equals `hash` and
    /// satisfies `matches_row`, advancing `remaining` past non-matching tags so
    /// unique-key probes with colliding buckets skip `next_match` completely.
    #[inline(always)]
    fn find_first<'a>(
        &self,
        rows: &'a RowArena,
        hash: u64,
        mut matches_row: impl FnMut(HashRow<'a>) -> Result<bool>,
    ) -> Result<Option<BucketMatch<HashRow<'a>>>> {
        let range = self.bucket(hash);

        if range.is_empty() {
            return Ok(None);
        }

        self.find_matching_slot::<_, true>(rows, range, hash, |bytes| {
            let row = HashRow::parse(bytes).expect("a stored row was checked when it was added");
            Ok(matches_row(row)?.then_some(row))
        })
    }

    /// Returns whether `rows` (storing key-only DISTINCT rows) contains a key
    /// with `hash` matching `key_refs` under `collations`.
    #[inline]
    fn contains_distinct_key<V: AsValueRef>(
        &self,
        rows: &RowArena,
        hash: u64,
        key_refs: &[V],
        collations: &[CollationSeq],
    ) -> Result<bool> {
        let range = self.bucket(hash);

        if range.is_empty() {
            return Ok(false);
        }

        Ok(self
            .find_matching_slot::<_, false>(rows, range, hash, |bytes| {
                Ok(key_record_equals_values(
                    &bytes[DISTINCT_ROW_HEADER_LEN..],
                    key_refs,
                    collations,
                    NullKeys::EqualEachOther,
                )?
                .then_some(()))
            })?
            .is_some())
    }

    /// Searches `range` in the current bucket and returns the first join row
    /// whose full hash equals `hash` and satisfies `matches_row`.
    #[inline]
    fn find_in<'a>(
        &self,
        rows: &'a RowArena,
        range: Range<usize>,
        hash: u64,
        mut matches_row: impl FnMut(HashRow<'a>) -> Result<bool>,
    ) -> Result<Option<BucketMatch<HashRow<'a>>>> {
        self.find_matching_slot::<_, false>(rows, range, hash, |bytes| {
            let row = HashRow::parse(bytes).expect("a stored row was checked when it was added");
            Ok(matches_row(row)?.then_some(row))
        })
    }

    /// The positions in `slots` of the bucket of `hash`.
    #[inline(always)]
    fn bucket(&self, hash: u64) -> Range<usize> {
        let Some(mask) = self.starts.len().checked_sub(2) else {
            return 0..0;
        };
        let bucket = hash as usize & mask;
        self.starts[bucket] as usize..self.starts[bucket + 1] as usize
    }

    // Keep the Direct and Indexed scan loops inline here rather than behind a
    // generic helper; forwarding `match_bytes` through another generic call
    // regresses slow-comparator probes by ~7% in codegen.
    #[inline(always)]
    fn find_matching_slot<'a, T, const TRIM_REMAINING_BY_TAG: bool>(
        &self,
        rows: &'a RowArena,
        range: Range<usize>,
        hash: u64,
        mut match_bytes: impl FnMut(&'a [u8]) -> Result<Option<T>>,
    ) -> Result<Option<BucketMatch<T>>> {
        match &self.slots {
            BucketSlots::Direct(slots) => {
                let tag = RowSpan::tag_of(hash);
                let end = range.end;

                for position in range {
                    let span = slots[position];

                    if span.tag() == tag {
                        let bytes = rows.row_bytes_at(span);

                        if likely(read_row_hash(bytes) == hash) {
                            if let Some(row) = match_bytes(bytes)? {
                                let remaining = if TRIM_REMAINING_BY_TAG && position + 1 < end {
                                    match slots[position + 1..end]
                                        .iter()
                                        .position(|slot| slot.tag() == tag)
                                    {
                                        Some(offset) => (position + 1 + offset)..end,
                                        None => end..end,
                                    }
                                } else {
                                    (position + 1)..end
                                };
                                return Ok(Some(BucketMatch {
                                    row,
                                    remaining,
                                    entry_idx: None,
                                    span,
                                }));
                            }
                        }
                    }
                }
            }
            BucketSlots::Indexed(slots) => {
                mark_unlikely();

                let tag = IndexedSlot::tag(hash);
                let end = range.end;

                for position in range {
                    let slot = slots[position];

                    if slot.hash_tag == tag {
                        let entry_idx = slot.entry as usize;
                        let span = rows.spans[entry_idx];
                        let bytes = rows.row_bytes_at(span);

                        if likely(read_row_hash(bytes) == hash) {
                            if let Some(row) = match_bytes(bytes)? {
                                let remaining = if TRIM_REMAINING_BY_TAG && position + 1 < end {
                                    match slots[position + 1..end]
                                        .iter()
                                        .position(|slot| slot.hash_tag == tag)
                                    {
                                        Some(offset) => (position + 1 + offset)..end,
                                        None => end..end,
                                    }
                                } else {
                                    (position + 1)..end
                                };
                                return Ok(Some(BucketMatch {
                                    row,
                                    remaining,
                                    entry_idx: Some(entry_idx),
                                    span,
                                }));
                            }
                        }
                    }
                }
            }
        }
        Ok(None)
    }
}

enum DistinctInsertOutcome {
    Duplicate,
    /// The key was added. Holds the memory that the rows and the index grew by.
    Inserted(usize),
    /// The memory that the key needs does not fit. Holds the length of its row.
    NeedsSpill(usize),
}

/// Open-addressing index for an in-memory DISTINCT: a control byte for each
/// bucket, which a lookup checks 8 at a time in one `u64`, and the 8-byte
/// [RowSpan] of the row in the bucket. That is 9 bytes per bucket, or 10.3
/// bytes per key at the highest load of 7/8.
///
/// A duplicate found through its [RowSpan] does not read `RowArena::spans`,
/// `clear()` zeroes only `ctrl` (1 byte per bucket), and `grow_and_insert()`
/// adds the rows again in the order of `RowArena::spans`, so that it reads the
/// hashes of the rows in the order of the chunks.
struct DistinctIndex {
    /// Control bytes: `0x00` = empty, `0x80 | (hash >> 57)` = occupied.
    /// Length is `0` when unallocated, or `spans.len() + GROUP_WIDTH - 1`
    /// with the trailing `GROUP_WIDTH - 1` bytes mirroring `ctrl[0..7]` so
    /// 8-byte loads wrap without branching.
    ctrl: Vec<u8>,
    spans: Vec<RowSpan>,
    len: usize,
}

impl Default for DistinctIndex {
    fn default() -> Self {
        Self {
            ctrl: vec![],
            spans: vec![],
            len: 0,
        }
    }
}

impl DistinctIndex {
    const INITIAL_BUCKETS: usize = 16;
    const GROUP_WIDTH: usize = 8;
    const CTRL_EMPTY: u8 = 0;
    const CTRL_OCCUPIED_BIT: u8 = 0x80;
    const GROUP_MSB_MASK: u64 = 0x8080_8080_8080_8080;
    const GROUP_LSB_MASK: u64 = 0x0101_0101_0101_0101;
    const GROUP_LOW_7_MASK: u64 = 0x7f7f_7f7f_7f7f_7f7f;

    /// Adds the key if it is new and the memory that it needs, its row and any
    /// table growth, is at most `mem_remaining`. Existing keys are checked
    /// first so duplicates never trigger growth or spilling.
    #[inline]
    fn try_insert<V: AsValueRef>(
        &mut self,
        rows: &mut RowArena,
        hash: u64,
        key_refs: &[V],
        collations: &[CollationSeq],
        mem_remaining: usize,
    ) -> Result<DistinctInsertOutcome> {
        let mut vacant_slot = 0;
        let ctrl_tag = Self::ctrl_tag(hash);

        if likely(!self.spans.is_empty()) {
            let row_tag = RowSpan::tag_of(hash);
            let tag_broadcast = u64::from(ctrl_tag) * Self::GROUP_LSB_MASK;
            let mask = self.spans.len() - 1;
            let mut pos = hash as usize & mask;
            let mut step = 0usize;

            loop {
                let word = Self::load_group(&self.ctrl, pos);
                let x = word ^ tag_broadcast;
                // Adding 0x7f to each masked 7-bit lane never overflows 0xfe,
                // so carries never cross byte boundaries and bit 7 is 0 iff the
                // byte is 0x00.
                let nonzero = ((x & Self::GROUP_LOW_7_MASK) + Self::GROUP_LOW_7_MASK) | x;
                let mut matches = (!nonzero) & Self::GROUP_MSB_MASK;

                while matches != 0 {
                    let lane = (matches.trailing_zeros() as usize) >> 3;
                    matches &= matches - 1;
                    let slot = (pos + lane) & mask;
                    let span = self.spans[slot];

                    if likely(span.tag() == row_tag) {
                        let bytes = rows.row_bytes_at(span);

                        if likely(read_row_hash(bytes) == hash)
                            && key_record_equals_values(
                                &bytes[DISTINCT_ROW_HEADER_LEN..],
                                key_refs,
                                collations,
                                NullKeys::EqualEachOther,
                            )?
                        {
                            return Ok(DistinctInsertOutcome::Duplicate);
                        }
                    }
                }

                let empty = (!word) & Self::GROUP_MSB_MASK;

                if likely(empty != 0) {
                    vacant_slot = (pos + ((empty.trailing_zeros() as usize) >> 3)) & mask;
                    break;
                }

                step += Self::GROUP_WIDTH;
                pos = (pos + step) & mask;
            }
        }

        let row = NewDistinctRow::new(hash, key_refs)?;

        if likely(self.len < Self::max_len(self.spans.len())) {
            if unlikely(rows.push_mem(row.len(), mem_remaining) > mem_remaining) {
                return Ok(DistinctInsertOutcome::NeedsSpill(row.len()));
            }

            let rows_mem = rows.push_distinct_row(&row, mem_remaining)?;
            let span = *rows.spans.last().expect("row just pushed");
            let mask = self.spans.len() - 1;
            Self::set_ctrl(&mut self.ctrl, vacant_slot, mask, ctrl_tag);
            self.spans[vacant_slot] = span;
            self.len += 1;
            return Ok(DistinctInsertOutcome::Inserted(rows_mem));
        }

        self.grow_and_insert(rows, &row, mem_remaining)
    }

    #[cold]
    #[inline(never)]
    fn grow_and_insert<V: AsValueRef>(
        &mut self,
        rows: &mut RowArena,
        row: &NewDistinctRow<V>,
        mem_remaining: usize,
    ) -> Result<DistinctInsertOutcome> {
        turso_debug_assert!(self.len == rows.len());
        let new_buckets = (self.spans.len() * 2).max(Self::INITIAL_BUCKETS);
        let mem_before = self.mem_used();
        let growth = Self::heap_mem(new_buckets).saturating_sub(mem_before);
        let rows_mem_left = mem_remaining.saturating_sub(growth);

        if unlikely(rows.push_mem(row.len(), rows_mem_left) + growth > mem_remaining) {
            return Ok(DistinctInsertOutcome::NeedsSpill(row.len()));
        }

        // Allocate the new arrays before pushing to `rows`, so an allocation
        // failure leaves both the index and the arena unchanged.
        let mut new_ctrl: Vec<u8> =
            try_vec![Self::CTRL_EMPTY; new_buckets + Self::GROUP_WIDTH - 1]?;
        let mut new_spans: Vec<RowSpan> = try_vec![RowSpan::default(); new_buckets]?;
        let rows_mem = rows.push_distinct_row(row, rows_mem_left)?;

        // Rehash sequentially over `rows.spans` (which now includes the newly
        // pushed row) so chunk hash reads stay hardware-prefetched.
        let mask = new_buckets - 1;

        for &span in &rows.spans {
            let hash = rows.hash_at(span);
            let ctrl_tag = Self::ctrl_tag(hash);
            let mut pos = hash as usize & mask;
            let mut step = 0usize;

            loop {
                let word = Self::load_group(&new_ctrl, pos);
                let empty = (!word) & Self::GROUP_MSB_MASK;

                if likely(empty != 0) {
                    let slot = (pos + ((empty.trailing_zeros() as usize) >> 3)) & mask;
                    Self::set_ctrl(&mut new_ctrl, slot, mask, ctrl_tag);
                    new_spans[slot] = span;
                    break;
                }

                step += Self::GROUP_WIDTH;
                pos = (pos + step) & mask;
            }
        }

        self.ctrl = new_ctrl;
        self.spans = new_spans;
        self.len += 1;

        Ok(DistinctInsertOutcome::Inserted(
            rows_mem + self.mem_used() - mem_before,
        ))
    }

    /// The heap memory of the index.
    fn mem_used(&self) -> usize {
        self.ctrl.capacity() + self.spans.capacity() * std::mem::size_of::<RowSpan>()
    }

    /// Empties the index for the next run of a DISTINCT, for example in a
    /// correlated subquery. Clearing zeroes only `ctrl` (1 byte/bucket), and a
    /// table much larger than its last use is freed instead.
    fn clear(&mut self) {
        if self.spans.len() > 4 * self.len.max(Self::INITIAL_BUCKETS) {
            *self = Self::default();
        } else if self.len > 0 {
            self.ctrl.fill(Self::CTRL_EMPTY);
            self.len = 0;
        }
    }

    #[inline(always)]
    const fn ctrl_tag(hash: u64) -> u8 {
        Self::CTRL_OCCUPIED_BIT | ((hash >> 57) as u8)
    }

    #[inline(always)]
    fn load_group(ctrl: &[u8], pos: usize) -> u64 {
        let bytes: [u8; Self::GROUP_WIDTH] = ctrl[pos..pos + Self::GROUP_WIDTH]
            .try_into()
            .expect("ctrl has GROUP_WIDTH - 1 mirror bytes");

        u64::from_le_bytes(bytes)
    }

    #[inline(always)]
    fn set_ctrl(ctrl: &mut [u8], slot: usize, mask: usize, tag: u8) {
        let mirror = ((slot.wrapping_sub(Self::GROUP_WIDTH - 1)) & mask) + (Self::GROUP_WIDTH - 1);
        ctrl[slot] = tag;
        ctrl[mirror] = tag;
    }

    /// 87.5% (`7/8`) maximum load factor matching SwissTable density.
    #[inline(always)]
    const fn max_len(buckets: usize) -> usize {
        buckets - (buckets >> 3)
    }

    #[inline(always)]
    const fn heap_mem(buckets: usize) -> usize {
        buckets + (Self::GROUP_WIDTH - 1) + buckets * std::mem::size_of::<RowSpan>()
    }
}

/// Converts a number of entries or an entry position to the `u32` that the
/// indexes store.
fn entry_position(position: usize) -> Result<u32> {
    u32::try_from(position)
        .map_err(|_| LimboError::InternalError("hash table holds too many entries".into()))
}

/// One bit per entry, set when a probe matched the entry. Outer joins use it to
/// find the build rows that no probe matched.
struct MatchedBits(Vec<u64>);

impl Default for MatchedBits {
    fn default() -> Self {
        Self(vec![])
    }
}

impl MatchedBits {
    fn new(num_entries: usize) -> Result<Self> {
        Ok(Self(try_vec![0; num_entries.div_ceil(64)]?))
    }

    #[inline]
    fn set(&mut self, position: usize) {
        self.0[position / 64] |= 1 << (position % 64);
    }

    fn clear(&mut self) {
        self.0.fill(0);
    }

    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    fn first_unmatched(&self, num_entries: usize, from: usize) -> Option<usize> {
        if from >= num_entries {
            return None;
        }
        let first_word = from / 64;
        let mut mask = !0u64 << (from % 64);
        for (offset, &word) in self.0.get(first_word..)?.iter().enumerate() {
            let unmatched = (!word) & mask;
            if unmatched != 0 {
                let pos = (first_word + offset) * 64 + unmatched.trailing_zeros() as usize;
                return (pos < num_entries).then_some(pos);
            }
            mask = !0u64;
        }
        None
    }
}

/// Rows in chunks of bytes, so that adding a row never moves the rows before
/// it. A growing `Vec` copies all rows when it grows, and for a moment holds the
/// old and the new copy. Rows go to the open chunk while they fit in its free
/// end. A row longer than [ROW_LONG_BYTES] that does not fit gets a chunk of
/// exactly its size, and the open chunk stays open for the next rows, so a
/// long row leaves no empty end behind.
struct RowArena {
    chunks: Vec<Vec<u8>>,
    spans: Vec<RowSpan>,
    /// The sum of the capacities of `chunks`.
    chunk_bytes: usize,
    /// The sum of the lengths of the rows.
    row_bytes: usize,
    /// The index of the chunk that the next rows go to, if any.
    open_chunk: Option<usize>,
}

impl Default for RowArena {
    fn default() -> Self {
        Self {
            chunks: vec![],
            spans: vec![],
            chunk_bytes: 0,
            row_bytes: 0,
            open_chunk: None,
        }
    }
}

/// Packed 8-byte location of one row in a [RowArena], plus an 8-bit hash tag
/// (`(hash >> 32) as u8`) in the top byte for zero-cost tag filtering.
///
/// Layout (LSB to MSB):
/// - bits  0..16: `len` (`1..=65,534`, or [Self::DEDICATED_CHUNK_LEN] when the
///   row owns its entire dedicated chunk `chunks[chunk][..]`)
/// - bits 16..32: `start` (`0..=65,535`; always `0` for dedicated chunks)
/// - bits 32..56: `chunk` (`0..=16,777,215`, up to 1 TiB of 64 KiB chunks)
/// - bits 56..64: `tag` (`(hash >> 32) as u8`)
#[derive(Clone, Copy, Default)]
struct RowSpan(u64);

impl RowSpan {
    /// Sentinel length indicating that the row occupies its entire chunk.
    const DEDICATED_CHUNK_LEN: u16 = u16::MAX;
    /// Maximum number of chunks addressable by the 24-bit chunk index.
    const MAX_CHUNKS: usize = 1 << 24;

    #[inline(always)]
    const fn pack(chunk: usize, start: usize, encoded_len: u16, hash: u64) -> Self {
        let tag = Self::tag_of(hash) as u64;
        Self((tag << 56) | ((chunk as u64) << 32) | ((start as u64) << 16) | (encoded_len as u64))
    }

    #[inline(always)]
    const fn tag_of(hash: u64) -> u8 {
        (hash >> 32) as u8
    }

    #[inline(always)]
    const fn tag(self) -> u8 {
        (self.0 >> 56) as u8
    }

    #[inline(always)]
    const fn chunk(self) -> usize {
        ((self.0 >> 32) & 0xff_ffff) as usize
    }

    #[inline(always)]
    const fn start(self) -> usize {
        ((self.0 >> 16) & 0xffff) as usize
    }

    #[inline(always)]
    const fn encoded_len(self) -> u16 {
        self.0 as u16
    }

    #[cfg(test)]
    const fn with_hash(self, hash: u64) -> Self {
        let tag = Self::tag_of(hash) as u64;
        Self((self.0 & 0x00ff_ffff_ffff_ffff) | (tag << 56))
    }
}

/// The capacity of the first chunk. It is small so that a table with few rows,
/// such as a DISTINCT that runs again for each row of a correlated subquery,
/// takes little memory.
const ROW_INITIAL_CHUNK_BYTES: usize = 4 * 1024;
/// The first capacity of the spans, so that the first rows do not grow them in
/// many small steps. [RowArena::clear] keeps spans whose capacity is at most 4
/// times the larger of their length and this capacity.
const ROW_INITIAL_SPANS_CAP: usize = 128;
/// The capacity of the later chunks. The first chunk grows to it in one step,
/// so it is copied at most one time. A large chunk is allocated rarely, and when
/// rows are short, the empty end of a full chunk, which the budget counts, is a
/// small part of it.
const ROW_CHUNK_BYTES: usize = 64 * 1024;
/// A row longer than this that does not fit in the open chunk gets a chunk of
/// its own size. A shorter row starts a new open chunk, so a full chunk has an
/// empty end of less than a quarter of it. A row that is only a bit longer than
/// half a chunk would leave almost half of a chunk empty.
const ROW_LONG_BYTES: usize = ROW_CHUNK_BYTES / 4;
/// A row whose push adds at least this much memory to a partition buffer makes
/// the buffer allocate a large block, such as a new chunk or a chunk for a long
/// row. A row that goes into the free end of a chunk adds much less.
const LARGE_PUSH_MEM: usize = ROW_LONG_BYTES;

/// A join row to add, with the sizes of its key and payload records known
/// before allocation so the memory budget can be checked first.
struct NewJoinRow<'v, K, P> {
    hash: u64,
    rowid: i64,
    keys: &'v [K],
    keys_size: RecordSize,
    payload: &'v [P],
    payload_size: RecordSize,
}

impl<'v, K: AsValueRef, P: AsValueRef> NewJoinRow<'v, K, P> {
    #[inline]
    fn new(hash: u64, rowid: i64, keys: &'v [K], payload: &'v [P]) -> Result<Self> {
        Ok(Self {
            hash,
            rowid,
            keys,
            keys_size: record_size(keys)?,
            payload,
            payload_size: record_size(payload)?,
        })
    }

    /// The number of bytes of the stored join row.
    #[inline]
    fn len(&self) -> usize {
        JOIN_ROW_HEADER_LEN + self.keys_size.total() + self.payload_size.total()
    }
}

/// A key-only DISTINCT row to add, with the size of its key record known before
/// allocation so the memory budget can be checked first.
struct NewDistinctRow<'v, K> {
    hash: u64,
    keys: &'v [K],
    keys_size: RecordSize,
}

impl<'v, K: AsValueRef> NewDistinctRow<'v, K> {
    #[inline]
    fn new(hash: u64, keys: &'v [K]) -> Result<Self> {
        Ok(Self {
            hash,
            keys,
            keys_size: record_size(keys)?,
        })
    }

    /// The number of bytes of the stored DISTINCT row (`[hash: 8][key
    /// record]`).
    #[inline]
    fn len(&self) -> usize {
        DISTINCT_ROW_HEADER_LEN + self.keys_size.total()
    }
}

impl RowArena {
    /// Creates an arena pre-sized for a known row count and byte size, used
    /// when a spill chunk is loaded, so parsing needs no reallocations.
    fn with_capacity_hint(num_entries: usize, total_bytes: usize) -> Result<Self> {
        let mut chunks = vec![];
        let mut chunk_bytes = 0;
        let mut open_chunk = None;
        if total_bytes > 0 {
            let chunk: Vec<u8> = Vec::try_with_capacity_ext(total_bytes.min(ROW_CHUNK_BYTES))?;
            chunk_bytes = chunk.capacity();
            chunks.try_push(chunk)?;
            open_chunk = Some(0);
        }
        Ok(Self {
            chunks,
            spans: Vec::try_with_capacity_ext(num_entries)?,
            chunk_bytes,
            row_bytes: 0,
            open_chunk,
        })
    }

    /// Adds a join row and returns the memory that [Self::mem_used] grew by.
    /// Full spans grow by less when doubling them takes more than `mem_left`
    /// bytes (see [Self::spans_growth]); [Self::push_mem] with the same
    /// `mem_left` gives the memory that this adds.
    #[inline]
    fn push_join_row<K: AsValueRef, P: AsValueRef>(
        &mut self,
        row: &NewJoinRow<K, P>,
        mem_left: usize,
    ) -> Result<usize> {
        let keys_len = u32::try_from(row.keys_size.total()).map_err(|_| LimboError::TooBig)?;
        let len = row.len();
        let header = encode_row_header(row.hash, row.rowid, keys_len);

        self.write_row(len, mem_left, row.hash, |writer| {
            writer.bytes(&header);
            writer.record(row.keys, row.keys_size);
            writer.record(row.payload, row.payload_size);
        })
    }

    /// Adds a key-only DISTINCT row (`[hash: 8][key record]`) and returns the
    /// memory that [Self::mem_used] grew by.
    #[inline]
    fn push_distinct_row<K: AsValueRef>(
        &mut self,
        row: &NewDistinctRow<K>,
        mem_left: usize,
    ) -> Result<usize> {
        let len = row.len();
        let hash_bytes = row.hash.to_le_bytes();

        self.write_row(len, mem_left, row.hash, |writer| {
            writer.bytes(&hash_bytes);
            writer.record(row.keys, row.keys_size);
        })
    }

    /// Adds a join row that a spill file returned. The bytes can be truncated,
    /// so they are checked before they are stored.
    fn push_join_bytes(&mut self, bytes: &[u8]) -> Result<usize> {
        let row = HashRow::from_disk(bytes)?;

        self.write_row(bytes.len(), usize::MAX, row.hash, |writer| {
            writer.bytes(bytes)
        })
    }

    /// Adds a key-only DISTINCT row that a spill file returned.
    fn push_distinct_bytes(&mut self, bytes: &[u8]) -> Result<usize> {
        if unlikely(bytes.len() < DISTINCT_ROW_HEADER_LEN) {
            return Err(LimboError::Corrupt("hash table row: truncated".into()));
        }

        let hash = read_row_hash(bytes);
        self.write_row(bytes.len(), usize::MAX, hash, |writer| writer.bytes(bytes))
    }

    /// Adds a copy of a row that a `RowArena` of this table stores. Every
    /// stored row is valid, so the bytes are not parsed again.
    fn push_stored_row(&mut self, bytes: &[u8], format: RowFormat) -> Result<usize> {
        match format {
            RowFormat::Join => turso_debug_assert!(HashRow::parse(bytes).is_some()),
            RowFormat::Distinct => turso_debug_assert!(bytes.len() >= DISTINCT_ROW_HEADER_LEN),
        }

        self.write_row(bytes.len(), usize::MAX, read_row_hash(bytes), |writer| {
            writer.bytes(bytes)
        })
    }

    /// Reserves room for `len` bytes and runs `write`, which fills them with
    /// the [RowWriter]. Panics if `write` does not fill all `len` bytes.
    /// Returns the memory that [Self::mem_used] grew by. `mem_left` is as in
    /// [Self::push_join_row].
    #[inline(always)]
    fn write_row(
        &mut self,
        len: usize,
        mem_left: usize,
        hash: u64,
        write: impl FnOnce(&mut RowWriter),
    ) -> Result<usize> {
        turso_debug_assert!(len > 0, "stored rows must be non-empty");

        if likely(
            self.spans.len() < self.spans.capacity()
                && len < usize::from(RowSpan::DEDICATED_CHUNK_LEN),
        ) {
            if let Some(open_chunk) = self.open_chunk {
                let chunk = &mut self.chunks[open_chunk];
                let start = chunk.len();

                if likely(start <= usize::from(u16::MAX) && chunk.capacity() - start >= len) {
                    turso_debug_assert!(open_chunk < RowSpan::MAX_CHUNKS);
                    append_row(chunk, len, write);
                    self.spans
                        .push(RowSpan::pack(open_chunk, start, len as u16, hash));
                    self.row_bytes += len;
                    return Ok(0);
                }
            }
        }

        self.write_row_slow(len, mem_left, hash, write)
    }

    #[cold]
    #[inline(never)]
    fn write_row_slow(
        &mut self,
        len: usize,
        mem_left: usize,
        hash: u64,
        write: impl FnOnce(&mut RowWriter),
    ) -> Result<usize> {
        let too_big = |_| LimboError::TooBig;
        let _ = u32::try_from(len).map_err(too_big)?;
        let mem_before = self.mem_used();
        // The growth depends on the memory that the chunk takes, so it is
        // chosen before the chunk grows, as [Self::push_mem] chooses it.
        let spans_growth = if unlikely(self.spans.len() == self.spans.capacity()) {
            self.spans_growth(mem_left.saturating_sub(self.chunk_push_mem(len)))
        } else {
            0
        };
        let (target_chunk_index, target_start) = match self.open_chunk {
            Some(open_chunk) if self.fits_in_open_chunk(len) => {
                (open_chunk, self.chunks[open_chunk].len())
            }
            _ => match self.open_chunk_to_grow(len) {
                Some(open_chunk) => (open_chunk, self.chunks[open_chunk].len()),
                None => (self.chunks.len(), 0),
            },
        };

        if unlikely(
            target_chunk_index >= RowSpan::MAX_CHUNKS || target_start > usize::from(u16::MAX),
        ) {
            return Err(LimboError::TooBig);
        }

        let encoded_len = if len < usize::from(RowSpan::DEDICATED_CHUNK_LEN) {
            len as u16
        } else {
            turso_debug_assert!(
                len > ROW_LONG_BYTES && target_start == 0,
                "rows >= 65535 bytes must live in their own dedicated chunk"
            );

            RowSpan::DEDICATED_CHUNK_LEN
        };
        let span = RowSpan::pack(target_chunk_index, target_start, encoded_len, hash);

        if unlikely(spans_growth > 0) {
            self.spans.try_reserve_exact(spans_growth)?;
        }

        let chunk_index = match self.open_chunk {
            Some(open_chunk) if self.fits_in_open_chunk(len) => open_chunk,
            _ => self.grow_for_row(len)?,
        };
        turso_debug_assert!(
            chunk_index == target_chunk_index && self.chunks[chunk_index].len() == target_start
        );
        append_row(&mut self.chunks[chunk_index], len, write);
        self.spans.push(span);
        self.row_bytes += len;
        Ok(self.mem_used() - mem_before)
    }

    /// The memory that adding a row of `len` bytes with [Self::push_join_row]
    /// adds to [Self::mem_used]: a chunk if the row does not fit in the open
    /// chunk, and more spans if they are full. The table checks it against its
    /// budget before it adds the row, with the memory that is left in the
    /// budget as `mem_left`.
    #[inline]
    fn push_mem(&self, len: usize, mem_left: usize) -> usize {
        let chunk_mem = self.chunk_push_mem(len);
        if likely(self.spans.len() < self.spans.capacity()) {
            return chunk_mem;
        }
        chunk_mem
            + self.spans_growth(mem_left.saturating_sub(chunk_mem)) * std::mem::size_of::<RowSpan>()
    }

    /// The memory of the chunk that a row of `len` bytes needs: none if it
    /// fits in the open chunk.
    #[inline]
    fn chunk_push_mem(&self, len: usize) -> usize {
        if likely(self.fits_in_open_chunk(len)) {
            return 0;
        }
        match self.open_chunk_to_grow(len) {
            Some(open_chunk) => ROW_CHUNK_BYTES - self.chunks[open_chunk].capacity(),
            None => {
                self.new_chunk_capacity(len)
                    + self.chunk_list_growth() * std::mem::size_of::<Vec<u8>>()
            }
        }
    }

    /// Whether a row of `len` bytes fits in the free end of the open chunk.
    #[inline(always)]
    fn fits_in_open_chunk(&self, len: usize) -> bool {
        len < usize::from(RowSpan::DEDICATED_CHUNK_LEN)
            && self.open_chunk.is_some_and(|open_chunk| {
                let chunk = &self.chunks[open_chunk];
                let start = chunk.len();
                start <= usize::from(u16::MAX) && chunk.capacity() - start >= len
            })
    }

    /// The number of spans that full spans grow by when `mem_left` bytes are
    /// free for them: the first capacity, then the capacity again, so that it
    /// doubles. When the doubled spans do not fit, they grow by an eighth of
    /// their capacity. Without this, a table that fits its budget spills when
    /// its spans are full: at 2^20 rows the doubling alone takes 8 MB.
    fn spans_growth(&self, mem_left: usize) -> usize {
        let capacity = self.spans.capacity();
        if capacity == 0 {
            ROW_INITIAL_SPANS_CAP
        } else if capacity * std::mem::size_of::<RowSpan>() <= mem_left {
            capacity
        } else {
            (capacity / 8).max(ROW_INITIAL_SPANS_CAP)
        }
    }

    /// The number of chunks that the list of chunks grows by when a chunk is
    /// added: none while it has room, then 4 at first and its capacity later,
    /// so that it doubles.
    fn chunk_list_growth(&self) -> usize {
        if self.chunks.len() < self.chunks.capacity() {
            0
        } else {
            self.chunks.capacity().max(4)
        }
    }

    /// Makes room for a row of `len` bytes that does not fit in the open chunk,
    /// and returns the index of the chunk that the row goes to. The first open
    /// chunk is allocated at 4 KiB so tiny tables stay small, and grows straight
    /// to 64 KiB once exceeded (at most one 4 KiB copy). Later open chunks are
    /// allocated at 64 KiB so larger tables never waste a third chunk. A long
    /// row gets a chunk of its own size, and the open chunk stays open.
    #[cold]
    #[inline(never)]
    fn grow_for_row(&mut self, len: usize) -> Result<usize> {
        if let Some(open_chunk) = self.open_chunk_to_grow(len) {
            let chunk = &mut self.chunks[open_chunk];
            let capacity = chunk.capacity();
            chunk.try_reserve_exact(ROW_CHUNK_BYTES - chunk.len())?;
            self.chunk_bytes += chunk.capacity() - capacity;
            return Ok(open_chunk);
        }
        let chunk: Vec<u8> = Vec::try_with_capacity_ext(self.new_chunk_capacity(len))?;
        let capacity = chunk.capacity();
        self.chunks.try_reserve_exact(self.chunk_list_growth())?;
        self.chunks.push(chunk);
        self.chunk_bytes += capacity;
        let chunk_index = self.chunks.len() - 1;
        if len <= ROW_LONG_BYTES {
            self.open_chunk = Some(chunk_index);
        }
        Ok(chunk_index)
    }

    /// The open chunk if [Self::grow_for_row] grows it for a row of `len`
    /// bytes, instead of adding a chunk. Only an open chunk smaller than
    /// [ROW_CHUNK_BYTES] grows, and only for a row that is not long, which would
    /// leave the rest of the grown chunk empty if no short rows follow.
    fn open_chunk_to_grow(&self, len: usize) -> Option<usize> {
        self.open_chunk.filter(|&open_chunk| {
            let chunk = &self.chunks[open_chunk];
            len <= ROW_LONG_BYTES
                && chunk.len() + len <= ROW_CHUNK_BYTES
                && chunk.capacity() < ROW_CHUNK_BYTES
        })
    }

    /// The capacity of the chunk that [Self::grow_for_row] adds for a row of
    /// `len` bytes.
    fn new_chunk_capacity(&self, len: usize) -> usize {
        if len > ROW_LONG_BYTES {
            len
        } else if self.open_chunk.is_none() && len <= ROW_INITIAL_CHUNK_BYTES {
            ROW_INITIAL_CHUNK_BYTES
        } else {
            ROW_CHUNK_BYTES
        }
    }

    fn len(&self) -> usize {
        self.spans.len()
    }

    fn is_empty(&self) -> bool {
        self.spans.is_empty()
    }

    /// The heap memory of the rows: the capacities of the chunks, of the list
    /// of chunks and of the spans. It changes only when a chunk or the spans
    /// are allocated or freed, not on each row.
    #[inline]
    fn mem_used(&self) -> usize {
        self.chunk_bytes
            + self.chunks.capacity() * std::mem::size_of::<Vec<u8>>()
            + self.spans.capacity() * std::mem::size_of::<RowSpan>()
    }

    /// Whether the rows take at least `min_bytes` bytes.
    fn holds_at_least(&self, min_bytes: usize) -> bool {
        self.row_bytes >= min_bytes
    }

    #[inline]
    fn row(&self, position: usize) -> HashRow<'_> {
        self.row_at(self.spans[position])
    }

    #[inline(always)]
    fn row_at(&self, span: RowSpan) -> HashRow<'_> {
        HashRow::parse(self.row_bytes_at(span)).expect("a stored row was checked when it was added")
    }

    #[inline]
    fn row_bytes(&self, position: usize) -> &[u8] {
        self.row_bytes_at(self.spans[position])
    }

    #[inline]
    fn distinct_keys(&self, position: usize) -> &[u8] {
        &self.row_bytes_at(self.spans[position])[DISTINCT_ROW_HEADER_LEN..]
    }

    #[inline(always)]
    fn row_bytes_at(&self, span: RowSpan) -> &[u8] {
        let chunk = &self.chunks[span.chunk()];
        let len = span.encoded_len();

        if unlikely(len == RowSpan::DEDICATED_CHUNK_LEN) {
            chunk
        } else {
            let start = span.start();
            &chunk[start..start + usize::from(len)]
        }
    }

    #[inline]
    fn hash(&self, position: usize) -> u64 {
        self.hash_at(self.spans[position])
    }

    #[inline(always)]
    fn hash_at(&self, span: RowSpan) -> u64 {
        read_row_hash(&self.chunks[span.chunk()][span.start()..])
    }

    /// Removes all rows. The open chunk is kept for the next rows, so that a
    /// DISTINCT that runs again, for example in a correlated subquery, does not
    /// allocate it again. The chunks of long rows are freed, and so are spans
    /// much larger than their last use.
    fn clear(&mut self) {
        let open_chunk = self
            .open_chunk
            .map(|open_chunk| self.chunks.swap_remove(open_chunk));
        // The list had the open chunk, so it has room to take it back.
        self.chunks.clear();
        self.open_chunk = None;
        if let Some(mut chunk) = open_chunk {
            turso_debug_assert!(chunk.capacity() <= ROW_CHUNK_BYTES);
            chunk.clear();
            self.chunks.push(chunk);
            self.open_chunk = Some(0);
        }
        self.chunk_bytes = self.chunks.first().map_or(0, Vec::capacity);
        self.row_bytes = 0;
        if self.spans.capacity() > 4 * self.spans.len().max(ROW_INITIAL_SPANS_CAP) {
            self.spans = vec![];
        } else {
            self.spans.clear();
        }
    }

    /// Calls `f` with the hash and the bytes of each row, in insertion order. A
    /// chunk is freed when `f` has seen its last row, so that the rows and their
    /// copies are never all in memory at the same time.
    fn drain(self, mut f: impl FnMut(u64, &[u8]) -> Result<()>) -> Result<()> {
        let Self {
            mut chunks, spans, ..
        } = self;
        for span in spans {
            let chunk = &mut chunks[span.chunk()];
            let (start, end) = if unlikely(span.encoded_len() == RowSpan::DEDICATED_CHUNK_LEN) {
                (0, chunk.len())
            } else {
                let start = span.start();
                (start, start + usize::from(span.encoded_len()))
            };
            let bytes = &chunk[start..end];
            f(read_row_hash(bytes), bytes)?;
            // Rows are appended to a chunk in insertion order, so the row that
            // ends the chunk is its last row. Rows of the open chunk and of long
            // rows can come in any order, so this is checked for each row.
            if end == chunk.len() {
                *chunk = vec![];
            }
        }
        Ok(())
    }
}

/// Writes rows into arena chunks. It is a module of its own so that only the
/// methods of [RowWriter] can change `written`. They move it only past bytes
/// they have initialized, so [append_row] is sound whatever `write` does.
mod row_writer {
    use crate::alloc::Vec;
    use crate::types::{copy_to_uninit, write_record, AsValueRef, RecordSize};
    use std::mem::MaybeUninit;
    use turso_macros::turso_assert_eq;

    /// Appends a row of `len` bytes, filled by `write`, to `chunk`. Panics if
    /// `chunk` has no room for `len` more bytes or if `write` does not fill
    /// all of them.
    #[inline(always)]
    pub(super) fn append_row(chunk: &mut Vec<u8>, len: usize, write: impl FnOnce(&mut RowWriter)) {
        let start = chunk.len();
        let mut writer = RowWriter {
            dst: &mut chunk.spare_capacity_mut()[..len],
            written: 0,
        };
        write(&mut writer);
        turso_assert_eq!(
            writer.written,
            len,
            "the row writer must fill the whole row"
        );
        // SAFETY: the first `written` bytes of the spare capacity are
        // initialized (see `RowWriter`), and `written` is `len`.
        unsafe { chunk.set_len(start + len) };
    }

    /// Fills the bytes of a new row from the start. The bytes before `written`
    /// are initialized, the ones after it may not be.
    pub(super) struct RowWriter<'a> {
        dst: &'a mut [MaybeUninit<u8>],
        written: usize,
    }

    impl RowWriter<'_> {
        #[inline(always)]
        pub(super) fn bytes(&mut self, src: &[u8]) {
            let end = self.written + src.len();
            // `copy_to_uninit` panics unless it initializes all of its slice.
            copy_to_uninit(&mut self.dst[self.written..end], src);
            self.written = end;
        }

        /// Writes the record of `values`. `size` is what `record_size` returned
        /// for the same values.
        #[inline(always)]
        pub(super) fn record<'v>(
            &mut self,
            values: impl IntoIterator<Item = impl AsValueRef + 'v>,
            size: RecordSize,
        ) {
            let end = self.written + size.total();
            // `write_record` panics unless it initializes all of its slice.
            write_record(values, size, &mut self.dst[self.written..end]);
            self.written = end;
        }
    }
}

/// The index that the rows of a partition buffer get if they stay in memory.
/// The budget counts its memory with the buffer, so that the index that a join
/// builds at the end of the build fits too.
#[derive(Clone, Copy)]
enum BufferIndex {
    /// No index: probe rows, and the rows of a spilled DISTINCT, which
    /// `distinct_key_places` finds.
    None,
    /// A [BucketIndex]: the rows of a join build.
    Buckets,
}

impl BufferIndex {
    /// The extra heap memory that the index needs when one row is added to
    /// `num_rows` rows.
    #[inline(always)]
    fn next_row_mem(self, num_rows: usize) -> usize {
        match self {
            Self::None => 0,
            Self::Buckets => BucketIndex::next_row_mem(num_rows),
        }
    }

    /// The heap memory of the index of `num_rows` rows.
    #[inline]
    const fn heap_mem(self, num_rows: usize) -> usize {
        match self {
            Self::None => 0,
            Self::Buckets => BucketIndex::heap_mem(num_rows),
        }
    }
}

/// Encodes the 20-byte join row header (`[hash: 8][rowid: 8][keys_len: 4]`).
#[inline(always)]
fn encode_row_header(hash: u64, rowid: i64, keys_len: u32) -> [u8; JOIN_ROW_HEADER_LEN] {
    let mut header = [0u8; JOIN_ROW_HEADER_LEN];
    header[ROW_HASH_RANGE].copy_from_slice(&hash.to_le_bytes());
    header[JOIN_ROW_ROWID_RANGE].copy_from_slice(&rowid.to_le_bytes());
    header[JOIN_ROW_KEYS_LEN_RANGE].copy_from_slice(&keys_len.to_le_bytes());
    header
}

/// Reads the 64-bit hash prefix of a stored row header.
#[inline(always)]
fn read_row_hash(bytes: &[u8]) -> u64 {
    u64::from_le_bytes(bytes[ROW_HASH_RANGE].try_into().expect("8 bytes"))
}

/// I/O state for spilled partition operations
#[derive(Debug, AtomicEnum, Clone, Copy, PartialEq, Eq)]
pub enum SpillIOState {
    None,
    WaitingForWrite,
    WriteComplete,
    WaitingForRead,
    ReadComplete,
    Error,
}

/// State of a partition in a spilled hash table
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PartitionState {
    /// data is in partition_buffers
    InMemory,
    /// Has been written to disk, not yet loaded
    OnDisk,
    /// Is being loaded from disk (I/O in progress)
    Loading,
    /// Has been loaded from disk and is ready for probing
    Loaded,
}

/// A chunk of partition data spilled to disk.
/// A partition may be spilled multiple times, creating multiple chunks.
#[derive(Debug)]
struct SpillChunk {
    /// File offset where this chunk's data starts
    file_offset: u64,
    /// Size in bytes of this chunk on disk
    size_bytes: usize,
    /// Number of entries in this chunk
    num_entries: usize,
}

/// Tracks a partition that has been spilled to disk during grace hash join.
pub struct SpilledPartition {
    /// Partition index (0 to partition_count - 1)
    partition_idx: usize,
    /// Chunks of data belonging to this partition (may have multiple spills)
    chunks: Vec<SpillChunk>,
    /// Current state of the partition
    state: PartitionState,
    /// I/O state for async operations
    io_state: Arc<AtomicSpillIOState>,
    /// Completed I/O read buffer held until `parse_partition_chunk` consumes it
    read_buffer: Arc<RwLock<Option<Arc<Buffer>>>>,
    /// Length of data in read buffer
    buffer_len: Arc<AtomicUsize>,
    /// Rows of this partition in the order of its chunks (populated after loading)
    rows: RowArena,
    /// Finds the entries of a hash (built after loading)
    index: BucketIndex,
    /// Current chunk being loaded (for multi-chunk reads)
    current_chunk_idx: usize,
    /// The heap memory of the rows and the index of this partition while it is loaded
    resident_mem: usize,
    /// Which entries have been matched (for FULL OUTER JOIN). Each load parses
    /// the chunks in the same order, so the bits stay valid after a reload.
    matched: MatchedBits,
    /// Partial entry bytes spanning chunk boundaries
    partial_entry: Vec<u8>,
    /// Parsed entries for validation
    parsed_entries: usize,
}

impl SpilledPartition {
    fn new(partition_idx: usize) -> Self {
        Self {
            partition_idx,
            chunks: vec![],
            state: PartitionState::OnDisk,
            io_state: Arc::new(AtomicSpillIOState::new(SpillIOState::None)),
            read_buffer: Arc::new(RwLock::new(None)),
            buffer_len: Arc::new(atomic::AtomicUsize::new(0)),
            rows: RowArena::default(),
            index: BucketIndex::default(),
            current_chunk_idx: 0,
            resident_mem: 0,
            matched: MatchedBits::default(),
            partial_entry: vec![],
            parsed_entries: 0,
        }
    }

    /// Add a new chunk of data to this partition
    fn add_chunk(&mut self, file_offset: u64, size_bytes: usize, num_entries: usize) -> Result<()> {
        self.chunks.try_push(SpillChunk {
            file_offset,
            size_bytes,
            num_entries,
        })?;
        Ok(())
    }

    /// Get total size in bytes across all chunks
    fn total_size_bytes(&self) -> usize {
        self.chunks.iter().map(|c| c.size_bytes).sum()
    }

    /// Get total number of entries across all chunks
    fn total_num_entries(&self) -> usize {
        self.chunks.iter().map(|c| c.num_entries).sum()
    }

    fn buffer_len(&self) -> usize {
        self.buffer_len.load(atomic::Ordering::Acquire)
    }

    /// Check if partition is ready for probing
    pub const fn is_loaded(&self) -> bool {
        matches!(
            self.state,
            PartitionState::Loaded | PartitionState::InMemory
        )
    }

    /// Drop the loaded entries so that the next load reads every chunk from disk.
    /// Returns the resident memory that was freed.
    fn unload(&mut self) -> usize {
        let freed = self.resident_mem;
        self.rows = RowArena::default();
        self.index = BucketIndex::default();
        self.state = PartitionState::OnDisk;
        self.resident_mem = 0;
        self.current_chunk_idx = 0;
        self.buffer_len.store(0, atomic::Ordering::Release);
        *self.read_buffer.write() = None;
        self.partial_entry.clear();
        self.parsed_entries = 0;
        self.io_state.set(SpillIOState::None);
        freed
    }

    /// Check if there are more chunks to load
    const fn has_more_chunks(&self) -> bool {
        self.current_chunk_idx < self.chunks.len()
    }

    /// Get the current chunk to load, if any
    fn current_chunk(&self) -> Option<&SpillChunk> {
        self.chunks.get(self.current_chunk_idx)
    }

    /// Start to read the current chunk from `file` into `read_buffer`.
    fn read_current_chunk(&self, file: &Arc<dyn File>) -> Result<Completion> {
        let chunk = self.current_chunk().expect("chunk to read must exist");
        self.io_state.set(SpillIOState::WaitingForRead);
        let io_state = self.io_state.clone();
        let buffer_len = self.buffer_len.clone();
        let read_buffer_ref = self.read_buffer.clone();
        let read_complete =
            Box::new(
                move |res: Result<(Arc<Buffer>, i32), CompletionError>| match res {
                    Ok((buf, bytes_read)) => {
                        tracing::trace!(
                            "Completed read of spilled partition chunk: bytes_read={}",
                            bytes_read
                        );
                        *read_buffer_ref.write() = Some(buf);
                        buffer_len.store(bytes_read as usize, atomic::Ordering::Release);
                        io_state.set(SpillIOState::ReadComplete);
                        None
                    }
                    Err(e) => {
                        mark_unlikely();
                        tracing::error!("Error reading spilled partition chunk: {e:?}");
                        io_state.set(SpillIOState::Error);
                        None
                    }
                },
            );
        let read_buffer = Arc::new(Buffer::new_temporary(chunk.size_bytes));
        file.pread(
            chunk.file_offset,
            Completion::new_read_boxed(read_buffer, read_complete),
        )
    }
}

/// Configuration for the hash table.
#[derive(Debug, Clone)]
pub struct HashTableConfig {
    /// Maximum memory budget in bytes.
    pub mem_budget: usize,
    /// Collation sequences for each join key. Their count is the number of keys.
    pub collations: Vec<CollationSeq>,
    /// Only spill to a file when != TempStore::Memory
    pub temp_store: crate::TempStore,
    /// Whether to track which entries have been matched during probing (for FULL OUTER JOIN).
    pub track_matched: bool,
    /// Optional override for the number of partitions (must be power of two).
    pub partition_count: Option<usize>,
}

impl Default for HashTableConfig {
    fn default() -> Self {
        Self {
            mem_budget: DEFAULT_MEM_BUDGET,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            partition_count: None,
        }
    }
}

/// Partition buffers and the temp file of one side of a spilled hash table.
/// The build side and the probe side of a grace hash join each have one.
struct SpillState {
    /// In-memory partition buffers for grace hash join.
    /// When spilling is triggered, rows are partitioned by hash before writing.
    partition_buffers: Vec<RowArena>,
    /// The index that the rows of a buffer get if they stay in memory.
    buffer_index: BufferIndex,
    /// Row byte layout stored in `partition_buffers`, `partitions`, and
    /// `temp_file`.
    row_format: RowFormat,
    /// The sum of [Self::buffer_mem] over all buffers. It is kept up to date, so
    /// that an insert over the budget does not add it up over all partitions.
    buffers_mem: usize,
    /// The sum of the row bytes of all buffers. It is kept up to date for the
    /// same reason as `buffers_mem`.
    buffered_row_bytes: usize,
    /// Spilled partitions metadata, tracks what's on disk
    partitions: Vec<SpilledPartition>,
    /// Maps logical partition index -> index in `partitions` for O(1) lookup.
    partition_slots: Vec<Option<usize>>,
    /// Current file offset for next spill write
    next_spill_offset: u64,
    /// Temporary file for spilled data.
    temp_file: TempFile,
    /// Partitioning strategy for this spill.
    partitioning: Partitioning,
    /// DISTINCT only, empty otherwise: where the key with each hash is. Equal keys
    /// have equal hashes, so a new key needs no disk read and a duplicate of a key
    /// on disk needs to read only that one key, not its whole partition. The maps
    /// keep an entry for each key, also for the keys on disk, so their memory,
    /// which the budget counts, is the least memory that a spilled DISTINCT takes.
    distinct_key_places: Vec<HashMap<u64, PackedDistinctKeyPlace>>,
    distinct_key_read: Option<DistinctKeyRead>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DistinctKeyPlace {
    /// The key is in the partition buffer, at `index` when the packed place
    /// has room for the index.
    InBuffer {
        index: Option<usize>,
    },
    OnDisk {
        offset: u64,
        len: usize,
    },
    OnDiskWithoutOffset,
    SharedByDifferentKeys,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PackedDistinctKeyPlace(u64);

impl PackedDistinctKeyPlace {
    const LEN_BITS: u32 = 24;
    const IN_BUFFER: u64 = u64::MAX;
    const SHARED_BY_DIFFERENT_KEYS: u64 = u64::MAX - 1;
    const ON_DISK_WITHOUT_OFFSET: u64 = u64::MAX - 2;
    /// The packed place of a key at index 0 of the buffer. A key at index i
    /// is at this value plus i, below the three values above. A key on disk
    /// has an offset below 2^40 - 1, so its packed place is below this value.
    const IN_BUFFER_AT_INDEX_0: u64 = u64::MAX - ((1 << Self::LEN_BITS) - 1);

    fn new(place: DistinctKeyPlace) -> Self {
        match place {
            DistinctKeyPlace::InBuffer { index: Some(index) }
                if (index as u64) < Self::ON_DISK_WITHOUT_OFFSET - Self::IN_BUFFER_AT_INDEX_0 =>
            {
                Self(Self::IN_BUFFER_AT_INDEX_0 + index as u64)
            }
            DistinctKeyPlace::InBuffer { .. } => Self(Self::IN_BUFFER),
            DistinctKeyPlace::SharedByDifferentKeys => Self(Self::SHARED_BY_DIFFERENT_KEYS),
            DistinctKeyPlace::OnDiskWithoutOffset => Self(Self::ON_DISK_WITHOUT_OFFSET),
            DistinctKeyPlace::OnDisk { offset, len } => {
                let offset_limit = (1u64 << (u64::BITS - Self::LEN_BITS)) - 1;
                let len_limit = 1u64 << Self::LEN_BITS;
                if offset < offset_limit && (len as u64) < len_limit {
                    Self((offset << Self::LEN_BITS) | len as u64)
                } else {
                    Self(Self::ON_DISK_WITHOUT_OFFSET)
                }
            }
        }
    }

    fn get(self) -> DistinctKeyPlace {
        match self.0 {
            Self::IN_BUFFER => DistinctKeyPlace::InBuffer { index: None },
            Self::SHARED_BY_DIFFERENT_KEYS => DistinctKeyPlace::SharedByDifferentKeys,
            Self::ON_DISK_WITHOUT_OFFSET => DistinctKeyPlace::OnDiskWithoutOffset,
            packed if packed >= Self::IN_BUFFER_AT_INDEX_0 => DistinctKeyPlace::InBuffer {
                index: Some((packed - Self::IN_BUFFER_AT_INDEX_0) as usize),
            },
            packed => DistinctKeyPlace::OnDisk {
                offset: packed >> Self::LEN_BITS,
                len: (packed & ((1u64 << Self::LEN_BITS) - 1)) as usize,
            },
        }
    }
}

struct DistinctKeyRead {
    offset: u64,
    io_state: Arc<AtomicSpillIOState>,
    bytes: Arc<RwLock<Vec<u8>>>,
}

impl SpillState {
    fn new(
        io: &Arc<dyn IO>,
        temp_store: crate::TempStore,
        partitioning: Partitioning,
        buffer_index: BufferIndex,
        row_format: RowFormat,
    ) -> Result<Self> {
        Ok(SpillState {
            partition_buffers: (0..partitioning.count)
                .map(|_| RowArena::default())
                .try_collect()?,
            buffer_index,
            row_format,
            buffers_mem: 0,
            buffered_row_bytes: 0,
            partitions: vec![],
            partition_slots: try_vec![None; partitioning.count]?,
            next_spill_offset: 0,
            temp_file: TempFile::with_temp_store(io, temp_store)?,
            partitioning,
            distinct_key_places: (0..partitioning.count)
                .map(|_| HashMap::default())
                .try_collect()?,
            distinct_key_read: None,
        })
    }

    #[inline]
    fn find_partition_mut(&mut self, logical_idx: usize) -> Option<&mut SpilledPartition> {
        let slot = (*self.partition_slots.get(logical_idx)?)?;
        Some(&mut self.partitions[slot])
    }

    #[inline]
    fn find_partition(&self, logical_idx: usize) -> Option<&SpilledPartition> {
        let slot = (*self.partition_slots.get(logical_idx)?)?;
        Some(&self.partitions[slot])
    }

    /// The memory that the budget counts for buffer `partition_idx`: its rows
    /// and the index that they get if they stay in memory.
    fn buffer_mem(&self, partition_idx: usize) -> usize {
        let rows = &self.partition_buffers[partition_idx];
        rows.mem_used() + self.buffer_index.heap_mem(rows.len())
    }

    /// Baseline heap memory of one open partition buffer per partition (its
    /// first chunk, initial spans, and initial chunk list). When the remaining
    /// budget for partition buffers is smaller than this, single-partition
    /// spills never drop `buffers_mem` below budget, so buffers are flushed
    /// together in batches instead.
    fn min_active_buffers_mem(&self) -> usize {
        const FIRST_BUFFER_MEM: usize = ROW_INITIAL_CHUNK_BYTES
            + ROW_INITIAL_SPANS_CAP * std::mem::size_of::<RowSpan>()
            + 4 * std::mem::size_of::<Vec<u8>>();

        self.partitioning.count * FIRST_BUFFER_MEM
    }

    /// The fewest bytes of rows that a buffer holds for its spill to be worth a
    /// write when the buffers take `mem_budget`: a first chunk, or the share of
    /// the budget of one partition if that is less. A spill of fewer rows frees
    /// little memory, because the next row of the partition allocates the first
    /// chunk and the spans again.
    fn min_spill_bytes(&self, mem_budget: usize) -> usize {
        (mem_budget / self.partitioning.count).min(ROW_INITIAL_CHUNK_BYTES)
    }

    /// The buffers to write in one batch when one first chunk per partition does
    /// not fit in `mem_budget` (see [Self::min_active_buffers_mem]). Then a spill
    /// of one buffer cannot bring the buffers under the budget, so they wait
    /// until they hold [Self::min_spill_bytes] per partition on average, or
    /// until `push_mem`, the memory that the push of the new row adds, is at
    /// least [LARGE_PUSH_MEM]. Until then this returns no buffers, and the row
    /// goes over the budget.
    ///
    /// The batch takes each buffer that holds [Self::min_spill_bytes]. Before a
    /// large allocation, it also takes the buffers that hold half of that, so
    /// that it frees more memory.
    fn batch_to_spill(&self, mem_budget: usize, push_mem: usize) -> Result<Vec<usize>> {
        let min_bytes = self.min_spill_bytes(mem_budget);
        let large_push = push_mem >= LARGE_PUSH_MEM;
        if !large_push && self.buffered_row_bytes < self.partitioning.count * min_bytes {
            return Ok(vec![]);
        }
        let spill_threshold = if large_push { min_bytes / 2 } else { min_bytes };
        let partitions = (0..self.partitioning.count)
            .filter(|&partition_idx| {
                let rows = &self.partition_buffers[partition_idx];
                !rows.is_empty() && rows.holds_at_least(spill_threshold)
            })
            .try_collect()?;
        Ok(partitions)
    }

    /// The memory that adding a row of `len` bytes to buffer `partition_idx`
    /// adds to [Self::buffer_mem]. Buffers go to disk when the table passes
    /// its budget, so their spans always double.
    fn buffer_push_mem(&self, partition_idx: usize, len: usize) -> usize {
        let rows = &self.partition_buffers[partition_idx];
        rows.push_mem(len, usize::MAX) + self.buffer_index.next_row_mem(rows.len())
    }

    /// Adds a join `row` to buffer `partition_idx` and returns the memory that
    /// [Self::buffer_mem] grew by.
    fn push_join_to_buffer<K: AsValueRef, P: AsValueRef>(
        &mut self,
        partition_idx: usize,
        row: &NewJoinRow<K, P>,
    ) -> Result<usize> {
        turso_debug_assert!(self.row_format == RowFormat::Join);
        let num_rows = self.partition_buffers[partition_idx].len();
        let rows_mem = self.partition_buffers[partition_idx].push_join_row(row, usize::MAX)?;
        let mem = rows_mem + self.buffer_index.next_row_mem(num_rows);
        self.buffers_mem += mem;
        self.buffered_row_bytes += row.len();
        Ok(mem)
    }

    /// Adds a key-only DISTINCT `row` to buffer `partition_idx` and returns the
    /// memory that [Self::buffer_mem] grew by.
    fn push_distinct_to_buffer<K: AsValueRef>(
        &mut self,
        partition_idx: usize,
        row: &NewDistinctRow<K>,
    ) -> Result<usize> {
        turso_debug_assert!(self.row_format == RowFormat::Distinct);
        let num_rows = self.partition_buffers[partition_idx].len();
        let rows_mem = self.partition_buffers[partition_idx].push_distinct_row(row, usize::MAX)?;
        let mem = rows_mem + self.buffer_index.next_row_mem(num_rows);
        self.buffers_mem += mem;
        self.buffered_row_bytes += row.len();
        Ok(mem)
    }

    /// Records where the DISTINCT key with `hash` is, and returns the memory
    /// that the map of the partition grew by.
    fn set_distinct_key_place(
        &mut self,
        partition_idx: usize,
        hash: u64,
        place: DistinctKeyPlace,
    ) -> Result<usize> {
        let places = &mut self.distinct_key_places[partition_idx];
        let mem_before = hash_map_heap_mem(places);
        places.try_insert(hash, PackedDistinctKeyPlace::new(place))?;
        Ok(hash_map_heap_mem(places) - mem_before)
    }

    /// Write the buffers of the given partitions to the temp file in one I/O operation,
    /// add one chunk to each partition that had entries, and clear their buffers.
    /// Calls `on_chunk` for each partition after its new chunk is added.
    /// Returns the pending write and the memory that the cleared buffers used.
    fn spill(
        &mut self,
        partition_indices: &[usize],
        mut on_chunk: impl FnMut(&SpilledPartition),
    ) -> Result<Option<(Completion, usize)>> {
        struct PartitionMeta {
            idx: usize,
            num_entries: usize,
            data_size: usize,
            row_bytes: usize,
            mem_freed: usize,
        }

        // Calculate the sizes first, so that the I/O buffer is allocated once.
        let mut metas = Vec::try_with_capacity_ext(partition_indices.len())?;
        let mut total_size = 0usize;
        for &partition_idx in partition_indices {
            let rows = &self.partition_buffers[partition_idx];
            if rows.is_empty() {
                continue;
            }
            let mut partition_size = rows.row_bytes;
            for position in 0..rows.len() {
                partition_size += varint_len(rows.row_bytes(position).len() as u64);
            }
            metas.try_push(PartitionMeta {
                idx: partition_idx,
                num_entries: rows.len(),
                data_size: partition_size,
                row_bytes: rows.row_bytes,
                mem_freed: self.buffer_mem(partition_idx),
            })?;
            total_size += partition_size;
        }

        if metas.is_empty() {
            return Ok(None);
        }

        // Write all partitions into a single I/O buffer. A row is stored as the
        // same bytes in memory and on disk, so it is copied without encoding. The
        // buffer has room for all rows, so it is not first filled with zeros.
        let mut data = std::vec::Vec::new();
        data.try_reserve_exact(total_size)?;
        let base_file_offset = self.next_spill_offset;
        let mut total_mem_freed = 0usize;
        let mut io_states = Vec::try_with_capacity_ext(metas.len())?;

        for meta in &metas {
            let file_offset = base_file_offset + data.len() as u64;
            let rows = &self.partition_buffers[meta.idx];
            for position in 0..rows.len() {
                let row = rows.row_bytes(position);
                write_varint_to_vec(row.len() as u64, &mut data);
                record_distinct_key_on_disk(
                    &mut self.distinct_key_places[meta.idx],
                    rows.hash(position),
                    base_file_offset + data.len() as u64,
                    row.len(),
                );
                data.extend_from_slice(row);
            }

            // A spilled partition takes new rows slowly, and the budget no longer
            // counts the memory of its buffer, so the memory is freed.
            self.partition_buffers[meta.idx] = RowArena::default();
            self.buffers_mem -= meta.mem_freed;
            self.buffered_row_bytes -= meta.row_bytes;
            total_mem_freed += meta.mem_freed;

            let partition = match self.partition_slots[meta.idx] {
                Some(slot) => &mut self.partitions[slot],
                None => self.push_partition(SpilledPartition::new(meta.idx))?,
            };
            if partition.state == PartitionState::Loaded {
                partition.unload();
            }

            if unlikely(matches!(partition.io_state.get(), SpillIOState::Error)) {
                return Err(LimboError::InternalError("hash spill I/O failure".into()));
            }

            partition.add_chunk(file_offset, meta.data_size, meta.num_entries)?;
            on_chunk(partition);
            partition.io_state.set(SpillIOState::WaitingForWrite);
            io_states.try_push(partition.io_state.clone())?;
        }

        turso_assert!(data.len() == total_size, "serialized size mismatch");

        let write_complete = Box::new(move |res: Result<i32, crate::CompletionError>| match res {
            Ok(_) => {
                tracing::trace!("Successfully wrote {} spilled partitions", io_states.len());
                for io_state in &io_states {
                    io_state.set(SpillIOState::WriteComplete);
                }
            }
            Err(e) => {
                tracing::error!("Error writing spilled partitions to disk: {e:?}");
                for io_state in &io_states {
                    io_state.set(SpillIOState::Error);
                }
            }
        });
        let completion = Completion::new_write_boxed(write_complete);
        let completion = self.temp_file.file.pwrite(
            base_file_offset,
            Arc::new(Buffer::new(data)),
            completion,
        )?;

        self.next_spill_offset += total_size as u64;
        Ok(Some((completion, total_mem_freed)))
    }

    fn push_partition(&mut self, partition: SpilledPartition) -> Result<&mut SpilledPartition> {
        let logical_idx = partition.partition_idx;
        let slot = self.partitions.len();
        self.partitions.try_push(partition)?;
        self.partition_slots[logical_idx] = Some(slot);
        Ok(&mut self.partitions[slot])
    }
}

/// Probe-side buffering/spilling state for grace hash join.
/// Uses the same partitioning as the build side, so partition indices correspond,
/// and a separate temp file.
struct ProbeSpillState {
    spill: SpillState,
    /// Memory budget for probe-side buffers, which `spill.buffers_mem` counts.
    mem_budget: usize,
}

/// State for grace hash join partition-by-partition processing.
/// The VDBE drives the loop; this tracks partition iteration and probe chunk loading.
struct GraceState {
    /// Current probe rows loaded from disk (one chunk at a time).
    probe_rows: RowArena,
    /// Cursor into probe_rows.
    probe_row_cursor: usize,
    /// Ordered list of partition indices to process (only spilled ones).
    partitions_to_process: Vec<usize>,
    /// Index into partitions_to_process.
    partition_list_idx: usize,
    /// Current load state for the active grace partition.
    load_state: GracePartitionLoadState,
}

impl GraceState {
    fn current_partition_idx(&self) -> Option<usize> {
        self.partitions_to_process
            .get(self.partition_list_idx)
            .copied()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GracePartitionLoadState {
    NeedBuildLoad,
    NeedProbeLoad,
    Ready,
}

/// HashTable is the build-side data structure used for hash joins and DISTINCT. It behaves like a
/// standard in-memory hash table until a configurable memory budget is exceeded, at
/// which point it transparently switches to a grace-hash-join style layout and spills
/// partitions to disk.
///
/// # Overview
///
/// The table is keyed by an N-column join key. Keys are hashed using a stable
/// rapidhash hasher that is aware of SQLite-style collations for text values.
/// Each row is stored as bytes:
///
/// - the precomputed hash value,
/// - for a join, the rowid of the build-side row, used later to SeekRowid into the build
///   table, and
/// - a record of the key values and, for a join, a record of the payload values, both in
///   the SQLite record format. See [HashRow] and [RowFormat].
///
/// The rows are kept in one `RowArena` in insertion order, and a spill writes the same bytes to
/// disk. For a join, a bucket index built at the end of the build finds the rows of a hash; for
/// DISTINCT, a [DistinctIndex] finds them while rows are added, and after a spill, a map from
/// each hash to the place of its key. Key records with equal bytes are equal.
/// Other key records are compared value by value, with the same collation-aware comparison
/// that was used when hashing.
pub struct HashTable {
    /// Rows of the table while it has not spilled, in insertion order.
    rows: RowArena,
    /// Finds the entries of a hash for a join probe. `finalize_build` builds it.
    index: BucketIndex,
    /// Finds an entry by key for DISTINCT while entries are added.
    distinct_index: DistinctIndex,
    /// Number of entries in the table.
    num_entries: usize,
    /// The heap memory that the budget counts: the rows and their index (for a
    /// join, the index that `finalize_build` builds for them), the partition
    /// buffers, and the maps of a spilled DISTINCT. Loaded partitions count
    /// their memory in their `resident_mem` instead.
    mem_used: usize,
    /// Memory budget in bytes.
    mem_budget: usize,
    /// Collation sequences for each join key.
    collations: Vec<CollationSeq>,
    /// Current state of the hash table.
    state: HashTableState,
    /// IO object for disk operations.
    io: Arc<dyn IO>,
    /// Remaining slot range in the current bucket for `next_match`.
    probe_slots: Range<usize>,
    /// Position of the entry of the last match, for `mark_current_matched`.
    probe_matched_entry: Option<usize>,
    /// Direct span of the last matched row, for borrowing its key bytes in
    /// `next_match`.
    probe_matched_span: RowSpan,
    /// Cached hash of current probe keys (to avoid recomputing)
    current_probe_hash: Option<u64>,
    /// Partitions and spill file of the build side, set when the table first
    /// spills.
    spill_state: Option<SpillState>,
    /// Index of current spilled partition being probed
    current_spill_partition_idx: usize,
    /// LRU of resident spilled partitions to cap memory for DISTINCT, grace,
    /// and unmatched-scan partition loads.
    loaded_partitions_lru: RefCell<VecDeque<usize>>,
    /// Temp storage mode (memory vs file) for spilled data
    temp_store: crate::TempStore,
    /// Whether to track matched entries (for outer joins).
    track_matched: bool,
    /// Matched bits for `rows` (for outer joins).
    matched: MatchedBits,
    /// Position of the next entry to check when iterating unmatched entries.
    unmatched_scan_entry: usize,
    /// Partition index for iterating unmatched entries in spilled mode.
    unmatched_scan_partition: usize,
    /// Optional override for partition count selection
    partition_count_override: Option<usize>,
    /// Probe-side spill state for grace hash join.
    probe_spill_state: Option<ProbeSpillState>,
    /// Grace processing state machine.
    grace_state: Option<GraceState>,
}

crate::assert::assert_send!(HashTable);

enum SpillAction {
    AlreadyLoaded,
    ParseChunk {
        partition_idx: usize,
    },
    WaitingForIO,
    NoChunks,
    /// A chunk read was started.
    Read(Completion),
    Restart,
}

enum GraceProbeChunkAction {
    WaitingForIO,
    ParseChunk {
        partition_idx: usize,
    },
    /// A chunk read was started.
    Read(Completion),
    Restart,
    NoMoreChunks,
}

enum ParseChunkResult {
    MoreChunks,
    Done { resident_mem: usize },
}

impl HashTable {
    /// Create a new hash table.
    pub fn new(config: HashTableConfig, io: Arc<dyn IO>) -> Result<Self> {
        if !config
            .collations
            .iter()
            .all(|collation| collation.can_hash())
        {
            // The planner does not hash values of such a collation.
            return Err(LimboError::InternalError(
                "custom collations are not supported by hash tables".to_string(),
            ));
        }
        Ok(Self {
            rows: RowArena::default(),
            index: BucketIndex::default(),
            distinct_index: DistinctIndex::default(),
            num_entries: 0,
            mem_used: 0,
            mem_budget: config.mem_budget,
            collations: config.collations,
            state: HashTableState::Building,
            io,
            probe_slots: 0..0,
            probe_matched_entry: None,
            probe_matched_span: RowSpan::default(),
            current_probe_hash: None,
            spill_state: None,
            current_spill_partition_idx: 0,
            loaded_partitions_lru: VecDeque::new().into(),
            temp_store: config.temp_store,
            track_matched: config.track_matched,
            matched: MatchedBits::default(),
            unmatched_scan_entry: 0,
            unmatched_scan_partition: 0,
            partition_count_override: config.partition_count,
            probe_spill_state: None,
            grace_state: None,
        })
    }

    /// Get the current state of the hash table.
    fn get_state(&self) -> &HashTableState {
        &self.state
    }

    /// Based on average entry size and number of entries,
    /// determine the number of partitions to use for spilling.
    fn choose_partition_count(&self, entry_size: usize) -> usize {
        if let Some(count) = self.partition_count_override {
            turso_assert!(
                count.is_power_of_two(),
                "partition count override must be a power of two"
            );
            return count;
        }

        let avg_entry_size = if self.num_entries > 0 {
            (self.mem_used / self.num_entries).max(entry_size)
        } else {
            entry_size.max(1)
        };
        let target_partition_bytes = (self.mem_budget / 2).max(avg_entry_size);
        let target_entries_per_partition = (target_partition_bytes / avg_entry_size).max(1);
        let estimated_total_entries = self.num_entries.saturating_add(1);
        let mut partitions = estimated_total_entries.div_ceil(target_entries_per_partition);
        partitions = partitions.clamp(MIN_PARTITIONS, MAX_PARTITIONS);
        partitions.next_power_of_two()
    }

    /// The partition that holds the rows with `hash`, a hash from
    /// [Self::hash_keys]. Panics if the table has not spilled.
    #[inline]
    pub fn partition_index(&self, hash: u64) -> usize {
        let spill_state = self.spill_state.as_ref().expect("spill state must exist");
        spill_state.partitioning.index(hash)
    }

    fn record_probe_call(&mut self, metrics: Option<&mut HashJoinMetrics>) {
        if let Some(metrics) = metrics {
            metrics.probe_calls = metrics.probe_calls.saturating_add(1);
        }
    }

    /// Insert a row into the hash table; may yield `IOResult::IO` when spilling.
    /// After an I/O, the caller re-enters with the same row.
    #[inline]
    pub fn insert<K: AsValueRef, P: AsValueRef>(
        &mut self,
        key_values: &[K],
        rowid: i64,
        payload_values: &[P],
        metrics: Option<&mut HashJoinMetrics>,
    ) -> IOResultOr<()> {
        turso_assert!(
            matches!(
                self.state,
                HashTableState::Building | HashTableState::Spilled
            ),
            "Cannot insert into hash table in unexpected state",
            { "state": format!("{:?}", self.state) }
        );

        // A NULL key matches no probe row. An outer join keeps the row, because
        // it returns the build rows without a match.
        if unlikely(!self.track_matched && has_null_key(key_values)) {
            return Ok(IOResult::Done(()));
        }

        let hash = hash_join_key(key_values, &self.collations);
        let row = NewJoinRow::new(hash, rowid, key_values, payload_values)?;
        let num_rows = self.rows.len();
        let index_mem = BucketIndex::next_row_mem(num_rows);
        let mem_remaining = self.mem_budget.saturating_sub(self.mem_used);
        let rows_mem_left = mem_remaining.saturating_sub(index_mem);

        if unlikely(
            self.spill_state.is_some()
                || self.rows.push_mem(row.len(), rows_mem_left) + index_mem > mem_remaining,
        ) {
            return self.insert_spilled(hash, &row, metrics);
        }

        let mem = self.rows.push_join_row(&row, rows_mem_left)? + index_mem;
        self.record_inserted_row(mem);

        Ok(IOResult::Done(()))
    }

    #[cold]
    #[inline(never)]
    fn insert_spilled<K: AsValueRef, P: AsValueRef>(
        &mut self,
        hash: u64,
        row: &NewJoinRow<K, P>,
        metrics: Option<&mut HashJoinMetrics>,
    ) -> IOResultOr<()> {
        if self.spill_state.is_none() {
            tracing::debug!(
                "Hash table memory budget exceeded (used: {}, budget: {}), spilling to disk",
                self.mem_used,
                self.mem_budget
            );
            self.init_spill_state(row.len(), BufferIndex::Buckets, RowFormat::Join)?;
        }
        let partition_idx = self.partition_index(hash);
        let spill_state = self.spill_state.as_ref().expect("spill state exists");
        let row_mem = spill_state.buffer_push_mem(partition_idx, row.len());
        if let Some(c) = self.spill_partitions_for_entry(row_mem, metrics)? {
            return_if_io!(check_completion_io(c));
        }

        let spill_state = self.spill_state.as_mut().expect("spill state exists");
        let mem = spill_state.push_join_to_buffer(partition_idx, row)?;
        self.record_inserted_row(mem);
        Ok(IOResult::Done(()))
    }

    /// Insert keys if not already present (NULL equals NULL). Returns `true` if inserted.
    pub fn insert_distinct<V: AsValueRef>(
        &mut self,
        key_refs: &[V],
        metrics: Option<&mut HashJoinMetrics>,
    ) -> IOResultOr<bool> {
        turso_assert!(
            self.state == HashTableState::Building || self.state == HashTableState::Spilled,
            "Cannot insert_distinct into hash table in unexpected state",
            { "state": format!("{:?}", self.state) }
        );

        let hash = hash_join_key(key_refs, &self.collations);
        if unlikely(self.spill_state.is_some()) {
            return self.insert_distinct_spilled(hash, key_refs, metrics);
        }

        match self.distinct_index.try_insert(
            &mut self.rows,
            hash,
            key_refs,
            &self.collations,
            self.mem_budget.saturating_sub(self.mem_used),
        )? {
            DistinctInsertOutcome::Duplicate => Ok(IOResult::Done(false)),
            DistinctInsertOutcome::Inserted(mem) => {
                self.record_inserted_row(mem);
                Ok(IOResult::Done(true))
            }
            DistinctInsertOutcome::NeedsSpill(row_len) => {
                self.spill_and_insert_distinct(hash, key_refs, row_len, metrics)
            }
        }
    }

    #[cold]
    #[inline(never)]
    fn spill_and_insert_distinct<V: AsValueRef>(
        &mut self,
        hash: u64,
        key_refs: &[V],
        row_len: usize,
        metrics: Option<&mut HashJoinMetrics>,
    ) -> IOResultOr<bool> {
        // A spilled DISTINCT finds its keys with `distinct_key_places`.
        self.init_spill_state(row_len, BufferIndex::None, RowFormat::Distinct)?;
        self.record_distinct_key_places()?;
        self.insert_distinct_spilled(hash, key_refs, metrics)
    }

    /// Starts to spill: moves the rows to partition buffers, whose rows get
    /// `buffer_index` if they stay in memory. `row_len` is the length of the
    /// row that did not fit.
    fn init_spill_state(
        &mut self,
        row_len: usize,
        buffer_index: BufferIndex,
        row_format: RowFormat,
    ) -> Result<()> {
        let partition_count = self.choose_partition_count(row_len);
        let partitioning = Partitioning::new(partition_count);
        self.spill_state = Some(SpillState::new(
            &self.io,
            self.temp_store,
            partitioning,
            buffer_index,
            row_format,
        )?);
        self.redistribute_to_partitions()?;
        self.state = HashTableState::Spilled;
        Ok(())
    }

    #[cold]
    #[inline(never)]
    fn insert_distinct_spilled<V: AsValueRef>(
        &mut self,
        hash: u64,
        key_refs: &[V],
        mut metrics: Option<&mut HashJoinMetrics>,
    ) -> IOResultOr<bool> {
        let partition_idx = self.partition_index(hash);
        let place = self
            .spill_state
            .as_ref()
            .expect("spill state exists")
            .distinct_key_places[partition_idx]
            .get(&hash)
            .map(|place| place.get());

        // Each row of a partition buffer has the place InBuffer or
        // SharedByDifferentKeys, so with no place or a place on disk, the
        // buffer has no key with this hash and the check reads none of its rows.
        let has_dup = match place {
            None => {
                turso_debug_assert!(
                    !self.buffer_has_hash(partition_idx, hash),
                    "a buffered DISTINCT key has a place in the buffer"
                );
                false
            }
            Some(DistinctKeyPlace::InBuffer { index: Some(idx) }) => {
                let spill_state = self.spill_state.as_ref().expect("spill state exists");
                let buffer = &spill_state.partition_buffers[partition_idx];
                turso_debug_assert!(
                    buffer.hash(idx) == hash,
                    "the place of a buffered DISTINCT key points to a row with its hash"
                );
                key_record_equals_values(
                    buffer.distinct_keys(idx),
                    key_refs,
                    &self.collations,
                    NullKeys::EqualEachOther,
                )?
            }
            Some(DistinctKeyPlace::InBuffer { index: None }) => {
                self.buffer_has_distinct_key(partition_idx, hash, key_refs)?
            }
            Some(DistinctKeyPlace::OnDisk { offset, len }) => {
                turso_debug_assert!(
                    !self.buffer_has_hash(partition_idx, hash),
                    "a buffered DISTINCT key has a place in the buffer"
                );
                return_if_io!(self.spilled_key_equals(
                    offset,
                    len,
                    key_refs,
                    metrics.as_deref_mut()
                ))
            }
            Some(DistinctKeyPlace::OnDiskWithoutOffset) => {
                turso_debug_assert!(
                    !self.buffer_has_hash(partition_idx, hash),
                    "a buffered DISTINCT key has a place in the buffer"
                );
                return_if_io!(self.spilled_partition_has_key(
                    partition_idx,
                    hash,
                    key_refs,
                    metrics.as_deref_mut()
                ))
            }
            Some(DistinctKeyPlace::SharedByDifferentKeys) => {
                self.buffer_has_distinct_key(partition_idx, hash, key_refs)?
                    || return_if_io!(self.spilled_partition_has_key(
                        partition_idx,
                        hash,
                        key_refs,
                        metrics.as_deref_mut()
                    ))
            }
        };
        if has_dup {
            return Ok(IOResult::Done(false));
        }

        let new_row = NewDistinctRow::new(hash, key_refs)?;
        let spill_state = self.spill_state.as_ref().expect("spill state exists");
        // A new hash takes an entry in the map of places, which grows when
        // full.
        let places_mem = if place.is_none() {
            hash_map_growth_mem(&spill_state.distinct_key_places[partition_idx])
        } else {
            0
        };
        let row_mem = spill_state.buffer_push_mem(partition_idx, new_row.len()) + places_mem;

        if let Some(c) = self.spill_partitions_for_entry(row_mem, metrics)? {
            return_if_io!(check_completion_io(c));
        }

        let mem = {
            let spill_state = self.spill_state.as_mut().expect("spill state exists");
            let entry_idx = spill_state.partition_buffers[partition_idx].len();
            let rows_mem = spill_state.push_distinct_to_buffer(partition_idx, &new_row)?;
            let new_place = match place {
                None => DistinctKeyPlace::InBuffer {
                    index: Some(entry_idx),
                },
                Some(_) => DistinctKeyPlace::SharedByDifferentKeys,
            };
            rows_mem + spill_state.set_distinct_key_place(partition_idx, hash, new_place)?
        };
        self.record_inserted_row(mem);
        Ok(IOResult::Done(true))
    }

    #[inline(always)]
    fn record_inserted_row(&mut self, mem: usize) {
        self.num_entries += 1;
        self.mem_used += mem;
    }

    fn spilled_key_equals<V: AsValueRef>(
        &mut self,
        offset: u64,
        len: usize,
        key_refs: &[V],
        metrics: Option<&mut HashJoinMetrics>,
    ) -> IOResultOr<bool> {
        let spill_state = self.spill_state.as_mut().expect("spill state exists");
        let read = match spill_state.distinct_key_read.take() {
            Some(read) if read.offset == offset => read,
            _ => {
                let read = DistinctKeyRead {
                    offset,
                    io_state: Arc::new(AtomicSpillIOState::new(SpillIOState::WaitingForRead)),
                    bytes: Arc::new(RwLock::new(vec![])),
                };
                let io_state = read.io_state.clone();
                let bytes = read.bytes.clone();
                let read_complete = Box::new(
                    move |res: Result<(Arc<Buffer>, i32), CompletionError>| match res {
                        Ok((buf, bytes_read)) => {
                            bytes
                                .write()
                                .extend_from_slice(&buf.as_slice()[..bytes_read as usize]);
                            io_state.set(SpillIOState::ReadComplete);
                            None
                        }
                        Err(e) => {
                            tracing::error!("Error reading spilled DISTINCT key: {e:?}");
                            io_state.set(SpillIOState::Error);
                            None
                        }
                    },
                );
                let completion =
                    Completion::new_read_boxed(Arc::new(Buffer::new_temporary(len)), read_complete);
                let c = spill_state.temp_file.file.pread(offset, completion)?;
                if !c.finished() {
                    spill_state.distinct_key_read = Some(read);
                    io_yield_one!(c);
                }
                read
            }
        };
        match read.io_state.get() {
            SpillIOState::ReadComplete => {}
            SpillIOState::WaitingForRead => {
                spill_state.distinct_key_read = Some(read);
                io_yield_one!(Completion::new_yield());
            }
            SpillIOState::Error => {
                return Err(
                    LimboError::InternalError("hash table spill I/O failure".into()).into(),
                );
            }
            state => unreachable!("unexpected spilled DISTINCT key read state: {state:?}"),
        }
        let bytes = read.bytes.read();

        if unlikely(bytes.len() != len || bytes.len() < DISTINCT_ROW_HEADER_LEN) {
            return Err(LimboError::Corrupt("hash table row: truncated".into()).into());
        }
        if let Some(metrics) = metrics {
            metrics.load_bytes_read = metrics.load_bytes_read.saturating_add(len as u64);
        }

        let equal = key_record_equals_values(
            &bytes[DISTINCT_ROW_HEADER_LEN..],
            key_refs,
            &self.collations,
            NullKeys::EqualEachOther,
        )?;
        Ok(IOResult::Done(equal))
    }

    fn spilled_partition_has_key<V: AsValueRef>(
        &mut self,
        partition_idx: usize,
        hash: u64,
        key_refs: &[V],
        metrics: Option<&mut HashJoinMetrics>,
    ) -> IOResultOr<bool> {
        if !self.is_partition_loaded(partition_idx) {
            return_if_io!(self.load_spilled_partition(partition_idx, metrics));
        }
        let spill_state = self.spill_state.as_ref().expect("spill state exists");
        let Some(partition) = spill_state.find_partition(partition_idx) else {
            return Ok(IOResult::Done(false));
        };

        let found = partition.index.contains_distinct_key(
            &partition.rows,
            hash,
            key_refs,
            &self.collations,
        )?;

        Ok(IOResult::Done(found))
    }

    fn buffer_has_distinct_key<V: AsValueRef>(
        &self,
        partition_idx: usize,
        hash: u64,
        key_refs: &[V],
    ) -> Result<bool> {
        let spill_state = self.spill_state.as_ref().expect("spill state exists");
        let rows = &spill_state.partition_buffers[partition_idx];
        for position in 0..rows.len() {
            if rows.hash(position) == hash
                && key_record_equals_values(
                    rows.distinct_keys(position),
                    key_refs,
                    &self.collations,
                    NullKeys::EqualEachOther,
                )?
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Debug check: whether the partition buffer has a row with this hash.
    fn buffer_has_hash(&self, partition_idx: usize, hash: u64) -> bool {
        let spill_state = self.spill_state.as_ref().expect("spill state exists");
        let rows = &spill_state.partition_buffers[partition_idx];
        (0..rows.len()).any(|position| rows.hash(position) == hash)
    }

    fn record_distinct_key_places(&mut self) -> Result<()> {
        let spill_state = self.spill_state.as_mut().expect("spill state must exist");
        let mut mem = 0;
        for partition_idx in 0..spill_state.partitioning.count {
            for position in 0..spill_state.partition_buffers[partition_idx].len() {
                let hash = spill_state.partition_buffers[partition_idx].hash(position);
                let place = match spill_state.distinct_key_places[partition_idx].get(&hash) {
                    None => DistinctKeyPlace::InBuffer {
                        index: Some(position),
                    },
                    Some(_) => DistinctKeyPlace::SharedByDifferentKeys,
                };
                mem += spill_state.set_distinct_key_place(partition_idx, hash, place)?;
            }
        }
        self.mem_used += mem;
        Ok(())
    }

    /// Clear all entries and reset spill state.
    pub fn clear(&mut self) {
        if self.num_entries != 0 || self.spill_state.is_some() {
            // Spilled partitions go with the spill state. The rows in memory are
            // cleared, and keep a first chunk of the usual size, so that a DISTINCT
            // that runs again, for example in a correlated subquery, does not
            // allocate it again.
            self.spill_state = None;
            self.index = BucketIndex::default();
            self.num_entries = 0;
        }

        self.rows.clear();
        self.distinct_index.clear();
        // The cleared rows and DISTINCT index keep memory for the next run.
        self.mem_used = self.rows.mem_used() + self.distinct_index.mem_used();
        self.matched = MatchedBits::default();
        self.begin_unmatched_scan();
        self.state = HashTableState::Building;
        self.reset_probe_cursor();
        self.current_spill_partition_idx = 0;
        self.loaded_partitions_lru.borrow_mut().clear();
        self.probe_spill_state = None;
        self.grace_state = None;
    }

    /// Redistribute the rows in memory into partition buffers for grace hash join.
    fn redistribute_to_partitions(&mut self) -> Result<()> {
        // The DISTINCT index points into the moved rows, and the rows carry their
        // hashes, so it is freed first, before the buffers and the maps of a
        // spilled DISTINCT take memory.
        self.distinct_index = DistinctIndex::default();
        let rows = std::mem::take(&mut self.rows);
        let spill_state = self.spill_state.as_mut().expect("spill state must exist");
        let partitioning = spill_state.partitioning;
        let row_format = spill_state.row_format;
        spill_state.buffered_row_bytes = rows.row_bytes;
        rows.drain(|hash, bytes| {
            spill_state.partition_buffers[partitioning.index(hash)]
                .push_stored_row(bytes, row_format)?;

            Ok(())
        })?;
        spill_state.buffers_mem = (0..partitioning.count)
            .map(|partition_idx| spill_state.buffer_mem(partition_idx))
            .sum();
        self.mem_used = spill_state.buffers_mem;
        Ok(())
    }

    /// Spill the given build partition buffers to disk in one I/O operation and return
    /// the pending completion.
    fn spill_partitions(
        &mut self,
        partition_indices: &[usize],
        mut metrics: Option<&mut HashJoinMetrics>,
    ) -> Result<Option<Completion>> {
        let spill_state = self.spill_state.as_mut().expect("Spill state must exist");
        let Some((completion, mem_freed)) = spill_state.spill(partition_indices, |partition| {
            if let Some(metrics) = metrics.as_deref_mut() {
                let chunk_size = partition
                    .chunks
                    .last()
                    .expect("chunk was just added")
                    .size_bytes;
                metrics.spill_bytes_written = metrics
                    .spill_bytes_written
                    .saturating_add(chunk_size as u64);
                metrics.spill_chunks = metrics.spill_chunks.saturating_add(1);
                metrics.spill_max_chunks_per_partition = metrics
                    .spill_max_chunks_per_partition
                    .max(partition.chunks.len() as u64);
                metrics.spill_max_partition_bytes = metrics
                    .spill_max_partition_bytes
                    .max(partition.total_size_bytes() as u64);
            }
        })?
        else {
            return Ok(None);
        };
        self.mem_used -= mem_freed;
        Ok(Some(completion))
    }

    /// Spill as many whole partitions as needed to keep the incoming entry within budget.
    /// `push_mem` is the memory that adding the entry takes.
    /// Uses batch spilling to combine multiple partitions into a single I/O operation.
    ///
    /// Only the buffers that hold [SpillState::min_spill_bytes] are spilled, so that
    /// a table whose budget has less than a first chunk per partition does not write
    /// a few rows on each insert. Such a table goes over its budget by at most a
    /// first chunk, its spans and its index per partition.
    ///
    /// When the remaining budget after fixed (unspillable) memory is smaller
    /// than [SpillState::min_active_buffers_mem], spilling single partitions
    /// cannot bring `self.mem_used` under budget once all partitions are open,
    /// so the buffers are written in batches (see [SpillState::batch_to_spill]).
    ///
    /// The maps of a spilled DISTINCT, which no spill frees, can take more than the
    /// budget by themselves. Then every insert is over the budget, so the buffers are
    /// spilled together, and only when their rows fill 3/4 of a [ROW_CHUNK_BYTES]
    /// chunk per partition on average. Rows spread evenly over the partitions, so
    /// few buffers have grown past one chunk by then, and each write moves most of
    /// a chunk per partition: a later load of a whole partition reads a few large
    /// chunks, not many small ones. Until then, the entry is added over the budget.
    fn spill_partitions_for_entry(
        &mut self,
        push_mem: usize,
        metrics: Option<&mut HashJoinMetrics>,
    ) -> Result<Option<Completion>> {
        if self.mem_used.saturating_add(push_mem) <= self.mem_budget {
            return Ok(None);
        }

        let spill_state = self.spill_state.as_ref().expect("spill state must exist");
        let partition_count = spill_state.partitioning.count;
        let buffers_mem = spill_state.buffers_mem;
        turso_debug_assert!(
            buffers_mem
                == (0..partition_count)
                    .map(|partition_idx| spill_state.buffer_mem(partition_idx))
                    .sum::<usize>()
                && spill_state.buffered_row_bytes
                    == spill_state
                        .partition_buffers
                        .iter()
                        .map(|rows| rows.row_bytes)
                        .sum::<usize>(),
            "the running totals of the buffers are up to date"
        );
        turso_assert!(
            self.mem_used >= buffers_mem,
            "the table memory counts the partition buffers"
        );
        let fixed_mem = self.mem_used - buffers_mem;
        let partitions_to_spill: Vec<usize> = if fixed_mem > self.mem_budget {
            // The capacity of the buffers would not do: a buffer takes a whole
            // chunk as soon as its rows pass a first chunk.
            if spill_state.buffered_row_bytes < partition_count * ROW_CHUNK_BYTES * 3 / 4 {
                return Ok(None);
            }

            (0..partition_count)
                .filter(|&partition_idx| !spill_state.partition_buffers[partition_idx].is_empty())
                .try_collect()?
        } else if fixed_mem.saturating_add(spill_state.min_active_buffers_mem()) > self.mem_budget {
            spill_state.batch_to_spill(self.mem_budget, push_mem)?
        } else {
            let min_bytes = spill_state.min_spill_bytes(self.mem_budget);
            // Sort partitions by size (largest first) to minimize number of spills
            let mut candidates: Vec<(usize, usize)> = spill_state
                .partition_buffers
                .iter()
                .enumerate()
                .filter(|(_, rows)| rows.holds_at_least(min_bytes))
                .map(|(partition_idx, _)| (partition_idx, spill_state.buffer_mem(partition_idx)))
                .try_collect()?;
            candidates.sort_by(|a, b| b.1.cmp(&a.1)); // Sort descending by mem_used

            let mut partitions_to_spill = vec![];
            let mut projected_mem_used = self.mem_used;
            for (partition_idx, mem_used) in candidates {
                if projected_mem_used.saturating_add(push_mem) <= self.mem_budget {
                    break;
                }
                partitions_to_spill.try_push(partition_idx)?;
                projected_mem_used -= mem_used;
            }
            partitions_to_spill
        };

        if partitions_to_spill.is_empty() {
            return Ok(None);
        }

        self.spill_partitions(&partitions_to_spill, metrics)
    }

    /// Convert a never-spilled partition buffer into an in-memory partition for probing.
    fn materialize_partition_in_memory(&mut self, partition_idx: usize) -> Result<()> {
        let spill_state = self.spill_state.as_mut().expect("spill state must exist");
        if spill_state.find_partition(partition_idx).is_some() {
            return Ok(());
        }

        let partition_buffer = &mut spill_state.partition_buffers[partition_idx];
        if partition_buffer.is_empty() {
            return Ok(());
        }

        // The rows move to the partition without being copied. We don't change
        // self.mem_used here: the budget counted the rows and the index that is
        // built here with the buffer.
        spill_state.buffers_mem -= spill_state.buffer_mem(partition_idx);
        let rows = std::mem::take(&mut spill_state.partition_buffers[partition_idx]);
        spill_state.buffered_row_bytes -= rows.row_bytes;
        let mut partition = SpilledPartition::new(partition_idx);
        partition.index = BucketIndex::build(&rows, self.track_matched)?;

        if self.track_matched {
            partition.matched = MatchedBits::new(rows.len())?;
        }
        partition.rows = rows;
        partition.state = PartitionState::InMemory;
        partition.resident_mem = 0;
        spill_state.push_partition(partition)?;
        Ok(())
    }

    /// Finalize the build phase and prepare for probing.
    /// If spilled, flushes remaining in-memory partition entries to disk.
    pub fn finalize_build(&mut self, metrics: Option<&mut HashJoinMetrics>) -> IOResultOr<()> {
        turso_assert!(
            self.state == HashTableState::Building || self.state == HashTableState::Spilled,
            "Cannot finalize build in unexpected state",
            { "state": format!("{:?}", self.state) }
        );

        if self.spill_state.is_some() {
            {
                // Check for pending writes from previous call
                let spill_state = self.spill_state.as_ref().expect("spill state must exist");
                for spilled in &spill_state.partitions {
                    match spilled.io_state.get() {
                        SpillIOState::Error => {
                            return Err(LimboError::InternalError(
                                "hash build spill I/O failure".into(),
                            )
                            .into());
                        }
                        SpillIOState::WaitingForWrite => {
                            io_yield_one!(Completion::new_yield());
                        }
                        _ => {}
                    }
                }
            }
            // Determine which partitions need to spill vs stay in memory without holding
            // a mutable borrow across the spill/materialize calls.
            let mut spill_targets = vec![];
            let mut materialize_targets = vec![];
            {
                let spill_state = self.spill_state.as_ref().expect("spill state must exist");
                let min_bytes = spill_state.min_spill_bytes(self.mem_budget);
                let mut projected_mem = self.mem_used;
                let mut spillable_candidates: Vec<(usize, usize)> = vec![];

                for partition_idx in 0..spill_state.partitioning.count {
                    let partition = &spill_state.partition_buffers[partition_idx];

                    if partition.is_empty() {
                        continue;
                    }

                    let buf_mem = spill_state.buffer_mem(partition_idx);

                    if spill_state.find_partition(partition_idx).is_some() {
                        spill_targets.try_push(partition_idx)?;
                        projected_mem = projected_mem.saturating_sub(buf_mem);
                    } else if partition.holds_at_least(min_bytes) {
                        spillable_candidates.try_push((partition_idx, buf_mem))?;
                    } else {
                        materialize_targets.try_push(partition_idx)?;
                    }
                }

                // If deferred spills left buffers over budget, spill the
                // largest ones holding at least `min_bytes` in the same write
                // so the probe phase stays near budget while keeping tiny
                // never-spilled partitions in memory.
                if projected_mem > self.mem_budget {
                    spillable_candidates.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
                }

                for (partition_idx, buf_mem) in spillable_candidates {
                    if projected_mem > self.mem_budget {
                        spill_targets.try_push(partition_idx)?;
                        projected_mem = projected_mem.saturating_sub(buf_mem);
                    } else {
                        materialize_targets.try_push(partition_idx)?;
                    }
                }
            }

            if !spill_targets.is_empty() {
                if let Some(completion) = self.spill_partitions(&spill_targets, metrics)? {
                    // Return I/O completion to caller, they will re-enter after completion
                    return_if_io!(check_completion_io(completion));
                }
            }
            for partition_idx in materialize_targets {
                self.materialize_partition_in_memory(partition_idx)?;
            }
        } else {
            self.index = BucketIndex::build(&self.rows, self.track_matched)?;

            if self.track_matched {
                self.matched = MatchedBits::new(self.rows.len())?;
            }
        }
        self.current_spill_partition_idx = 0;
        self.state = HashTableState::Probing;
        Ok(IOResult::Done(()))
    }

    /// Probe the hash table with `probe_keys`, returning the first matching row.
    /// On a spilled table, the target partition must already be loaded.
    pub fn probe<V: AsValueRef>(
        &mut self,
        probe_keys: &[V],
        metrics: Option<&mut HashJoinMetrics>,
    ) -> Result<Option<HashRow<'_>>> {
        turso_assert!(
            self.state == HashTableState::Probing,
            "Cannot probe hash table in unexpected state",
            { "state": format!("{:?}", self.state) }
        );
        self.reset_probe_cursor();

        if unlikely(has_null_key(probe_keys)) {
            return Ok(None);
        }

        let hash = hash_join_key(probe_keys, &self.collations);
        self.current_probe_hash = Some(hash);
        self.record_probe_call(metrics);

        if let Some(spill_state) = self.spill_state.as_ref() {
            let target_partition = spill_state.partitioning.index(hash);
            self.probe_in_partition(target_partition, hash, probe_keys)
        } else {
            self.probe_in_main(hash, probe_keys)
        }
    }

    fn probe_in_main<V: AsValueRef>(
        &mut self,
        hash: u64,
        probe_keys: &[V],
    ) -> Result<Option<HashRow<'_>>> {
        let Some(matched) =
            probe_rows(&self.rows, &self.index, hash, probe_keys, &self.collations)?
        else {
            return Ok(None);
        };

        self.probe_slots = matched.remaining;
        self.probe_matched_entry = matched.entry_idx;
        self.probe_matched_span = matched.span;
        Ok(Some(matched.row))
    }

    /// Get the next matching row for the current probe keys.
    pub fn next_match(&mut self) -> Result<Option<HashRow<'_>>> {
        turso_assert!(
            self.state == HashTableState::Probing || self.state == HashTableState::GraceProcessing,
            "Cannot get next match in unexpected state",
            { "state": format!("{:?}", self.state) }
        );

        if self.probe_slots.is_empty() {
            self.probe_matched_entry = None;
            return Ok(None);
        }
        let hash = self
            .current_probe_hash
            .expect("a probe with keys to check has a hash");
        let (rows, index) = match self.spill_state.as_ref() {
            Some(spill_state) => {
                let partition_idx = self.current_spill_partition_idx;
                turso_assert_eq!(partition_idx, spill_state.partitioning.index(hash));
                let Some(partition) = spill_state.find_partition(partition_idx) else {
                    return Ok(None);
                };
                (&partition.rows, &partition.index)
            }
            None => (&self.rows, &self.index),
        };
        // Every hashable collation is a total preorder, so equality is
        // transitive and comparing against the already-matched build row's key
        // bytes avoids encoding probe keys and hits the byte-equal fast path
        // for duplicate keys.
        let prev_keys = rows.row_at(self.probe_matched_span).keys_record();

        let Some(matched) = index.find_in(rows, self.probe_slots.clone(), hash, |row| {
            key_records_equal(
                row.keys_record(),
                prev_keys,
                &self.collations,
                NullKeys::NeverEqual,
            )
        })?
        else {
            self.probe_slots = 0..0;
            self.probe_matched_entry = None;
            return Ok(None);
        };

        self.probe_slots = matched.remaining;
        self.probe_matched_entry = matched.entry_idx;
        self.probe_matched_span = matched.span;
        Ok(Some(matched.row))
    }

    /// Mark the current matched entry as "matched" for outer join tracking.
    /// Must be called after a successful probe/next_match.
    pub(super) fn mark_current_matched(&mut self) {
        if !self.track_matched {
            return;
        }
        let entry = self
            .probe_matched_entry
            .expect("mark_current_matched called without prior probe match");
        if let Some(spill_state) = &mut self.spill_state {
            let partition_idx = self.current_spill_partition_idx;
            let partition = spill_state
                .find_partition_mut(partition_idx)
                .expect("spilled partition missing during mark_current_matched");
            partition.matched.set(entry);
        } else {
            self.matched.set(entry);
        }
    }

    /// Reset all matched bits to false. Called at the start of each outer-loop
    /// iteration so that marks from a previous iteration don't suppress NULL-fill
    /// rows in the current one.
    fn reset_matched_bits(&mut self) {
        if let Some(spill_state) = self.spill_state.as_mut() {
            for partition in &mut spill_state.partitions {
                partition.matched.clear();
            }
        }
        self.matched.clear();
    }

    /// Start a new probe pass over the same build side. The build is done once,
    /// but a join inside an outer loop or a correlated subquery probes it once
    /// per outer row, so everything the previous pass left behind must go:
    /// buffered and spilled probe rows, grace progress, build partitions loaded
    /// back from disk, the probe cursor and the matched marks. Build partitions
    /// that never spilled stay resident, since there is no copy on disk to
    /// reload them from.
    pub(super) fn begin_probe_pass(&mut self) {
        turso_assert!(
            matches!(
                self.state,
                HashTableState::Probing | HashTableState::GraceProcessing
            ),
            "begin_probe_pass called before the build was finalized",
            { "state": format!("{:?}", self.state) }
        );
        self.evict_all_loaded_partitions();
        self.probe_spill_state = None;
        self.grace_state = None;
        self.reset_probe_cursor();
        self.current_spill_partition_idx = 0;
        self.reset_matched_bits();
        self.begin_unmatched_scan();
        self.state = HashTableState::Probing;
    }

    /// Reset the unmatched scan state to the beginning.
    pub(super) fn begin_unmatched_scan(&mut self) {
        self.unmatched_scan_entry = 0;
        self.unmatched_scan_partition = 0;
    }

    /// Advance to the next unmatched entry in the hash table.
    /// Returns the entry if found, or None when the scan is complete
    /// (or a spilled partition needs loading).
    pub(super) fn next_unmatched(&mut self) -> Option<HashRow<'_>> {
        let has_spill_state = self.spill_state.is_some();
        let in_grace = self.grace_state.is_some();
        let has_pending_grace = !in_grace && self.has_grace_partitions();

        if has_spill_state {
            if in_grace {
                // During grace: scan only the partition currently owned by grace.
                return self.next_unmatched_current_grace_partition();
            }
            if has_pending_grace {
                // Before grace starts, emit unmatched rows from never-spilled in-memory
                // partitions here. Grace will handle only partitions that actually have
                // disk chunks, so skipping these would lose unmatched build rows.
                return self.next_unmatched_spilled_in_memory_only();
            }
            return self.next_unmatched_spilled();
        }
        self.next_unmatched_main_entries()
    }

    fn next_unmatched_main_entries(&mut self) -> Option<HashRow<'_>> {
        let Some(position) = self
            .matched
            .first_unmatched(self.rows.len(), self.unmatched_scan_entry)
        else {
            self.unmatched_scan_entry = self.rows.len();
            return None;
        };
        self.unmatched_scan_entry = position + 1;
        Some(self.rows.row(position))
    }

    /// Advance to the next unmatched entry across spilled partitions.
    /// Returns None when a partition needs loading (caller must load and retry).
    fn next_unmatched_spilled(&mut self) -> Option<HashRow<'_>> {
        let spill_state = self.spill_state.as_ref()?;
        while self.unmatched_scan_partition < spill_state.partitions.len() {
            let partition = &spill_state.partitions[self.unmatched_scan_partition];
            if !partition.is_loaded() {
                // Partition not loaded yet — caller needs to load it.
                // Return None to signal we need I/O; caller will re-enter.
                return None;
            }
            if let Some(position) = partition
                .matched
                .first_unmatched(partition.rows.len(), self.unmatched_scan_entry)
            {
                self.unmatched_scan_entry = position + 1;
                return Some(partition.rows.row(position));
            }
            self.unmatched_scan_partition += 1;
            self.unmatched_scan_entry = 0;
        }
        None
    }

    /// Scan unmatched rows from partitions that stayed resident in memory after spilling.
    /// These partitions have no disk chunks, so grace never revisits them.
    fn next_unmatched_spilled_in_memory_only(&mut self) -> Option<HashRow<'_>> {
        let spill_state = self.spill_state.as_ref()?;
        while self.unmatched_scan_partition < spill_state.partitions.len() {
            let partition = &spill_state.partitions[self.unmatched_scan_partition];
            if !partition.chunks.is_empty() {
                self.unmatched_scan_partition += 1;
                self.unmatched_scan_entry = 0;
                continue;
            }

            turso_assert!(
                partition.is_loaded(),
                "in-memory partition unexpectedly unavailable during unmatched scan",
                { "partition_idx": partition.partition_idx }
            );

            if let Some(position) = partition
                .matched
                .first_unmatched(partition.rows.len(), self.unmatched_scan_entry)
            {
                self.unmatched_scan_entry = position + 1;
                return Some(partition.rows.row(position));
            }

            self.unmatched_scan_partition += 1;
            self.unmatched_scan_entry = 0;
        }
        None
    }

    /// Scan unmatched entries only for the active grace partition.
    /// Grace unmatched emission happens partition-by-partition before eviction, so
    /// scanning any other loaded partition can duplicate or suppress rows.
    fn next_unmatched_current_grace_partition(&mut self) -> Option<HashRow<'_>> {
        let partition_idx = self.grace_state.as_ref()?.current_partition_idx()?;
        let spill_state = self.spill_state.as_ref()?;
        let partition = spill_state
            .find_partition(partition_idx)
            .expect("current grace partition missing from spill state");

        if !partition.is_loaded() {
            return None;
        }

        let Some(position) = partition
            .matched
            .first_unmatched(partition.rows.len(), self.unmatched_scan_entry)
        else {
            self.unmatched_scan_entry = partition.rows.len();
            return None;
        };
        self.unmatched_scan_entry = position + 1;
        Some(partition.rows.row(position))
    }

    /// Get the current partition index for unmatched scan (for spilled partition loading).
    pub(super) fn unmatched_scan_current_partition(&self) -> Option<usize> {
        if let Some(grace_state) = self.grace_state.as_ref() {
            return grace_state.current_partition_idx();
        }
        if self.has_grace_partitions() {
            return None;
        }
        let spill_state = self.spill_state.as_ref()?;
        if self.unmatched_scan_partition < spill_state.partitions.len() {
            Some(spill_state.partitions[self.unmatched_scan_partition].partition_idx)
        } else {
            None
        }
    }

    /// Get the number of spilled partitions.
    fn num_partitions(&self) -> usize {
        self.spill_state
            .as_ref()
            .map(|s| s.partitions.len())
            .unwrap_or(0)
    }

    /// Check if a specific partition is loaded and ready for probing.
    pub fn is_partition_loaded(&self, partition_idx: usize) -> bool {
        self.spill_state
            .as_ref()
            .and_then(|s| s.find_partition(partition_idx))
            .is_some_and(|p| p.is_loaded())
    }

    /// Re-entrantly load spilled partitions from disk
    pub fn load_spilled_partition(
        &mut self,
        partition_idx: usize,
        mut metrics: Option<&mut HashJoinMetrics>,
    ) -> IOResultOr<()> {
        loop {
            // to avoid holding mut borrows, split this into two phases.
            let action = {
                let spill_state = match &mut self.spill_state {
                    Some(s) => s,
                    None => return Ok(IOResult::Done(())),
                };

                let file = spill_state.temp_file.file.clone();
                let spilled = match spill_state.find_partition_mut(partition_idx) {
                    Some(p) => p,
                    None => return Ok(IOResult::Done(())),
                };
                let io_state = spilled.io_state.get();

                if unlikely(matches!(io_state, SpillIOState::Error)) {
                    return Err(
                        LimboError::InternalError("hash join spill I/O failure".into()).into(),
                    );
                }
                // Already fully loaded
                if spilled.is_loaded() {
                    SpillAction::AlreadyLoaded
                } else if matches!(io_state, SpillIOState::WaitingForRead) {
                    // We've scheduled a read, caller must wait for completion.
                    SpillAction::WaitingForIO
                } else if matches!(io_state, SpillIOState::ReadComplete) {
                    SpillAction::ParseChunk { partition_idx }
                } else {
                    match spilled.current_chunk() {
                        Some(chunk) => {
                            let read_size = chunk.size_bytes;
                            let is_first_load = matches!(spilled.state, PartitionState::OnDisk)
                                && spilled.current_chunk_idx == 0;
                            if is_first_load {
                                spilled.rows = RowArena::with_capacity_hint(
                                    spilled.total_num_entries(),
                                    spilled.total_size_bytes(),
                                )?;
                                spilled.index = BucketIndex::default();
                                spilled.parsed_entries = 0;
                                spilled.partial_entry.clear();
                            }

                            if read_size == 0 {
                                // Empty chunk: skip it and move to the next.
                                spilled.current_chunk_idx += 1;
                                if spilled.has_more_chunks() {
                                    SpillAction::Restart
                                } else {
                                    // No more chunks, but nothing to read; mark loaded.
                                    spilled.state = PartitionState::Loaded;
                                    SpillAction::NoChunks
                                }
                            } else {
                                // Non-empty chunk, schedule a read for it.
                                spilled.state = PartitionState::Loading;
                                SpillAction::Read(spilled.read_current_chunk(&file)?)
                            }
                        }
                        None => {
                            // No chunks at all: partition is logically empty, mark as loaded.
                            spilled.state = PartitionState::Loaded;
                            SpillAction::NoChunks
                        }
                    }
                }
            };

            match action {
                SpillAction::AlreadyLoaded => {
                    self.touch_partition_lru(partition_idx);
                    return Ok(IOResult::Done(()));
                }
                SpillAction::NoChunks => {
                    self.evict_partitions_to_fit(0, partition_idx);
                    self.record_partition_resident(partition_idx, 0);
                    return Ok(IOResult::Done(()));
                }
                SpillAction::ParseChunk { partition_idx } => {
                    match self.parse_partition_chunk(partition_idx, metrics.as_deref_mut())? {
                        ParseChunkResult::MoreChunks => continue,
                        ParseChunkResult::Done { resident_mem } => {
                            self.evict_partitions_to_fit(resident_mem, partition_idx);
                            self.record_partition_resident(partition_idx, resident_mem);
                            return Ok(IOResult::Done(()));
                        }
                    }
                }
                SpillAction::WaitingForIO => {
                    io_yield_one!(Completion::new_yield());
                }
                SpillAction::Restart => {
                    // We advanced state (e.g., moved past an empty chunk or completed a chunk),
                    // so just loop again and recompute the next action.
                    continue;
                }
                SpillAction::Read(c) => {
                    if !c.finished() {
                        io_yield_one!(c);
                    }
                }
            }
        }
    }

    /// Parse entries from the current chunk buffer into the entries of a partition.
    fn parse_partition_chunk(
        &mut self,
        partition_idx: usize,
        mut metrics: Option<&mut HashJoinMetrics>,
    ) -> Result<ParseChunkResult> {
        let (has_more_chunks, resident_mem) = {
            let spill_state = self.spill_state.as_mut().expect("spill state must exist");
            let row_format = spill_state.row_format;
            let partition = spill_state
                .find_partition_mut(partition_idx)
                .expect("partition must exist for parsing");

            let data_len = partition.buffer_len();
            if let Some(metrics) = metrics.as_mut() {
                metrics.load_bytes_read = metrics.load_bytes_read.saturating_add(data_len as u64);
            }

            // No completion writes to `read_buffer` after `ReadComplete`, so take it directly.
            let chunk = partition.read_buffer.write().take();
            let chunk_bytes = chunk
                .as_ref()
                .map_or(&[][..], |buf| &buf.as_slice()[..data_len]);
            let combined;
            let parse_buf: &[u8] = if partition.partial_entry.is_empty() {
                chunk_bytes
            } else {
                let mut buf =
                    Vec::try_with_capacity_ext(partition.partial_entry.len() + chunk_bytes.len())?;
                buf.extend_from_slice(&partition.partial_entry);
                buf.extend_from_slice(chunk_bytes);
                combined = buf;
                &combined
            };

            partition.partial_entry.clear();
            partition.buffer_len.store(0, atomic::Ordering::Release);
            partition.io_state.set(SpillIOState::None);

            let mut offset = 0;
            while offset < parse_buf.len() {
                let Some(row_range) = spilled_row_range(parse_buf, offset)? else {
                    // The rest of the row is in the next chunk.
                    partition
                        .partial_entry
                        .try_reserve(parse_buf.len() - offset)?;
                    partition
                        .partial_entry
                        .extend_from_slice(&parse_buf[offset..]);
                    break;
                };
                let end = row_range.end;

                match row_format {
                    RowFormat::Join => partition.rows.push_join_bytes(&parse_buf[row_range])?,
                    RowFormat::Distinct => {
                        partition.rows.push_distinct_bytes(&parse_buf[row_range])?
                    }
                };

                partition.parsed_entries += 1;
                offset = end;
            }
            drop(chunk);

            partition.current_chunk_idx += 1;

            if partition.has_more_chunks() {
                (true, 0)
            } else {
                if unlikely(!partition.partial_entry.is_empty()) {
                    return Err(LimboError::Corrupt("hash table row: truncated".into()));
                }
                let total_num_entries = partition.total_num_entries();
                turso_assert!(
                    partition.parsed_entries == total_num_entries,
                    "parsed entry count mismatch"
                );
                partition.index = BucketIndex::build(&partition.rows, self.track_matched)?;

                if self.track_matched && partition.matched.is_empty() {
                    // Only initialize the matched bits on the first load. On subsequent
                    // reloads (after eviction), the existing bits are preserved so that
                    // probe marks set during earlier passes are not lost.
                    partition.matched = MatchedBits::new(partition.rows.len())?;
                }
                partition.state = PartitionState::Loaded;
                // `record_partition_resident` is the only place that sets `resident_mem`.
                let resident_mem = partition.rows.mem_used() + partition.index.mem_used();
                (false, resident_mem)
            }
        };

        if has_more_chunks {
            Ok(ParseChunkResult::MoreChunks)
        } else {
            Ok(ParseChunkResult::Done { resident_mem })
        }
    }

    /// Probe a loaded partition using a precomputed hash from [Self::hash_keys].
    /// VDBE *must* call load_spilled_partition(partition_idx) and get IOResult::Done before calling probe.
    /// Returns None immediately if any probe key is NULL since NULL != NULL in SQL.
    #[turso_macros::spec(requires: has_null_key(probe_keys)
        || self.spill_state.as_ref()
            .and_then(|s| s.find_partition(partition_idx))
            .is_none_or(|p| p.is_loaded()))]
    pub fn probe_partition_with_hash<V: AsValueRef>(
        &mut self,
        partition_idx: usize,
        hash: u64,
        probe_keys: &[V],
        metrics: Option<&mut HashJoinMetrics>,
    ) -> Result<Option<HashRow<'_>>> {
        self.reset_probe_cursor();

        if unlikely(has_null_key(probe_keys)) {
            return Ok(None);
        }

        self.current_probe_hash = Some(hash);
        self.record_probe_call(metrics);
        self.probe_in_partition(partition_idx, hash, probe_keys)
    }

    fn probe_in_partition<V: AsValueRef>(
        &mut self,
        partition_idx: usize,
        hash: u64,
        probe_keys: &[V],
    ) -> Result<Option<HashRow<'_>>> {
        self.touch_partition_lru(partition_idx);
        let Some(partition) = self
            .spill_state
            .as_ref()
            .and_then(|s| s.find_partition(partition_idx))
            .filter(|p| p.is_loaded())
        else {
            return Ok(None);
        };

        let Some(matched) = probe_rows(
            &partition.rows,
            &partition.index,
            hash,
            probe_keys,
            &self.collations,
        )?
        else {
            return Ok(None);
        };

        self.probe_slots = matched.remaining;
        self.current_spill_partition_idx = partition_idx;
        self.probe_matched_entry = matched.entry_idx;
        self.probe_matched_span = matched.span;
        Ok(Some(matched.row))
    }

    #[inline(always)]
    fn reset_probe_cursor(&mut self) {
        self.probe_slots = 0..0;
        self.probe_matched_entry = None;
        self.probe_matched_span = RowSpan::default();
        self.current_probe_hash = None;
    }

    /// Computes the hash of `keys` under this table's collations.
    #[inline]
    pub fn hash_keys<V: AsValueRef>(&self, keys: &[V]) -> u64 {
        hash_join_key(keys, &self.collations)
    }

    /// Returns true if the hash table has spilled to disk.
    pub fn has_spilled(&self) -> bool {
        self.spill_state.is_some()
    }

    /// Touch a resident spilled partition for LRU ordering without changing its
    /// accounted memory.
    fn touch_partition_lru(&self, partition_idx: usize) {
        let mut lru = self.loaded_partitions_lru.borrow_mut();
        if lru.back() == Some(&partition_idx) {
            return;
        }
        if let Some(pos) = lru.iter().position(|p| *p == partition_idx) {
            lru.remove(pos);
        }
        lru.push_back(partition_idx);
    }

    /// Record that a spilled partition is resident with the given memory
    /// footprint and update LRU ordering.
    fn record_partition_resident(&mut self, partition_idx: usize, mem_used: usize) {
        if let Some(spill_state) = self.spill_state.as_mut() {
            if let Some(partition) = spill_state.find_partition_mut(partition_idx) {
                partition.resident_mem = mem_used;
                self.touch_partition_lru(partition_idx);
            }
        }
    }

    /// Memory held by loaded spilled partitions, derived from the partitions
    /// themselves. In-memory partitions are charged to `mem_used` instead and
    /// have `resident_mem == 0`; `unload` zeroes it.
    fn loaded_partitions_mem(&self) -> usize {
        self.spill_state
            .as_ref()
            .map_or(0, |s| s.partitions.iter().map(|p| p.resident_mem).sum())
    }

    fn evict_partitions_to_fit(&mut self, incoming_mem: usize, protect_idx: usize) {
        let mut loaded_mem = self.loaded_partitions_mem();
        while self.mem_used + loaded_mem + incoming_mem > self.mem_budget {
            let Some(victim_idx) = self.next_evictable(protect_idx) else {
                break;
            };

            let mut freed = 0;
            if let Some(spill_state) = self.spill_state.as_mut() {
                if let Some(victim) = spill_state.find_partition_mut(victim_idx) {
                    if matches!(victim.state, PartitionState::Loaded) {
                        freed = victim.unload();
                    }
                }
            }

            loaded_mem = loaded_mem.saturating_sub(freed);
        }
    }

    /// Find the next evictable resident spilled partition (LRU) that is not
    /// protected and has backing spill data.
    fn next_evictable(&mut self, protect_idx: usize) -> Option<usize> {
        let spill_state = self.spill_state.as_ref()?;

        let len = self.loaded_partitions_lru.borrow().len();
        for i in 0..len {
            let lru = self.loaded_partitions_lru.borrow();
            let candidate = lru[i];
            if candidate == protect_idx {
                continue;
            }
            if let Some(p) = spill_state.find_partition(candidate) {
                let has_disk = !p.chunks.is_empty();
                drop(lru);
                if matches!(p.state, PartitionState::Loaded) && has_disk {
                    self.loaded_partitions_lru.borrow_mut().remove(i);
                    return Some(candidate);
                }
            }
        }
        None
    }

    /// Buffer a probe row using a precomputed key hash from [Self::hash_keys].
    pub(super) fn buffer_probe_row<V: AsValueRef>(
        &mut self,
        hash: u64,
        key_values: &[V],
        probe_rowid: i64,
        mut metrics: Option<&mut HashJoinMetrics>,
    ) -> IOResultOr<()> {
        let spill_state = self
            .spill_state
            .as_ref()
            .expect("buffer_probe_row requires build-side spill state");
        let partitioning = spill_state.partitioning;

        // Lazily initialize probe spill state on first call
        if self.probe_spill_state.is_none() {
            self.probe_spill_state = Some(ProbeSpillState {
                spill: SpillState::new(
                    &self.io,
                    self.temp_store,
                    partitioning,
                    BufferIndex::None,
                    RowFormat::Join,
                )?,
                mem_budget: self.mem_budget / 2,
            });
        }

        let partition_idx = partitioning.index(hash);
        let row = NewJoinRow::new(hash, probe_rowid, key_values, &[] as &[ValueRef])?;

        let probe_state = self
            .probe_spill_state
            .as_mut()
            .expect("probe spill state just initialized");

        let row_mem = probe_state.spill.push_join_to_buffer(partition_idx, &row)?;

        if let Some(metrics) = metrics.as_deref_mut() {
            metrics.grace_probe_rows_buffered = metrics.grace_probe_rows_buffered.saturating_add(1);
        }

        if probe_state.spill.buffers_mem > probe_state.mem_budget {
            if let Some(c) = self.spill_probe_buffers_if_over_budget(row_mem, metrics)? {
                return_if_io!(check_completion_io(c));
            }
        }

        Ok(IOResult::Done(()))
    }

    /// Spill probe partition buffers to disk when they exceed the probe budget.
    /// `push_mem` is the memory that the push of the last row added.
    ///
    /// When one initial buffer per partition already exceeds `mem_budget`,
    /// single-partition spills cannot drop `buffers_mem` below budget, so the
    /// buffers are written in batches (see [SpillState::batch_to_spill]).
    fn spill_probe_buffers_if_over_budget(
        &mut self,
        push_mem: usize,
        metrics: Option<&mut HashJoinMetrics>,
    ) -> Result<Option<Completion>> {
        let probe_state = self
            .probe_spill_state
            .as_ref()
            .expect("probe spill state must exist");

        if probe_state.spill.min_active_buffers_mem() > probe_state.mem_budget {
            let partitions_to_spill = probe_state
                .spill
                .batch_to_spill(probe_state.mem_budget, push_mem)?;
            if partitions_to_spill.is_empty() {
                return Ok(None);
            }
            return self.spill_probe_partitions(&partitions_to_spill, metrics);
        }

        let min_bytes = probe_state.spill.min_spill_bytes(probe_state.mem_budget);

        let largest_idx = probe_state
            .spill
            .partition_buffers
            .iter()
            .enumerate()
            .filter(|(_, p)| p.holds_at_least(min_bytes))
            .max_by_key(|(_, p)| p.mem_used())
            .map(|(idx, _)| idx);

        let Some(partition_idx) = largest_idx else {
            return Ok(None);
        };

        self.spill_probe_partitions(&[partition_idx], metrics)
    }

    /// Finalize probe-side spilling after the probe cursor is exhausted.
    /// Flushes remaining in-memory probe buffers for partitions that have spill
    /// chunks, keeps purely in-memory probe buffers as-is.
    pub(super) fn finalize_probe_spill(
        &mut self,
        metrics: Option<&mut HashJoinMetrics>,
    ) -> IOResultOr<()> {
        let Some(probe_state) = self.probe_spill_state.as_ref() else {
            return Ok(IOResult::Done(()));
        };

        // Wait for any pending probe writes
        for spilled in &probe_state.spill.partitions {
            match spilled.io_state.get() {
                SpillIOState::Error => {
                    return Err(
                        LimboError::InternalError("grace probe spill I/O failure".into()).into(),
                    );
                }
                SpillIOState::WaitingForWrite => {
                    io_yield_one!(Completion::new_yield());
                }
                _ => {}
            }
        }

        // Collect partition indices that need flushing
        let partition_count = probe_state.spill.partitioning.count;
        let mut flush_targets = vec![];
        for partition_idx in 0..partition_count {
            if probe_state.spill.partition_buffers[partition_idx].is_empty() {
                continue;
            }
            if probe_state.spill.find_partition(partition_idx).is_some() {
                flush_targets.try_push(partition_idx)?;
            }
        }

        if !flush_targets.is_empty() {
            if let Some(c) = self.spill_probe_partitions(&flush_targets, metrics)? {
                return_if_io!(check_completion_io(c));
            }
        }

        Ok(IOResult::Done(()))
    }

    /// Spill the given probe partition buffers to the probe temp file in one
    /// I/O operation.
    fn spill_probe_partitions(
        &mut self,
        partition_indices: &[usize],
        mut metrics: Option<&mut HashJoinMetrics>,
    ) -> Result<Option<Completion>> {
        let probe_state = self
            .probe_spill_state
            .as_mut()
            .expect("probe spill state must exist");

        let Some((completion, _)) = probe_state.spill.spill(partition_indices, |partition| {
            if let Some(metrics) = metrics.as_deref_mut() {
                let chunk_size = partition
                    .chunks
                    .last()
                    .expect("chunk was just added")
                    .size_bytes;
                metrics.probe_spill_bytes_written = metrics
                    .probe_spill_bytes_written
                    .saturating_add(chunk_size as u64);
                metrics.probe_spill_chunks = metrics.probe_spill_chunks.saturating_add(1);
            }
        })?
        else {
            return Ok(None);
        };

        Ok(Some(completion))
    }

    /// Initialize grace processing. Builds the list of spilled partitions to process.
    /// Build partitions that never spilled stay resident: the main probe loop already
    /// probed them, and the next probe pass over this table needs them again.
    /// Returns true if there are partitions to process. No IO.
    pub(super) fn grace_begin(&mut self) -> Result<bool> {
        if self.probe_spill_state.is_none() || self.spill_state.is_none() {
            return Ok(false);
        }

        // Build list of partitions that were spilled on the build side
        let partitions_to_process: Vec<usize> = {
            let spill_state = self.spill_state.as_ref().expect("spill state exists");
            spill_state
                .partitions
                .iter()
                .filter(|p| !p.chunks.is_empty())
                .map(|p| p.partition_idx)
                .try_collect()?
        };

        if partitions_to_process.is_empty() {
            return Ok(false);
        }

        self.grace_state = Some(GraceState {
            probe_rows: RowArena::default(),
            probe_row_cursor: 0,
            partitions_to_process,
            partition_list_idx: 0,
            load_state: GracePartitionLoadState::NeedBuildLoad,
        });

        if let Some(probe_state) = self.probe_spill_state.as_mut() {
            for partition in &mut probe_state.spill.partitions {
                partition.unload();
            }
        }

        self.state = HashTableState::GraceProcessing;
        Ok(true)
    }

    /// Load build partition at current index + first probe chunk. IO-blocking.
    /// Returns true if loaded, false if partition list exhausted.
    pub(super) fn grace_load_current_partition(
        &mut self,
        mut metrics: Option<&mut HashJoinMetrics>,
    ) -> IOResultOr<bool> {
        loop {
            let grace = self.grace_state.as_ref().expect("grace state must exist");
            if grace.partition_list_idx >= grace.partitions_to_process.len() {
                return Ok(IOResult::Done(false));
            }

            let partition_idx = grace.partitions_to_process[grace.partition_list_idx];
            match grace.load_state {
                GracePartitionLoadState::NeedBuildLoad => {
                    self.evict_all_loaded_partitions();
                    return_if_io!(
                        self.load_spilled_partition(partition_idx, metrics.as_deref_mut())
                    );

                    let grace = self.grace_state.as_mut().expect("grace state");
                    grace.probe_rows.clear();
                    grace.probe_row_cursor = 0;
                    grace.load_state = GracePartitionLoadState::NeedProbeLoad;
                }
                GracePartitionLoadState::NeedProbeLoad => {
                    return_if_io!(self.grace_load_probe_entries(partition_idx));

                    let grace = self.grace_state.as_mut().expect("grace state");
                    grace.load_state = GracePartitionLoadState::Ready;
                    if let Some(m) = metrics.as_mut() {
                        m.grace_partitions_processed =
                            m.grace_partitions_processed.saturating_add(1);
                    }
                    return Ok(IOResult::Done(true));
                }
                GracePartitionLoadState::Ready => return Ok(IOResult::Done(true)),
            }
        }
    }

    /// Advance to the next probe row, with the probe keys and the probe rowid, or
    /// None when exhausted.
    pub(super) fn grace_next_probe_entry(&mut self) -> IOResultOr<Option<HashRow<'_>>> {
        let position = loop {
            let grace = self.grace_state.as_mut().expect("grace state must exist");
            if grace.probe_row_cursor < grace.probe_rows.len() {
                let position = grace.probe_row_cursor;
                grace.probe_row_cursor += 1;
                break position;
            }

            // Current probe rows exhausted, try loading more
            let partition_idx = match grace.current_partition_idx() {
                Some(idx) => idx,
                None => return Ok(IOResult::Done(None)),
            };
            match self.grace_try_load_next_probe_chunk(partition_idx)? {
                IOResult::Done(true) => continue,
                IOResult::Done(false) => return Ok(IOResult::Done(None)),
                IOResult::IO(io) => return Ok(IOResult::IO(io)),
            }
        };
        let grace = self.grace_state.as_ref().expect("grace state must exist");
        Ok(IOResult::Done(Some(grace.probe_rows.row(position))))
    }

    /// Try to load the next probe chunk for the given partition.
    /// Returns true if more probe entries were loaded, false if exhausted.
    fn grace_try_load_next_probe_chunk(&mut self, partition_idx: usize) -> IOResultOr<bool> {
        loop {
            let Some(probe_state) = self.probe_spill_state.as_ref() else {
                return Ok(IOResult::Done(false));
            };

            let Some(spilled) = probe_state.spill.find_partition(partition_idx) else {
                return Ok(IOResult::Done(false));
            };

            if spilled.current_chunk_idx >= spilled.chunks.len() {
                return Ok(IOResult::Done(false));
            }

            match self.grace_load_next_probe_chunk(partition_idx)? {
                IOResult::Done(true) => return Ok(IOResult::Done(true)),
                IOResult::Done(false) => continue,
                IOResult::IO(io) => return Ok(IOResult::IO(io)),
            }
        }
    }

    /// Evict current partition, advance to next. Returns true if more partitions. No IO.
    pub(super) fn grace_advance_partition(&mut self) -> bool {
        self.evict_all_loaded_partitions();
        let grace = self.grace_state.as_mut().expect("grace state must exist");
        grace.partition_list_idx += 1;
        grace.probe_rows.clear();
        grace.probe_row_cursor = 0;
        grace.load_state = GracePartitionLoadState::NeedBuildLoad;
        grace.partition_list_idx < grace.partitions_to_process.len()
    }

    /// Evict all currently loaded build partitions.
    fn evict_all_loaded_partitions(&mut self) {
        if let Some(spill_state) = self.spill_state.as_mut() {
            for partition in &mut spill_state.partitions {
                if matches!(partition.state, PartitionState::Loaded) && !partition.chunks.is_empty()
                {
                    partition.unload();
                }
            }
        }
        self.loaded_partitions_lru.borrow_mut().clear();
    }

    /// Load probe rows for a given partition into grace_state.probe_rows.
    /// Loads from in-memory buffers or from the first spill chunk.
    fn grace_load_probe_entries(&mut self, partition_idx: usize) -> IOResultOr<()> {
        {
            let grace = self.grace_state.as_mut().expect("grace state");
            grace.probe_rows.clear();
            grace.probe_row_cursor = 0;
        }

        let Some(probe_state) = self.probe_spill_state.as_mut() else {
            return Ok(IOResult::Done(()));
        };

        // First: check if there are in-memory rows for this partition. Move the
        // arena directly into grace_state so rows are not copied or duplicated.
        if !probe_state.spill.partition_buffers[partition_idx].is_empty() {
            let mem_freed = probe_state.spill.buffer_mem(partition_idx);
            let rows = std::mem::take(&mut probe_state.spill.partition_buffers[partition_idx]);
            probe_state.spill.buffers_mem -= mem_freed;
            probe_state.spill.buffered_row_bytes -= rows.row_bytes;
            let grace = self.grace_state.as_mut().expect("grace state");
            grace.probe_rows = rows;
            return Ok(IOResult::Done(()));
        }

        // Check if there are spill chunks
        let Some(spilled) = probe_state.spill.find_partition(partition_idx) else {
            return Ok(IOResult::Done(()));
        };
        if spilled.chunks.is_empty() {
            return Ok(IOResult::Done(()));
        }

        self.grace_load_next_probe_chunk(partition_idx)
            .map(|result| result.map(|_| ()))
    }

    /// Load the next probe spill chunk into `grace_state.probe_rows`.
    fn grace_load_next_probe_chunk(&mut self, partition_idx: usize) -> IOResultOr<bool> {
        loop {
            let action = {
                let probe_state = self.probe_spill_state.as_mut().expect("probe spill state");
                let file = probe_state.spill.temp_file.file.clone();
                let spilled = probe_state
                    .spill
                    .find_partition_mut(partition_idx)
                    .expect("probe partition must exist");
                let io_state = spilled.io_state.get();

                if unlikely(matches!(io_state, SpillIOState::Error)) {
                    return Err(
                        LimboError::InternalError("grace probe spill I/O failure".into()).into(),
                    );
                }

                if matches!(io_state, SpillIOState::WaitingForRead) {
                    GraceProbeChunkAction::WaitingForIO
                } else if matches!(io_state, SpillIOState::ReadComplete) {
                    GraceProbeChunkAction::ParseChunk { partition_idx }
                } else {
                    match spilled.current_chunk() {
                        Some(chunk) if chunk.size_bytes == 0 => {
                            spilled.current_chunk_idx += 1;
                            GraceProbeChunkAction::Restart
                        }
                        Some(_) => GraceProbeChunkAction::Read(spilled.read_current_chunk(&file)?),
                        None => GraceProbeChunkAction::NoMoreChunks,
                    }
                }
            };

            match action {
                GraceProbeChunkAction::WaitingForIO => {
                    io_yield_one!(Completion::new_yield());
                }
                GraceProbeChunkAction::ParseChunk { partition_idx } => {
                    return Ok(IOResult::Done(self.parse_grace_probe_chunk(partition_idx)?));
                }
                GraceProbeChunkAction::Read(c) => {
                    return_if_io!(check_completion_io(c));
                }
                GraceProbeChunkAction::Restart => continue,
                GraceProbeChunkAction::NoMoreChunks => return Ok(IOResult::Done(false)),
            }
        }
    }

    fn parse_grace_probe_chunk(&mut self, partition_idx: usize) -> Result<bool> {
        let rows = {
            let probe_state = self.probe_spill_state.as_mut().expect("probe spill state");
            let partition = probe_state
                .spill
                .find_partition_mut(partition_idx)
                .expect("probe partition must exist for parsing");
            let chunk = partition
                .current_chunk()
                .expect("probe chunk must exist while parsing");
            let expected_entries = chunk.num_entries;
            let data_len = partition.buffer_len();

            let chunk_buf = partition.read_buffer.write().take();
            let data = chunk_buf
                .as_ref()
                .map_or(&[][..], |buf| &buf.as_slice()[..data_len]);
            let mut rows = RowArena::with_capacity_hint(expected_entries, data_len)?;
            let mut offset = 0;
            while offset < data_len {
                // A probe chunk is read whole, so it holds whole rows.
                let Some(row_range) = spilled_row_range(data, offset)? else {
                    return Err(LimboError::Corrupt("hash table row: truncated".into()));
                };
                offset = row_range.end;
                rows.push_join_bytes(&data[row_range])?;
            }
            drop(chunk_buf);

            if unlikely(rows.len() != expected_entries) {
                return Err(LimboError::InternalError(format!(
                    "grace probe spill chunk entry count mismatch: expected {expected_entries}, got {}",
                    rows.len()
                )));
            }

            partition.buffer_len.store(0, atomic::Ordering::Release);
            partition.io_state.set(SpillIOState::None);
            partition.current_chunk_idx += 1;
            rows
        };

        let grace = self.grace_state.as_mut().expect("grace state");
        grace.probe_rows = rows;
        grace.probe_row_cursor = 0;
        Ok(!grace.probe_rows.is_empty())
    }

    /// Returns true if grace processing has any spilled partitions to process.
    pub(super) fn has_grace_partitions(&self) -> bool {
        self.probe_spill_state.is_some()
    }

    /// Close the hash table and free resources.
    pub(super) fn close(&mut self) {
        self.state = HashTableState::Closed;
        self.rows = RowArena::default();
        self.index = BucketIndex::default();
        self.distinct_index = DistinctIndex::default();
        self.matched = MatchedBits::default();
        self.num_entries = 0;
        self.mem_used = 0;
        self.loaded_partitions_lru.borrow_mut().clear();
        let _ = self.spill_state.take();
        self.probe_spill_state = None;
        self.grace_state = None;
    }
}

/// Propagates a synchronous completion failure and yields if the I/O is still
/// pending.
#[inline]
fn check_completion_io(c: Completion) -> IOResultOr<()> {
    if let Some(err) = c.get_error() {
        return Err(err.into());
    }

    if !c.finished() {
        return Ok(IOResult::IO(IOCompletions(c)));
    }

    Ok(IOResult::Done(()))
}

/// The bytes of the spilled row at `offset` of `buf`. A spill writes each row
/// as a varint of its length, then the row. Returns `None` when `buf` ends
/// before the row does.
fn spilled_row_range(buf: &[u8], offset: usize) -> Result<Option<Range<usize>>> {
    let Some((len, len_size)) = read_varint_partial(&buf[offset..])? else {
        return Ok(None);
    };
    let overflow = || LimboError::Corrupt("hash table row: length overflows usize".into());
    let len = usize::try_from(len).map_err(|_| overflow())?;
    let start = offset.checked_add(len_size).ok_or_else(overflow)?;
    let end = start.checked_add(len).ok_or_else(overflow)?;
    Ok((end <= buf.len()).then_some(start..end))
}

#[inline(always)]
fn probe_rows<'a, V: AsValueRef>(
    rows: &'a RowArena,
    index: &BucketIndex,
    hash: u64,
    probe_keys: &[V],
    collations: &[CollationSeq],
) -> Result<Option<BucketMatch<HashRow<'a>>>> {
    index.find_first(rows, hash, |row| {
        key_record_equals_values(
            row.keys_record(),
            probe_keys,
            collations,
            NullKeys::NeverEqual,
        )
    })
}

/// The header length of a record of 1 value whose serial type is 1 byte: one
/// byte for the header length and one byte for the serial type.
const SHORT_SINGLE_KEY_HEADER_LEN: usize = 2;

/// Whether a stored SQLite key record holds keys equal to borrowed `probe`
/// values under `collations`, without encoding `probe` into a heap record.
#[inline(always)]
fn key_record_equals_values<V: AsValueRef>(
    stored: &[u8],
    probe: &[V],
    collations: &[CollationSeq],
    nulls: NullKeys,
) -> Result<bool> {
    turso_assert_eq!(probe.len(), collations.len());

    if probe.len() == 1 {
        let collation = &collations[0];
        if let CollationSeq::Text(text_collation) = collation {
            let probe_val = probe[0].as_value_ref();

            match probe_val {
                ValueRef::Numeric(Numeric::Integer(p)) => {
                    if stored.len() >= SHORT_SINGLE_KEY_HEADER_LEN
                        && usize::from(stored[0]) == SHORT_SINGLE_KEY_HEADER_LEN
                    {
                        let value_bytes = &stored[SHORT_SINGLE_KEY_HEADER_LEN..];

                        if let Some((s, len)) = try_read_integer(value_bytes, stored[1]) {
                            if len == value_bytes.len() {
                                return Ok(s == p);
                            }
                        }
                    }
                }
                ValueRef::Text(probe_text) => {
                    if let Some(SingleBytesKey::Text(payload)) = decode_single_bytes_key(stored) {
                        if let Some(equal) =
                            text_collation.bytes_equal(payload, probe_text.as_str().as_bytes())
                        {
                            return Ok(equal);
                        }
                        let stored_text = TextRef::new(read_text(payload)?, TextSubtype::Text);
                        return Ok(collation.values_equal(ValueRef::Text(stored_text), probe_val));
                    }
                }
                ValueRef::Blob(probe_blob) => {
                    if let Some(SingleBytesKey::Blob(payload)) = decode_single_bytes_key(stored) {
                        return Ok(payload == probe_blob);
                    }
                }
                _ => {}
            }
        }
    }
    key_record_equals_values_slow(stored, probe, collations, nulls)
}

#[inline(never)]
fn key_record_equals_values_slow<V: AsValueRef>(
    stored: &[u8],
    probe: &[V],
    collations: &[CollationSeq],
    nulls: NullKeys,
) -> Result<bool> {
    let mut iter = ValueIterator::new(stored)?;
    for (probe_val, collation) in probe.iter().zip(collations) {
        let Some(stored_val) = iter.next() else {
            return Ok(false);
        };
        if !nulls.values_equal(stored_val?, probe_val.as_value_ref(), collation) {
            return Ok(false);
        }
    }
    Ok(iter.next().is_none())
}

/// Whether two key records hold equal keys. Equal bytes are equal keys, so
/// with [NullKeys::NeverEqual], `other` must hold no NULL. It holds none when
/// it is the key record of the row that the probe matched last, as in
/// [HashTable::next_match], because a probe with a NULL key matches no row.
/// Keys with different bytes can still be equal, such as 1 and 1.0, or text
/// under NOCASE, so those fall through to decoded comparison.
#[turso_macros::spec(requires: matches!(nulls, NullKeys::EqualEachOther) || !record_has_null(other))]
#[inline]
fn key_records_equal(
    stored: &[u8],
    other: &[u8],
    collations: &[CollationSeq],
    nulls: NullKeys,
) -> Result<bool> {
    if stored == other {
        return Ok(true);
    }
    if let [CollationSeq::Text(text_collation)] = collations {
        match (
            decode_single_bytes_key(stored),
            decode_single_bytes_key(other),
        ) {
            (
                Some(SingleBytesKey::Text(stored_payload)),
                Some(SingleBytesKey::Text(other_payload)),
            ) => {
                if let Some(equal) = text_collation.bytes_equal(stored_payload, other_payload) {
                    return Ok(equal);
                }

                let stored_text = TextRef::new(read_text(stored_payload)?, TextSubtype::Text);
                let other_text = TextRef::new(read_text(other_payload)?, TextSubtype::Text);
                return Ok(collations[0]
                    .values_equal(ValueRef::Text(stored_text), ValueRef::Text(other_text)));
            }
            (
                Some(SingleBytesKey::Blob(stored_payload)),
                Some(SingleBytesKey::Blob(other_payload)),
            ) => {
                return Ok(stored_payload == other_payload);
            }
            (Some(SingleBytesKey::Text(_)), Some(SingleBytesKey::Blob(_)))
            | (Some(SingleBytesKey::Blob(_)), Some(SingleBytesKey::Text(_))) => {
                return Ok(false);
            }
            _ => {}
        }
    }
    key_records_equal_slow(stored, other, collations, nulls)
}

/// Whether the values of a key record that can be read include a NULL.
#[cfg(anodized_panic)]
fn record_has_null(record: &[u8]) -> bool {
    ValueIterator::new(record)
        .is_ok_and(|mut values| values.any(|value| matches!(value, Ok(ValueRef::Null))))
}

enum SingleBytesKey<'a> {
    Text(&'a [u8]),
    Blob(&'a [u8]),
}

/// Decodes a 1-column TEXT or BLOB record whose serial type fits in 1 or 2
/// varint bytes (payload `<= 8,185` bytes).
#[inline(always)]
fn decode_single_bytes_key(record: &[u8]) -> Option<SingleBytesKey<'_>> {
    let (st, payload) = match *record.first()? {
        2 => {
            if record.len() < 2 {
                return None;
            }

            let st = usize::from(record[1]);

            if !(12..=0x7f).contains(&st) {
                return None;
            }

            (st, &record[2..])
        }
        3 => {
            // A 3-byte header holds 1 value with a 2-byte varint serial type
            // when byte 1 has its continuation bit set and byte 2 does not.
            if record.len() < 3 || record[1] < 0x80 || record[2] >= 0x80 {
                return None;
            }

            let st = (usize::from(record[1] & 0x7f) << 7) | usize::from(record[2]);

            if st < 12 {
                return None;
            }

            (st, &record[3..])
        }
        _ => return None,
    };
    let expected_len = (st - 12) >> 1;

    if payload.len() != expected_len {
        return None;
    }

    if (st & 1) == 1 {
        Some(SingleBytesKey::Text(payload))
    } else {
        Some(SingleBytesKey::Blob(payload))
    }
}

#[inline(never)]
fn key_records_equal_slow(
    stored: &[u8],
    probe: &[u8],
    collations: &[CollationSeq],
    nulls: NullKeys,
) -> Result<bool> {
    let mut stored_iter = ValueIterator::new(stored)?;
    let mut probe_iter = ValueIterator::new(probe)?;
    for collation in collations {
        let (Some(s), Some(p)) = (stored_iter.next(), probe_iter.next()) else {
            return Ok(false);
        };
        if !nulls.values_equal(s?, p?, collation) {
            return Ok(false);
        }
    }
    Ok(stored_iter.next().is_none() && probe_iter.next().is_none())
}

/// How NULL keys compare.
#[derive(Debug, Clone, Copy)]
enum NullKeys {
    /// Join: NULL equals nothing.
    NeverEqual,
    /// DISTINCT: NULL equals NULL.
    EqualEachOther,
}

impl NullKeys {
    #[inline]
    fn values_equal(self, v1: ValueRef, v2: ValueRef, collation: &CollationSeq) -> bool {
        match (self, v1, v2) {
            (Self::NeverEqual, ValueRef::Null, _) | (Self::NeverEqual, _, ValueRef::Null) => false,
            _ => collation.values_equal(v1, v2),
        }
    }
}

fn record_distinct_key_on_disk(
    places: &mut HashMap<u64, PackedDistinctKeyPlace>,
    hash: u64,
    offset: u64,
    len: usize,
) {
    let Some(place) = places.get_mut(&hash) else {
        return;
    };
    turso_assert!(
        !matches!(
            place.get(),
            DistinctKeyPlace::OnDisk { .. } | DistinctKeyPlace::OnDiskWithoutOffset
        ),
        "a buffered DISTINCT key cannot share its hash with a key already on disk"
    );
    if matches!(place.get(), DistinctKeyPlace::InBuffer { .. }) {
        *place = PackedDistinctKeyPlace::new(DistinctKeyPlace::OnDisk { offset, len });
    }
}

/// The memory that `map` grows by when it gets an entry with a new key. A map
/// grows only when it is full.
fn hash_map_growth_mem<K, V, S>(map: &HashMap<K, V, S>) -> usize {
    if map.len() < map.capacity() {
        return 0;
    }
    hash_map_table_mem::<K, V>(map.capacity() + 1) - hash_map_heap_mem(map)
}

/// The heap memory of the table of `map`.
fn hash_map_heap_mem<K, V, S>(map: &HashMap<K, V, S>) -> usize {
    hash_map_table_mem::<K, V>(map.capacity())
}

/// The heap memory of the table of a hash map with room for `capacity`
/// entries: a power of two buckets, each with an entry and a control byte. A
/// table of 4 or 8 buckets holds one entry less than its buckets, and a larger
/// table holds 7/8 of its buckets.
fn hash_map_table_mem<K, V>(capacity: usize) -> usize {
    let buckets = match capacity {
        0 => 0,
        1..=3 => 4,
        4..=7 => 8,
        _ => (capacity * 8 / 7).next_power_of_two(),
    };
    buckets * (std::mem::size_of::<(K, V)>() + 1)
}

#[cfg(test)]
mod hashtests {
    use super::*;
    use crate::alloc::vec;
    use crate::io::Buffer;
    use crate::types::{append_record, Value};
    use crate::MemoryIO;

    const NO_PAYLOAD: &[Value] = &[];

    fn build_record<V: AsValueRef>(record: &mut Vec<u8>, values: &[V]) -> Result<()> {
        record.clear();
        append_record(values, record_size(values)?, record)
    }

    #[test]
    fn test_hash_table_rejects_custom_collations() {
        unsafe extern "C" fn equal(
            _: usize,
            _: *const u8,
            _: usize,
            _: *const u8,
            _: usize,
        ) -> i32 {
            0
        }
        let io = Arc::new(MemoryIO::new());
        let custom =
            crate::function::ExternalCollation::new("hash_table_custom".into(), 0, equal, None);
        let config = HashTableConfig {
            collations: vec![CollationSeq::Text(custom.collation)],
            ..Default::default()
        };
        let err = match HashTable::new(config, io) {
            Ok(_) => panic!("custom-collated hash table should be rejected"),
            Err(err) => err,
        };
        assert!(err
            .to_string()
            .contains("custom collations are not supported by hash tables"));
    }

    #[test]
    fn test_hash_function_consistency() {
        // Test that the same keys produce the same hash
        let keys1 = vec![
            ValueRef::from_i64(42),
            ValueRef::Text(crate::types::TextRef::new(
                "hello",
                crate::types::TextSubtype::Text,
            )),
        ];
        let keys2 = vec![
            ValueRef::from_i64(42),
            ValueRef::Text(crate::types::TextRef::new(
                "hello",
                crate::types::TextSubtype::Text,
            )),
        ];
        let keys3 = vec![
            ValueRef::from_i64(43),
            ValueRef::Text(crate::types::TextRef::new(
                "hello",
                crate::types::TextSubtype::Text,
            )),
        ];

        let collations = vec![CollationSeq::BINARY, CollationSeq::BINARY];
        let hash1 = hash_join_key(&keys1, &collations);
        let hash2 = hash_join_key(&keys2, &collations);
        let hash3 = hash_join_key(&keys3, &collations);

        assert_eq!(hash1, hash2);
        assert_ne!(hash1, hash3);
    }

    #[test]
    fn test_hash_function_numeric_equivalence() {
        let collations = vec![CollationSeq::BINARY];

        // Zero variants should hash identically
        let h_zero = hash_join_key(&[ValueRef::from_f64(0.0)], &collations);
        let h_neg_zero = hash_join_key(&[ValueRef::from_f64(-0.0)], &collations);
        let h_int_zero = hash_join_key(&[ValueRef::from_i64(0)], &collations);
        assert_eq!(h_zero, h_neg_zero);
        assert_eq!(h_zero, h_int_zero);

        // Integer/float representations of the same numeric value should match
        let h_ten_int = hash_join_key(&[ValueRef::from_i64(10)], &collations);
        let h_ten_float = hash_join_key(&[ValueRef::from_f64(10.0)], &collations);
        assert_eq!(h_ten_int, h_ten_float);

        let h_neg_ten_int = hash_join_key(&[ValueRef::from_i64(-10)], &collations);
        let h_neg_ten_float = hash_join_key(&[ValueRef::from_f64(-10.0)], &collations);
        assert_eq!(h_neg_ten_int, h_neg_ten_float);

        // Positive/negative values should still differ
        assert_ne!(h_ten_int, h_neg_ten_int);
    }

    #[test]
    fn test_keys_equal() {
        let mut stored = vec![];
        build_record(
            &mut stored,
            &[Value::from_i64(42), Value::Text("hello".into())],
        )
        .unwrap();
        let key2 = vec![
            ValueRef::from_i64(42),
            ValueRef::Text(crate::types::TextRef::new(
                "hello",
                crate::types::TextSubtype::Text,
            )),
        ];
        let key3 = vec![
            ValueRef::from_i64(43),
            ValueRef::Text(crate::types::TextRef::new(
                "hello",
                crate::types::TextSubtype::Text,
            )),
        ];

        let collations = vec![CollationSeq::BINARY, CollationSeq::BINARY];
        assert!(
            key_record_equals_values(&stored, &key2, &collations, NullKeys::NeverEqual).unwrap()
        );
        assert!(
            !key_record_equals_values(&stored, &key3, &collations, NullKeys::NeverEqual).unwrap()
        );
    }

    /// The keys of `hash_join_key` can be `Value`s or `ValueRef`s, with the same
    /// hash.
    #[test]
    fn test_hash_same_for_values_and_value_refs() {
        let values = vec![
            Value::from_i64(10),
            Value::from_f64(-0.0),
            Value::Text("Hello ".to_string().into()),
            Value::from_blob(vec![1, 2, 3]),
        ];
        let refs: Vec<ValueRef> = values
            .iter()
            .map(|value| value.as_ref())
            .try_collect()
            .unwrap();
        for collation in [
            CollationSeq::BINARY,
            CollationSeq::NOCASE,
            CollationSeq::RTRIM,
        ] {
            let collations = vec![collation; values.len()];
            assert_eq!(
                hash_join_key(&values, &collations),
                hash_join_key(&refs, &collations)
            );
        }
    }

    #[test]
    fn test_hash_table_basic() {
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: 1024 * 1024,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            partition_count: None,
        };
        let mut ht = HashTable::new(config, io).unwrap();

        // Insert some entries (late materialization - only store rowids)
        let key1 = vec![Value::from_i64(1)];
        let _ = ht.insert(&key1, 100, NO_PAYLOAD, None).unwrap();

        let key2 = vec![Value::from_i64(2)];
        let _ = ht.insert(&key2, 200, NO_PAYLOAD, None).unwrap();

        let _ = ht.finalize_build(None);
        let mut metrics = HashJoinMetrics::default();

        // Probe for key1
        let result = ht.probe(&key1, Some(&mut metrics)).unwrap();
        assert!(result.is_some());
        let entry1 = result.unwrap();
        assert_eq!(entry1.key_values()[0].as_ref(), ValueRef::from_i64(1));
        assert_eq!(entry1.rowid, 100);

        // Probe for key2
        let result = ht.probe(&key2, Some(&mut metrics)).unwrap();
        assert!(result.is_some());
        let entry2 = result.unwrap();
        assert_eq!(entry2.key_values()[0].as_ref(), ValueRef::from_i64(2));
        assert_eq!(entry2.rowid, 200);

        // Probe for non-existent key
        let result = ht
            .probe(&[Value::from_i64(999)], Some(&mut metrics))
            .unwrap();
        assert!(result.is_none());
        assert_eq!(metrics.probe_calls, 3);
    }

    #[test]
    fn test_hash_table_collisions() {
        // Given ten distinct keys forced into full-hash, 32-bit tag, and same-bucket collisions
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: 1024 * 1024,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            partition_count: None,
        };
        let mut ht = HashTable::new(config, io).unwrap();
        for i in 0..10 {
            let key = [Value::from_i64(i)];
            let _ = ht.insert(&key, i * 100, NO_PAYLOAD, None).unwrap();
        }

        // When entries 0..4 share the exact 64-bit hash, 4..7 share the same bucket and 32-bit tag
        // with different middle bits, and 7..10 share only the bucket with different tags
        const SHARED_HASH: u64 = 0xDEAD_BEEF_0000_0003;
        for pos in 0..10 {
            let hash = if pos < 4 {
                SHARED_HASH
            } else if pos < 7 {
                SHARED_HASH ^ ((pos as u64) << 16)
            } else {
                (SHARED_HASH & 0xFFFF_FFFF) | ((pos as u64) << 32)
            };
            ht.rows.set_hash(pos, hash);
        }

        ht.index = BucketIndex::build(&ht.rows, false).unwrap();
        let collations = [CollationSeq::BINARY];

        // Then BucketIndex::find_first finds every row by its exact hash and
        // rejects tag-only or absent keys
        for i in 0..10 {
            let row_hash = ht.rows.hash(i);
            let matched = ht
                .index
                .find_first(&ht.rows, row_hash, |row| {
                    key_record_equals_values(
                        row.keys_record(),
                        &[Value::from_i64(i as i64)],
                        &collations,
                        NullKeys::NeverEqual,
                    )
                })
                .unwrap()
                .expect("colliding key must be found");
            assert_eq!(matched.row.rowid, (i as i64) * 100);
        }
        assert!(ht
            .index
            .find_first(&ht.rows, SHARED_HASH, |row| {
                key_record_equals_values(
                    row.keys_record(),
                    &[Value::from_i64(999)],
                    &collations,
                    NullKeys::NeverEqual,
                )
            })
            .unwrap()
            .is_none());
    }

    #[test]
    fn test_hash_table_duplicate_keys() {
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: 1024 * 1024,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            partition_count: None,
        };
        let mut ht = HashTable::new(config, io).unwrap();

        // Insert multiple entries with the same key
        let key = vec![Value::from_i64(42)];
        for i in 0..3 {
            let _ = ht.insert(&key, 1000 + i, NO_PAYLOAD, None).unwrap();
        }

        let _ = ht.finalize_build(None);

        // Probe should return first match
        let result = ht.probe(&key, None).unwrap();
        assert!(result.is_some());
        assert_eq!(result.unwrap().rowid, 1000);

        // next_match should return additional matches
        let result2 = ht.next_match().unwrap();
        assert!(result2.is_some());
        assert_eq!(result2.unwrap().rowid, 1001);

        let result3 = ht.next_match().unwrap();
        assert!(result3.is_some());
        assert_eq!(result3.unwrap().rowid, 1002);

        // No more matches
        let result4 = ht.next_match().unwrap();
        assert!(result4.is_none());
    }

    /// The rows of a key that were inserted far apart, with many rows between
    /// them, come out in insertion order from a bucket index with about one
    /// bucket per row.
    #[test]
    fn test_rows_of_a_key_inserted_far_apart_keep_insertion_order() {
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: usize::MAX,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            partition_count: None,
        };
        let mut ht = HashTable::new(config, io).unwrap();

        let num_keys = 6000;
        for round in 0..3 {
            for key in 0..num_keys {
                let rowid = round * num_keys + key;
                let _ = ht
                    .insert(&[Value::from_i64(key)], rowid, NO_PAYLOAD, None)
                    .unwrap();
            }
        }
        let _ = ht.finalize_build(None).unwrap();
        assert!(!ht.has_spilled());
        assert_eq!(ht.index.starts.len() - 1, ht.rows.len().next_power_of_two());

        for key in 0..num_keys {
            let first = ht.probe(&[Value::from_i64(key)], None).unwrap();
            let mut rowids = vec![first.expect("key should match").rowid];
            while let Some(entry) = ht.next_match().unwrap() {
                rowids.push(entry.rowid);
            }
            assert_eq!(rowids, vec![key, num_keys + key, 2 * num_keys + key]);
        }
    }

    /// A large in-memory DISTINCT finds the NOCASE duplicate of every key.
    #[test]
    fn test_large_nocase_distinct_finds_every_duplicate() {
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: usize::MAX,
            collations: vec![CollationSeq::NOCASE],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            partition_count: None,
        };
        let mut ht = HashTable::new(config, io).unwrap();
        let mut metrics = HashJoinMetrics::default();
        let num_keys = 20_000;
        for i in 0..num_keys {
            assert!(insert_distinct_text(
                &mut ht,
                &format!("key_{i}"),
                &mut metrics
            ));
        }
        for i in 0..num_keys {
            assert!(
                !insert_distinct_text(&mut ht, &format!("KEY_{i}"), &mut metrics),
                "NOCASE duplicate of key_{i}"
            );
        }
        assert!(!ht.has_spilled());
        assert_eq!(ht.num_entries, num_keys);
    }

    #[test]
    fn test_partition_from_hash() {
        // Test partition distribution
        let partitioning = Partitioning::new(16);
        let mut counts = [0usize; 16];
        for i in 0u64..10000 {
            let hash = i.wrapping_mul(0x9E3779B97F4A7C15); // Simple hash spreading
            let partition = partitioning.index(hash);
            assert!(partition < counts.len());
            counts[partition] += 1;
        }

        // Check reasonable distribution (each partition should have some entries)
        for count in counts {
            assert!(count > 0, "Each partition should have some entries");
        }
    }

    #[test]
    fn test_spill_chunk_tracking() {
        // Test that SpilledPartition can track multiple chunks
        let mut partition = SpilledPartition::new(5);
        assert_eq!(partition.partition_idx, 5);
        assert!(partition.chunks.is_empty());
        assert_eq!(partition.total_size_bytes(), 0);
        assert_eq!(partition.total_num_entries(), 0);

        // Add first chunk
        partition.add_chunk(0, 1000, 50).unwrap();
        assert_eq!(partition.chunks.len(), 1);
        assert_eq!(partition.total_size_bytes(), 1000);
        assert_eq!(partition.total_num_entries(), 50);

        // Add second chunk
        partition.add_chunk(1000, 500, 25).unwrap();
        assert_eq!(partition.chunks.len(), 2);
        assert_eq!(partition.total_size_bytes(), 1500);
        assert_eq!(partition.total_num_entries(), 75);

        // Check individual chunks
        assert_eq!(partition.chunks[0].file_offset, 0);
        assert_eq!(partition.chunks[0].size_bytes, 1000);
        assert_eq!(partition.chunks[1].file_offset, 1000);
        assert_eq!(partition.chunks[1].size_bytes, 500);
    }

    #[test]
    fn test_partition_count_override() {
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: 1024,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            partition_count: Some(64),
        };
        let mut ht = HashTable::new(config, io).unwrap();
        insert_many_force_spill(&mut ht, 0, 1024);
        let _ = ht.finalize_build(None).unwrap();
        assert!(ht.has_spilled());

        let spill_state = ht.spill_state.as_ref().expect("spill state exists");
        assert_eq!(spill_state.partitioning.count, 64);
    }

    #[test]
    fn test_adaptive_partition_count_bounds() {
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: 1024,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            partition_count: None,
        };
        let mut ht = HashTable::new(config, io).unwrap();
        insert_many_force_spill(&mut ht, 0, 1024);
        let _ = ht.finalize_build(None).unwrap();
        assert!(ht.has_spilled());

        let spill_state = ht.spill_state.as_ref().expect("spill state exists");
        let count = spill_state.partitioning.count;
        assert!(count.is_power_of_two());
        assert!(count >= MIN_PARTITIONS);
        assert!(count <= MAX_PARTITIONS);
    }

    #[test]
    fn test_spill_streaming_parse_multiple_chunks() {
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: 1024,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            partition_count: Some(16),
        };
        let mut ht = HashTable::new(config, io).unwrap();

        let key = vec![Value::from_i64(1)];
        for i in 0..2048 {
            match ht.insert(&key, i, NO_PAYLOAD, None).unwrap() {
                IOResult::Done(()) => {}
                IOResult::IO(_) => panic!("memory IO"),
            }
        }

        match ht.finalize_build(None).unwrap() {
            IOResult::Done(()) => {}
            IOResult::IO(_) => panic!("memory IO"),
        }
        assert!(ht.has_spilled());

        let partition_idx = ht.partition_for_keys(&key).unwrap();
        {
            let spill_state = ht.spill_state.as_ref().expect("spill state exists");
            let partition = spill_state
                .find_partition(partition_idx)
                .expect("partition exists");
            assert!(partition.chunks.len() > 1, "expected multiple spill chunks");
        }

        while let IOResult::IO(_) = ht.load_spilled_partition(partition_idx, None).unwrap() {}
        assert!(ht.is_partition_loaded(partition_idx));

        let entry = ht
            .probe_partition(partition_idx, &key, None)
            .unwrap()
            .unwrap();
        assert_eq!(entry.rowid, 0);

        let mut matches = 1usize;
        while ht.next_match().unwrap().is_some() {
            matches += 1;
        }
        assert_eq!(matches, 2048);
    }

    #[test]
    fn test_load_partition_empty_chunk() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: 1024,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            partition_count: Some(16),
        };
        let mut ht = HashTable::new(config, io.clone()).unwrap();
        let mut spill_state = SpillState::new(
            &io,
            crate::TempStore::Default,
            Partitioning::new(16),
            BufferIndex::Buckets,
            RowFormat::Join,
        )
        .unwrap();
        let mut partition = SpilledPartition::new(0);
        partition.add_chunk(0, 0, 0).unwrap();
        spill_state.push_partition(partition).unwrap();
        ht.spill_state = Some(spill_state);
        ht.state = HashTableState::Probing;

        while let IOResult::IO(_) = ht.load_spilled_partition(0, None).unwrap() {}
        assert!(ht.is_partition_loaded(0));
    }

    #[test]
    fn test_load_partition_truncated_chunk() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: 1024,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            partition_count: Some(16),
        };
        let mut ht = HashTable::new(config, io.clone()).unwrap();

        let mut rows = RowArena::default();
        let key = [Value::from_i64(1)];
        let row = NewJoinRow::new(1, 7, &key, NO_PAYLOAD).unwrap();
        rows.push_join_row(&row, usize::MAX).unwrap();
        let row = rows.row_bytes(0);
        let mut buf = std::vec::Vec::new();
        write_varint_to_vec(row.len() as u64, &mut buf);
        buf.extend_from_slice(row);
        let truncated = &buf[..buf.len() - 1];

        let mut spill_state = SpillState::new(
            &io,
            crate::TempStore::Default,
            Partitioning::new(16),
            BufferIndex::Buckets,
            RowFormat::Join,
        )
        .unwrap();
        let write_buf = Buffer::new_temporary(truncated.len());
        write_buf.as_mut_slice().copy_from_slice(truncated);
        let write_buf = Arc::new(write_buf);
        let completion = spill_state
            .temp_file
            .file
            .pwrite(0, write_buf, Completion::new_write(|_| {}))
            .unwrap();
        assert!(completion.finished(), "memory write should complete");
        spill_state.next_spill_offset = truncated.len() as u64;

        let mut partition = SpilledPartition::new(0);
        partition.add_chunk(0, truncated.len(), 1).unwrap();
        spill_state.push_partition(partition).unwrap();
        ht.spill_state = Some(spill_state);
        ht.state = HashTableState::Probing;

        let mut saw_err = false;
        loop {
            match ht.load_spilled_partition(0, None) {
                Ok(IOResult::Done(())) => break,
                Ok(IOResult::IO(_)) => continue,
                Err(_) => {
                    saw_err = true;
                    break;
                }
            }
        }

        assert!(saw_err, "truncated chunk should return an error");
    }

    #[test]
    fn test_hash_function_respects_collation_nocase() {
        use crate::types::{TextRef, TextSubtype};

        let keys1 = vec![ValueRef::Text(TextRef::new("Hello", TextSubtype::Text))];
        let keys2 = vec![ValueRef::Text(TextRef::new("hello", TextSubtype::Text))];

        // Under BINARY: hashes must differ
        let bin_coll = vec![CollationSeq::BINARY];
        let h1_bin = hash_join_key(&keys1, &bin_coll);
        let h2_bin = hash_join_key(&keys2, &bin_coll);
        assert_ne!(h1_bin, h2_bin);

        // Under NOCASE: hashes should be equal
        let nocase_coll = vec![CollationSeq::NOCASE];
        let h1_nc = hash_join_key(&keys1, &nocase_coll);
        let h2_nc = hash_join_key(&keys2, &nocase_coll);
        assert_eq!(h1_nc, h2_nc);
    }

    #[test]
    fn test_hash_nocase_preserves_non_ascii() {
        use crate::types::{TextRef, TextSubtype};

        // SQLite NOCASE only affects ASCII a-z/A-Z.
        // Non-ASCII characters like ü should hash identically regardless of case conversion.
        let keys1 = vec![ValueRef::Text(TextRef::new("über", TextSubtype::Text))];
        let keys2 = vec![ValueRef::Text(TextRef::new("ÜBER", TextSubtype::Text))];

        // Under NOCASE: ASCII portion differs (b/B), so hashes should differ
        // (because SQLite NOCASE doesn't handle Unicode case folding)
        let nocase_coll = vec![CollationSeq::NOCASE];
        let h1 = hash_join_key(&keys1, &nocase_coll);
        let h2 = hash_join_key(&keys2, &nocase_coll);

        // The 'b' and 'B' will be lowercased to 'b', but the 'ü' and 'Ü' are not
        // ASCII so they remain as-is. Since ü != Ü at byte level, hashes will differ.
        // This is correct SQLite NOCASE behavior (ASCII-only case folding).
        assert_ne!(
            h1, h2,
            "non-ASCII chars should not be case-folded by NOCASE"
        );
    }

    #[test]
    fn test_hash_nocase_embedded_nul_matches_equality() {
        use crate::types::{TextRef, TextSubtype};

        let nocase_coll = vec![CollationSeq::NOCASE];
        let keys1 = vec![ValueRef::Text(TextRef::new("A\0x", TextSubtype::Text))];
        let keys2 = vec![ValueRef::Text(TextRef::new("a\0y", TextSubtype::Text))];
        let keys3 = vec![ValueRef::Text(TextRef::new("a\0yz", TextSubtype::Text))];

        assert!(NullKeys::NeverEqual.values_equal(keys1[0], keys2[0], &CollationSeq::NOCASE));
        assert_eq!(
            hash_join_key(&keys1, &nocase_coll),
            hash_join_key(&keys2, &nocase_coll)
        );

        assert!(!NullKeys::NeverEqual.values_equal(keys1[0], keys3[0], &CollationSeq::NOCASE));
        assert_ne!(
            hash_join_key(&keys1, &nocase_coll),
            hash_join_key(&keys3, &nocase_coll)
        );
    }

    #[test]
    fn test_values_equal_with_collations() {
        use crate::types::{TextRef, TextSubtype};

        let h1 = ValueRef::Text(TextRef::new("Hello  ", TextSubtype::Text));
        let h2 = ValueRef::Text(TextRef::new("hello", TextSubtype::Text));

        // Binary: case / trailing spaces matter
        assert!(!NullKeys::NeverEqual.values_equal(h1, h2, &CollationSeq::BINARY));

        // NOCASE: case-insensitive but trailing spaces still matter -> likely false
        assert!(!NullKeys::NeverEqual.values_equal(h1, h2, &CollationSeq::NOCASE));

        // RTRIM: ignore trailing spaces, but case is still significant
        let h3 = ValueRef::Text(TextRef::new("Hello", TextSubtype::Text));
        assert!(NullKeys::NeverEqual.values_equal(h1, h3, &CollationSeq::RTRIM));
    }

    fn insert_many_force_spill(ht: &mut HashTable, start: i64, count: i64) {
        for i in 0..count {
            let rowid = start + i;
            let key = vec![Value::from_i64(rowid)];
            let _ = ht.insert(&key, rowid, NO_PAYLOAD, None);
        }
    }

    #[test]
    fn test_hash_table_spill_and_load_partition_round_trip() {
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            // very small budget to force spill
            mem_budget: 1024,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            ..Default::default()
        };
        let mut ht = HashTable::new(config, io).unwrap();

        // Insert enough fat rows to exceed budget and force spills
        insert_many_force_spill(&mut ht, 0, 1024);

        let _ = ht.finalize_build(None).unwrap();
        assert!(ht.has_spilled(), "hash table should have spilled");

        // Pick a key and find its partition
        let probe_key = vec![Value::from_i64(10)];
        let partition_idx = ht.partition_for_keys(&probe_key).unwrap();

        // Load that partition into memory
        match ht.load_spilled_partition(partition_idx, None).unwrap() {
            IOResult::Done(()) => {}
            IOResult::IO(_) => panic!("test harness must drive IO completions here"),
        }

        assert!(
            ht.is_partition_loaded(partition_idx),
            "partition must be resident after load_spilled_partition"
        );

        // Probe via partition API
        let entry = ht.probe_partition(partition_idx, &probe_key, None).unwrap();
        assert!(entry.is_some()); // here
        assert_eq!(entry.unwrap().rowid, 10);
    }

    /// Rows of every value type, and rows larger than an arena chunk, come back
    /// unchanged after the table moves them to its partitions, spills them and
    /// loads them again.
    #[test]
    fn test_spilled_rows_keep_their_values() {
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: 256 * 1024,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            ..Default::default()
        };
        let mut ht = HashTable::new(config, io).unwrap();
        let rows = vec![
            (
                vec![Value::from_i64(-5)],
                vec![Value::Null, Value::from_i64(i64::MIN)],
            ),
            (
                vec![Value::from_f64(-0.5)],
                vec![Value::from_f64(1e300), Value::from_text("payload")],
            ),
            (
                vec![Value::from_text("text key")],
                vec![Value::from_blob(vec![0, 255])],
            ),
            (
                vec![Value::from_blob(vec![1, 2, 3])],
                vec![Value::from_blob(vec![7; 2 * ROW_CHUNK_BYTES])],
            ),
            (
                vec![Value::from_text("x".repeat(ROW_CHUNK_BYTES))],
                vec![Value::from_i64(1)],
            ),
        ];
        for (rowid, (key, payload)) in rows.iter().enumerate() {
            while let IOResult::IO(_) = ht.insert(key, rowid as i64, payload, None).unwrap() {}
        }
        // More rows than the budget holds, so the rows above move to the
        // partitions and spill.
        insert_many_force_spill(&mut ht, 1000, 20_000);
        let _ = ht.finalize_build(None).unwrap();
        assert!(ht.has_spilled(), "hash table should have spilled");

        for (rowid, (key, payload)) in rows.iter().enumerate() {
            let partition_idx = ht.partition_for_keys(key).unwrap();
            if !ht.is_partition_loaded(partition_idx) {
                match ht.load_spilled_partition(partition_idx, None).unwrap() {
                    IOResult::Done(()) => {}
                    IOResult::IO(_) => panic!("test harness must drive IO completions here"),
                }
            }
            let row = ht
                .probe_partition(partition_idx, key, None)
                .unwrap()
                .unwrap_or_else(|| panic!("row {rowid} was not found"));
            assert_eq!(row.rowid, rowid as i64);
            assert_eq!(&row.key_values(), key);
            assert_eq!(&row.payload_values(), payload);
        }
    }

    #[test]
    fn test_insert_distinct_finds_keys_spilled_after_partition_load() {
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: 4 * 1024,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            partition_count: Some(4),
        };
        let mut ht = HashTable::new(config, io).unwrap();

        for key in 0..1024 {
            assert!(insert_distinct_i64(&mut ht, key));
            if key > 0 {
                assert!(
                    !insert_distinct_i64(&mut ht, key - 1),
                    "key {} inserted twice",
                    key - 1
                );
            }
        }
        assert!(ht.has_spilled());
    }

    /// Different keys with the same hash are rare, so the DISTINCT index links
    /// the entries of one hash. Every key must still be found when all keys
    /// share a hash, and a new key must still be missing.
    #[test]
    fn test_distinct_index_finds_keys_that_share_a_hash() {
        const HASH: u64 = 42;
        let collations = [CollationSeq::BINARY];
        let mut rows = RowArena::default();
        let mut index = DistinctIndex::default();

        for key in 0..10 {
            let key_values = [Value::from_i64(key)];
            assert!(matches!(
                index
                    .try_insert(&mut rows, HASH, &key_values, &collations, usize::MAX)
                    .unwrap(),
                DistinctInsertOutcome::Inserted(_)
            ));
        }

        for key in 0..10 {
            let key_values = [Value::from_i64(key)];
            assert!(
                matches!(
                    index
                        .try_insert(&mut rows, HASH, &key_values, &collations, usize::MAX)
                        .unwrap(),
                    DistinctInsertOutcome::Duplicate
                ),
                "key {key}"
            );
        }
        assert!(matches!(
            index
                .try_insert(
                    &mut rows,
                    HASH,
                    &[Value::from_i64(10)],
                    &collations,
                    usize::MAX
                )
                .unwrap(),
            DistinctInsertOutcome::Inserted(_)
        ));
    }

    /// An outer join keeps the build rows that no probe matched. Each match must
    /// mark its own row, also when several rows have the same key, and the rows
    /// of one key must come out in insertion order.
    #[test]
    fn test_unmatched_scan_after_matching_half_of_the_keys() {
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: usize::MAX,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Memory,
            track_matched: true,
            partition_count: None,
        };
        let mut ht = HashTable::new(config, io).unwrap();

        // Each even key has two build rows: rowid `key` and rowid `key + 10_000`.
        for key in 0..2000 {
            let _ = ht
                .insert(&[Value::from_i64(key)], key, NO_PAYLOAD, None)
                .unwrap();
            if key % 2 == 0 {
                let _ = ht
                    .insert(&[Value::from_i64(key)], key + 10_000, NO_PAYLOAD, None)
                    .unwrap();
            }
        }
        let _ = ht.finalize_build(None).unwrap();
        assert!(!ht.has_spilled());

        for key in (0..2000).step_by(2) {
            let first = ht.probe(&[Value::from_i64(key)], None).unwrap();
            assert_eq!(first.map(|entry| entry.rowid), Some(key));
            ht.mark_current_matched();
            let second = ht.next_match().unwrap();
            assert_eq!(second.map(|entry| entry.rowid), Some(key + 10_000));
            ht.mark_current_matched();
            assert!(ht.next_match().unwrap().is_none());
        }

        ht.begin_unmatched_scan();
        let mut unmatched = vec![];
        while let Some(entry) = ht.next_unmatched() {
            unmatched.push(entry.rowid);
        }
        unmatched.sort_unstable();
        let odd_keys: Vec<i64> = (1..2000).step_by(2).try_collect().unwrap();
        assert_eq!(unmatched, odd_keys);
    }

    fn insert_distinct_i64(ht: &mut HashTable, key: i64) -> bool {
        let key_values = [Value::from_i64(key)];
        let key_refs = [key_values[0].as_ref()];
        loop {
            if let IOResult::Done(inserted) = ht.insert_distinct(&key_refs, None).unwrap() {
                return inserted;
            }
        }
    }

    /// A spilled DISTINCT used to reload a partition from disk for every new key,
    /// which made a large DISTINCT quadratic (#8223). New keys must not read the
    /// disk at all; duplicates of keys on disk must still be found, including
    /// under NOCASE where the duplicate differs in case.
    #[test]
    fn test_insert_distinct_new_keys_do_not_reload_spilled_partitions() {
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: 4 * 1024,
            collations: vec![CollationSeq::NOCASE],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            partition_count: Some(4),
        };
        let mut ht = HashTable::new(config, io).unwrap();
        let mut metrics = HashJoinMetrics::default();

        // Insert enough rows to exceed the 4-partition spilled-DISTINCT batch
        // threshold (4 * 3/4 * ROW_CHUNK_BYTES = 192 KiB) regardless of how
        // keys distribute across partitions.
        const KEYS: usize = 16_384;

        for key in 0..KEYS {
            assert!(insert_distinct_text(
                &mut ht,
                &format!("key{key}"),
                &mut metrics
            ));
        }
        assert!(ht.has_spilled());
        assert!(metrics.spill_chunks > 0, "{metrics:?}");
        assert_eq!(metrics.load_bytes_read, 0, "{metrics:?}");

        for key in 0..KEYS {
            assert!(
                !insert_distinct_text(&mut ht, &format!("KEY{key}"), &mut metrics),
                "KEY{key} is a NOCASE duplicate of key{key}"
            );
        }
        assert!(metrics.load_bytes_read > 0, "{metrics:?}");
    }

    fn insert_distinct_text(ht: &mut HashTable, key: &str, metrics: &mut HashJoinMetrics) -> bool {
        let key_values = [Value::build_text(key.to_string())];
        let key_refs = [key_values[0].as_ref()];
        loop {
            if let IOResult::Done(inserted) = ht.insert_distinct(&key_refs, Some(metrics)).unwrap()
            {
                return inserted;
            }
        }
    }

    #[test]
    fn test_insert_distinct_duplicate_reads_only_its_own_key_from_disk() {
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: 4 * 1024,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            partition_count: Some(4),
        };
        let mut ht = HashTable::new(config, io).unwrap();
        let mut metrics = HashJoinMetrics::default();

        // Insert enough rows to exceed the 4-partition spilled-DISTINCT batch
        // threshold (4 * 3/4 * ROW_CHUNK_BYTES = 192 KiB) with key-only rows.
        const KEYS: usize = 16_384;

        for key in 0..KEYS {
            assert!(insert_distinct_text(
                &mut ht,
                &format!("key{key}"),
                &mut metrics
            ));
        }
        assert!(ht.has_spilled());

        for key in (0..KEYS).rev() {
            assert!(
                !insert_distinct_text(&mut ht, &format!("key{key}"), &mut metrics),
                "key{key} inserted twice"
            );
        }
        assert!(metrics.load_bytes_read > 0, "{metrics:?}");
        assert!(
            metrics.load_bytes_read <= metrics.spill_bytes_written,
            "each duplicate must read only its own key, not its whole partition: {metrics:?}"
        );
    }

    #[test]
    fn test_spilled_distinct_finds_long_nocase_keys_in_buffer_and_on_disk() {
        // Keys longer than 57 bytes miss the short-key fast path, so the
        // decoded compare decides, both for rows in partition buffers and for
        // rows read back from disk.
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: 4 * 1024,
            collations: vec![CollationSeq::NOCASE],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            partition_count: Some(4),
        };
        let mut ht = HashTable::new(config, io).unwrap();
        let mut metrics = HashJoinMetrics::default();
        let key = |i: usize| format!("long_key_{i:04}_{}", "p".repeat(80));

        for i in 0..512 {
            assert!(insert_distinct_text(&mut ht, &key(i), &mut metrics));
        }
        assert!(ht.has_spilled());

        for i in (0..512).rev() {
            assert!(
                !insert_distinct_text(&mut ht, &key(i).to_uppercase(), &mut metrics),
                "key {i} inserted twice"
            );
        }
        assert!(metrics.load_bytes_read > 0, "{metrics:?}");
        assert!(insert_distinct_text(&mut ht, &key(512), &mut metrics));
        assert!(!insert_distinct_text(
            &mut ht,
            &key(512).to_uppercase(),
            &mut metrics
        ));
    }

    #[test]
    fn test_insert_distinct_finds_duplicates_when_different_keys_share_a_hash() {
        assert_duplicates_found_when_every_spilled_key_is(DistinctKeyPlace::SharedByDifferentKeys);
    }

    #[test]
    fn test_insert_distinct_finds_duplicates_of_keys_on_disk_without_offset() {
        assert_duplicates_found_when_every_spilled_key_is(DistinctKeyPlace::OnDiskWithoutOffset);
    }

    fn assert_duplicates_found_when_every_spilled_key_is(place: DistinctKeyPlace) {
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: 4 * 1024,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            partition_count: Some(4),
        };
        let mut ht = HashTable::new(config, io).unwrap();
        let mut metrics = HashJoinMetrics::default();

        // Insert enough rows to exceed the 4-partition spilled-DISTINCT batch
        // threshold (4 * 3/4 * ROW_CHUNK_BYTES = 192 KiB) with key-only rows.
        const KEYS: usize = 16_384;

        for key in 0..KEYS {
            assert!(insert_distinct_text(
                &mut ht,
                &format!("key{key}"),
                &mut metrics
            ));
        }
        // Only the keys on disk get the place: a key in a buffer always has
        // the place InBuffer or SharedByDifferentKeys.
        let mut keys_on_disk = 0;
        for map in ht
            .spill_state
            .as_mut()
            .unwrap()
            .distinct_key_places
            .iter_mut()
        {
            for stored_place in map.values_mut() {
                if matches!(stored_place.get(), DistinctKeyPlace::OnDisk { .. }) {
                    *stored_place = PackedDistinctKeyPlace::new(place);
                    keys_on_disk += 1;
                }
            }
        }
        assert!(keys_on_disk > 0, "some keys should be on disk");

        for key in (0..KEYS).rev() {
            assert!(
                !insert_distinct_text(&mut ht, &format!("key{key}"), &mut metrics),
                "key{key} inserted twice"
            );
        }
        assert!(insert_distinct_text(&mut ht, "new key", &mut metrics));
    }

    #[test]
    fn test_distinct_key_place_map_entry_takes_two_u64s() {
        assert_eq!(
            std::mem::size_of::<(u64, PackedDistinctKeyPlace)>(),
            2 * std::mem::size_of::<u64>()
        );
    }

    #[test]
    fn test_packed_distinct_key_place_keeps_every_place() {
        let largest_offset = (1u64 << 40) - 2;
        let largest_len = (1usize << 24) - 1;
        let largest_index = (1usize << 24) - 4;
        for place in [
            DistinctKeyPlace::InBuffer { index: None },
            DistinctKeyPlace::InBuffer { index: Some(0) },
            DistinctKeyPlace::InBuffer { index: Some(12345) },
            DistinctKeyPlace::InBuffer {
                index: Some(largest_index),
            },
            DistinctKeyPlace::SharedByDifferentKeys,
            DistinctKeyPlace::OnDiskWithoutOffset,
            DistinctKeyPlace::OnDisk { offset: 0, len: 0 },
            DistinctKeyPlace::OnDisk {
                offset: 12345,
                len: 678,
            },
            DistinctKeyPlace::OnDisk {
                offset: largest_offset,
                len: largest_len,
            },
        ] {
            assert_eq!(PackedDistinctKeyPlace::new(place).get(), place);
        }
    }

    #[test]
    fn test_packed_distinct_key_place_without_room_for_buffer_index() {
        for index in [(1usize << 24) - 3, 1usize << 24, usize::MAX] {
            assert_eq!(
                PackedDistinctKeyPlace::new(DistinctKeyPlace::InBuffer { index: Some(index) })
                    .get(),
                DistinctKeyPlace::InBuffer { index: None }
            );
        }
    }

    /// Each key in a partition buffer of a spilled DISTINCT table has the place
    /// InBuffer with its index in the buffer, or SharedByDifferentKeys. The
    /// duplicate check of insert_distinct reads only that row of the buffer.
    #[test]
    fn test_insert_distinct_places_point_to_buffered_keys() {
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: 4 * 1024,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            partition_count: Some(4),
        };
        let mut ht = HashTable::new(config, io).unwrap();
        let mut metrics = HashJoinMetrics::default();

        // Each key twice in a row, then all keys again: a duplicate of a key
        // in a buffer and a duplicate of a key on disk.
        for key in 0..2048 {
            assert!(insert_distinct_text(
                &mut ht,
                &format!("key{key}"),
                &mut metrics
            ));
            assert!(!insert_distinct_text(
                &mut ht,
                &format!("key{key}"),
                &mut metrics
            ));
        }
        assert!(ht.has_spilled());

        let spill_state = ht.spill_state.as_ref().unwrap();
        let mut buffered_keys = 0;
        for (rows, places) in spill_state
            .partition_buffers
            .iter()
            .zip(&spill_state.distinct_key_places)
        {
            for position in 0..rows.len() {
                let place = places[&rows.hash(position)].get();
                assert!(
                    place
                        == DistinctKeyPlace::InBuffer {
                            index: Some(position)
                        }
                        || place == DistinctKeyPlace::SharedByDifferentKeys,
                    "row {position} of a buffer has the place {place:?}"
                );
                buffered_keys += 1;
            }
        }
        assert!(buffered_keys > 0, "some keys should still be in buffers");

        for key in 0..2048 {
            assert!(
                !insert_distinct_text(&mut ht, &format!("key{key}"), &mut metrics),
                "key{key} inserted twice"
            );
        }
        assert!(insert_distinct_text(&mut ht, "new key", &mut metrics));
    }

    #[test]
    fn test_packed_distinct_key_place_without_room_for_offset_or_len() {
        for place in [
            DistinctKeyPlace::OnDisk {
                offset: (1u64 << 40) - 1,
                len: 0,
            },
            DistinctKeyPlace::OnDisk {
                offset: 0,
                len: 1usize << 24,
            },
            DistinctKeyPlace::OnDisk {
                offset: u64::MAX,
                len: usize::MAX,
            },
        ] {
            assert_eq!(
                PackedDistinctKeyPlace::new(place).get(),
                DistinctKeyPlace::OnDiskWithoutOffset
            );
        }
    }

    #[test]
    fn test_loaded_partition_releases_read_buffer() {
        // Given a spilled hash table with 16 partitions where some partitions spill and others stay in memory
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: 1024,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            partition_count: Some(16),
        };
        let mut ht = HashTable::new(config, io).unwrap();
        for key in 0..400i64 {
            let k = [Value::from_i64(key)];
            while let IOResult::IO(_) = ht.insert(&k, key, NO_PAYLOAD, None).unwrap() {}
        }
        while let IOResult::IO(_) = ht.finalize_build(None).unwrap() {}
        assert!(ht.has_spilled());

        // When loading every spilled partition from disk
        let spilled_indices: Vec<usize> = ht
            .spill_state
            .as_ref()
            .unwrap()
            .partitions
            .iter()
            .filter(|p| !p.chunks.is_empty())
            .map(|p| p.partition_idx)
            .try_collect()
            .unwrap();
        assert!(!spilled_indices.is_empty());
        for pidx in &spilled_indices {
            while let IOResult::IO(_) = ht.load_spilled_partition(*pidx, None).unwrap() {}
        }

        // Then each loaded partition is found under its index and its read buffer is released
        let spill_state = ht.spill_state.as_ref().unwrap();
        for &pidx in &spilled_indices {
            let partition = spill_state.find_partition(pidx).unwrap();
            assert_eq!(partition.partition_idx, pidx);
            assert!(partition.read_buffer.read().is_none());
        }
    }

    #[test]
    fn test_partition_lru_eviction() {
        let io = Arc::new(MemoryIO::new());
        // tiny mem_budget so only ~1 partition can stay resident
        let config = HashTableConfig {
            mem_budget: 8 * 1024,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            partition_count: None,
        };
        let mut ht = HashTable::new(config, io).unwrap();

        // Insert two disjoint key ranges that will hash to different partitions
        insert_many_force_spill(&mut ht, 0, 256);
        insert_many_force_spill(&mut ht, 256, 1024);

        let _ = ht.finalize_build(None).unwrap();
        assert!(ht.has_spilled());

        let key_a = vec![Value::from_i64(1)];
        let key_b = vec![Value::from_i64(10_001)];
        let pa = ht.partition_for_keys(&key_a).unwrap();
        let pb = ht.partition_for_keys(&key_b).unwrap();
        assert_ne!(pa, pb);

        // Load partition A
        while let IOResult::IO(_) = ht.load_spilled_partition(pa, None).unwrap() {}
        assert!(ht.is_partition_loaded(pa));

        // Now load partition B, this should (under tight memory) evict A
        let _ = ht.load_spilled_partition(pb, None).unwrap();
        assert!(ht.is_partition_loaded(pb));

        // Depending on mem_budget and actual entry sizes, A should now be evicted
        // We can't *guarantee* that without knowing exact sizes, but in practice
        // this test will detect regressions in the LRU bookkeeping.
        assert!(
            !ht.is_partition_loaded(pa) || ht.loaded_partitions_mem() <= ht.mem_budget,
            "either partition A is evicted, or loaded memory is within budget"
        );
    }

    #[test]
    fn test_loaded_partitions_mem_counts_every_reloaded_partition() {
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: 8 * 1024,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            partition_count: None,
        };
        let mut ht = HashTable::new(config, io).unwrap();
        insert_many_force_spill(&mut ht, 0, 4096);
        let _ = ht.finalize_build(None).unwrap();
        assert!(ht.has_spilled());

        let mut partitions = Vec::new();
        for k in 0..4096 {
            let p = ht.partition_for_keys(&[Value::from_i64(k)]).unwrap();
            if !partitions.contains(&p) {
                partitions.push(p);
            }
        }
        assert!(partitions.len() > 1);
        let load_all = |ht: &mut HashTable| {
            for &p in &partitions {
                while let IOResult::IO(_) = ht.load_spilled_partition(p, None).unwrap() {}
            }
        };
        let loaded_count = |ht: &HashTable| {
            let spill_state = ht.spill_state.as_ref().unwrap();
            spill_state
                .partitions
                .iter()
                .filter(|p| matches!(p.state, PartitionState::Loaded))
                .count()
        };

        // First pass with an unlimited budget: every partition stays resident.
        ht.mem_budget = usize::MAX / 2;
        load_all(&mut ht);
        let total = ht.loaded_partitions_mem();
        let resident = loaded_count(&ht);
        assert!(
            total > 0 && resident > 1,
            "several partitions must be loaded"
        );

        // Reload everything with a budget that fits the total exactly. Each
        // partition must be counted once, so nothing may be evicted.
        ht.evict_all_loaded_partitions();
        assert_eq!(ht.loaded_partitions_mem(), 0);
        ht.mem_budget = ht.mem_used + total;
        load_all(&mut ht);
        assert_eq!(ht.loaded_partitions_mem(), total);
        assert_eq!(
            loaded_count(&ht),
            resident,
            "loading within the budget must not evict loaded partitions"
        );
    }

    #[test]
    fn test_probe_partition_with_duplicate_keys() {
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: 8 * 1024,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            partition_count: None,
        };
        let mut ht = HashTable::new(config, io).unwrap();

        let key = vec![Value::from_i64(42)];
        for i in 0..1024 {
            match ht.insert(&key, 1000 + i, NO_PAYLOAD, None).unwrap() {
                IOResult::Done(()) => {}
                IOResult::IO(_) => panic!("memory IO"),
            }
        }
        match ht.finalize_build(None).unwrap() {
            IOResult::Done(()) => {}
            IOResult::IO(_) => panic!("memory IO"),
        }

        assert!(ht.has_spilled());
        let partition_idx = ht.partition_for_keys(&key).unwrap();

        match ht.load_spilled_partition(partition_idx, None).unwrap() {
            IOResult::Done(()) => {}
            IOResult::IO(_) => panic!("memory IO"),
        }
        assert!(ht.is_partition_loaded(partition_idx));

        // First probe should give us the first rowid
        let entry1 = ht
            .probe_partition(partition_idx, &key, None)
            .unwrap()
            .unwrap();
        assert_eq!(entry1.rowid, 1000);

        // Then iterate through the rest with next_match
        for i in 0..1023 {
            let next = ht.next_match().unwrap().unwrap();
            assert_eq!(next.rowid, 1001 + i);
        }
        assert!(ht.next_match().unwrap().is_none());
    }

    #[test]
    fn test_hash_table_with_payload() {
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: 1024 * 1024,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            partition_count: None,
        };
        let mut ht = HashTable::new(config, io).unwrap();

        // Insert entries with payload values (simulating cached result columns)
        let key1 = vec![Value::from_i64(1)];
        let payload1 = vec![
            Value::Text("Alice".into()),
            Value::from_i64(30),
            Value::from_f64(1000.50),
        ];
        let _ = ht.insert(&key1, 100, &payload1, None).unwrap();

        let key2 = vec![Value::from_i64(2)];
        let payload2 = vec![
            Value::Text("Bob".into()),
            Value::from_i64(25),
            Value::from_f64(2000.75),
        ];
        let _ = ht.insert(&key2, 200, &payload2, None).unwrap();

        let _ = ht.finalize_build(None);

        // Probe and verify payload is returned correctly
        let result = ht.probe(&key1, None).unwrap();
        assert!(result.is_some());
        let entry1 = result.unwrap();
        assert_eq!(entry1.rowid, 100);
        let entry1_payload = entry1.payload_values();
        assert_eq!(entry1_payload.len(), 3);
        assert_eq!(entry1_payload[0], Value::Text("Alice".into()));
        assert_eq!(entry1_payload[1], Value::from_i64(30));
        assert_eq!(entry1_payload[2], Value::from_f64(1000.50));

        let result = ht.probe(&key2, None).unwrap();
        assert!(result.is_some());
        let entry2 = result.unwrap();
        assert_eq!(entry2.rowid, 200);
        let entry2_payload = entry2.payload_values();
        assert_eq!(entry2_payload[0], Value::Text("Bob".into()));
        assert_eq!(entry2_payload[1], Value::from_i64(25));
        assert_eq!(entry2_payload[2], Value::from_f64(2000.75));
    }

    #[test]
    fn test_hash_table_payload_with_nulls() {
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: 1024 * 1024,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            partition_count: None,
        };
        let mut ht = HashTable::new(config, io).unwrap();

        // Insert entry with NULL values in payload
        let key = vec![Value::from_i64(1)];
        let payload = vec![Value::Null, Value::Text("test".into()), Value::Null];
        let _ = ht.insert(&key, 100, &payload, None).unwrap();

        let _ = ht.finalize_build(None);

        let result = ht.probe(&key, None).unwrap();
        assert!(result.is_some());
        let entry = result.unwrap();
        let payload_values = entry.payload_values();
        assert_eq!(payload_values.len(), 3);
        assert_eq!(payload_values[0], Value::Null);
        assert_eq!(payload_values[1], Value::Text("test".into()));
        assert_eq!(payload_values[2], Value::Null);
    }

    #[test]
    fn test_null_keys_are_skipped() {
        // In SQL, NULL = NULL is false (actually NULL which is falsy).
        // Hash joins should skip rows with NULL keys during both insert and probe.
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: 1024 * 1024,
            collations: vec![CollationSeq::BINARY, CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            partition_count: None,
        };
        let mut ht = HashTable::new(config, io).unwrap();

        // Insert entry with NULL key - should be silently skipped
        let null_key = vec![Value::Null, Value::from_i64(1)];
        let _ = ht.insert(&null_key, 100, NO_PAYLOAD, None).unwrap();

        // Insert entry with non-NULL keys
        let valid_key = vec![Value::from_i64(1), Value::from_i64(2)];
        let _ = ht.insert(&valid_key, 200, NO_PAYLOAD, None).unwrap();

        // Insert another entry where second key is NULL
        let null_key2 = vec![Value::from_i64(1), Value::Null];
        let _ = ht.insert(&null_key2, 300, NO_PAYLOAD, None).unwrap();

        let _ = ht.finalize_build(None);

        // Only one entry should be in the table (the one with valid keys)
        assert_eq!(ht.num_entries, 1);

        // Probing with NULL key should return None
        let result = ht.probe(&null_key, None).unwrap();
        assert!(result.is_none());

        // Probing with valid key should return the entry
        let result = ht.probe(&valid_key, None).unwrap();
        assert!(result.is_some());
        assert_eq!(result.unwrap().rowid, 200);

        // Probing with NULL in second position should also return None
        let result = ht.probe(&null_key2, None).unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn test_hash_table_payload_with_blobs() {
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: 1024 * 1024,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            partition_count: None,
        };
        let mut ht = HashTable::new(config, io).unwrap();

        // Insert entry with blob payload
        let key = vec![Value::from_i64(1)];
        let blob_data = std::vec![0xDE, 0xAD, 0xBE, 0xEF];
        let payload = vec![
            Value::from_slice(&blob_data).expect(crate::alloc::ALLOC_ERR_MSG),
            Value::from_i64(42),
        ];
        let _ = ht.insert(&key, 100, &payload, None).unwrap();

        let _ = ht.finalize_build(None);

        let result = ht.probe(&key, None).unwrap();
        assert!(result.is_some());
        let entry = result.unwrap();
        let payload_values = entry.payload_values();
        assert_eq!(payload_values.len(), 2);
        assert_eq!(
            payload_values[0],
            Value::from_slice(&blob_data).expect(crate::alloc::ALLOC_ERR_MSG)
        );
        assert_eq!(payload_values[1], Value::from_i64(42));
    }

    #[test]
    fn test_hash_table_payload_duplicate_keys() {
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: 1024 * 1024,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            partition_count: None,
        };
        let mut ht = HashTable::new(config, io).unwrap();

        // Insert multiple entries with the same key but different payloads
        let key = vec![Value::from_i64(42)];
        let _ = ht
            .insert(
                &key,
                100,
                &[Value::Text("first".into()), Value::from_i64(1)],
                None,
            )
            .unwrap();
        let _ = ht
            .insert(
                &key,
                200,
                &[Value::Text("second".into()), Value::from_i64(2)],
                None,
            )
            .unwrap();
        let _ = ht
            .insert(
                &key,
                300,
                &[Value::Text("third".into()), Value::from_i64(3)],
                None,
            )
            .unwrap();

        let _ = ht.finalize_build(None);

        // First probe should return first match
        let result = ht.probe(&key, None).unwrap();
        assert!(result.is_some());
        let entry1 = result.unwrap();
        assert_eq!(entry1.rowid, 100);
        assert_eq!(entry1.payload_values()[0], Value::Text("first".into()));
        assert_eq!(entry1.payload_values()[1], Value::from_i64(1));

        // next_match should return subsequent matches with their payloads
        let entry2 = ht.next_match().unwrap().unwrap();
        assert_eq!(entry2.rowid, 200);
        assert_eq!(entry2.payload_values()[0], Value::Text("second".into()));
        assert_eq!(entry2.payload_values()[1], Value::from_i64(2));

        let entry3 = ht.next_match().unwrap().unwrap();
        assert_eq!(entry3.rowid, 300);
        assert_eq!(entry3.payload_values()[0], Value::Text("third".into()));
        assert_eq!(entry3.payload_values()[1], Value::from_i64(3));

        // No more matches
        assert!(ht.next_match().unwrap().is_none());
    }
    // ── Grace hash join tests ──────────────────────────────────────

    /// Helper: build a spilled hash table with given keys and payloads
    fn make_spilled_ht_with_payload(
        io: Arc<dyn IO>,
        build_keys: &[(i64, Vec<Value>)], // (rowid, key_values)
        payload: bool,
    ) -> HashTable {
        let config = HashTableConfig {
            mem_budget: 1024, // tiny, forces spill
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            ..Default::default()
        };
        let mut ht = HashTable::new(config, io).unwrap();
        for (rowid, keys) in build_keys {
            let payload_values = if payload {
                vec![Value::Text(format!("payload_{rowid}").into())]
            } else {
                vec![]
            };
            let _ = ht.insert(keys, *rowid, &payload_values, None);
        }
        let _ = ht.finalize_build(None).unwrap();
        ht
    }

    /// Mirrors the probe loop: a probe row whose partition is on disk is
    /// buffered for grace processing. Returns whether the row was buffered.
    fn buffer_probe_row_if_spilled(ht: &mut HashTable, key: &[Value], rowid: i64) -> bool {
        let hash = ht.hash_keys(key);
        if ht.is_partition_loaded(ht.partition_index(hash)) {
            return false;
        }
        let _ = ht.buffer_probe_row(hash, key, rowid, None).unwrap();
        true
    }

    /// Helper: run grace processing with the new fine-grained API.
    /// Returns (build_rowid, probe_rowid) pairs for all matches found.
    fn run_grace_processing(ht: &mut HashTable) -> Vec<(i64, i64)> {
        let _ = ht.finalize_probe_spill(None).unwrap();
        let mut matches = vec![];

        if !ht.grace_begin().unwrap() {
            return matches;
        }

        // Partition loop
        loop {
            match ht.grace_load_current_partition(None).unwrap() {
                IOResult::Done(true) => {}
                IOResult::Done(false) => break,
                _ => panic!("unexpected IO"),
            }

            // Probe entry loop
            loop {
                let entry = match ht.grace_next_probe_entry().unwrap() {
                    IOResult::Done(entry) => entry,
                    IOResult::IO(_) => panic!("unexpected IO"),
                };
                let Some(entry) = entry else {
                    break;
                };

                // Use probe_partition + next_match to find build matches
                let key_values = entry.key_values();
                let probe_rowid = entry.rowid();
                let partition_idx = ht.partition_for_keys(&key_values).unwrap();

                if ht
                    .probe_partition(partition_idx, &key_values, None)
                    .unwrap()
                    .is_some()
                {
                    // First match from probe_partition
                    let build_entry = ht
                        .probe_partition(partition_idx, &key_values, None)
                        .unwrap();
                    // Re-probe to get entry again
                    if let Some(build_entry) = build_entry {
                        matches.push((build_entry.rowid, probe_rowid));
                    }
                    // Get additional matches via next_match
                    while let Some(build_entry) = ht.next_match().unwrap() {
                        matches.push((build_entry.rowid, probe_rowid));
                    }
                }
            }

            if !ht.grace_advance_partition() {
                break;
            }
        }
        matches
    }

    #[test]
    fn test_grace_basic() {
        let io = Arc::new(MemoryIO::new());
        let build_keys: Vec<(i64, Vec<Value>)> = (0..200)
            .map(|i| (i, vec![Value::from_i64(i)]))
            .try_collect()
            .unwrap();
        let mut ht = make_spilled_ht_with_payload(io, &build_keys, true);
        assert!(ht.has_spilled(), "should have spilled");

        // Buffer probe rows for keys that map to spilled partitions
        let mut buffered = 0;
        for i in 0..200 {
            if buffer_probe_row_if_spilled(&mut ht, &[Value::from_i64(i)], i + 1000) {
                buffered += 1;
            }
        }
        assert!(buffered > 0, "should have buffered some probe rows");

        let matches = run_grace_processing(&mut ht);

        // Every buffered probe row should have found a match
        assert_eq!(
            matches.len(),
            buffered,
            "each buffered probe row should match exactly one build row"
        );
        // Verify correctness: build_rowid should equal probe_rowid - 1000
        for (build_rowid, probe_rowid) in &matches {
            assert_eq!(
                *build_rowid,
                probe_rowid - 1000,
                "build_rowid should match probe key"
            );
        }
    }

    #[test]
    fn test_grace_no_spill_noop() {
        let io = Arc::new(MemoryIO::new());
        // Use large budget so nothing spills
        let config = HashTableConfig {
            mem_budget: 1024 * 1024,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            ..Default::default()
        };
        let mut ht = HashTable::new(config, io).unwrap();
        for i in 0..10 {
            let _ = ht.insert(&[Value::from_i64(i)], i, NO_PAYLOAD, None);
        }
        let _ = ht.finalize_build(None).unwrap();
        assert!(!ht.has_spilled(), "should NOT have spilled");

        // grace_begin should return false since nothing was spilled
        assert!(
            !ht.grace_begin().unwrap(),
            "grace_begin should return false when nothing spilled"
        );
    }

    #[test]
    fn test_grace_duplicate_keys() {
        let io = Arc::new(MemoryIO::new());
        // Insert multiple build rows with same key
        let mut build_keys: Vec<(i64, Vec<Value>)> = vec![];
        for i in 0..100 {
            // 3 build rows per key value
            build_keys.push((i * 3, vec![Value::from_i64(i)]));
            build_keys.push((i * 3 + 1, vec![Value::from_i64(i)]));
            build_keys.push((i * 3 + 2, vec![Value::from_i64(i)]));
        }
        let mut ht = make_spilled_ht_with_payload(io, &build_keys, false);
        assert!(ht.has_spilled());

        // Buffer probe rows
        let mut buffered_keys = vec![];
        for i in 0..100 {
            if buffer_probe_row_if_spilled(&mut ht, &[Value::from_i64(i)], i + 500) {
                buffered_keys.push(i);
            }
        }

        let matches = run_grace_processing(&mut ht);

        // Each buffered probe key should match 3 build rows
        assert_eq!(
            matches.len(),
            buffered_keys.len() * 3,
            "each probe key should find 3 matches"
        );
    }

    #[test]
    fn test_grace_empty_partitions() {
        let io = Arc::new(MemoryIO::new());
        // Build with keys 0..100, probe with keys 200..300 (no overlap)
        let build_keys: Vec<(i64, Vec<Value>)> = (0..200)
            .map(|i| (i, vec![Value::from_i64(i)]))
            .try_collect()
            .unwrap();
        let mut ht = make_spilled_ht_with_payload(io, &build_keys, false);
        assert!(ht.has_spilled());

        // Buffer probe rows with non-matching keys
        for i in 1000..1050 {
            buffer_probe_row_if_spilled(&mut ht, &[Value::from_i64(i)], i);
        }

        let matches = run_grace_processing(&mut ht);
        assert_eq!(
            matches.len(),
            0,
            "non-matching keys should produce no matches"
        );
    }

    #[test]
    fn test_grace_null_keys() {
        let io = Arc::new(MemoryIO::new());
        let build_keys: Vec<(i64, Vec<Value>)> = (0..200)
            .map(|i| (i, vec![Value::from_i64(i)]))
            .try_collect()
            .unwrap();
        let mut ht = make_spilled_ht_with_payload(io, &build_keys, false);
        assert!(ht.has_spilled());

        // Buffer a probe row with NULL key - should be skipped
        let null_key = vec![Value::Null];
        // NULL keys can't match, so we just verify no crash
        let zero_key = [Value::from_i64(0)];
        let zero_hash = ht.hash_keys(&zero_key);
        let partition_idx = ht.partition_index(zero_hash);
        if !ht.is_partition_loaded(partition_idx) {
            // Buffer with a valid key to ensure grace processing runs
            let _ = ht
                .buffer_probe_row(zero_hash, &zero_key, 999, None)
                .unwrap();
        }
        // Buffer a null key row to the same partition
        let null_hash = ht.hash_keys(&null_key);
        let _ = ht
            .buffer_probe_row(null_hash, &null_key, 888, None)
            .unwrap();

        let _ = ht.finalize_probe_spill(None).unwrap();
        // Should not crash; NULL key entries should return from grace_next_probe_entry
        assert!(
            ht.grace_begin().unwrap(),
            "should have partitions to process"
        );
        loop {
            match ht.grace_load_current_partition(None).unwrap() {
                IOResult::Done(true) => {}
                IOResult::Done(false) => break,
                _ => panic!("unexpected IO"),
            }
            loop {
                let entry = match ht.grace_next_probe_entry().unwrap() {
                    IOResult::Done(entry) => entry,
                    IOResult::IO(_) => panic!("unexpected IO"),
                };
                if entry.is_none() {
                    break;
                }
                // NULL key probe entries are still returned; the VDBE's HashProbe
                // handles NULL skip. Just verify no crash.
            }
            if !ht.grace_advance_partition() {
                break;
            }
        }
    }

    #[test]
    fn test_grace_with_payload() {
        let io = Arc::new(MemoryIO::new());
        let build_keys: Vec<(i64, Vec<Value>)> = (0..200)
            .map(|i| (i, vec![Value::from_i64(i)]))
            .try_collect()
            .unwrap();
        let mut ht = make_spilled_ht_with_payload(io, &build_keys, true);
        assert!(ht.has_spilled());

        // Buffer some probe rows
        let mut buffered = 0;
        for i in 0..200 {
            if buffer_probe_row_if_spilled(&mut ht, &[Value::from_i64(i)], i + 1000) {
                buffered += 1;
            }
        }

        let _ = ht.finalize_probe_spill(None).unwrap();
        assert!(
            ht.grace_begin().unwrap(),
            "should have partitions to process"
        );

        let mut match_count = 0;
        loop {
            match ht.grace_load_current_partition(None).unwrap() {
                IOResult::Done(true) => {}
                IOResult::Done(false) => break,
                _ => panic!("unexpected IO"),
            }
            loop {
                let entry = match ht.grace_next_probe_entry().unwrap() {
                    IOResult::Done(entry) => entry,
                    IOResult::IO(_) => panic!("unexpected IO"),
                };
                let Some(entry) = entry else {
                    break;
                };
                let key_values = entry.key_values();
                let partition_idx = ht.partition_for_keys(&key_values).unwrap();
                if let Some(build_entry) = ht
                    .probe_partition(partition_idx, &key_values, None)
                    .unwrap()
                {
                    // Check payload was correctly round-tripped
                    let expected_payload = format!("payload_{}", build_entry.rowid);
                    let payload_values = build_entry.payload_values();
                    assert_eq!(payload_values.len(), 1);
                    match &payload_values[0] {
                        Value::Text(t) => assert_eq!(t.as_str(), expected_payload.as_str()),
                        other => panic!("expected text payload, got {other:?}"),
                    }
                    match_count += 1;
                }
            }
            if !ht.grace_advance_partition() {
                break;
            }
        }
        assert_eq!(match_count, buffered);
    }

    #[test]
    fn test_grace_unmatched_scan_uses_current_partition() {
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: 4096,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: true,
            partition_count: Some(4),
        };
        let mut ht = HashTable::new(config, io).unwrap();

        for i in 0..400 {
            let key = vec![Value::from_i64(i)];
            let _ = ht.insert(&key, i, NO_PAYLOAD, None);
        }
        let _ = ht.finalize_build(None).unwrap();
        assert!(ht.has_spilled(), "should have spilled");

        let mut keys_by_partition = std::collections::BTreeMap::<usize, Vec<i64>>::new();
        for i in 0..400 {
            let partition_idx = ht.partition_for_keys(&[Value::from_i64(i)]).unwrap();
            keys_by_partition
                .entry(partition_idx)
                .or_insert_with(|| vec![])
                .push(i);
        }

        let partitions_to_process: Vec<usize> = ht
            .spill_state
            .as_ref()
            .expect("spill state")
            .partitions
            .iter()
            .filter(|partition| !partition.chunks.is_empty())
            .map(|partition| partition.partition_idx)
            .try_collect()
            .unwrap();
        assert!(
            partitions_to_process.len() >= 2,
            "test requires at least two spilled partitions"
        );

        let first_partition = partitions_to_process[0];
        let second_partition = partitions_to_process[1];
        let first_keys = keys_by_partition
            .get(&first_partition)
            .cloned()
            .expect("first partition keys");
        let second_keys = keys_by_partition
            .get(&second_partition)
            .cloned()
            .expect("second partition keys");

        for key in &first_keys {
            let probe_key = [Value::from_i64(*key)];
            let hash = ht.hash_keys(&probe_key);
            let _ = ht
                .buffer_probe_row(hash, &probe_key, key + 10_000, None)
                .unwrap();
        }
        let _ = ht.finalize_probe_spill(None).unwrap();
        assert!(ht.grace_begin().unwrap(), "should enter grace");

        match ht.grace_load_current_partition(None).unwrap() {
            IOResult::Done(true) => {}
            other => panic!("unexpected grace load result: {other:?}"),
        }
        assert_eq!(
            ht.grace_state
                .as_ref()
                .expect("grace state")
                .current_partition_idx(),
            Some(first_partition)
        );

        loop {
            let entry = match ht.grace_next_probe_entry().unwrap() {
                IOResult::Done(entry) => entry,
                IOResult::IO(_) => panic!("unexpected IO"),
            };
            let Some(entry) = entry else {
                break;
            };
            let key_values = entry.key_values();
            let partition_idx = ht.partition_for_keys(&key_values).unwrap();
            if ht
                .probe_partition(partition_idx, &key_values, None)
                .unwrap()
                .is_some()
            {
                ht.mark_current_matched();
                while ht.next_match().unwrap().is_some() {
                    ht.mark_current_matched();
                }
            }
        }

        ht.begin_unmatched_scan();
        assert!(
            ht.next_unmatched().is_none(),
            "all rows in the first partition were matched"
        );

        assert!(
            ht.grace_advance_partition(),
            "should have another partition"
        );
        match ht.grace_load_current_partition(None).unwrap() {
            IOResult::Done(true) => {}
            other => panic!("unexpected grace load result: {other:?}"),
        }
        assert_eq!(
            ht.grace_state
                .as_ref()
                .expect("grace state")
                .current_partition_idx(),
            Some(second_partition)
        );

        match ht.load_spilled_partition(first_partition, None).unwrap() {
            IOResult::Done(()) => {}
            other => panic!("unexpected spill load result: {other:?}"),
        }

        ht.begin_unmatched_scan();
        assert_eq!(
            ht.unmatched_scan_current_partition(),
            Some(second_partition),
            "grace unmatched scan must target the active grace partition"
        );
        match ht.load_spilled_partition(second_partition, None).unwrap() {
            IOResult::Done(()) => {}
            other => panic!("unexpected spill load result: {other:?}"),
        }

        let mut unmatched_rowids = Vec::new();
        while let Some(entry) = ht.next_unmatched() {
            unmatched_rowids.push(entry.rowid);
        }
        unmatched_rowids.sort_unstable();

        let mut expected = second_keys;
        expected.sort_unstable();
        assert_eq!(unmatched_rowids, expected);
    }

    #[test]
    fn test_unmatched_scan_preserves_in_memory_partitions_before_grace() {
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: 1024,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: true,
            partition_count: Some(16),
        };
        let mut ht = HashTable::new(config, io).unwrap();

        let mut next_rowid = 0i64;
        // A first chunk takes more than the budget, so the table spills on its
        // first row, and writes a partition when one holds enough rows.
        while ht
            .spill_state
            .as_ref()
            .is_none_or(|spill_state| spill_state.partitions.is_empty())
        {
            let _ = ht
                .insert(&[Value::from_i64(next_rowid)], next_rowid, NO_PAYLOAD, None)
                .unwrap();
            next_rowid += 1;
        }

        let partition_keys: std::collections::BTreeMap<usize, Vec<i64>> = (0..4096)
            .map(|i| (ht.partition_for_keys(&[Value::from_i64(i)]).unwrap(), i))
            .fold(
                std::collections::BTreeMap::new(),
                |mut acc, (partition, key)| {
                    acc.entry(partition).or_insert_with(|| vec![]).push(key);
                    acc
                },
            );

        let hot_partition = ht
            .spill_state
            .as_ref()
            .expect("spill state")
            .partitions
            .first()
            .map(|partition| partition.partition_idx)
            .expect("expected at least one spilled partition");
        let cold_partition = partition_keys
            .keys()
            .copied()
            .find(|partition_idx| {
                ht.spill_state
                    .as_ref()
                    .expect("spill state")
                    .find_partition(*partition_idx)
                    .is_none()
            })
            .expect("expected at least one partition without spill chunks yet");
        let hot_key = partition_keys
            .get(&hot_partition)
            .and_then(|keys| keys.first())
            .copied()
            .expect("hot partition key");
        let cold_key = partition_keys
            .get(&cold_partition)
            .and_then(|keys| keys.first())
            .copied()
            .expect("cold partition key");

        for _ in 0..160 {
            let _ = ht
                .insert(&[Value::from_i64(hot_key)], next_rowid, NO_PAYLOAD, None)
                .unwrap();
            next_rowid += 1;
        }
        for _ in 0..6 {
            let _ = ht
                .insert(&[Value::from_i64(cold_key)], next_rowid, NO_PAYLOAD, None)
                .unwrap();
            next_rowid += 1;
        }

        let _ = ht.finalize_build(None).unwrap();
        assert!(ht.has_spilled(), "should have spilled");

        let (spilled_partition, mut expected_unmatched) = {
            let spill_state = ht.spill_state.as_ref().expect("spill state");
            let spilled_partition = spill_state
                .partitions
                .iter()
                .find(|partition| !partition.chunks.is_empty())
                .map(|partition| partition.partition_idx)
                .expect("expected at least one spilled partition");
            let expected_unmatched: Vec<i64> = spill_state
                .partitions
                .iter()
                .filter(|partition| partition.chunks.is_empty())
                .flat_map(|partition| {
                    (0..partition.rows.len()).map(|position| partition.rows.row(position).rowid)
                })
                .try_collect()
                .unwrap();
            (spilled_partition, expected_unmatched)
        };
        assert!(
            !expected_unmatched.is_empty(),
            "expected at least one resident in-memory partition"
        );

        let probe_key = (0..400)
            .map(|i| vec![Value::from_i64(i)])
            .find(|key| ht.partition_for_keys(key).unwrap() == spilled_partition)
            .expect("spilled partition should have at least one key");
        let probe_hash = ht.hash_keys(&probe_key);
        let _ = ht
            .buffer_probe_row(probe_hash, &probe_key, 10_000, None)
            .unwrap();
        assert!(
            ht.has_grace_partitions(),
            "probe buffering should enable grace"
        );

        ht.begin_unmatched_scan();
        let mut actual_unmatched = Vec::new();
        while let Some(entry) = ht.next_unmatched() {
            actual_unmatched.push(entry.rowid);
        }

        expected_unmatched.sort_unstable();
        actual_unmatched.sort_unstable();
        assert_eq!(actual_unmatched, expected_unmatched);
    }

    #[test]
    fn nan_representations_match_in_hash_joins_and_distinct() {
        let config = HashTableConfig {
            collations: vec![CollationSeq::BINARY],
            ..Default::default()
        };
        let mut join = HashTable::new(config.clone(), Arc::new(MemoryIO::new())).unwrap();
        let mut distinct = HashTable::new(config, Arc::new(MemoryIO::new())).unwrap();
        let canonical = Value::from_f64(f64::NAN);
        let _ = join
            .insert(&[canonical.clone()], 7, NO_PAYLOAD, None)
            .unwrap();
        let _ = join.finalize_build(None).unwrap();
        for (index, bits) in [
            0x7ff8_0000_0000_0000u64,
            0xfff8_0000_0000_0001,
            0x7ff0_0000_0000_0001,
            0x7fff_ffff_ffff_ffff,
        ]
        .into_iter()
        .enumerate()
        {
            let value = Value::from_f64(f64::from_bits(bits));
            assert_eq!(
                hash_join_key(&[value.as_value_ref()], &[CollationSeq::BINARY]),
                hash_join_key(&[canonical.as_value_ref()], &[CollationSeq::BINARY])
            );
            assert_eq!(
                join.probe(&[value.clone()], None).unwrap().unwrap().rowid,
                7
            );
            let inserted = distinct
                .insert_distinct(&[value.as_value_ref()], None)
                .unwrap();
            assert!(matches!(inserted, IOResult::Done(v) if v == (index == 0)));
        }
    }

    #[test]
    fn test_clear_resets_grace_and_matched_state_after_spilled_join() {
        // Given a spilled outer-join hash table in grace processing with buffered probe rows and matched marks
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            // Room for a first chunk, so that the small build after clear stays in memory.
            mem_budget: 8 * 1024,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: true,
            partition_count: Some(4),
        };
        let mut ht = HashTable::new(config, io).unwrap();
        for key in 0..1000 {
            let k = [Value::from_i64(key)];
            while let IOResult::IO(_) = ht.insert(&k, key, NO_PAYLOAD, None).unwrap() {}
        }
        while let IOResult::IO(_) = ht.finalize_build(None).unwrap() {}
        assert!(ht.has_spilled());

        for key in 0..200 {
            let probe_key = [Value::from_i64(key)];
            let hash = ht.hash_keys(&probe_key);
            let partition_idx = ht.partition_index(hash);
            if !ht.is_partition_loaded(partition_idx) {
                while let IOResult::IO(_) =
                    ht.buffer_probe_row(hash, &probe_key, key, None).unwrap()
                {}
            } else if ht
                .probe_partition_with_hash(partition_idx, hash, &probe_key, None)
                .unwrap()
                .is_some()
            {
                ht.mark_current_matched();
            }
        }
        while let IOResult::IO(_) = ht.finalize_probe_spill(None).unwrap() {}
        assert!(ht.grace_begin().unwrap());
        assert!(ht.has_grace_partitions());

        // When clear resets the table and a small in-memory build is inserted and finalized
        ht.clear();
        for key in 10..15 {
            let k = [Value::from_i64(key)];
            while let IOResult::IO(_) = ht.insert(&k, key * 10, NO_PAYLOAD, None).unwrap() {}
        }
        while let IOResult::IO(_) = ht.finalize_build(None).unwrap() {}

        // Then grace state is cleared and unmatched scan emits every new build row in insertion order
        assert!(!ht.has_spilled());
        assert!(!ht.has_grace_partitions());
        assert!(ht.grace_state.is_none());
        let mut unmatched = vec![];
        while let Some(row) = ht.next_unmatched() {
            unmatched.push(row.rowid);
        }
        assert_eq!(unmatched, vec![100, 110, 120, 130, 140]);
    }

    #[test]
    fn test_probe_nocase_null_miss_unique_and_repeated_duplicate_keys() {
        // Given a hash table with two rows sharing a duplicate text key, then one unique text key.
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: usize::MAX,
            collations: vec![CollationSeq::NOCASE],
            temp_store: crate::TempStore::Memory,
            track_matched: false,
            partition_count: None,
        };
        let mut ht = HashTable::new(config, io).unwrap();
        let _ = ht
            .insert(&[Value::Text("DupKey".into())], 2, NO_PAYLOAD, None)
            .unwrap();
        let _ = ht
            .insert(&[Value::Text("DUPKEY".into())], 3, NO_PAYLOAD, None)
            .unwrap();
        let _ = ht
            .insert(&[Value::Text("UniqueKey".into())], 1, NO_PAYLOAD, None)
            .unwrap();
        let _ = ht.finalize_build(None).unwrap();

        // When probing with a NULL key, a missing key, and the unique key in another case
        assert!(ht.probe(&[ValueRef::Null], None).unwrap().is_none());
        assert!(ht
            .probe(
                &[ValueRef::Text(TextRef::new("absent", TextSubtype::Text))],
                None
            )
            .unwrap()
            .is_none());
        let unique = ht
            .probe(
                &[ValueRef::Text(TextRef::new("uniquekey", TextSubtype::Text))],
                None,
            )
            .unwrap()
            .expect("unique key must match under NOCASE");
        assert_eq!(unique.rowid(), 1);
        assert!(ht.next_match().unwrap().is_none());

        // When probing the duplicate key twice in a row
        let dup_ref = [ValueRef::Text(TextRef::new("dupkey", TextSubtype::Text))];
        let first = ht.probe(&dup_ref, None).unwrap().unwrap().rowid();
        let second = ht.next_match().unwrap().unwrap().rowid();
        assert!(ht.next_match().unwrap().is_none());
        assert_eq!((first, second), (2, 3));

        let first2 = ht.probe(&dup_ref, None).unwrap().unwrap().rowid();
        let second2 = ht.next_match().unwrap().unwrap().rowid();
        assert!(ht.next_match().unwrap().is_none());

        // Then the second duplicate probe finds both rows again
        assert_eq!((first2, second2), (2, 3));
    }

    /// A long row gets a chunk of its own size, and the short rows after it go
    /// to one open chunk, so the chunks hold about the bytes of the rows.
    #[test]
    fn test_row_arena_long_rows_leave_no_empty_chunk_ends() {
        for long_len in [25_000, 34_000, 70_000] {
            // Given an arena and long rows that alternate with short rows
            let mut arena = RowArena::default();
            let long = [Value::from_blob(vec![7; long_len])];
            let short = [Value::from_i64(1)];
            let mut row_bytes = 0;

            // When the rows are added
            for i in 0..40i64 {
                let keys = [Value::from_i64(i)];
                let payload = if i % 2 == 0 { &long } else { &short };
                let row = NewJoinRow::new(i as u64, i, &keys, payload).unwrap();
                row_bytes += row.len();
                let push_mem = arena.push_mem(row.len(), usize::MAX);
                assert_eq!(arena.push_join_row(&row, usize::MAX).unwrap(), push_mem);
            }

            // Then the chunks hold the long rows and one first chunk of short rows
            let capacity = chunk_capacity(&arena);
            assert!(
                capacity <= row_bytes + ROW_INITIAL_CHUNK_BYTES,
                "rows of {long_len} bytes: {row_bytes} bytes of rows take {capacity} bytes"
            );

            // And drain gives every row back in insertion order
            let mut rowids = vec![];
            arena
                .drain(|hash, bytes| {
                    let row = HashRow::parse(bytes).unwrap();
                    assert_eq!(row.hash, hash);
                    rowids.push(row.rowid());
                    Ok(())
                })
                .unwrap();
            assert_eq!(rowids, (0..40).collect::<std::vec::Vec<_>>());
        }
    }

    #[test]
    fn test_single_payload_varint_boundaries_and_spilling() {
        // Given a 1,000-row table with wide single payloads (>32 KiB total) and edge payload lengths
        let payloads = [
            Value::Null,
            Value::from_i64(0),
            Value::from_i64(i64::MAX),
            Value::from_f64(-3.25),
            Value::Text("a".repeat(57).into()),
            Value::Text("b".repeat(58).into()),
            Value::Text("c".repeat(100).into()),
            Value::from_slice(&vec![0xABu8; 8185]).unwrap(),
            Value::from_slice(&vec![0xCDu8; 8186]).unwrap(),
        ];

        // When inserting 1,000 rows (with 2 rows per key) in memory and with a tight budget that forces spilling
        for mem_budget in [usize::MAX, 32 * 1024] {
            let io = Arc::new(MemoryIO::new());
            let config = HashTableConfig {
                mem_budget,
                collations: vec![CollationSeq::BINARY],
                temp_store: crate::TempStore::Default,
                track_matched: false,
                partition_count: None,
            };
            let mut ht = HashTable::new(config, io).unwrap();
            let wide_payload = Value::Text("p".repeat(100).into());
            for i in 0..1000i64 {
                let key = [Value::from_i64(i / 2)];
                let payload = if (i as usize) < payloads.len() {
                    payloads[i as usize].try_clone().unwrap()
                } else {
                    wide_payload.try_clone().unwrap()
                };
                while let IOResult::IO(_) = ht.insert(&key, i, &[payload.as_ref()], None).unwrap() {
                }
            }
            while let IOResult::IO(_) = ht.finalize_build(None).unwrap() {}
            if mem_budget == usize::MAX {
                assert!(!ht.has_spilled());
                assert!(ht.rows.mem_used() > 32 * 1024);
            } else {
                assert!(ht.has_spilled());
            }

            // Then every key returns both matching rows in exact insertion order with intact payloads
            for k in 0..500i64 {
                let key = [Value::from_i64(k)];
                let mut rows: std::vec::Vec<(i64, Value)> = std::vec::Vec::new();
                if ht.has_spilled() {
                    let pidx = ht.partition_for_keys(&key).unwrap();
                    while let IOResult::IO(_) = ht.load_spilled_partition(pidx, None).unwrap() {}
                    if let Some(first) = ht.probe_partition(pidx, &key, None).unwrap() {
                        rows.push((
                            first.rowid(),
                            first.payload_values()[0].try_clone().unwrap(),
                        ));
                        while let Some(next) = ht.next_match().unwrap() {
                            rows.push((
                                next.rowid(),
                                next.payload_values()[0].try_clone().unwrap(),
                            ));
                        }
                    }
                } else if let Some(first) = ht.probe(&key, None).unwrap() {
                    rows.push((
                        first.rowid(),
                        first.payload_values()[0].try_clone().unwrap(),
                    ));
                    while let Some(next) = ht.next_match().unwrap() {
                        rows.push((next.rowid(), next.payload_values()[0].try_clone().unwrap()));
                    }
                }
                assert_eq!(rows.len(), 2, "budget={mem_budget} k={k}");
                for (offset, (rowid, payload)) in rows.into_iter().enumerate() {
                    let expected_rowid = k * 2 + offset as i64;
                    let expected_payload = if (expected_rowid as usize) < payloads.len() {
                        &payloads[expected_rowid as usize]
                    } else {
                        &wide_payload
                    };
                    assert_eq!(rowid, expected_rowid);
                    assert_eq!(&payload, expected_payload);
                }
            }
        }
    }

    #[test]
    fn test_probe_partition_miss_and_null_reset_probe_cursor() {
        // Given a loaded spilled partition with duplicate keys where probe_partition matched the first row
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: 1024,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: true,
            partition_count: Some(4),
        };
        let mut ht = HashTable::new(config, io).unwrap();
        for i in 0..200 {
            let key = if i < 2 { 42 } else { i + 1000 };
            let k = [Value::from_i64(key)];
            while let IOResult::IO(_) = ht.insert(&k, i, NO_PAYLOAD, None).unwrap() {}
        }
        while let IOResult::IO(_) = ht.finalize_build(None).unwrap() {}
        assert!(ht.has_spilled());

        let dup_key = [Value::from_i64(42)];
        let dup_partition = ht.partition_for_keys(&dup_key).unwrap();
        while let IOResult::IO(_) = ht.load_spilled_partition(dup_partition, None).unwrap() {}

        let first = ht
            .probe_partition(dup_partition, &dup_key, None)
            .unwrap()
            .expect("first duplicate row must match");
        assert_eq!(first.rowid, 0);

        // When probe_partition misses on an absent key in the same partition
        let missing_key = (10_000i64..20_000)
            .map(|k| [Value::from_i64(k)])
            .find(|k| ht.partition_for_keys(k).unwrap() == dup_partition)
            .expect("found absent key in target partition");
        assert!(ht
            .probe_partition(dup_partition, &missing_key, None)
            .unwrap()
            .is_none());

        // Then next_match returns None
        assert!(ht.next_match().unwrap().is_none());

        // When probe_partition matches again and then receives a NULL key
        assert!(ht
            .probe_partition(dup_partition, &dup_key, None)
            .unwrap()
            .is_some());
        assert!(ht
            .probe_partition(dup_partition, &[Value::Null], None)
            .unwrap()
            .is_none());

        // Then next_match returns None again
        assert!(ht.next_match().unwrap().is_none());
    }

    /// The bytes that the chunks of `rows` hold, used or not.
    fn chunk_capacity(rows: &RowArena) -> usize {
        rows.chunks.iter().map(Vec::capacity).sum()
    }

    #[test]
    fn test_spill_frees_partition_buffer_memory() {
        // Given a 1 MiB budget and rows with 256 KiB payloads, so that each
        // spill writes out partition buffers that hold long rows
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: 1024 * 1024,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Memory,
            track_matched: false,
            partition_count: None,
        };
        let mut ht = HashTable::new(config, io).unwrap();
        let payload = vec![Value::from_blob(vec![7; 256 * 1024])];

        for rowid in 0..64 {
            // When each row is inserted
            let key = vec![Value::from_i64(rowid)];
            while let IOResult::IO(_) = ht.insert(&key, rowid, &payload, None).unwrap() {}

            // Then the partition buffers hold no more memory than the budget,
            // since the budget stops counting the rows that a spill writes out
            if let Some(spill_state) = &ht.spill_state {
                let held: usize = spill_state
                    .partition_buffers
                    .iter()
                    .map(chunk_capacity)
                    .sum();
                assert!(
                    held <= ht.mem_budget,
                    "partition buffers hold {held} bytes after row {rowid}, budget is {}",
                    ht.mem_budget
                );
            }
        }
        assert!(ht.has_spilled(), "hash table should have spilled");
    }

    #[test]
    fn test_clear_frees_memory_of_long_rows_and_many_rows() {
        // Given a DISTINCT whose first run stored one 1 MiB key
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: usize::MAX,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Memory,
            track_matched: false,
            partition_count: None,
        };
        let mut ht = HashTable::new(config, io).unwrap();
        let long_key = [Value::from_blob(vec![7; 1024 * 1024])];
        let long_key_refs = [long_key[0].as_ref()];
        let insert_long_key = |ht: &mut HashTable| loop {
            if let IOResult::Done(inserted) = ht.insert_distinct(&long_key_refs, None).unwrap() {
                return inserted;
            }
        };
        assert!(insert_long_key(&mut ht));

        // When the DISTINCT is cleared for the next run, as HashClear does
        ht.clear();

        // Then the chunk made for the long row is freed, and the key is new again
        assert!(
            chunk_capacity(&ht.rows) <= ROW_CHUNK_BYTES,
            "cleared rows hold {} bytes",
            chunk_capacity(&ht.rows)
        );
        assert!(insert_long_key(&mut ht));
        assert!(!insert_long_key(&mut ht));

        // When a run stores many rows, then one run stores a few rows
        ht.clear();
        for key in 0..100_000 {
            assert!(insert_distinct_i64(&mut ht, key));
        }
        ht.clear();
        for key in 0..10 {
            assert!(insert_distinct_i64(&mut ht, key));
        }
        ht.clear();

        // Then the spans of the many rows are freed
        assert!(
            ht.rows.spans.capacity() <= 4 * ROW_INITIAL_SPANS_CAP,
            "cleared rows keep {} spans",
            ht.rows.spans.capacity()
        );
    }

    #[test]
    fn test_row_arena_and_indexes_boundary_sizes() {
        // Given row counts at u64 word boundaries (63..65), power-of-two bucket counts (1023..1025), one count past a 64 KiB chunk (3000), and empty or tiny tables
        let sizes = [0usize, 1, 2, 15, 16, 17, 63, 64, 65, 1023, 1024, 1025, 3000];
        for &count in &sizes {
            // When building an outer-join hash table and a DISTINCT hash table of exact size `count`
            let io = Arc::new(MemoryIO::new());
            let mut join_ht = HashTable::new(
                HashTableConfig {
                    mem_budget: usize::MAX,
                    collations: vec![CollationSeq::BINARY],
                    temp_store: crate::TempStore::Memory,
                    track_matched: true,
                    partition_count: None,
                },
                io.clone(),
            )
            .unwrap();
            let mut distinct_ht = HashTable::new(
                HashTableConfig {
                    mem_budget: usize::MAX,
                    collations: vec![CollationSeq::BINARY],
                    temp_store: crate::TempStore::Memory,
                    track_matched: false,
                    partition_count: None,
                },
                io,
            )
            .unwrap();
            for i in 0..count {
                let k = i as i64;
                let key = [Value::from_i64(k)];
                let _ = join_ht.insert(&key, k, NO_PAYLOAD, None).unwrap();
                assert!(insert_distinct_i64(&mut distinct_ht, k));
            }
            let _ = join_ht.finalize_build(None).unwrap();

            // Then every boundary position matches, marks, unmatches, and deduplicates accurately
            let mut expected_unmatched = vec![];
            for i in 0..count {
                let k = i as i64;
                assert!(!insert_distinct_i64(&mut distinct_ht, k));
                let matched = join_ht.probe(&[Value::from_i64(k)], None).unwrap();
                assert_eq!(matched.map(|row| row.rowid), Some(k));
                // Leave positions at word and bucket-count boundaries unmatched.
                if matches!(i, 0 | 63 | 64 | 65 | 1023 | 1024 | 1025) || i + 1 == count {
                    expected_unmatched.push(k);
                } else {
                    join_ht.mark_current_matched();
                }
                assert!(join_ht.next_match().unwrap().is_none());
            }
            assert!(join_ht
                .probe(&[Value::from_i64(count as i64 + 1)], None)
                .unwrap()
                .is_none());

            join_ht.begin_unmatched_scan();
            let mut actual_unmatched = vec![];
            while let Some(row) = join_ht.next_unmatched() {
                actual_unmatched.push(row.rowid);
            }
            assert_eq!(actual_unmatched, expected_unmatched, "size={count}");
        }
    }

    #[test]
    fn test_hash_join_differential_oracle_in_memory_and_spilled() {
        // Given adversarial join workloads covering collations, NULLs, numeric equivalence, and payloads
        let configs = [
            (usize::MAX, vec![CollationSeq::BINARY], false),
            (usize::MAX, vec![CollationSeq::NOCASE], true),
            (
                usize::MAX,
                vec![CollationSeq::BINARY, CollationSeq::RTRIM],
                true,
            ),
            (2048, vec![CollationSeq::BINARY], false),
            (3072, vec![CollationSeq::NOCASE], true),
            (3072, vec![CollationSeq::BINARY, CollationSeq::RTRIM], true),
        ];

        for (case_idx, (mem_budget, collations, with_payload)) in configs.iter().enumerate() {
            let mut rng = XorShift64(0x9E37_79B9_7F4A_7C15 ^ ((case_idx as u64 + 1) * 0xBF58_476D));
            let io = Arc::new(MemoryIO::new());
            let mut ht = HashTable::new(
                HashTableConfig {
                    mem_budget: *mem_budget,
                    collations: collations.clone(),
                    temp_store: if *mem_budget == usize::MAX {
                        crate::TempStore::Memory
                    } else {
                        crate::TempStore::Default
                    },
                    track_matched: true,
                    partition_count: Some(4),
                },
                io,
            )
            .unwrap();

            let num_build = 320usize;
            let mut build_rows: Vec<(Vec<Value>, i64)> = vec![];

            // When inserting build rows, finalizing, probing across two probe passes, and scanning unmatched rows
            for rowid in 0..num_build as i64 {
                let keys: Vec<Value> = (0..collations.len())
                    .map(|k| gen_adversarial_value(&mut rng, k))
                    .try_collect()
                    .unwrap();
                let payload = if *with_payload {
                    vec![Value::from_i64(rowid * 3)]
                } else {
                    vec![]
                };
                while let IOResult::IO(_) = ht.insert(&keys, rowid, &payload, None).unwrap() {}
                build_rows.push((keys, rowid));
            }
            while let IOResult::IO(_) = ht.finalize_build(None).unwrap() {}

            for pass in 0..2 {
                if pass > 0 {
                    ht.begin_probe_pass();
                }
                let mut oracle_matched = vec![false; build_rows.len()];
                for _ in 0..200 {
                    let probe_keys: Vec<Value> = (0..collations.len())
                        .map(|k| gen_adversarial_value(&mut rng, k))
                        .try_collect()
                        .unwrap();
                    let actual = probe_all_rowids(&mut ht, &probe_keys, *with_payload);
                    let mut expected = vec![];
                    if !has_null_key(&probe_keys) {
                        for (idx, (bkeys, rowid)) in build_rows.iter().enumerate() {
                            if keys_match(bkeys, &probe_keys, collations, NullKeys::NeverEqual) {
                                expected.push(*rowid);
                                oracle_matched[idx] = true;
                            }
                        }
                    }
                    // Then every probe matches the exact same rowids in exact insertion order
                    assert_eq!(
                        actual, expected,
                        "case={case_idx} pass={pass} probe={probe_keys:?}"
                    );
                }

                // Then the unmatched scan emits every build row that no probe matched
                let mut actual_unmatched = collect_all_unmatched_rowids(&mut ht);
                let mut expected_unmatched: Vec<i64> = build_rows
                    .iter()
                    .enumerate()
                    .filter(|(idx, _)| !oracle_matched[*idx])
                    .map(|(_, (_, rowid))| *rowid)
                    .try_collect()
                    .unwrap();
                actual_unmatched.sort_unstable();
                expected_unmatched.sort_unstable();
                assert_eq!(
                    actual_unmatched, expected_unmatched,
                    "unmatched set mismatch case={case_idx} pass={pass}"
                );
            }
        }
    }

    #[test]
    fn test_hash_distinct_differential_oracle_in_memory_and_spilled() {
        // Given adversarial DISTINCT workloads across collations, NULLs, numeric equivalence, and clear bursts
        let configs = [
            (usize::MAX, vec![CollationSeq::BINARY]),
            (usize::MAX, vec![CollationSeq::BINARY, CollationSeq::NOCASE]),
            (3072, vec![CollationSeq::BINARY, CollationSeq::RTRIM]),
            (2048, vec![CollationSeq::NOCASE]),
        ];
        // Correlated-subquery burst pattern: large -> small -> empty -> empty -> medium.
        let burst_sizes = [350usize, 15, 0, 0, 220, 5];

        for (case_idx, (mem_budget, collations)) in configs.iter().enumerate() {
            let mut rng = XorShift64(0xD1B5_4A32_D192_ED03 ^ ((case_idx as u64 + 1) * 0x94D0_49BB));
            let io = Arc::new(MemoryIO::new());
            let mut ht = HashTable::new(
                HashTableConfig {
                    mem_budget: *mem_budget,
                    collations: collations.clone(),
                    temp_store: if *mem_budget == usize::MAX {
                        crate::TempStore::Memory
                    } else {
                        crate::TempStore::Default
                    },
                    track_matched: false,
                    partition_count: Some(4),
                },
                io,
            )
            .unwrap();

            // When running each burst separated by clear()
            for (burst_idx, &count) in burst_sizes.iter().enumerate() {
                ht.clear();
                let mut oracle_seen: Vec<Vec<Value>> = vec![];
                for step in 0..count {
                    let key_values: Vec<Value> = (0..collations.len())
                        .map(|k| {
                            let kind =
                                if collations[k] == CollationSeq::BINARY && collations.len() > 1 {
                                    0
                                } else if collations[k] != CollationSeq::BINARY {
                                    1
                                } else {
                                    step % 2
                                };
                            gen_adversarial_value(&mut rng, kind)
                        })
                        .try_collect()
                        .unwrap();
                    let key_refs: smallvec::SmallVec<[ValueRef; 4]> =
                        key_values.iter().map(Value::as_ref).collect();
                    let actual = loop {
                        if let IOResult::Done(inserted) =
                            ht.insert_distinct(&key_refs, None).unwrap()
                        {
                            break inserted;
                        }
                    };
                    let already_seen = oracle_seen.iter().any(|seen| {
                        keys_match(seen, &key_refs, collations, NullKeys::EqualEachOther)
                    });
                    let expected = !already_seen;
                    // Then insert_distinct agrees with the reference oracle on every single row
                    assert_eq!(
                        actual, expected,
                        "case={case_idx} burst={burst_idx} step={step} keys={key_values:?}"
                    );
                    drop(key_refs);
                    if expected {
                        oracle_seen.push(key_values);
                    }
                }
            }
        }
    }

    #[test]
    fn test_memory_yield_io_async_spilled_join_grace_and_distinct() {
        // Given a yield-forcing MemoryYieldIO backend and a tight 1 KiB budget so every spill/load suspends on I/O
        use crate::io::{MemoryYieldIO, IO};
        fn step_until_done<T>(
            io: &Arc<MemoryYieldIO>,
            yields: &mut usize,
            mut f: impl FnMut() -> IOResultOr<T>,
        ) -> T {
            loop {
                match f().unwrap() {
                    IOResult::Done(v) => return v,
                    IOResult::IO(_) => {
                        *yields += 1;
                        io.step().unwrap();
                    }
                }
            }
        }
        let io = Arc::new(MemoryYieldIO::new());

        // When running a full spilled Grace outer join (duplicate keys, NULLs, payloads, two probe passes)
        let config = HashTableConfig {
            mem_budget: 1024,
            collations: vec![CollationSeq::NOCASE],
            temp_store: crate::TempStore::Default,
            track_matched: true,
            partition_count: Some(4),
        };
        let mut ht = HashTable::new(config.clone(), io.clone()).unwrap();
        let mut build_rows: std::vec::Vec<(Value, i64, String)> = std::vec::Vec::new();
        let mut yields = 0usize;
        for rowid in 0..160i64 {
            let key = if rowid % 17 == 0 {
                Value::Null
            } else {
                let k = rowid % 50;
                if rowid % 2 == 0 {
                    Value::Text(format!("Key_{k:03}").into())
                } else {
                    Value::Text(format!("KEY_{k:03}").into())
                }
            };
            let payload = format!(
                "payload_{rowid:04}_{}",
                "x".repeat((rowid as usize % 70) + 20)
            );
            build_rows.push((key.try_clone().unwrap(), rowid, payload.clone()));
            let payload_val = Value::Text(payload.into());
            step_until_done(&io, &mut yields, || {
                ht.insert(
                    std::slice::from_ref(&key),
                    rowid,
                    std::slice::from_ref(&payload_val),
                    None,
                )
            });
        }
        step_until_done(&io, &mut yields, || {
            ht.finalize_build(None).map(|r| match r {
                IOResult::Done(()) => IOResult::Done(true),
                IOResult::IO(c) => IOResult::IO(c),
            })
        });
        assert!(ht.has_spilled());
        assert!(yields > 0, "spilled build must yield on MemoryYieldIO");

        let probe_keys: std::vec::Vec<Value> = (0..70)
            .map(|i| {
                if i % 15 == 0 {
                    Value::Null
                } else {
                    Value::Text(format!("key_{:03}", i % 60).into())
                }
            })
            .collect();

        for pass in 0..2 {
            if pass > 0 {
                ht.begin_probe_pass();
            }
            let mut matched_pairs: std::vec::Vec<(i64, usize)> = std::vec::Vec::new();
            let mut matched_build: std::collections::HashSet<i64> =
                std::collections::HashSet::new();
            for (probe_idx, pkey) in probe_keys.iter().enumerate() {
                if matches!(pkey, Value::Null) {
                    continue;
                }
                let pidx = ht.partition_for_keys(std::slice::from_ref(pkey)).unwrap();
                if ht.is_partition_loaded(pidx) {
                    if let Some(entry) = ht
                        .probe_partition(pidx, std::slice::from_ref(pkey), None)
                        .unwrap()
                    {
                        assert_eq!(
                            entry.payload_values()[0],
                            Value::Text(build_rows[entry.rowid as usize].2.clone().into())
                        );
                        matched_pairs.push((entry.rowid, probe_idx));
                        matched_build.insert(entry.rowid);
                        ht.mark_current_matched();
                        while let Some(next) = ht.next_match().unwrap() {
                            matched_pairs.push((next.rowid, probe_idx));
                            matched_build.insert(next.rowid);
                            ht.mark_current_matched();
                        }
                    }
                } else {
                    // Mirror op_hash_probe: buffer_probe_row pushes the row before returning
                    // IOResult::IO when the probe buffer flushes, so step_io drains the write
                    // rather than re-calling buffer_probe_row.
                    let hash = ht.hash_keys(std::slice::from_ref(pkey));
                    if let IOResult::IO(_) = ht
                        .buffer_probe_row(hash, std::slice::from_ref(pkey), probe_idx as i64, None)
                        .unwrap()
                    {
                        yields += 1;
                        io.step().unwrap();
                    }
                }
            }
            step_until_done(&io, &mut yields, || {
                ht.finalize_probe_spill(None).map(|r| match r {
                    IOResult::Done(()) => IOResult::Done(true),
                    IOResult::IO(c) => IOResult::IO(c),
                })
            });

            let mut unmatched: std::vec::Vec<i64> = std::vec::Vec::new();
            ht.begin_unmatched_scan();
            while let Some(entry) = ht.next_unmatched() {
                unmatched.push(entry.rowid);
            }

            if ht.grace_begin().unwrap() {
                loop {
                    let loaded =
                        step_until_done(&io, &mut yields, || ht.grace_load_current_partition(None));
                    if !loaded {
                        break;
                    }
                    loop {
                        let Some((key_values, probe_rowid)) =
                            step_until_done(&io, &mut yields, || {
                                Ok(ht
                                    .grace_next_probe_entry()?
                                    .map(|probe| probe.map(|row| (row.key_values(), row.rowid))))
                            })
                        else {
                            break;
                        };
                        let pidx = ht.partition_for_keys(&key_values).unwrap();
                        if let Some(entry) = ht.probe_partition(pidx, &key_values, None).unwrap() {
                            assert_eq!(
                                entry.payload_values()[0],
                                Value::Text(build_rows[entry.rowid as usize].2.clone().into())
                            );
                            matched_pairs.push((entry.rowid, probe_rowid as usize));
                            matched_build.insert(entry.rowid);
                            ht.mark_current_matched();
                            while let Some(next) = ht.next_match().unwrap() {
                                matched_pairs.push((next.rowid, probe_rowid as usize));
                                matched_build.insert(next.rowid);
                                ht.mark_current_matched();
                            }
                        }
                    }
                    ht.begin_unmatched_scan();
                    while let Some(entry) = ht.next_unmatched() {
                        unmatched.push(entry.rowid);
                    }
                    if !ht.grace_advance_partition() {
                        break;
                    }
                }
            }

            // Then matched pairs and unmatched outer-join build rows match the SQL oracle on both passes
            let mut expected_pairs: std::vec::Vec<(i64, usize)> = std::vec::Vec::new();
            let mut expected_matched: std::collections::HashSet<i64> =
                std::collections::HashSet::new();
            for (probe_idx, pkey) in probe_keys.iter().enumerate() {
                if matches!(pkey, Value::Null) {
                    continue;
                }
                for (bkey, rowid, _) in &build_rows {
                    if !matches!(bkey, Value::Null)
                        && CollationSeq::NOCASE
                            .compare(bkey.as_ref(), pkey.as_ref())
                            .is_eq()
                    {
                        expected_pairs.push((*rowid, probe_idx));
                        expected_matched.insert(*rowid);
                    }
                }
            }
            matched_pairs.sort_unstable();
            expected_pairs.sort_unstable();
            assert_eq!(matched_pairs, expected_pairs, "pass={pass}");
            assert_eq!(matched_build, expected_matched, "pass={pass}");

            let mut expected_unmatched: std::vec::Vec<i64> = build_rows
                .iter()
                .filter(|(_, rowid, _)| !expected_matched.contains(rowid))
                .map(|(_, rowid, _)| *rowid)
                .collect();
            unmatched.sort_unstable();
            expected_unmatched.sort_unstable();
            assert_eq!(unmatched, expected_unmatched, "pass={pass}");
        }

        // When running a spilled NOCASE DISTINCT workload on the same MemoryYieldIO
        let mut distinct_ht = HashTable::new(config, io.clone()).unwrap();
        let mut distinct_yields = 0usize;
        let mut oracle: std::collections::HashSet<Option<String>> =
            std::collections::HashSet::new();
        for i in 0..320usize {
            let key = if i % 23 == 0 {
                Value::Null
            } else {
                let id = i % 95;
                if i % 2 == 0 {
                    Value::Text(format!("Item_{id:03}_padding_to_spill").into())
                } else {
                    Value::Text(format!("ITEM_{id:03}_PADDING_TO_SPILL").into())
                }
            };
            let inserted = step_until_done(&io, &mut distinct_yields, || {
                distinct_ht.insert_distinct(std::slice::from_ref(&key), None)
            });
            let canonical = match &key {
                Value::Null => None,
                Value::Text(t) => Some(t.as_str().to_ascii_lowercase()),
                _ => unreachable!(),
            };
            let expected = oracle.insert(canonical);

            // Then every spilled DISTINCT decision matches the reference set across async yields
            assert_eq!(inserted, expected, "i={i} key={key:?}");
        }
        assert!(distinct_ht.has_spilled());
        assert!(
            distinct_yields > 0,
            "spilled DISTINCT must yield on MemoryYieldIO"
        );
    }

    /// Deterministic PRNG for adversarial randomized differential tests.
    struct XorShift64(u64);

    impl XorShift64 {
        fn next(&mut self) -> u64 {
            let mut x = self.0;
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            self.0 = x;
            x
        }

        fn gen_range(&mut self, upper: usize) -> usize {
            (self.next() as usize) % upper
        }
    }

    fn gen_adversarial_value(rng: &mut XorShift64, kind: usize) -> Value {
        match kind {
            // Numeric domain with hot duplicates, int/float equivalence, and NULLs.
            0 => match rng.gen_range(20) {
                0 => Value::Null,
                1..=4 => Value::from_i64(7),
                5 => Value::from_f64(7.0),
                6 => Value::from_i64(0),
                7 => Value::from_f64(-0.0),
                8..=13 => Value::from_i64(rng.gen_range(25) as i64 - 12),
                14..=16 => Value::from_f64((rng.gen_range(25) as i64 - 12) as f64),
                _ => Value::from_i64(rng.gen_range(400) as i64),
            },
            // Text domain with case variants, trailing spaces, embedded NUL, and NULLs.
            _ => match rng.gen_range(16) {
                0 => Value::Null,
                1..=3 => Value::Text("HotKey".into()),
                4..=5 => Value::Text("hotkey  ".into()),
                6 => Value::Text("HOTKEY".into()),
                7 => Value::Text("a\0b".into()),
                8 => Value::Text("A\0c".into()),
                _ => {
                    let id = rng.gen_range(60);
                    let s = match rng.gen_range(4) {
                        0 => format!("Key_{id}"),
                        1 => format!("key_{id}"),
                        2 => format!("Key_{id}   "),
                        _ => format!("KEY_{id}"),
                    };
                    Value::Text(s.into())
                }
            },
        }
    }

    fn probe_all_rowids(ht: &mut HashTable, probe_keys: &[Value], with_payload: bool) -> Vec<i64> {
        let mut rowids = vec![];
        if ht.has_spilled() {
            if has_null_key(probe_keys) {
                return rowids;
            }
            let partition_idx = ht.partition_for_keys(probe_keys).unwrap();
            if !ht.is_partition_loaded(partition_idx) {
                while let IOResult::IO(_) = ht.load_spilled_partition(partition_idx, None).unwrap()
                {
                }
            }
            if let Some(entry) = ht.probe_partition(partition_idx, probe_keys, None).unwrap() {
                if with_payload {
                    assert_eq!(
                        entry.payload_values(),
                        vec![Value::from_i64(entry.rowid * 3)]
                    );
                }
                rowids.push(entry.rowid);
                ht.mark_current_matched();
                while let Some(next) = ht.next_match().unwrap() {
                    if with_payload {
                        assert_eq!(next.payload_values(), vec![Value::from_i64(next.rowid * 3)]);
                    }
                    rowids.push(next.rowid);
                    ht.mark_current_matched();
                }
            }
        } else if let Some(entry) = ht.probe(probe_keys, None).unwrap() {
            if with_payload {
                assert_eq!(
                    entry.payload_values(),
                    vec![Value::from_i64(entry.rowid * 3)]
                );
            }
            rowids.push(entry.rowid);
            ht.mark_current_matched();
            while let Some(next) = ht.next_match().unwrap() {
                if with_payload {
                    assert_eq!(next.payload_values(), vec![Value::from_i64(next.rowid * 3)]);
                }
                rowids.push(next.rowid);
                ht.mark_current_matched();
            }
        }
        rowids
    }

    fn collect_all_unmatched_rowids(ht: &mut HashTable) -> Vec<i64> {
        ht.begin_unmatched_scan();
        let mut unmatched = vec![];
        loop {
            if let Some(entry) = ht.next_unmatched() {
                unmatched.push(entry.rowid);
                continue;
            }
            if ht.has_spilled() {
                if let Some(pidx) = ht.unmatched_scan_current_partition() {
                    if !ht.is_partition_loaded(pidx) {
                        while let IOResult::IO(_) = ht.load_spilled_partition(pidx, None).unwrap() {
                        }
                        continue;
                    }
                }
            }
            break;
        }
        unmatched
    }

    fn keys_match(
        key1: &[impl AsValueRef],
        key2: &[impl AsValueRef],
        collations: &[CollationSeq],
        nulls: NullKeys,
    ) -> bool {
        key1.len() == key2.len()
            && key1
                .iter()
                .zip(key2)
                .zip(collations)
                .all(|((v1, v2), collation)| {
                    nulls.values_equal(v1.as_value_ref(), v2.as_value_ref(), collation)
                })
    }

    #[test]
    fn test_key_record_comparators_match_reference_oracle_all_pairs() {
        // Given an adversarial corpus of SQLite values across all types, varint boundaries, collations, and NULLs
        let corpus = [
            Value::Null,
            Value::from_i64(0),
            Value::from_f64(0.0),
            Value::from_f64(-0.0),
            Value::from_i64(1),
            Value::from_f64(1.0),
            Value::from_i64(-1),
            Value::from_f64(-1.0),
            Value::from_i64(1i64 << 53),
            Value::from_f64((1i64 << 53) as f64),
            Value::from_i64((1i64 << 53) + 1),
            Value::from_i64(i64::MIN),
            Value::from_f64(i64::MIN as f64),
            Value::from_i64(i64::MAX),
            Value::from_f64(i64::MAX as f64),
            Value::from_f64(f64::INFINITY),
            Value::from_f64(f64::NEG_INFINITY),
            Value::from_f64(f64::from_bits(0x7ff8_0000_0000_0000)),
            Value::Text("".into()),
            Value::Text("   ".into()),
            Value::Text("abc".into()),
            Value::Text("ABC".into()),
            Value::Text("abc  ".into()),
            Value::Text("aB\0xyz".into()),
            Value::Text("Ab\0QQQ".into()),
            Value::Text("aB\0xyzz".into()),
            Value::Text("Ä".into()),
            Value::Text("ä".into()),
            Value::Text("a".repeat(57).into()),
            Value::Text("A".repeat(57).into()),
            Value::Text("a".repeat(58).into()),
            Value::Text("A".repeat(58).into()),
            Value::Text("z".repeat(8185).into()),
            Value::Text("Z".repeat(8185).into()),
            Value::Text("z".repeat(8186).into()),
            Value::from_slice(&[]).unwrap(),
            Value::from_slice(b"abc").unwrap(),
            Value::from_slice(&[0x5Au8; 57]).unwrap(),
            Value::from_slice(&[0x5Au8; 58]).unwrap(),
            Value::from_slice(&[0x5Au8; 8185]).unwrap(),
        ];
        let mut encoded: std::vec::Vec<Vec<u8>> = std::vec::Vec::with_capacity(corpus.len());
        for value in &corpus {
            let mut rec = vec![];
            build_record(&mut rec, std::slice::from_ref(value)).unwrap();
            encoded.push(rec);
        }

        // When comparing every (stored, probe) pair across BINARY, NOCASE, RTRIM, and both NullKeys modes
        for collation in [
            CollationSeq::BINARY,
            CollationSeq::NOCASE,
            CollationSeq::RTRIM,
        ] {
            let cols = [collation.clone()];
            for (i, stored_val) in corpus.iter().enumerate() {
                for (j, probe_val) in corpus.iter().enumerate() {
                    let cmp_eq = collation
                        .compare(stored_val.as_ref(), probe_val.as_ref())
                        .is_eq();
                    let non_null_pair =
                        !matches!(stored_val, Value::Null) && !matches!(probe_val, Value::Null);

                    // Then key_record_equals_values matches the reference oracle for both NullKeys modes
                    let expected_never = non_null_pair && cmp_eq;
                    let actual_never = key_record_equals_values(
                        &encoded[i],
                        std::slice::from_ref(probe_val),
                        &cols,
                        NullKeys::NeverEqual,
                    )
                    .unwrap();
                    assert_eq!(
                        actual_never, expected_never,
                        "NeverEqual mismatch collation={collation:?} stored={stored_val:?} probe={probe_val:?}"
                    );

                    let actual_equal = key_record_equals_values(
                        &encoded[i],
                        std::slice::from_ref(probe_val),
                        &cols,
                        NullKeys::EqualEachOther,
                    )
                    .unwrap();
                    assert_eq!(
                        actual_equal, cmp_eq,
                        "EqualEachOther mismatch collation={collation:?} stored={stored_val:?} probe={probe_val:?}"
                    );

                    // Then key_records_equal matches the reference oracle on every valid caller precondition
                    let rec_equal = key_records_equal(
                        &encoded[i],
                        &encoded[j],
                        &cols,
                        NullKeys::EqualEachOther,
                    )
                    .unwrap();
                    assert_eq!(
                        rec_equal, cmp_eq,
                        "key_records_equal EqualEachOther mismatch collation={collation:?} stored={stored_val:?} probe={probe_val:?}"
                    );
                    if !matches!(probe_val, Value::Null) {
                        let rec_never = key_records_equal(
                            &encoded[i],
                            &encoded[j],
                            &cols,
                            NullKeys::NeverEqual,
                        )
                        .unwrap();
                        assert_eq!(
                            rec_never, expected_never,
                            "key_records_equal NeverEqual mismatch collation={collation:?} stored={stored_val:?} probe={probe_val:?}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn test_spilled_distinct_forced_hash_collisions_across_inbuffer_and_ondisk() {
        // Given a spilled DISTINCT table where distinct keys are forced onto the exact same 64-bit hash
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: 2 * 1024,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            partition_count: Some(4),
        };
        let mut ht = HashTable::new(config, io).unwrap();
        let mut metrics = HashJoinMetrics::default();

        // Force spill first so subsequent keys enter spilled partition buffers with InBuffer { index }
        for i in 0..200 {
            assert!(insert_distinct_text(
                &mut ht,
                &format!("seed_{i:04}"),
                &mut metrics
            ));
        }
        assert!(ht.has_spilled());

        // Insert key_a into a spilled partition buffer and find a distinct key_b in the same partition
        let key_a = "collide_alpha_value";
        assert!(insert_distinct_text(&mut ht, key_a, &mut metrics));
        let hash_a = hash_join_key(&[Value::Text(key_a.into())], &[CollationSeq::BINARY]);
        let pidx = ht.partition_index(hash_a);
        let (key_b, hash_b) = (0..1000)
            .map(|n| {
                let s = format!("collide_beta_{n}");
                let h = hash_join_key(&[Value::Text(s.clone().into())], &[CollationSeq::BINARY]);
                (s, h)
            })
            .find(|(_, h)| ht.partition_index(*h) == pidx && *h != hash_a)
            .expect("must find another key in the same partition");

        // When aliasing key_a's buffer entry to hash_b (InBuffer { index }) and inserting key_b
        let spill_state = ht.spill_state.as_mut().unwrap();
        let DistinctKeyPlace::InBuffer { index: Some(idx_a) } = spill_state.distinct_key_places
            [pidx]
            .get(&hash_a)
            .unwrap()
            .get()
        else {
            panic!("key_a should be tracked as InBuffer with its index");
        };
        spill_state.partition_buffers[pidx].set_hash(idx_a, hash_b);
        spill_state.distinct_key_places[pidx]
            .try_insert(
                hash_b,
                PackedDistinctKeyPlace::new(DistinctKeyPlace::InBuffer { index: Some(idx_a) }),
            )
            .unwrap();

        // Then key_b is recognized as distinct (not a false duplicate), transitions to SharedByDifferentKeys, and dedups both before and after spilling to disk
        assert!(insert_distinct_text(&mut ht, &key_b, &mut metrics));
        assert_eq!(
            ht.spill_state.as_ref().unwrap().distinct_key_places[pidx]
                .get(&hash_b)
                .unwrap()
                .get(),
            DistinctKeyPlace::SharedByDifferentKeys
        );
        assert!(!insert_distinct_text(&mut ht, &key_b, &mut metrics));

        for i in 200..600 {
            assert!(insert_distinct_text(
                &mut ht,
                &format!("flush_{i:04}_padding"),
                &mut metrics
            ));
        }
        assert!(!insert_distinct_text(&mut ht, &key_b, &mut metrics));
    }

    #[test]
    fn test_bucket_index_finds_every_row_in_insertion_order_with_tag_collisions() {
        // Given RowArenas at row counts 1023, 1024, and 1025 with forced 32-bit hash_tag collisions
        for count in [1023usize, 1024, 1025] {
            let mut arena = RowArena::default();
            for i in 0..count {
                // Rows with the same i / 3 share the tag and the bucket, and differ only in
                // bits 11 and 12, above the bucket bits. All rows fall into 17 buckets.
                let tag = ((i / 3) as u64) << 32;
                let lower = ((i / 3 % 17) as u64) | (((i % 3) as u64) << 11);
                let key = [ValueRef::from_i64(i as i64)];
                let row = NewJoinRow::new(tag | lower, i as i64, &key, &[] as &[ValueRef]).unwrap();
                arena.push_join_row(&row, usize::MAX).unwrap();
            }

            // When building the BucketIndex
            let index = BucketIndex::build(&arena, false).unwrap();

            // Then find_first finds every row through the bucket of its hash.
            // Hashes are unique, so a matcher that accepts any row checks that
            // rows with only the same tag are skipped.
            for pos in 0..count {
                let hash = arena.hash(pos);
                let matched = index
                    .find_first(&arena, hash, |_| Ok(true))
                    .unwrap()
                    .unwrap_or_else(|| panic!("count={count} pos={pos} not found"));
                assert_eq!(matched.row.rowid(), pos as i64, "count={count}");
            }

            // Then every bucket's slots are in strict insertion order
            let BucketSlots::Direct(slots) = &index.slots else {
                panic!("expected direct slots");
            };

            for bucket in index.starts.windows(2) {
                let bucket_slots = &slots[bucket[0] as usize..bucket[1] as usize];
                assert!(
                    bucket_slots
                        .windows(2)
                        .all(|pair| arena.row_at(pair[0]).rowid() < arena.row_at(pair[1]).rowid()),
                    "count={count}"
                );
            }
        }
    }

    #[test]
    fn test_probe_rows_keeps_only_slots_with_the_probe_tag() {
        // Given a bucket whose rows after the first hit have another tag, and a
        // bucket that also holds a later duplicate of the hit key with the same hash.
        // All hashes have low bits 0, so all rows of an arena share bucket 0.
        const KEY_HASH: u64 = 1 << 32;
        const OTHER_TAG_HASH: u64 = 2 << 32;
        const THIRD_TAG_HASH: u64 = 3 << 32;
        let collations = [CollationSeq::BINARY];
        let build = |rows: &[(u64, i64)]| {
            let mut arena = RowArena::default();
            for (rowid, &(hash, key)) in rows.iter().enumerate() {
                let keys = [ValueRef::from_i64(key)];
                let row = NewJoinRow::new(hash, rowid as i64, &keys, &[] as &[ValueRef]).unwrap();
                arena.push_join_row(&row, usize::MAX).unwrap();
            }

            let index = BucketIndex::build(&arena, false).unwrap();
            (arena, index)
        };
        let probe_keys = [ValueRef::from_i64(10)];

        // When the first row matches and later rows have different tags, no
        // slot remains
        let (arena, index) = build(&[(KEY_HASH, 10), (OTHER_TAG_HASH, 20), (THIRD_TAG_HASH, 30)]);
        let matched = probe_rows(&arena, &index, KEY_HASH, &probe_keys, &collations)
            .unwrap()
            .unwrap();
        assert_eq!(matched.row.rowid(), 0);
        assert!(matched.remaining.is_empty());

        // When a later duplicate follows a row with another tag, remaining
        // skips right to it
        let (arena, index) = build(&[(KEY_HASH, 10), (OTHER_TAG_HASH, 20), (KEY_HASH, 10)]);
        let matched = probe_rows(&arena, &index, KEY_HASH, &probe_keys, &collations)
            .unwrap()
            .unwrap();
        assert_eq!(matched.row.rowid(), 0);
        assert_eq!(matched.remaining, 2..3);
        let prev_keys = arena.row_at(matched.span).keys_record();
        let duplicate = index
            .find_in(&arena, matched.remaining, KEY_HASH, |row| {
                key_records_equal(
                    row.keys_record(),
                    prev_keys,
                    &collations,
                    NullKeys::NeverEqual,
                )
            })
            .unwrap()
            .unwrap();
        assert_eq!(duplicate.row.rowid(), 2);
        assert!(duplicate.remaining.is_empty());
    }

    #[test]
    fn test_row_arena_push_join_bytes_rejects_truncated_rows_and_keeps_prior_rows() {
        // Given a RowArena holding two valid rows
        let mut arena = RowArena::default();
        let k0 = [ValueRef::from_i64(10)];
        let k1 = [ValueRef::from_i64(20)];
        let r0 = NewJoinRow::new(1, 100, &k0, &[] as &[ValueRef]).unwrap();
        let r1 = NewJoinRow::new(2, 200, &k1, &[] as &[ValueRef]).unwrap();
        arena.push_join_row(&r0, usize::MAX).unwrap();
        arena.push_join_row(&r1, usize::MAX).unwrap();
        let len_before = arena.len();
        let mem_before = arena.mem_used();

        // When push_join_bytes gets bytes shorter than a row header, or shorter
        // than the keys that the header describes, as a corrupt spill file can
        // return
        assert!(arena.push_join_bytes(&[0u8; 4]).is_err());
        let mut bad_header = [0u8; JOIN_ROW_HEADER_LEN];
        bad_header[JOIN_ROW_KEYS_LEN_RANGE].copy_from_slice(&999u32.to_le_bytes());
        assert!(arena.push_join_bytes(&bad_header).is_err());

        // Then RowArena keeps its prior rows unchanged and accepts later writes
        assert_eq!(arena.len(), len_before);
        assert_eq!(arena.mem_used(), mem_before);
        assert_eq!(arena.row(0).key_values(), vec![Value::from_i64(10)]);
        assert_eq!(arena.row(1).key_values(), vec![Value::from_i64(20)]);
        let k2 = [ValueRef::from_i64(30)];
        let r2 = NewJoinRow::new(3, 300, &k2, &[] as &[ValueRef]).unwrap();
        arena.push_join_row(&r2, usize::MAX).unwrap();
        assert_eq!(arena.len(), len_before + 1);
        assert_eq!(arena.row(2).key_values(), vec![Value::from_i64(30)]);
    }

    #[test]
    #[should_panic(expected = "the row writer must fill the whole row")]
    fn test_row_arena_write_row_panics_if_row_is_not_filled() {
        // Given a RowArena and a row writer that forgets the payload record
        let mut arena = RowArena::default();
        let header = encode_row_header(1, 1, 0);

        // When the row length counts the payload but only the header is written,
        // then write_row panics instead of keeping uninitialized bytes as a row
        let empty_record_len = record_size(NO_PAYLOAD).unwrap().total();
        let _ = arena.write_row(
            JOIN_ROW_HEADER_LEN + empty_record_len,
            usize::MAX,
            1,
            |writer| writer.bytes(&header),
        );
    }

    #[test]
    fn test_distinct_index_needs_spill_leaves_index_unchanged() {
        // Given a DistinctIndex and RowArena containing one key under forced hash H,
        // whose row fills the first chunk, so that the next row needs memory
        const H: u64 = 99;
        const H2: u64 = 100;
        let collations = [CollationSeq::BINARY];
        let mut rows = RowArena::default();
        let mut index = DistinctIndex::default();
        let first = Value::Text("x".repeat(4083).into());
        assert!(matches!(
            index
                .try_insert(&mut rows, H, &[first.clone()], &collations, usize::MAX)
                .unwrap(),
            DistinctInsertOutcome::Inserted(_)
        ));
        assert_eq!(rows.chunks[0].capacity(), ROW_INITIAL_CHUNK_BYTES);
        assert!(rows.push_mem(DISTINCT_ROW_HEADER_LEN + 3, 1) > 1);
        let mem_after_first = rows.mem_used();

        // When try_insert hits the memory budget on a vacant hash and on an occupied colliding hash (scalar and text)
        assert!(matches!(
            index
                .try_insert(&mut rows, H2, &[Value::from_i64(20)], &collations, 1)
                .unwrap(),
            DistinctInsertOutcome::NeedsSpill(_)
        ));
        assert!(matches!(
            index
                .try_insert(&mut rows, H, &[Value::from_i64(30)], &collations, 1)
                .unwrap(),
            DistinctInsertOutcome::NeedsSpill(_)
        ));
        assert!(matches!(
            index
                .try_insert(
                    &mut rows,
                    H,
                    &[Value::Text("colliding_text".into())],
                    &collations,
                    1
                )
                .unwrap(),
            DistinctInsertOutcome::NeedsSpill(_)
        ));

        // Then neither index nor RowArena is mutated, duplicates still match at
        // zero budget, and retries succeed cleanly
        assert_eq!(rows.len(), 1);
        assert_eq!(rows.mem_used(), mem_after_first);
        assert_eq!(index.len, 1);
        assert!(matches!(
            index
                .try_insert(&mut rows, H, &[first.clone()], &collations, 0)
                .unwrap(),
            DistinctInsertOutcome::Duplicate
        ));
        assert!(matches!(
            index
                .try_insert(
                    &mut rows,
                    H2,
                    &[Value::from_i64(20)],
                    &collations,
                    usize::MAX
                )
                .unwrap(),
            DistinctInsertOutcome::Inserted(_)
        ));
        assert!(matches!(
            index
                .try_insert(
                    &mut rows,
                    H,
                    &[Value::from_i64(30)],
                    &collations,
                    usize::MAX
                )
                .unwrap(),
            DistinctInsertOutcome::Inserted(_)
        ));
        assert_eq!(index.len, 3);

        for key in [first, Value::from_i64(30)] {
            assert!(matches!(
                index
                    .try_insert(&mut rows, H, &[key], &collations, 0)
                    .unwrap(),
                DistinctInsertOutcome::Duplicate
            ));
        }
    }

    #[test]
    fn test_distinct_index_swar_wrap_and_multi_group_collisions() {
        let collations = [CollationSeq::BINARY];
        let mut rows = RowArena::default();
        let mut index = DistinctIndex::default();

        // Force all probes to start at the tail of the 16-bucket table (slot
        // 14) so 8-byte SWAR loads wrap across the 7 mirror bytes, and pack 40
        // keys onto the same 64-bit hash to span multiple groups and table
        // resizes.
        let wrap_hash: u64 = (0x5au64 << 57) | (0x3cu64 << 32) | 14;

        for i in 0..40_i64 {
            assert!(matches!(
                index
                    .try_insert(
                        &mut rows,
                        wrap_hash,
                        &[Value::from_i64(i)],
                        &collations,
                        usize::MAX
                    )
                    .unwrap(),
                DistinctInsertOutcome::Inserted(_)
            ));
        }

        // Also insert adjacent-tag hashes (ctrl_tag +/- 1) at slot 15 to verify
        // zero cross-byte borrow in SWAR tag matching.
        let adjacent_hashes = [
            (0x5bu64 << 57) | (0x3cu64 << 32) | 15,
            (0x59u64 << 57) | (0x3du64 << 32) | 15,
            (0x5au64 << 57) | (0x3du64 << 32) | 15,
        ];

        for (idx, &hash) in adjacent_hashes.iter().enumerate() {
            assert!(matches!(
                index
                    .try_insert(
                        &mut rows,
                        hash,
                        &[Value::from_i64(1000 + idx as i64)],
                        &collations,
                        usize::MAX,
                    )
                    .unwrap(),
                DistinctInsertOutcome::Inserted(_)
            ));
        }

        // Every key must match as a duplicate even with zero remaining budget.
        for i in 0..40_i64 {
            assert!(matches!(
                index
                    .try_insert(&mut rows, wrap_hash, &[Value::from_i64(i)], &collations, 0)
                    .unwrap(),
                DistinctInsertOutcome::Duplicate
            ));
        }

        for (idx, &hash) in adjacent_hashes.iter().enumerate() {
            assert!(matches!(
                index
                    .try_insert(
                        &mut rows,
                        hash,
                        &[Value::from_i64(1000 + idx as i64)],
                        &collations,
                        0,
                    )
                    .unwrap(),
                DistinctInsertOutcome::Duplicate
            ));
        }

        // Verify ctrl mirror bytes stay synchronized after growth and after
        // clear().
        let buckets = index.spans.len();
        assert_eq!(index.ctrl[..7], index.ctrl[buckets..buckets + 7]);

        index.clear();
        rows.clear();
        assert_eq!(index.len, 0);
        assert!(index.ctrl.iter().all(|&b| b == DistinctIndex::CTRL_EMPTY));
        assert!(matches!(
            index
                .try_insert(
                    &mut rows,
                    wrap_hash,
                    &[Value::from_i64(0)],
                    &collations,
                    usize::MAX
                )
                .unwrap(),
            DistinctInsertOutcome::Inserted(_)
        ));
    }

    /// The budget counts the heap memory of the rows and of their index, not
    /// only their bytes. So the rows that fit in the budget take about as much
    /// memory as the budget, not twice as much.
    #[test]
    fn test_join_rows_within_budget_take_about_the_budget() {
        const BUDGET: usize = 1024 * 1024;
        for insert in [
            insert_small_join_row as fn(&mut HashTable, i64),
            insert_big_join_row,
        ] {
            let mut ht = largest_table_within_budget(BUDGET, insert);
            while let IOResult::IO(_) = ht.finalize_build(None).unwrap() {}
            let mem = arena_heap_mem(&ht.rows) + ht.index.mem_used();
            assert!(
                (BUDGET / 2..=BUDGET * 5 / 4).contains(&mem),
                "{} rows take {mem} bytes",
                ht.num_entries
            );
        }
    }

    #[test]
    fn test_distinct_rows_within_budget_take_about_the_budget() {
        const BUDGET: usize = 1024 * 1024;
        let ht = largest_table_within_budget(BUDGET, |ht, i| {
            insert_distinct_i64(ht, i);
        });
        let mem = arena_heap_mem(&ht.rows) + ht.distinct_index.mem_used();
        assert!(
            (BUDGET / 2..=BUDGET * 5 / 4).contains(&mem),
            "{} rows take {mem} bytes",
            ht.num_entries
        );
    }

    /// A loaded partition counts the bucket index that the load builds, so that
    /// loads evict other partitions before the loaded partitions pass the budget.
    #[test]
    fn test_loaded_partition_counts_its_index() {
        let config = HashTableConfig {
            mem_budget: 64 * 1024,
            ..Default::default()
        };
        let mut ht = HashTable::new(config, Arc::new(MemoryIO::new())).unwrap();
        for i in 0..20_000 {
            insert_small_join_row(&mut ht, i);
        }
        while let IOResult::IO(_) = ht.finalize_build(None).unwrap() {}
        let partition_idx = ht.partition_for_keys(&[Value::from_i64(0)]).unwrap();
        while let IOResult::IO(_) = ht.load_spilled_partition(partition_idx, None).unwrap() {}

        let spill_state = ht.spill_state.as_ref().unwrap();
        let partition = spill_state.find_partition(partition_idx).unwrap();
        assert_eq!(partition.state, PartitionState::Loaded);
        let mem = arena_heap_mem(&partition.rows) + partition.index.mem_used();
        assert!(
            mem <= partition.resident_mem,
            "{} rows take {mem} bytes, but count {}",
            partition.rows.len(),
            partition.resident_mem
        );
    }

    /// The budget counts the memory that a DISTINCT holds, and no more, so a
    /// DISTINCT whose memory stays below the budget keeps its keys in memory.
    #[test]
    fn test_distinct_below_its_budget_does_not_spill() {
        const BUDGET: usize = 1024 * 1024;
        let mut ht = table_with_budget(BUDGET);
        let mut keys = 0;
        while !ht.has_spilled() && distinct_heap_mem(&ht) < BUDGET * 4 / 5 {
            assert!(insert_distinct_i64(&mut ht, keys));
            keys += 1;
        }
        assert!(
            !ht.has_spilled(),
            "spilled at {keys} keys that take {} bytes",
            distinct_heap_mem(&ht)
        );
    }

    /// A join build counts the bucket index that `finalize_build` builds for its
    /// rows, and no more, so a build whose memory stays below the budget keeps
    /// its rows in memory.
    #[test]
    fn test_join_build_below_its_budget_does_not_spill() {
        const BUDGET: usize = 1024 * 1024;
        // A power of two rows fill their spans and the bucket starts of their
        // index, so these rows take about 4/5 of the budget.
        const ROWS: i64 = 16 * 1024;
        let mut ht = table_with_budget(BUDGET);
        let mut mem = 0;
        for row in 0..ROWS {
            insert_small_join_row(&mut ht, row);
            assert!(
                !ht.has_spilled(),
                "spilled at row {row}, when the rows took {mem} bytes"
            );
            mem = join_build_heap_mem(&ht);
        }
        assert!(mem > BUDGET * 3 / 4, "{ROWS} rows take {mem} bytes");
        while let IOResult::IO(_) = ht.finalize_build(None).unwrap() {}
        assert_eq!(arena_heap_mem(&ht.rows) + ht.index.mem_used(), mem);
    }

    /// Full spans grow by an eighth when doubling them does not fit the
    /// budget, so a join build that fits its budget without the doubling does
    /// not spill, and the budget counts the spans that it has.
    #[test]
    fn test_join_build_near_its_budget_grows_full_spans_by_less() {
        // A power of two times the first capacity, so the spans are full.
        const ROWS: usize = ROW_INITIAL_SPANS_CAP * 128;
        let mut ht = table_with_budget(1 << 30);
        for row in 0..ROWS {
            insert_small_join_row(&mut ht, row as i64);
        }
        assert_eq!(ht.rows.spans.capacity(), ROWS);

        // Room for the next row with an eighth more spans, a new chunk and the
        // growth of the bucket index, but not for twice the spans.
        let span_size = std::mem::size_of::<RowSpan>();
        let index_growth = BucketIndex::heap_mem(ROWS + 1) - BucketIndex::heap_mem(ROWS);
        let spans_headroom = ROWS / 8 * span_size + 1024;
        assert!(spans_headroom < ROWS * span_size);
        let slack = index_growth + ROW_CHUNK_BYTES + spans_headroom;
        ht.mem_budget = join_build_heap_mem(&ht) + slack;
        insert_small_join_row(&mut ht, ROWS as i64);

        assert!(!ht.has_spilled(), "spilled at row {ROWS}");
        assert_eq!(ht.rows.spans.capacity(), ROWS + ROWS / 8);
        assert_eq!(ht.mem_used, join_build_heap_mem(&ht));
    }

    /// Rows just over half a chunk long take about their bytes, so a join build
    /// of them does not spill when its rows fit in the budget.
    #[test]
    fn test_join_build_of_long_rows_within_its_budget_does_not_spill() {
        const ROWS: i64 = 1500;
        const PAYLOAD_BYTES: usize = 34_000;
        let mut ht = table_with_budget(ROWS as usize * PAYLOAD_BYTES * 11 / 10);
        let payload = [Value::from_blob(vec![7; PAYLOAD_BYTES])];
        for row in 0..ROWS {
            let _ = ht
                .insert(&[Value::from_i64(row)], row, &payload, None)
                .unwrap();
            assert!(
                !ht.has_spilled(),
                "spilled at row {row}, when the rows took {} bytes",
                join_build_heap_mem(&ht)
            );
        }
        assert_eq!(ht.mem_used, join_build_heap_mem(&ht));
    }

    /// A spilled DISTINCT counts the maps that find its keys. So it writes its
    /// buffers to disk when the buffers and the maps pass the budget, and its
    /// memory stays near the budget.
    #[test]
    fn test_spilled_distinct_keeps_its_memory_near_the_budget() {
        const BUDGET: usize = 1024 * 1024;
        let mut ht = table_with_budget(BUDGET);
        let mut metrics = HashJoinMetrics::default();
        let mut max_mem = 0;

        // Compact DISTINCT rows fit >35k i64 keys inside 1 MiB, so use 32-byte
        // text keys to force a spill while the place maps stay below 3/4
        // budget.
        for key in 0..25_000 {
            assert!(insert_distinct_text(
                &mut ht,
                &format!("distinct_key_{key:019}"),
                &mut metrics
            ));
            max_mem = max_mem.max(distinct_heap_mem(&ht));
        }
        let spill_state = ht.spill_state.as_ref().expect("the DISTINCT spilled");
        // The maps leave room for the buffers, so a spill can bring the table
        // within its budget.
        assert!(distinct_key_places_heap_mem(spill_state) < BUDGET * 3 / 4);
        assert!(spill_state.next_spill_offset > 0, "nothing was written");
        assert!(
            max_mem <= BUDGET * 5 / 4,
            "the DISTINCT took {max_mem} bytes"
        );
    }

    /// Once the maps of a spilled DISTINCT alone take more than the budget,
    /// every insert is over the budget. The buffers are then written together,
    /// when they hold many rows, not on each insert, so that a later load of a
    /// whole partition reads a few large chunks. They wait for rows, not for
    /// memory, but take only about a chunk each.
    #[test]
    fn test_distinct_whose_maps_pass_the_budget_writes_many_rows_at_a_time() {
        const KEYS: i64 = 100_000;
        const BUDGET: usize = 4 * 1024;
        let mut ht = table_with_budget(BUDGET);
        let mut metrics = HashJoinMetrics::default();
        let mut insert = |ht: &mut HashTable, key: i64| {
            let key_refs = [ValueRef::from_i64(key)];
            loop {
                if let IOResult::Done(inserted) =
                    ht.insert_distinct(&key_refs, Some(&mut metrics)).unwrap()
                {
                    return inserted;
                }
            }
        };
        let mut max_buffers_mem = 0;
        for key in 0..KEYS {
            assert!(insert(&mut ht, key), "key {key} is new");
            if let Some(spill_state) = &ht.spill_state {
                let buffers_mem: usize = spill_state
                    .partition_buffers
                    .iter()
                    .map(arena_heap_mem)
                    .sum();
                max_buffers_mem = max_buffers_mem.max(buffers_mem);
            }
        }
        for key in 0..KEYS {
            assert!(!insert(&mut ht, key), "key {key} is a duplicate");
        }
        let spill_state = ht.spill_state.as_ref().expect("the DISTINCT spilled");
        assert!(distinct_key_places_heap_mem(spill_state) > BUDGET);
        assert!(metrics.spill_chunks > 0);
        let average_chunk_bytes = metrics.spill_bytes_written / metrics.spill_chunks;
        assert!(
            average_chunk_bytes >= ROW_CHUNK_BYTES as u64 / 2,
            "{} chunks of {average_chunk_bytes} bytes on average for {KEYS} keys",
            metrics.spill_chunks
        );
        let partition_count = spill_state.partitioning.count;
        assert!(
            max_buffers_mem <= partition_count * 2 * ROW_CHUNK_BYTES,
            "{partition_count} buffers took {max_buffers_mem} bytes"
        );
    }

    /// `clear` keeps the first chunk, the spans and the maps of a DISTINCT for
    /// the next run, so the budget keeps counting them.
    #[test]
    fn test_cleared_distinct_counts_the_memory_it_keeps() {
        let mut ht = table_with_budget(1024 * 1024);
        for key in 0..100 {
            assert!(insert_distinct_i64(&mut ht, key));
        }
        ht.clear();
        assert!(ht.mem_used > 0);
        assert_eq!(ht.mem_used, distinct_heap_mem(&ht));
        for key in 0..100 {
            assert!(insert_distinct_i64(&mut ht, key));
        }
        assert_eq!(ht.mem_used, distinct_heap_mem(&ht));
    }

    /// The heap memory of the chunks and the spans of `rows`. The budget tests
    /// read capacities, because the memory that the table holds is what they
    /// check.
    fn arena_heap_mem(rows: &RowArena) -> usize {
        chunk_capacity(rows)
            + rows.chunks.capacity() * std::mem::size_of::<Vec<u8>>()
            + rows.spans.capacity() * std::mem::size_of::<RowSpan>()
    }

    fn distinct_key_places_heap_mem(spill_state: &SpillState) -> usize {
        spill_state
            .distinct_key_places
            .iter()
            .map(hash_map_heap_mem)
            .sum()
    }

    /// The heap memory of the rows, the maps and the partitions of a DISTINCT.
    fn distinct_heap_mem(ht: &HashTable) -> usize {
        let mut mem = arena_heap_mem(&ht.rows) + ht.distinct_index.mem_used();
        if let Some(spill_state) = &ht.spill_state {
            mem += spill_state
                .partition_buffers
                .iter()
                .map(arena_heap_mem)
                .sum::<usize>()
                + distinct_key_places_heap_mem(spill_state)
                + spill_state
                    .partitions
                    .iter()
                    .map(|p| arena_heap_mem(&p.rows) + p.index.mem_used())
                    .sum::<usize>();
        }
        mem
    }

    /// The heap memory of the rows of a join build that has not spilled, and of
    /// the bucket index that `finalize_build` builds for them.
    fn join_build_heap_mem(ht: &HashTable) -> usize {
        arena_heap_mem(&ht.rows) + BucketIndex::heap_mem(ht.rows.len())
    }

    fn table_with_budget(mem_budget: usize) -> HashTable {
        let config = HashTableConfig {
            mem_budget,
            ..Default::default()
        };
        HashTable::new(config, Arc::new(MemoryIO::new())).unwrap()
    }

    /// A table with a budget of `mem_budget` bytes that holds the most rows that
    /// `insert` adds before the table spills.
    fn largest_table_within_budget(
        mem_budget: usize,
        insert: fn(&mut HashTable, i64),
    ) -> HashTable {
        let mut ht = table_with_budget(mem_budget);
        let mut rows_within_budget = 0;
        loop {
            insert(&mut ht, rows_within_budget);
            if ht.has_spilled() {
                break;
            }
            rows_within_budget += 1;
        }
        let mut ht = table_with_budget(mem_budget);
        for i in 0..rows_within_budget {
            insert(&mut ht, i);
        }
        assert!(!ht.has_spilled());
        ht
    }

    fn insert_small_join_row(ht: &mut HashTable, i: i64) {
        let _ = ht
            .insert(&[Value::from_i64(i)], i, &[Value::from_i64(i)], None)
            .unwrap();
    }

    /// A row of just over half a chunk, so that each row needs a chunk of its own.
    fn insert_big_join_row(ht: &mut HashTable, i: i64) {
        let payload = Value::from_slice(&vec![0xABu8; ROW_CHUNK_BYTES / 2 + 1]).unwrap();
        let _ = ht
            .insert(&[Value::from_i64(i)], i, &[payload], None)
            .unwrap();
    }

    /// Decodes stored records, so that tests can compare rows with values.
    impl HashRow<'_> {
        fn key_values(&self) -> Vec<Value> {
            record_values(self.keys)
        }

        fn payload_values(&self) -> Vec<Value> {
            record_values(self.payload)
        }
    }

    fn record_values(record: &[u8]) -> Vec<Value> {
        ValueIterator::new(record)
            .unwrap()
            .map(|value| value.unwrap().to_owned().unwrap())
            .try_collect()
            .unwrap()
    }

    impl RowArena {
        /// Gives row `position` the hash `hash`, for testing bucket/tag/full collisions.
        fn set_hash(&mut self, position: usize, hash: u64) {
            let span = self.spans[position];
            let start = span.start();
            self.chunks[span.chunk()][start..start + ROW_HASH_RANGE.end]
                .copy_from_slice(&hash.to_le_bytes());
            self.spans[position] = span.with_hash(hash);
        }
    }

    impl HashTable {
        /// [HashTable::probe_partition_with_hash] with the hash of `probe_keys`.
        fn probe_partition<V: AsValueRef>(
            &mut self,
            partition_idx: usize,
            probe_keys: &[V],
            metrics: Option<&mut HashJoinMetrics>,
        ) -> Result<Option<HashRow<'_>>> {
            let hash = self.hash_keys(probe_keys);
            self.probe_partition_with_hash(partition_idx, hash, probe_keys, metrics)
        }

        /// The partition of `probe_keys`.
        fn partition_for_keys<V: AsValueRef>(&self, probe_keys: &[V]) -> Result<usize> {
            Ok(self.partition_index(self.hash_keys(probe_keys)))
        }
    }

    struct SpillTestFile {
        inner: Arc<dyn crate::File>,
        fail_writes: bool,
        pwrite_calls: Arc<AtomicUsize>,
    }

    impl crate::File for SpillTestFile {
        fn lock_file(&self, exclusive: bool) -> Result<()> {
            self.inner.lock_file(exclusive)
        }

        fn unlock_file(&self) -> Result<()> {
            self.inner.unlock_file()
        }

        fn pread(&self, pos: u64, c: Completion) -> Result<Completion> {
            self.inner.pread(pos, c)
        }

        fn pwrite(&self, pos: u64, buffer: Arc<Buffer>, c: Completion) -> Result<Completion> {
            self.pwrite_calls.fetch_add(1, atomic::Ordering::Relaxed);

            if self.fail_writes {
                c.error(crate::CompletionError::IOError(
                    std::io::ErrorKind::WriteZero,
                    "injected sync write failure",
                ));

                return Ok(c);
            }

            self.inner.pwrite(pos, buffer, c)
        }

        fn sync(&self, c: Completion, sync_type: crate::io::FileSyncType) -> Result<Completion> {
            self.inner.sync(c, sync_type)
        }

        fn truncate(&self, len: u64, c: Completion) -> Result<Completion> {
            self.inner.truncate(len, c)
        }

        fn size(&self) -> Result<u64> {
            self.inner.size()
        }
    }

    struct SpillTestIO {
        inner: MemoryIO,
        fail_writes: bool,
        pwrite_calls: Arc<AtomicUsize>,
    }

    impl SpillTestIO {
        fn counting() -> (Arc<Self>, Arc<AtomicUsize>) {
            let pwrite_calls = Arc::new(AtomicUsize::new(0));
            let io = Arc::new(Self {
                inner: MemoryIO::new(),
                fail_writes: false,
                pwrite_calls: pwrite_calls.clone(),
            });

            (io, pwrite_calls)
        }

        fn failing_writes() -> Arc<Self> {
            Arc::new(Self {
                inner: MemoryIO::new(),
                fail_writes: true,
                pwrite_calls: Arc::new(AtomicUsize::new(0)),
            })
        }
    }

    impl crate::Clock for SpillTestIO {
        fn current_time_monotonic(&self) -> crate::MonotonicInstant {
            self.inner.current_time_monotonic()
        }

        fn current_time_wall_clock(&self) -> crate::WallClockInstant {
            self.inner.current_time_wall_clock()
        }
    }

    impl IO for SpillTestIO {
        fn open_file(
            &self,
            path: &str,
            flags: crate::OpenFlags,
            direct: bool,
        ) -> Result<Arc<dyn crate::File>> {
            Ok(Arc::new(SpillTestFile {
                inner: self.inner.open_file(path, flags, direct)?,
                fail_writes: self.fail_writes,
                pwrite_calls: self.pwrite_calls.clone(),
            }))
        }

        fn remove_file(&self, path: &str) -> Result<()> {
            self.inner.remove_file(path)
        }

        fn is_memory(&self) -> bool {
            true
        }
    }

    #[test]
    fn spill_write_sync_error_is_returned_not_swallowed() {
        let io = SpillTestIO::failing_writes();
        let config = HashTableConfig {
            mem_budget: 2048,
            ..Default::default()
        };
        let mut ht = HashTable::new(config, io).unwrap();
        let payload = Value::from_slice(&vec![0xAAu8; 256]).unwrap();
        let mut saw_error = false;

        for i in 0..200i64 {
            match ht.insert(&[Value::from_i64(i)], i, &[payload.clone()], None) {
                Ok(IOResult::Done(())) => {}
                Ok(IOResult::IO(_)) => {}
                Err(_) => {
                    saw_error = true;
                    break;
                }
            }
        }

        if !saw_error {
            saw_error = ht.finalize_build(None).is_err();
        }

        assert!(
            saw_error,
            "synchronous spill pwrite failure must return Err instead of being swallowed"
        );
    }

    #[test]
    fn tight_budget_join_batches_partition_spills() {
        // Given a tight 32 KiB budget (smaller than 16 initial partition
        // buffers) and 10,000 integer-key rows (~250 KiB total)
        let (io, pwrite_calls) = SpillTestIO::counting();
        let config = HashTableConfig {
            mem_budget: 32 * 1024,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            partition_count: None,
        };
        let mut ht = HashTable::new(config, io).unwrap();
        let mut metrics = HashJoinMetrics::default();
        let mut max_chunk_bytes = 0usize;

        for i in 0..10_000_i64 {
            while let IOResult::IO(_) = ht
                .insert(&[Value::from_i64(i)], i, NO_PAYLOAD, Some(&mut metrics))
                .unwrap()
            {}

            if let Some(spill_state) = &ht.spill_state {
                let held: usize = spill_state
                    .partition_buffers
                    .iter()
                    .map(chunk_capacity)
                    .sum();
                max_chunk_bytes = max_chunk_bytes.max(held);
            }
        }

        while let IOResult::IO(_) = ht.finalize_build(Some(&mut metrics)).unwrap() {}

        let build_writes = pwrite_calls.load(atomic::Ordering::Relaxed);
        assert!(ht.has_spilled(), "tight-budget build must spill");
        assert!(metrics.spill_chunks > 0, "build must write spill chunks");
        // Batching all 16 partitions together turns ~110 single-partition
        // writes into <= 16 batched writes while keeping each partition within
        // one initial 4 KiB chunk.
        assert!(
            build_writes <= 16,
            "tight-budget build should batch partition writes, did {build_writes} pwrites for {} chunks",
            metrics.spill_chunks
        );
        assert!(
            max_chunk_bytes <= MIN_PARTITIONS * ROW_INITIAL_CHUNK_BYTES,
            "tight-budget buffers should stay within one initial chunk per partition: {max_chunk_bytes}"
        );

        // Also verify tight-budget probe buffering (probe budget = 16 KiB)
        // batches partition writes and returns every matching row through grace
        // processing.
        let mut probe_max_chunk_bytes = 0usize;
        let mut direct_matches = 0usize;

        for i in 0..5_000_i64 {
            let key = [Value::from_i64(i)];
            let hash = ht.hash_keys(&key);

            if ht.is_partition_loaded(ht.partition_index(hash)) {
                assert!(ht
                    .probe_partition_with_hash(ht.partition_index(hash), hash, &key, None)
                    .unwrap()
                    .is_some());
                direct_matches += 1;
            } else {
                assert!(matches!(
                    ht.buffer_probe_row(hash, &key, i, Some(&mut metrics))
                        .unwrap(),
                    IOResult::Done(())
                ));

                if let Some(probe_state) = &ht.probe_spill_state {
                    let held: usize = probe_state
                        .spill
                        .partition_buffers
                        .iter()
                        .map(chunk_capacity)
                        .sum();
                    probe_max_chunk_bytes = probe_max_chunk_bytes.max(held);
                }
            }
        }

        let grace_matches = run_grace_processing(&mut ht);
        let probe_writes = pwrite_calls.load(atomic::Ordering::Relaxed) - build_writes;
        assert_eq!(direct_matches + grace_matches.len(), 5_000);
        assert!(
            probe_writes <= 16,
            "tight-budget probe should batch partition writes, did {probe_writes} pwrites for {} chunks",
            metrics.probe_spill_chunks
        );
        assert!(
            probe_max_chunk_bytes <= MIN_PARTITIONS * ROW_INITIAL_CHUNK_BYTES,
            "tight-budget probe buffers should stay within one initial chunk per partition: {probe_max_chunk_bytes}"
        );
    }

    #[test]
    fn parse_partition_chunk_rejects_overflowing_entry_len() {
        let mut ht = table_with_budget(4096);
        let payload = Value::from_slice(&vec![0xBBu8; 512]).unwrap();

        for i in 0..40i64 {
            let _ = ht
                .insert(&[Value::from_i64(i)], i, &[payload.clone()], None)
                .unwrap();
        }

        let _ = ht.finalize_build(None).unwrap();
        assert!(ht.has_spilled());

        // Craft a corrupt varint encoding u64::MAX - 1 so `offset + varint_size
        // + entry_len` would overflow usize without checked arithmetic.
        let mut corrupt = std::vec::Vec::new();
        write_varint_to_vec(u64::MAX - 1, &mut corrupt);
        corrupt.extend_from_slice(&[0u8; 32]);

        let partition_idx = ht
            .spill_state
            .as_ref()
            .unwrap()
            .partitions
            .first()
            .unwrap()
            .partition_idx;
        {
            let partition = ht
                .spill_state
                .as_mut()
                .unwrap()
                .find_partition_mut(partition_idx)
                .unwrap();
            partition.chunks.truncate(1);
            partition.current_chunk_idx = 0;
            partition
                .buffer_len
                .store(corrupt.len(), atomic::Ordering::Release);
            *partition.read_buffer.write() = Some(Arc::new(Buffer::new(corrupt)));
            partition.io_state.set(SpillIOState::ReadComplete);
        }

        let result = ht.parse_partition_chunk(partition_idx, None);
        assert!(
            result.is_err(),
            "overflowing entry_len must fail cleanly instead of panicking or succeeding"
        );
    }

    #[test]
    fn buffer_probe_row_spill_updates_probe_metrics() {
        let mut ht = table_with_budget(2048);
        let payload = Value::from_slice(&vec![0xCCu8; 256]).unwrap();

        for i in 0..80i64 {
            let _ = ht
                .insert(&[Value::from_i64(i)], i, &[payload.clone()], None)
                .unwrap();
        }

        let _ = ht.finalize_build(None).unwrap();
        assert!(ht.has_spilled());

        let mut metrics = HashJoinMetrics::default();
        let long_pad = "x".repeat(256);

        for i in 0..200i64 {
            let key = [Value::build_text(format!("{i}_{long_pad}"))];
            let hash = ht.hash_keys(&key);
            let _ = ht
                .buffer_probe_row(hash, &key, i, Some(&mut metrics))
                .unwrap();
        }

        assert!(
            metrics.probe_spill_chunks > 0 && metrics.probe_spill_bytes_written > 0,
            "buffer_probe_row spills must update probe spill metrics: {metrics:?}"
        );
    }

    #[test]
    fn row_arena_write_row_too_big_keeps_mem_used_unchanged() {
        let mut arena = RowArena::default();
        let err = arena
            .write_row((u32::MAX as usize) + 1, usize::MAX, 0, |_| {})
            .unwrap_err();
        assert!(
            matches!(err, LimboError::TooBig),
            "expected TooBig, got {err:?}"
        );
        assert_eq!(arena.mem_used(), 0);
        assert!(arena.is_empty());
    }

    #[test]
    fn row_span_dedicated_chunk_boundary_round_trips() {
        // Exercise row lengths right below, at, and above u16::MAX (65,535),
        // covering both inline `encoded_len` and
        // `RowSpan::DEDICATED_CHUNK_LEN`.
        assert_eq!(std::mem::size_of::<RowSpan>(), 8);
        let mut ht = table_with_budget(4 * 1024 * 1024);
        let payload_lens = [
            usize::from(RowSpan::DEDICATED_CHUNK_LEN) - 100,
            usize::from(RowSpan::DEDICATED_CHUNK_LEN) - 27,
            usize::from(RowSpan::DEDICATED_CHUNK_LEN) - 26,
            usize::from(RowSpan::DEDICATED_CHUNK_LEN) + 4096,
        ];

        for (i, &plen) in payload_lens.iter().enumerate() {
            let key = [Value::from_i64(i as i64)];
            let payload = [Value::from_blob(vec![(i as u8) + 1; plen])];
            while let IOResult::IO(_) = ht.insert(&key, i as i64, &payload, None).unwrap() {}
        }

        while let IOResult::IO(_) = ht.finalize_build(None).unwrap() {}
        assert!(!ht.has_spilled());

        for (i, &plen) in payload_lens.iter().enumerate() {
            let row = ht
                .probe(&[Value::from_i64(i as i64)], None)
                .unwrap()
                .expect("boundary-sized row must be found");
            assert_eq!(row.rowid(), i as i64);
            assert_eq!(
                row.payload_values(),
                vec![Value::from_blob(vec![(i as u8) + 1; plen])]
            );
        }
    }
}
