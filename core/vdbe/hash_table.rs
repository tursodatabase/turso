use crate::alloc::*;
use crate::alloc::{try_vec, vec};
use crate::turso_assert;
use crate::types::IOResultOr;
use crate::{
    error::LimboError,
    io::{Buffer, Completion, File, TempFile, IO},
    io_yield_one, return_if_io,
    storage::sqlite3_ondisk::{read_varint_partial, varint_len, write_varint_to_vec},
    sync::{
        atomic::{self, AtomicUsize},
        Arc, RwLock,
    },
    translate::collate::CollationSeq,
    types::{
        append_record, record_size, scalar_record_bytes_equal, scalar_record_len,
        single_value_record_len, write_scalar_record, write_single_value_record, AsValueRef,
        IOCompletions, IOResult, RecordSize, SerialType, SerialTypeKind, TextRef, TextSubtype,
        ValueIterator, ValueRef, MAX_SCALAR_RECORD_LEN,
    },
    vdbe::metrics::HashJoinMetrics,
    CompletionError, Result,
};
use branches::{likely, mark_unlikely, unlikely};
use rapidhash::fast::RapidHasher;
use smallvec::SmallVec;
use std::{cell::RefCell, hash::Hasher, ops::Range};
use turso_macros::{turso_assert_eq, AtomicEnum};

const DEFAULT_SEED: u64 = 1337;

// set to a *very* small 32KB, intentionally to trigger frequent spilling during tests
#[cfg(debug_assertions)]
pub const DEFAULT_MEM_BUDGET: usize = 32 * 1024;

/// 64MB default memory budget for hash joins.
/// TODO: make configurable via PRAGMA
#[cfg(not(debug_assertions))]
pub const DEFAULT_MEM_BUDGET: usize = 64 * 1024 * 1024;
/// Minimum number of partitions for grace hash join.
pub const MIN_PARTITIONS: usize = 16;
/// Maximum number of partitions for adaptive partitioning.
pub const MAX_PARTITIONS: usize = 128;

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

#[cfg(test)]
fn keys_equal(key1: &[ValueRef], key2: &[ValueRef], collations: &[CollationSeq]) -> bool {
    if key1.len() != key2.len() {
        return false;
    }
    turso_assert_eq!(key1.len(), collations.len());
    key1.iter()
        .zip(key2)
        .zip(collations)
        .all(|((v1, v2), collation)| NullKeys::NeverEqual.values_equal(*v1, *v2, collation))
}

#[cfg(test)]
fn values_equal(v1: ValueRef, v2: ValueRef, collation: &CollationSeq) -> bool {
    NullKeys::NeverEqual.values_equal(v1, v2, collation)
}

#[cfg(test)]
fn keys_equal_distinct(key1: &[ValueRef], key2: &[ValueRef], collations: &[CollationSeq]) -> bool {
    if key1.len() != key2.len() {
        return false;
    }
    turso_assert_eq!(key1.len(), collations.len());
    key1.iter()
        .zip(key2)
        .zip(collations)
        .all(|((v1, v2), collation)| NullKeys::EqualEachOther.values_equal(*v1, *v2, collation))
}

/// State machine states for hash table operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HashTableState {
    Building,
    Probing,
    Spilled,
    GraceProcessing,
    Closed,
}

/// Byte layout of the row header: `[hash: 8][rowid: 8][key record length: 4]`.
const ROW_HASH_RANGE: Range<usize> = 0..8;
const ROW_ROWID_RANGE: Range<usize> = 8..16;
const ROW_KEYS_LEN_RANGE: Range<usize> = 16..20;
const ROW_HEADER_LEN: usize = 20;

/// The record of zero values, which is the payload of a row without payload.
const EMPTY_RECORD: &[u8] = &[1];

/// A row of a hash table: the rowid of the build row, a record of the key values,
/// and a record of the payload values, both in the SQLite record format. A row is
/// stored as `[hash: 8][rowid: 8][key record length: 4][key record][payload record]`,
/// with little-endian numbers, in memory and in a spill file alike.
#[derive(Debug, Clone, Copy)]
pub struct HashRow<'a> {
    hash: u64,
    rowid: i64,
    keys: &'a [u8],
    payload: &'a [u8],
}

impl<'a> HashRow<'a> {
    /// Reads a row from its stored bytes, or returns `None` if the bytes are too
    /// short for the row that their header describes.
    #[inline]
    fn parse(bytes: &'a [u8]) -> Option<Self> {
        let (header, records) = bytes.split_at_checked(ROW_HEADER_LEN)?;
        let keys_len = u32::from_le_bytes(header[ROW_KEYS_LEN_RANGE].try_into().expect("4 bytes"));
        let (keys, payload) = records.split_at_checked(keys_len as usize)?;
        Some(Self {
            hash: read_row_hash(header),
            rowid: i64::from_le_bytes(header[ROW_ROWID_RANGE].try_into().expect("8 bytes")),
            keys,
            payload,
        })
    }

    /// Reads a row from bytes that a spill file returned, which can be truncated.
    fn from_disk(bytes: &'a [u8]) -> Result<Self> {
        Self::parse(bytes).ok_or_else(|| LimboError::Corrupt("hash table row: truncated".into()))
    }

    /// The rowid of the build row.
    pub fn rowid(&self) -> i64 {
        self.rowid
    }

    /// The record of the key values.
    pub fn keys_record(&self) -> &'a [u8] {
        self.keys
    }

    /// The record of the payload values.
    pub fn payload_record(&self) -> &'a [u8] {
        self.payload
    }

    #[cfg(test)]
    fn key_values(&self) -> Vec<crate::types::Value> {
        record_values(self.keys)
    }

    #[cfg(test)]
    fn payload_values(&self) -> Vec<crate::types::Value> {
        record_values(self.payload)
    }
}

#[cfg(test)]
fn record_values(record: &[u8]) -> Vec<crate::types::Value> {
    ValueIterator::new(record)
        .unwrap()
        .map(|value| value.unwrap().to_owned().unwrap())
        .try_collect()
        .unwrap()
}

/// Makes `record` the record of `values`. `record` keeps its allocation for the
/// next record.
fn build_record<V: AsValueRef>(record: &mut Vec<u8>, values: &[V]) -> Result<()> {
    record.clear();
    append_record(values, record_size(values)?, record)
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
            _ => collation.eq(v1, v2),
        }
    }
}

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
        let probe_val = probe[0].as_value_ref();
        let collation = &collations[0];
        if matches!(collation, CollationSeq::Text(_)) {
            if let Some(equal) = scalar_record_bytes_equal(stored, probe_val) {
                if equal {
                    return Ok(!matches!(probe_val, ValueRef::Null)
                        || matches!(nulls, NullKeys::EqualEachOther));
                }
            } else if let Some(stored_key) = decode_short_single_key(stored) {
                match (stored_key, probe_val) {
                    (ShortSingleKey::Text(payload), ValueRef::Text(probe_text)) => {
                        if *collation == CollationSeq::BINARY {
                            return Ok(payload == probe_text.as_str().as_bytes());
                        }
                        return Ok(collation.eq(decode_utf8_text(payload)?, probe_val));
                    }
                    (ShortSingleKey::Blob(payload), ValueRef::Blob(probe_blob)) => {
                        return Ok(payload == probe_blob);
                    }
                    _ => {}
                }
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

/// Whether two key records hold equal keys. Equal bytes are equal keys: a join
/// never compares probe keys with a NULL, because a probe with a NULL key stops
/// before it compares. Keys with different bytes can still be equal, such as 1
/// and 1.0, or text under NOCASE, so those fall through to decoded comparison.
#[inline]
fn key_records_equal(
    stored: &[u8],
    probe: &[u8],
    collations: &[CollationSeq],
    nulls: NullKeys,
) -> Result<bool> {
    if stored == probe {
        return Ok(true);
    }
    if collations.len() == 1 && matches!(collations[0], CollationSeq::Text(_)) {
        if let (
            Some(ShortSingleKey::Text(stored_payload)),
            Some(ShortSingleKey::Text(probe_payload)),
        ) = (
            decode_short_single_key(stored),
            decode_short_single_key(probe),
        ) {
            return Ok(collations[0].eq(
                decode_utf8_text(stored_payload)?,
                decode_utf8_text(probe_payload)?,
            ));
        }
    }
    key_records_equal_slow(stored, probe, collations, nulls)
}

enum ShortSingleKey<'a> {
    Text(&'a [u8]),
    Blob(&'a [u8]),
}

/// Decodes a 1-column TEXT or BLOB record whose serial type fits in one varint
/// byte (`12..=0x7f`, payload `<= 57` bytes).
#[inline(always)]
fn decode_short_single_key(record: &[u8]) -> Option<ShortSingleKey<'_>> {
    if record.len() < 2 || record[0] != 2 {
        return None;
    }
    let st = record[1];
    if !(12..=0x7f).contains(&st) {
        return None;
    }
    let payload = &record[2..];
    let serial_type = SerialType::try_from(st as u64).ok()?;
    if serial_type.size() != payload.len() {
        return None;
    }
    match serial_type.kind() {
        SerialTypeKind::Text => Some(ShortSingleKey::Text(payload)),
        SerialTypeKind::Blob => Some(ShortSingleKey::Blob(payload)),
        _ => None,
    }
}

#[inline(always)]
fn decode_utf8_text(bytes: &[u8]) -> Result<ValueRef<'_>> {
    let s = std::str::from_utf8(bytes)
        .map_err(|_| LimboError::Corrupt("hash table row: invalid UTF-8 key".into()))?;
    Ok(ValueRef::Text(TextRef::new(s, TextSubtype::Text)))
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

/// Finds the entries with one hash in a list of entries that no longer
/// changes. It has about one bucket per entry. The slots of bucket `b` are
/// `slots[starts[b]..starts[b + 1]]`, in the order of their entries, so the
/// rows that match one probe key come out in insertion order.
struct BucketIndex {
    starts: Vec<u32>,
    slots: Vec<BucketSlot>,
}

impl Default for BucketIndex {
    fn default() -> Self {
        Self {
            starts: vec![],
            slots: vec![],
        }
    }
}

/// A 32-bit high-hash tag and the entry position in the row arena (8 bytes).
/// A probe checks the tag first and only reads the arena row when the tag
/// matches, halving slot memory and cache bandwidth during build and probe.
#[derive(Clone, Copy)]
struct BucketSlot {
    hash_tag: u32,
    entry: u32,
}

impl BucketSlot {
    #[inline(always)]
    const fn tag(hash: u64) -> u32 {
        (hash >> 32) as u32
    }
}

impl BucketIndex {
    const STACK_HASH_CACHE_MAX: usize = 1024;
    const STACK_HASH_CACHE_MIN_BYTES: usize = 32 * 1024;

    fn build(rows: &RowArena) -> Result<Self> {
        if rows.is_empty() {
            return Ok(Self::default());
        }
        let num_entries = entry_position(rows.len())?;
        let num_buckets = rows.len().next_power_of_two();
        // When wide rows exceed L1 cache, read each hash once into a stack cache
        // instead of striding across all chunks twice.
        if rows.len() <= Self::STACK_HASH_CACHE_MAX
            && rows.mem_used() > Self::STACK_HASH_CACHE_MIN_BYTES
        {
            return Self::build_cached_hashes(rows, num_entries, num_buckets);
        }
        let mask = num_buckets - 1;
        let mut starts: Vec<u32> = try_vec![0; num_buckets + 1]?;
        for position in 0..rows.len() {
            starts[rows.hash(position) as usize & mask] += 1;
        }
        Self::scatter(num_entries, num_buckets, starts, |pos| rows.hash(pos))
    }

    #[inline(never)]
    fn build_cached_hashes(rows: &RowArena, num_entries: u32, num_buckets: usize) -> Result<Self> {
        let mask = num_buckets - 1;
        let mut starts: Vec<u32> = try_vec![0; num_buckets + 1]?;
        let mut hashes = [0u64; Self::STACK_HASH_CACHE_MAX];
        let hashes = &mut hashes[..rows.len()];
        for (position, slot) in hashes.iter_mut().enumerate() {
            let hash = rows.hash(position);
            *slot = hash;
            starts[hash as usize & mask] += 1;
        }
        Self::scatter(num_entries, num_buckets, starts, |pos| hashes[pos])
    }

    /// Converts bucket counts in `starts` to prefix sums and scatters entries
    /// backwards so each bucket stays in insertion order.
    #[inline(always)]
    fn scatter(
        num_entries: u32,
        num_buckets: usize,
        mut starts: Vec<u32>,
        hash_at: impl Fn(usize) -> u64,
    ) -> Result<Self> {
        let mask = num_buckets - 1;
        let mut end = 0;
        for start in &mut starts[..num_buckets] {
            end += *start;
            *start = end;
        }
        starts[num_buckets] = num_entries;
        let mut slots: Vec<BucketSlot> = try_vec![
            BucketSlot {
                hash_tag: 0,
                entry: 0,
            };
            num_entries as usize
        ]?;
        for position in (0..num_entries).rev() {
            let hash = hash_at(position as usize);
            let start = &mut starts[hash as usize & mask];
            *start -= 1;
            slots[*start as usize] = BucketSlot {
                hash_tag: BucketSlot::tag(hash),
                entry: position,
            };
        }
        Ok(Self { starts, slots })
    }

    /// The positions in `slots` of the bucket of `hash`. An index that was not
    /// built, such as the index of a partition without chunks, has no entries.
    #[inline]
    fn bucket(&self, hash: u64) -> Range<usize> {
        let Some(mask) = self.starts.len().checked_sub(2) else {
            return 0..0;
        };
        let bucket = hash as usize & mask;
        self.starts[bucket] as usize..self.starts[bucket + 1] as usize
    }

    /// Returns the position in `slots` and the decoded row of the first slot in
    /// `range` whose row has full `hash` and satisfies `matches_row`.
    #[inline]
    fn find_in<'a>(
        &self,
        rows: &'a RowArena,
        range: Range<usize>,
        hash: u64,
        mut matches_row: impl FnMut(HashRow<'a>) -> Result<bool>,
    ) -> Result<Option<(usize, HashRow<'a>)>> {
        let tag = BucketSlot::tag(hash);
        for position in range {
            let slot = self.slots[position];
            if slot.hash_tag == tag {
                let row = rows.row(slot.entry as usize);
                if row.hash == hash && matches_row(row)? {
                    return Ok(Some((position, row)));
                }
            }
        }
        Ok(None)
    }
}

/// Converts a number of entries or an entry position to the `u32` that the
/// indexes store.
fn entry_position(position: usize) -> Result<u32> {
    u32::try_from(position)
        .map_err(|_| LimboError::InternalError("hash table holds too many entries".into()))
}

enum DistinctInsertOutcome {
    Duplicate,
    Inserted(usize),
    NeedsSpill(usize),
}

/// Finds the entry with a key while a DISTINCT adds entries. Different keys have
/// the same 64-bit hash only rarely, so each hash maps to its latest entry and
/// any older colliding entries live in a cold overflow map (`collisions`) that
/// allocates zero memory on collision-free workloads.
#[derive(Default)]
struct DistinctIndex {
    last_with_hash: HashMap<u64, u32>,
    /// Only populated on 64-bit hash collisions: maps entry position -> previous
    /// entry position sharing the same hash.
    collisions: HashMap<u32, u32>,
}

impl DistinctIndex {
    fn try_insert<V: AsValueRef>(
        &mut self,
        rows: &mut RowArena,
        hash: u64,
        key_refs: &[V],
        collations: &[CollationSeq],
        mem_remaining: usize,
    ) -> Result<DistinctInsertOutcome> {
        self.last_with_hash.try_reserve(1)?;
        match self.last_with_hash.entry(hash) {
            std::collections::hash_map::Entry::Vacant(vacant) => {
                let position = entry_position(rows.len())?;
                let outcome = Self::push_distinct_row(rows, hash, key_refs, mem_remaining)?;
                if matches!(outcome, DistinctInsertOutcome::Inserted(_)) {
                    vacant.insert(position);
                }
                Ok(outcome)
            }
            std::collections::hash_map::Entry::Occupied(mut occupied) => {
                let last = *occupied.get();
                if Self::chain_contains(&self.collisions, rows, last, key_refs, collations)? {
                    return Ok(DistinctInsertOutcome::Duplicate);
                }
                let position = entry_position(rows.len())?;
                self.collisions.try_reserve(1)?;
                let outcome = Self::push_distinct_row(rows, hash, key_refs, mem_remaining)?;
                if matches!(outcome, DistinctInsertOutcome::Inserted(_)) {
                    self.collisions.insert(position, last);
                    *occupied.get_mut() = position;
                }
                Ok(outcome)
            }
        }
    }

    #[inline]
    fn push_distinct_row<V: AsValueRef>(
        rows: &mut RowArena,
        hash: u64,
        key_refs: &[V],
        mem_remaining: usize,
    ) -> Result<DistinctInsertOutcome> {
        if key_refs.len() == 1 {
            let key_val = key_refs[0].as_value_ref();
            if let Some(key_len) = scalar_record_len(key_val) {
                let row_size = ROW_HEADER_LEN + key_len + EMPTY_RECORD.len();
                if unlikely(row_size > mem_remaining) {
                    return Ok(DistinctInsertOutcome::NeedsSpill(row_size));
                }
                rows.push_scalar_no_payload(hash, 0, key_val, key_len)?;
                return Ok(DistinctInsertOutcome::Inserted(row_size));
            }
        }
        let row = NewRow::new(hash, 0, key_refs, &[] as &[ValueRef])?;
        let row_size = row.len();
        if unlikely(row_size > mem_remaining) {
            return Ok(DistinctInsertOutcome::NeedsSpill(row_size));
        }
        rows.push_new(&row)?;
        Ok(DistinctInsertOutcome::Inserted(row_size))
    }

    #[inline]
    fn chain_contains<V: AsValueRef>(
        collisions: &HashMap<u32, u32>,
        rows: &RowArena,
        last: u32,
        key_refs: &[V],
        collations: &[CollationSeq],
    ) -> Result<bool> {
        if key_record_equals_values(
            rows.row(last as usize).keys_record(),
            key_refs,
            collations,
            NullKeys::EqualEachOther,
        )? {
            return Ok(true);
        }
        if unlikely(!collisions.is_empty()) {
            let mut position = last;
            while let Some(&prev) = collisions.get(&position) {
                if key_record_equals_values(
                    rows.row(prev as usize).keys_record(),
                    key_refs,
                    collations,
                    NullKeys::EqualEachOther,
                )? {
                    return Ok(true);
                }
                position = prev;
            }
        }
        Ok(false)
    }

    #[cfg(test)]
    fn contains<V: AsValueRef>(
        &self,
        rows: &RowArena,
        hash: u64,
        key_refs: &[V],
        collations: &[CollationSeq],
    ) -> Result<bool> {
        let Some(&last) = self.last_with_hash.get(&hash) else {
            return Ok(false);
        };
        Self::chain_contains(&self.collisions, rows, last, key_refs, collations)
    }

    #[cfg(test)]
    fn add(&mut self, hash: u64, position: u32) -> Result<()> {
        if let Some(previous) = self.last_with_hash.try_insert(hash, position)? {
            self.collisions.try_insert(position, previous)?;
        }
        Ok(())
    }

    /// Empties the index for the next run of a DISTINCT, for example in a
    /// correlated subquery. Clearing the map costs time in proportion to its
    /// capacity, so a map much larger than its last use is freed instead.
    fn clear(&mut self) {
        if self.last_with_hash.capacity() > 4 * self.last_with_hash.len().max(64) {
            *self = Self::default();
        } else {
            if !self.last_with_hash.is_empty() {
                self.last_with_hash.clear();
            }
            if !self.collisions.is_empty() {
                self.collisions.clear();
            }
        }
    }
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
/// old and the new copy. A row longer than a chunk gets a chunk of its own.
struct RowArena {
    chunks: Vec<Vec<u8>>,
    spans: Vec<RowSpan>,
    /// The memory that the budget counts for the rows, see [RowArena::mem_used].
    mem_used: usize,
}

impl Default for RowArena {
    fn default() -> Self {
        Self {
            chunks: vec![],
            spans: vec![],
            mem_used: 0,
        }
    }
}

/// Where the bytes of one row are in a [RowArena].
#[derive(Clone, Copy)]
struct RowSpan {
    chunk: u32,
    start: u32,
    len: u32,
}

const ROW_INITIAL_CHUNK_BYTES: usize = 4 * 1024;
const ROW_INITIAL_SPANS_CAP: usize = 128;
const ROW_CHUNK_BYTES: usize = 64 * 1024;

/// The values of a row to add, with the sizes of their records. The sizes are
/// known before the row is added, so the memory budget can be checked first.
struct NewRow<'v, K, P> {
    hash: u64,
    rowid: i64,
    keys: &'v [K],
    keys_size: RecordSize,
    payload: &'v [P],
    payload_size: RecordSize,
}

impl<'v, K: AsValueRef, P: AsValueRef> NewRow<'v, K, P> {
    #[inline]
    fn new(hash: u64, rowid: i64, keys: &'v [K], payload: &'v [P]) -> Result<Self> {
        let payload_size = if payload.is_empty() {
            RecordSize::EMPTY
        } else {
            record_size(payload)?
        };
        Ok(Self {
            hash,
            rowid,
            keys,
            keys_size: record_size(keys)?,
            payload,
            payload_size,
        })
    }

    /// The number of bytes of the stored row.
    #[inline]
    fn len(&self) -> usize {
        ROW_HEADER_LEN + self.keys_size.total() + self.payload_size.total()
    }
}

impl RowArena {
    /// Creates an arena pre-sized for a known row count and byte size (used
    /// when reloading a spilled partition so parsing needs no reallocations).
    fn with_capacity_hint(num_entries: usize, total_bytes: usize) -> Result<Self> {
        let mut chunks = vec![];
        if total_bytes > 0 {
            chunks.try_push(Vec::try_with_capacity_ext(
                total_bytes.min(ROW_CHUNK_BYTES),
            )?)?;
        }
        Ok(Self {
            chunks,
            spans: Vec::try_with_capacity_ext(num_entries)?,
            mem_used: 0,
        })
    }

    #[inline]
    fn push_scalar_no_payload(
        &mut self,
        hash: u64,
        rowid: i64,
        key_val: ValueRef<'_>,
        key_len: usize,
    ) -> Result<()> {
        let len = ROW_HEADER_LEN + key_len + EMPTY_RECORD.len();
        self.write_row(len, |chunk| {
            let mut row_bytes = [0u8; ROW_HEADER_LEN + MAX_SCALAR_RECORD_LEN + 1];
            row_bytes[..ROW_HEADER_LEN].copy_from_slice(&encode_row_header(
                hash,
                rowid,
                key_len as u32,
            ));
            let key_written = write_scalar_record(key_val, &mut row_bytes[ROW_HEADER_LEN..]);
            row_bytes[ROW_HEADER_LEN + key_written] = EMPTY_RECORD[0];
            chunk.extend_from_slice(&row_bytes[..ROW_HEADER_LEN + key_written + 1]);
            Ok(())
        })
    }

    #[inline]
    fn push_scalar_key_and_single_payload(
        &mut self,
        hash: u64,
        rowid: i64,
        key_val: ValueRef<'_>,
        key_len: usize,
        payload_val: ValueRef<'_>,
        payload_len: usize,
    ) -> Result<()> {
        let len = ROW_HEADER_LEN + key_len + payload_len;
        self.write_row(len, |chunk| {
            let mut prefix = [0u8; ROW_HEADER_LEN + MAX_SCALAR_RECORD_LEN * 2];
            prefix[..ROW_HEADER_LEN].copy_from_slice(&encode_row_header(
                hash,
                rowid,
                key_len as u32,
            ));
            let key_written = write_scalar_record(key_val, &mut prefix[ROW_HEADER_LEN..]);
            let (payload_head_len, payload_tail) =
                write_single_value_record(payload_val, &mut prefix[ROW_HEADER_LEN + key_written..]);
            chunk.extend_from_slice(&prefix[..ROW_HEADER_LEN + key_written + payload_head_len]);
            if !payload_tail.is_empty() {
                chunk.extend_from_slice(payload_tail);
            }
            Ok(())
        })
    }

    #[inline]
    fn push_new<K: AsValueRef, P: AsValueRef>(&mut self, row: &NewRow<K, P>) -> Result<()> {
        let keys_len = u32::try_from(row.keys_size.total()).map_err(|_| LimboError::TooBig)?;
        let len = row.len();
        let header = encode_row_header(row.hash, row.rowid, keys_len);
        self.write_row(len, |chunk| {
            chunk.extend_from_slice(&header);
            append_record(row.keys, row.keys_size, chunk)?;
            if row.payload.is_empty() {
                chunk.push(EMPTY_RECORD[0]);
            } else {
                append_record(row.payload, row.payload_size, chunk)?;
            }
            Ok(())
        })
    }

    fn push(&mut self, hash: u64, rowid: i64, keys: &[u8], payload: &[u8]) -> Result<()> {
        let keys_len = u32::try_from(keys.len()).map_err(|_| LimboError::TooBig)?;
        let len = ROW_HEADER_LEN + keys.len() + payload.len();
        let header = encode_row_header(hash, rowid, keys_len);
        self.write_row(len, |chunk| {
            chunk.extend_from_slice(&header);
            chunk.extend_from_slice(keys);
            chunk.extend_from_slice(payload);
            Ok(())
        })
    }

    fn push_bytes(&mut self, bytes: &[u8]) -> Result<()> {
        HashRow::from_disk(bytes)?;
        self.write_row(bytes.len(), |chunk| {
            chunk.extend_from_slice(bytes);
            Ok(())
        })
    }

    /// Reserves room for `len` bytes, runs `write`, and commits the span and
    /// memory count only if `write` succeeds.
    #[inline(always)]
    fn write_row(
        &mut self,
        len: usize,
        write: impl FnOnce(&mut Vec<u8>) -> Result<()>,
    ) -> Result<()> {
        let fits = self
            .chunks
            .last()
            .is_some_and(|chunk| chunk.capacity() - chunk.len() >= len);
        if unlikely(!fits) {
            self.grow_for_row(len)?;
        }
        let chunk_index = self.chunks.len() - 1;
        let too_big = |_| LimboError::TooBig;
        let start = self.chunks[chunk_index].len();
        let span = RowSpan {
            chunk: u32::try_from(chunk_index).map_err(too_big)?,
            start: u32::try_from(start).map_err(too_big)?,
            len: u32::try_from(len).map_err(too_big)?,
        };
        if unlikely(self.spans.len() == self.spans.capacity()) {
            self.reserve_span()?;
        }
        let chunk = &mut self.chunks[chunk_index];
        if let Err(err) = write(chunk) {
            chunk.truncate(start);
            return Err(err);
        }
        turso_assert_eq!(chunk.len() - start, len);
        self.spans.push(span);
        self.mem_used += len;
        Ok(())
    }

    #[cold]
    #[inline(never)]
    fn reserve_span(&mut self) -> Result<()> {
        let extra = if self.spans.is_empty() {
            ROW_INITIAL_SPANS_CAP
        } else {
            1
        };
        self.spans.try_reserve(extra)?;
        Ok(())
    }

    /// Allocates chunk 0 at 4 KiB so tiny tables stay small, grows chunk 0
    /// straight to 64 KiB once exceeded (at most one 4 KiB copy), and allocates
    /// subsequent chunks at 64 KiB so larger tables never waste a third chunk.
    #[cold]
    #[inline(never)]
    fn grow_for_row(&mut self, len: usize) -> Result<()> {
        if self.chunks.is_empty() {
            let cap = if len <= ROW_INITIAL_CHUNK_BYTES {
                ROW_INITIAL_CHUNK_BYTES
            } else {
                len.max(ROW_CHUNK_BYTES)
            };
            self.chunks.try_push(Vec::try_with_capacity_ext(cap)?)?;
            return Ok(());
        }
        if self.chunks.len() == 1 {
            let chunk = &mut self.chunks[0];
            let needed = chunk.len().saturating_add(len);
            if needed <= ROW_CHUNK_BYTES && chunk.capacity() < ROW_CHUNK_BYTES {
                chunk.try_reserve_exact(ROW_CHUNK_BYTES - chunk.len())?;
                return Ok(());
            }
        }
        self.chunks
            .try_push(Vec::try_with_capacity_ext(len.max(ROW_CHUNK_BYTES))?)?;
        Ok(())
    }

    fn len(&self) -> usize {
        self.spans.len()
    }

    fn is_empty(&self) -> bool {
        self.spans.is_empty()
    }

    /// The memory that the budget counts for the rows: their bytes. The spans and
    /// the index of the rows are not counted.
    fn mem_used(&self) -> usize {
        self.mem_used
    }

    #[inline]
    fn row_bytes(&self, position: usize) -> &[u8] {
        let span = self.spans[position];
        let start = span.start as usize;
        &self.chunks[span.chunk as usize][start..start + span.len as usize]
    }

    #[inline]
    fn row(&self, position: usize) -> HashRow<'_> {
        HashRow::parse(self.row_bytes(position))
            .expect("a stored row was checked when it was added")
    }

    #[inline]
    fn hash(&self, position: usize) -> u64 {
        let span = self.spans[position];
        let start = span.start as usize;
        read_row_hash(&self.chunks[span.chunk as usize][start..])
    }

    /// Removes all rows, and keeps the first chunk for the next rows.
    fn clear(&mut self) {
        self.chunks.truncate(1);
        if let Some(chunk) = self.chunks.first_mut() {
            chunk.clear();
        }
        self.spans.clear();
        self.mem_used = 0;
    }

    /// Calls `f` with the hash and the bytes of each row, in insertion order. A
    /// chunk is freed when `f` has seen its last row, so that the rows and their
    /// copies are never all in memory at the same time.
    fn drain(self, mut f: impl FnMut(u64, &[u8]) -> Result<()>) -> Result<()> {
        let Self {
            mut chunks, spans, ..
        } = self;
        let mut first_live_chunk = 0;
        for span in spans {
            let chunk_index = span.chunk as usize;
            // Rows fill the chunks in order, so no later row is in an earlier chunk.
            for chunk in &mut chunks[first_live_chunk..chunk_index] {
                *chunk = vec![];
            }
            first_live_chunk = chunk_index;
            let start = span.start as usize;
            let bytes = &chunks[chunk_index][start..start + span.len as usize];
            f(read_row_hash(bytes), bytes)?;
        }
        Ok(())
    }

    /// Gives row `position` the hash `hash`, for testing bucket/tag/full collisions.
    #[cfg(test)]
    fn set_hash(&mut self, position: usize, hash: u64) {
        let span = self.spans[position];
        let start = span.start as usize;
        self.chunks[span.chunk as usize][start..start + ROW_HASH_RANGE.end]
            .copy_from_slice(&hash.to_le_bytes());
    }

    /// Gives every row the hash `hash`, as if all keys collided.
    #[cfg(test)]
    fn set_all_hashes(&mut self, hash: u64) {
        for position in 0..self.spans.len() {
            self.set_hash(position, hash);
        }
    }
}

/// Encodes the 20-byte row header (`[hash: 8][rowid: 8][keys_len: 4]`).
#[inline(always)]
fn encode_row_header(hash: u64, rowid: i64, keys_len: u32) -> [u8; ROW_HEADER_LEN] {
    let mut header = [0u8; ROW_HEADER_LEN];
    header[ROW_HASH_RANGE].copy_from_slice(&hash.to_le_bytes());
    header[ROW_ROWID_RANGE].copy_from_slice(&rowid.to_le_bytes());
    header[ROW_KEYS_LEN_RANGE].copy_from_slice(&keys_len.to_le_bytes());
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
pub enum PartitionState {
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
    pub partition_idx: usize,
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
    /// Approximate memory used by the resident entries of this partition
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
            Completion::new_read(read_buffer, read_complete),
        )
    }
}

/// Configuration for the hash table.
#[derive(Debug, Clone)]
pub struct HashTableConfig {
    /// Maximum memory budget in bytes.
    pub mem_budget: usize,
    /// Number of keys in the join condition.
    pub num_keys: usize,
    /// Collation sequences for each join key.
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
            num_keys: 1,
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
    /// on disk needs to read only that one key, not its whole partition.
    distinct_key_places: Vec<HashMap<u64, PackedDistinctKeyPlace>>,
    distinct_key_read: Option<DistinctKeyRead>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DistinctKeyPlace {
    InBuffer,
    InBufferAt(u32),
    OnDisk { offset: u64, len: usize },
    OnDiskWithoutOffset,
    SharedByDifferentKeys,
}

impl DistinctKeyPlace {
    fn in_buffer_at(idx: usize) -> Self {
        u32::try_from(idx).map_or(Self::InBuffer, Self::InBufferAt)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PackedDistinctKeyPlace(u64);

impl PackedDistinctKeyPlace {
    const LEN_BITS: u32 = 24;
    const SENTINEL_PREFIX: u64 = ((1u64 << (u64::BITS - Self::LEN_BITS)) - 1) << Self::LEN_BITS;
    const IN_BUFFER: u64 = u64::MAX;
    const SHARED_BY_DIFFERENT_KEYS: u64 = u64::MAX - 1;
    const ON_DISK_WITHOUT_OFFSET: u64 = u64::MAX - 2;
    const IN_BUFFER_AT_LIMIT: u64 = (1u64 << Self::LEN_BITS) - 3;

    fn new(place: DistinctKeyPlace) -> Self {
        match place {
            DistinctKeyPlace::InBuffer => Self(Self::IN_BUFFER),
            DistinctKeyPlace::InBufferAt(idx) => {
                if (idx as u64) < Self::IN_BUFFER_AT_LIMIT {
                    Self(Self::SENTINEL_PREFIX | idx as u64)
                } else {
                    Self(Self::IN_BUFFER)
                }
            }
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
            Self::IN_BUFFER => DistinctKeyPlace::InBuffer,
            Self::SHARED_BY_DIFFERENT_KEYS => DistinctKeyPlace::SharedByDifferentKeys,
            Self::ON_DISK_WITHOUT_OFFSET => DistinctKeyPlace::OnDiskWithoutOffset,
            packed if packed >= Self::SENTINEL_PREFIX => {
                DistinctKeyPlace::InBufferAt((packed - Self::SENTINEL_PREFIX) as u32)
            }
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
    ) -> Result<Self> {
        Ok(SpillState {
            partition_buffers: (0..partitioning.count)
                .map(|_| RowArena::default())
                .try_collect()?,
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

    fn push_partition(&mut self, partition: SpilledPartition) -> Result<&mut SpilledPartition> {
        let logical_idx = partition.partition_idx;
        let slot = self.partitions.len();
        self.partitions.try_push(partition)?;
        self.partition_slots[logical_idx] = Some(slot);
        Ok(&mut self.partitions[slot])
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
            let partition_size: usize = (0..rows.len())
                .map(|position| {
                    let row_len = rows.row_bytes(position).len();
                    varint_len(row_len as u64) + row_len
                })
                .sum();
            metas.try_push(PartitionMeta {
                idx: partition_idx,
                num_entries: rows.len(),
                data_size: partition_size,
                mem_freed: rows.mem_used(),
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

            self.partition_buffers[meta.idx].clear();
            total_mem_freed += meta.mem_freed;

            let partition = match self.partition_slots[meta.idx] {
                Some(slot) => &mut self.partitions[slot],
                None => self.push_partition(SpilledPartition::new(meta.idx))?,
            };
            if partition.state == PartitionState::Loaded {
                partition.unload();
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
        let completion = Completion::new_write(write_complete);
        let completion = self.temp_file.file.pwrite(
            base_file_offset,
            Arc::new(Buffer::new(data)),
            completion,
        )?;

        self.next_spill_offset += total_size as u64;
        Ok(Some((completion, total_mem_freed)))
    }
}

/// Probe-side buffering/spilling state for grace hash join.
/// Uses the same partitioning as the build side, so partition indices correspond,
/// and a separate temp file.
struct ProbeSpillState {
    spill: SpillState,
    /// Current memory used by probe buffers.
    mem_used: usize,
    /// Memory budget for probe-side buffers.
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
/// Each row is stored as bytes (see [HashRow]):
///
/// - the precomputed hash value,
/// - the rowid of the build-side row, used later to SeekRowid into the build table, and
/// - a record of the join key values and a record of the payload values, both in the SQLite
///   record format.
///
/// The rows are kept in one `RowArena` in insertion order, and a spill writes the same bytes to
/// disk. For a join, a bucket index built at the end of the build finds the rows of a hash; for
/// DISTINCT, a hash map finds them while rows are added. Key records with equal bytes are equal.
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
    /// Current memory usage in bytes.
    mem_used: usize,
    /// Memory budget in bytes.
    mem_budget: usize,
    /// Number of join keys.
    num_keys: usize,
    /// Collation sequences for each join key.
    collations: Vec<CollationSeq>,
    /// Current state of the hash table.
    state: HashTableState,
    /// IO object for disk operations.
    io: Arc<dyn IO>,
    /// Positions in the slots of the bucket index that the current probe has not
    /// checked yet.
    probe_slots: Range<usize>,
    /// Position of the entry of the last match, for `mark_current_matched`.
    probe_match: Option<usize>,
    /// Cached hash of current probe keys (to avoid recomputing)
    current_probe_hash: Option<u64>,
    /// The current probe keys as a record, populated lazily only when a match
    /// leaves remaining bucket slots for `next_match`. Reuses its allocation.
    probe_keys: Vec<u8>,
    /// Reusable buffer for encoding keys during spilled DISTINCT.
    keys_scratch: Vec<u8>,
    spill_state: Option<SpillState>,
    current_spill_partition_idx: usize,
    /// LRU of resident spilled partitions to cap memory for DISTINCT, grace,
    /// and unmatched-scan partition loads.
    loaded_partitions_lru: RefCell<VecDeque<usize>>,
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
            num_keys: config.num_keys,
            collations: config.collations,
            state: HashTableState::Building,
            io,
            probe_slots: 0..0,
            probe_match: None,
            probe_keys: vec![],
            keys_scratch: vec![],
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
    pub fn get_state(&self) -> &HashTableState {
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

    #[inline]
    pub(crate) fn partition_index(&self, hash: u64) -> usize {
        let spill_state = self.spill_state.as_ref().expect("spill state must exist");
        spill_state.partitioning.index(hash)
    }

    /// Whether a build row with these keys should be skipped (NULL key on a
    /// non-outer join, since NULL never matches anything in SQL).
    #[inline(always)]
    pub(crate) fn should_skip_build_key<I>(&self, key_values: I) -> bool
    where
        I: IntoIterator,
        I::Item: AsValueRef,
    {
        !self.track_matched && has_null_key(key_values)
    }

    fn record_probe_call(&mut self, metrics: Option<&mut HashJoinMetrics>) {
        if let Some(metrics) = metrics {
            metrics.probe_calls = metrics.probe_calls.saturating_add(1);
        }
    }

    /// Insert a row into the hash table; may yield `IOResult::IO` when spilling.
    /// After an I/O, the caller re-enters with the same row.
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

        if unlikely(self.should_skip_build_key(key_values)) {
            return Ok(IOResult::Done(()));
        }

        let hash = hash_join_key(key_values, &self.collations);

        // Kept tiny so `insert` inlines cleanly on the common 1-scalar-key path.
        if key_values.len() == 1 && payload_values.is_empty() && self.spill_state.is_none() {
            let key_val = key_values[0].as_value_ref();
            if let Some(key_len) = scalar_record_len(key_val) {
                let row_size = ROW_HEADER_LEN + key_len + EMPTY_RECORD.len();
                if likely(row_size <= self.mem_budget.saturating_sub(self.mem_used)) {
                    self.rows
                        .push_scalar_no_payload(hash, rowid, key_val, key_len)?;
                    self.num_entries += 1;
                    self.mem_used += row_size;
                    return Ok(IOResult::Done(()));
                }
            }
        }

        self.insert_general(hash, key_values, rowid, payload_values, metrics)
    }

    #[inline(never)]
    fn insert_general<K: AsValueRef, P: AsValueRef>(
        &mut self,
        hash: u64,
        key_values: &[K],
        rowid: i64,
        payload_values: &[P],
        metrics: Option<&mut HashJoinMetrics>,
    ) -> IOResultOr<()> {
        if key_values.len() == 1 && payload_values.len() == 1 {
            let key_val = key_values[0].as_value_ref();
            let payload_val = payload_values[0].as_value_ref();
            if let (Some(key_len), Some(payload_len)) = (
                scalar_record_len(key_val),
                single_value_record_len(payload_val),
            ) {
                let row_size = ROW_HEADER_LEN + key_len + payload_len;
                if likely(row_size <= self.mem_budget.saturating_sub(self.mem_used)) {
                    let target = match self.spill_state.as_mut() {
                        None => &mut self.rows,
                        Some(spill_state) => {
                            let partition_idx = spill_state.partitioning.index(hash);
                            &mut spill_state.partition_buffers[partition_idx]
                        }
                    };
                    target.push_scalar_key_and_single_payload(
                        hash,
                        rowid,
                        key_val,
                        key_len,
                        payload_val,
                        payload_len,
                    )?;
                    self.num_entries += 1;
                    self.mem_used += row_size;
                    return Ok(IOResult::Done(()));
                }
            }
        }

        let row = NewRow::new(hash, rowid, key_values, payload_values)?;
        let row_size = row.len();

        if unlikely(
            self.spill_state.is_some() || row_size > self.mem_budget.saturating_sub(self.mem_used),
        ) {
            return self.insert_spilled(hash, &row, metrics);
        }

        self.rows.push_new(&row)?;
        self.num_entries += 1;
        self.mem_used += row_size;

        Ok(IOResult::Done(()))
    }

    #[cold]
    #[inline(never)]
    fn insert_spilled<K: AsValueRef, P: AsValueRef>(
        &mut self,
        hash: u64,
        row: &NewRow<K, P>,
        metrics: Option<&mut HashJoinMetrics>,
    ) -> IOResultOr<()> {
        let row_size = row.len();
        if row_size > self.mem_budget.saturating_sub(self.mem_used) {
            if self.spill_state.is_none() {
                tracing::debug!(
                    "Hash table memory budget exceeded (used: {}, budget: {}), spilling to disk",
                    self.mem_used,
                    self.mem_budget
                );
                self.init_spill_state(row_size)?;
            }

            if let Some(c) = self.spill_partitions_for_entry(row_size, metrics)? {
                if !c.finished() {
                    return Ok(IOResult::IO(IOCompletions(c)));
                }
            }
        }

        let spill_state = self.spill_state.as_mut().expect("spill state exists");
        let partition_idx = spill_state.partitioning.index(hash);
        spill_state.partition_buffers[partition_idx].push_new(row)?;
        self.num_entries += 1;
        self.mem_used += row_size;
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
            DistinctInsertOutcome::Inserted(row_size) => {
                self.num_entries += 1;
                self.mem_used += row_size;
                Ok(IOResult::Done(true))
            }
            DistinctInsertOutcome::NeedsSpill(row_size) => {
                self.spill_and_insert_distinct(hash, key_refs, row_size, metrics)
            }
        }
    }

    #[cold]
    #[inline(never)]
    fn spill_and_insert_distinct<V: AsValueRef>(
        &mut self,
        hash: u64,
        key_refs: &[V],
        row_size: usize,
        metrics: Option<&mut HashJoinMetrics>,
    ) -> IOResultOr<bool> {
        if self.spill_state.is_none() {
            self.init_spill_state(row_size)?;
            self.record_distinct_key_places()?;
        }
        self.insert_distinct_spilled(hash, key_refs, metrics)
    }

    fn init_spill_state(&mut self, row_size: usize) -> Result<()> {
        let partition_count = self.choose_partition_count(row_size);
        let partitioning = Partitioning::new(partition_count);
        self.spill_state = Some(SpillState::new(&self.io, self.temp_store, partitioning)?);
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
        build_record(&mut self.keys_scratch, key_refs)?;
        let row_size = ROW_HEADER_LEN + self.keys_scratch.len() + EMPTY_RECORD.len();
        let partition_idx = self.partition_index(hash);
        // The lookups below borrow the whole table, so they get a copy of the
        // key record.
        let key_record: SmallVec<[u8; 64]> = SmallVec::from_slice(&self.keys_scratch);
        let place = self
            .spill_state
            .as_ref()
            .expect("spill state exists")
            .distinct_key_places[partition_idx]
            .get(&hash)
            .map(|place| place.get());

        let has_dup = match place {
            None => false,
            Some(DistinctKeyPlace::InBufferAt(idx)) => {
                let spill_state = self.spill_state.as_ref().expect("spill state exists");
                let rows = &spill_state.partition_buffers[partition_idx];
                let row = rows.row(idx as usize);
                row.hash == hash
                    && key_records_equal(
                        row.keys_record(),
                        &key_record,
                        &self.collations,
                        NullKeys::EqualEachOther,
                    )?
            }
            Some(DistinctKeyPlace::InBuffer) => {
                self.buffer_has_distinct_key(partition_idx, hash, &key_record)?
            }
            Some(DistinctKeyPlace::OnDisk { offset, len }) => {
                return_if_io!(self.spilled_key_equals(
                    offset,
                    len,
                    &key_record,
                    metrics.as_deref_mut()
                ))
            }
            Some(
                DistinctKeyPlace::OnDiskWithoutOffset | DistinctKeyPlace::SharedByDifferentKeys,
            ) => {
                self.buffer_has_distinct_key(partition_idx, hash, &key_record)?
                    || return_if_io!(self.spilled_partition_has_key(
                        partition_idx,
                        hash,
                        &key_record,
                        metrics.as_deref_mut()
                    ))
            }
        };
        if has_dup {
            return Ok(IOResult::Done(false));
        }

        if let Some(c) = self.spill_partitions_for_entry(row_size, metrics)? {
            if !c.succeeded() {
                return Ok(IOResult::IO(IOCompletions(c)));
            }
        }

        {
            let spill_state = self.spill_state.as_mut().expect("spill state exists");
            let rows = &mut spill_state.partition_buffers[partition_idx];
            let entry_idx = rows.len();
            rows.push(hash, 0, &key_record, EMPTY_RECORD)?;
            let new_place = match place {
                None => DistinctKeyPlace::in_buffer_at(entry_idx),
                Some(_) => DistinctKeyPlace::SharedByDifferentKeys,
            };
            spill_state.distinct_key_places[partition_idx]
                .try_insert(hash, PackedDistinctKeyPlace::new(new_place))?;
        }
        self.num_entries += 1;
        self.mem_used += row_size;
        Ok(IOResult::Done(true))
    }

    fn spilled_key_equals(
        &mut self,
        offset: u64,
        len: usize,
        key_record: &[u8],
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
                    Completion::new_read(Arc::new(Buffer::new_temporary(len)), read_complete);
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
        if unlikely(bytes.len() != len) {
            return Err(LimboError::Corrupt("hash table row: truncated".into()).into());
        }
        if let Some(metrics) = metrics {
            metrics.load_bytes_read = metrics.load_bytes_read.saturating_add(len as u64);
        }
        let row = HashRow::from_disk(&bytes)?;
        let equal = key_records_equal(
            row.keys_record(),
            key_record,
            &self.collations,
            NullKeys::EqualEachOther,
        )?;
        Ok(IOResult::Done(equal))
    }

    fn spilled_partition_has_key(
        &mut self,
        partition_idx: usize,
        hash: u64,
        key_record: &[u8],
        metrics: Option<&mut HashJoinMetrics>,
    ) -> IOResultOr<bool> {
        if !self.is_partition_loaded(partition_idx) {
            return_if_io!(self.load_spilled_partition(partition_idx, metrics));
        }
        let spill_state = self.spill_state.as_ref().expect("spill state exists");
        let Some(partition) = spill_state.find_partition(partition_idx) else {
            return Ok(IOResult::Done(false));
        };
        let found = partition
            .index
            .find_in(&partition.rows, partition.index.bucket(hash), hash, |row| {
                key_records_equal(
                    row.keys_record(),
                    key_record,
                    &self.collations,
                    NullKeys::EqualEachOther,
                )
            })?
            .is_some();
        Ok(IOResult::Done(found))
    }

    fn buffer_has_distinct_key(
        &self,
        partition_idx: usize,
        hash: u64,
        key_record: &[u8],
    ) -> Result<bool> {
        let spill_state = self.spill_state.as_ref().expect("spill state exists");
        let rows = &spill_state.partition_buffers[partition_idx];
        for position in 0..rows.len() {
            if rows.hash(position) == hash
                && key_records_equal(
                    rows.row(position).keys_record(),
                    key_record,
                    &self.collations,
                    NullKeys::EqualEachOther,
                )?
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn record_distinct_key_places(&mut self) -> Result<()> {
        let spill_state = self.spill_state.as_mut().expect("spill state must exist");
        for (partition_idx, rows) in spill_state.partition_buffers.iter().enumerate() {
            for position in 0..rows.len() {
                let hash = rows.hash(position);
                let place = match spill_state.distinct_key_places[partition_idx].get(&hash) {
                    None => DistinctKeyPlace::in_buffer_at(position),
                    Some(_) => DistinctKeyPlace::SharedByDifferentKeys,
                };
                spill_state.distinct_key_places[partition_idx]
                    .try_insert(hash, PackedDistinctKeyPlace::new(place))?;
            }
        }
        Ok(())
    }

    /// Clear all entries and reset spill state.
    pub fn clear(&mut self) -> Result<()> {
        if self.num_entries != 0 || self.spill_state.is_some() {
            // Spilled partitions go with the spill state. The rows in memory are
            // cleared without freeing their first chunk, so that a DISTINCT that runs
            // again, for example in a correlated subquery, does not allocate it again.
            self.spill_state = None;
            self.rows.clear();
            self.index = BucketIndex::default();
            self.num_entries = 0;
            self.mem_used = 0;
        }
        self.distinct_index.clear();
        self.matched = MatchedBits::default();
        self.unmatched_scan_entry = 0;
        self.unmatched_scan_partition = 0;
        self.state = HashTableState::Building;
        self.probe_keys.clear();
        self.reset_probe_cursor();
        self.current_spill_partition_idx = 0;
        self.loaded_partitions_lru.borrow_mut().clear();
        self.probe_spill_state = None;
        self.grace_state = None;
        Ok(())
    }

    /// Redistribute the rows in memory into partition buffers for grace hash join.
    fn redistribute_to_partitions(&mut self) -> Result<()> {
        let rows = std::mem::take(&mut self.rows);
        let spill_state = self.spill_state.as_mut().expect("spill state must exist");
        let partitioning = spill_state.partitioning;
        rows.drain(|hash, bytes| {
            spill_state.partition_buffers[partitioning.index(hash)].push_bytes(bytes)
        })?;
        // The indexes and matched bits of the entries in memory go; spilled
        // partitions will have their own.
        self.index = BucketIndex::default();
        self.distinct_index = DistinctIndex::default();
        self.matched = MatchedBits::default();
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
    /// Uses batch spilling to combine multiple partitions into a single I/O operation.
    fn spill_partitions_for_entry(
        &mut self,
        entry_size: usize,
        metrics: Option<&mut HashJoinMetrics>,
    ) -> Result<Option<Completion>> {
        if self.mem_used + entry_size <= self.mem_budget {
            return Ok(None);
        }

        // Collect all partitions that need to be spilled
        let mut partitions_to_spill = vec![];
        let mut projected_mem_used = self.mem_used;

        let spill_state = self.spill_state.as_ref().expect("spill state must exist");

        // Sort partitions by size (largest first) to minimize number of spills
        let mut candidates: Vec<(usize, usize)> = spill_state
            .partition_buffers
            .iter()
            .enumerate()
            .filter(|(_, p)| !p.is_empty())
            .map(|(idx, p)| (idx, p.mem_used()))
            .try_collect()?;
        candidates.sort_by(|a, b| b.1.cmp(&a.1)); // Sort descending by mem_used

        for (partition_idx, mem_used) in candidates {
            if projected_mem_used + entry_size <= self.mem_budget {
                break;
            }
            partitions_to_spill.try_push(partition_idx)?;
            projected_mem_used -= mem_used;
        }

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
        // self.mem_used here, as these rows were always in memory.
        let rows = std::mem::take(partition_buffer);
        let mut partition = SpilledPartition::new(partition_idx);
        partition.index = BucketIndex::build(&rows)?;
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
        let mut metrics = metrics;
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
                    if matches!(spilled.io_state.get(), SpillIOState::WaitingForWrite) {
                        io_yield_one!(Completion::new_yield());
                    }
                }
            }
            // Determine which partitions need to spill vs stay in memory without holding
            // a mutable borrow across the spill/materialize calls.
            let mut spill_targets = vec![];
            let mut materialize_targets = vec![];
            {
                let spill_state = self.spill_state.as_ref().expect("spill state must exist");
                for partition_idx in 0..spill_state.partitioning.count {
                    let partition = &spill_state.partition_buffers[partition_idx];
                    if partition.is_empty() {
                        continue;
                    }
                    if spill_state.find_partition(partition_idx).is_some() {
                        spill_targets.try_push(partition_idx)?;
                    } else {
                        materialize_targets.try_push(partition_idx)?;
                    }
                }
            }
            for partition_idx in spill_targets {
                if let Some(completion) =
                    self.spill_partitions(&[partition_idx], metrics.as_deref_mut())?
                {
                    // Return I/O completion to caller, they will re-enter after completion
                    if !completion.finished() {
                        io_yield_one!(completion);
                    }
                }
            }
            for partition_idx in materialize_targets {
                self.materialize_partition_in_memory(partition_idx)?;
            }
        } else {
            self.index = BucketIndex::build(&self.rows)?;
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
        let Some((row, remaining, entry)) = probe_rows(
            &self.rows,
            &self.index,
            hash,
            probe_keys,
            &self.collations,
            &mut self.probe_keys,
        )?
        else {
            return Ok(None);
        };
        self.probe_slots = remaining;
        self.probe_match = Some(entry);
        Ok(Some(row))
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
        let Some((row, remaining, entry)) = probe_rows(
            &partition.rows,
            &partition.index,
            hash,
            probe_keys,
            &self.collations,
            &mut self.probe_keys,
        )?
        else {
            return Ok(None);
        };
        self.probe_slots = remaining;
        self.current_spill_partition_idx = partition_idx;
        self.probe_match = Some(entry);
        Ok(Some(row))
    }

    /// Get the next matching row for the current probe keys.
    pub fn next_match(&mut self) -> Result<Option<HashRow<'_>>> {
        turso_assert!(
            self.state == HashTableState::Probing || self.state == HashTableState::GraceProcessing,
            "Cannot get next match in unexpected state",
            { "state": format!("{:?}", self.state) }
        );

        if self.probe_slots.is_empty() {
            self.probe_match = None;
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
        let Some((position, row)) = index.find_in(rows, self.probe_slots.clone(), hash, |row| {
            key_records_equal(
                row.keys_record(),
                &self.probe_keys,
                &self.collations,
                NullKeys::NeverEqual,
            )
        })?
        else {
            self.probe_slots = 0..0;
            self.probe_match = None;
            return Ok(None);
        };
        self.probe_slots.start = position + 1;
        self.probe_match = Some(index.slots[position].entry as usize);
        Ok(Some(row))
    }

    #[inline(always)]
    fn reset_probe_cursor(&mut self) {
        self.probe_slots = 0..0;
        self.probe_match = None;
        self.current_probe_hash = None;
    }

    /// Mark the current matched entry as "matched" for outer join tracking.
    /// Must be called after a successful probe/next_match.
    pub fn mark_current_matched(&mut self) {
        if !self.track_matched {
            return;
        }
        let entry = self
            .probe_match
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
    pub fn reset_matched_bits(&mut self) {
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
    pub fn begin_probe_pass(&mut self) {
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
        self.probe_keys.clear();
        self.reset_probe_cursor();
        self.current_spill_partition_idx = 0;
        self.reset_matched_bits();
        self.begin_unmatched_scan();
        self.state = HashTableState::Probing;
    }

    /// Reset the unmatched scan state to the beginning.
    pub fn begin_unmatched_scan(&mut self) {
        self.unmatched_scan_entry = 0;
        self.unmatched_scan_partition = 0;
    }

    /// Advance to the next unmatched entry in the hash table.
    /// Returns the entry if found, or None when the scan is complete
    /// (or a spilled partition needs loading).
    pub fn next_unmatched(&mut self) -> Option<HashRow<'_>> {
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
    pub fn unmatched_scan_current_partition(&self) -> Option<usize> {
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
    pub fn num_partitions(&self) -> usize {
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
                let Some((entry_len, varint_size)) = read_varint_partial(&parse_buf[offset..])?
                    .filter(|&(entry_len, varint_size)| {
                        offset + varint_size + entry_len as usize <= parse_buf.len()
                    })
                else {
                    partition
                        .partial_entry
                        .try_reserve(parse_buf.len() - offset)?;
                    partition
                        .partial_entry
                        .extend_from_slice(&parse_buf[offset..]);
                    break;
                };

                let start = offset + varint_size;
                let end = start + entry_len as usize;
                partition.rows.push_bytes(&parse_buf[start..end])?;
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
                partition.index = BucketIndex::build(&partition.rows)?;
                if self.track_matched && partition.matched.is_empty() {
                    // Only initialize the matched bits on the first load. On subsequent
                    // reloads (after eviction), the existing bits are preserved so that
                    // probe marks set during earlier passes are not lost.
                    partition.matched = MatchedBits::new(partition.rows.len())?;
                }
                partition.state = PartitionState::Loaded;
                // `record_partition_resident` is the only place that sets `resident_mem`.
                let resident_mem = partition.rows.mem_used();
                (false, resident_mem)
            }
        };

        if has_more_chunks {
            Ok(ParseChunkResult::MoreChunks)
        } else {
            Ok(ParseChunkResult::Done { resident_mem })
        }
    }

    /// Probe a loaded partition with `probe_keys`.
    pub fn probe_partition<V: AsValueRef>(
        &mut self,
        partition_idx: usize,
        probe_keys: &[V],
        metrics: Option<&mut HashJoinMetrics>,
    ) -> Result<Option<HashRow<'_>>> {
        if unlikely(has_null_key(probe_keys)) {
            self.reset_probe_cursor();
            return Ok(None);
        }
        let hash = hash_join_key(probe_keys, &self.collations);
        self.probe_partition_with_hash(partition_idx, hash, probe_keys, metrics)
    }

    /// Probe a loaded partition using a precomputed hash from [Self::hash_keys].
    pub(crate) fn probe_partition_with_hash<V: AsValueRef>(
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

    /// Computes the hash of `keys` under this table's collations.
    #[inline]
    pub(crate) fn hash_keys<V: AsValueRef>(&self, keys: &[V]) -> u64 {
        hash_join_key(keys, &self.collations)
    }

    /// Get the partition index for a given probe key hash.
    pub fn partition_for_keys<V: AsValueRef>(&self, probe_keys: &[V]) -> Result<usize> {
        turso_assert!(
            self.spill_state.is_some(),
            "partition_for_keys requires spill state"
        );
        let hash = hash_join_key(probe_keys, &self.collations);
        Ok(self.partition_index(hash))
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

    /// Buffer a probe row whose target build partition is on disk.
    #[cfg(test)]
    fn buffer_probe_row<V: AsValueRef>(
        &mut self,
        key_values: &[V],
        probe_rowid: i64,
        metrics: Option<&mut HashJoinMetrics>,
    ) -> IOResultOr<()> {
        let hash = hash_join_key(key_values, &self.collations);
        self.buffer_probe_row_with_hash(hash, key_values, probe_rowid, metrics)
    }

    /// Buffer a probe row using a precomputed key hash from [Self::hash_keys].
    pub(crate) fn buffer_probe_row_with_hash<V: AsValueRef>(
        &mut self,
        hash: u64,
        key_values: &[V],
        probe_rowid: i64,
        metrics: Option<&mut HashJoinMetrics>,
    ) -> IOResultOr<()> {
        let spill_state = self
            .spill_state
            .as_ref()
            .expect("buffer_probe_row requires build-side spill state");
        let partitioning = spill_state.partitioning;

        // Lazily initialize probe spill state on first call
        if self.probe_spill_state.is_none() {
            self.probe_spill_state = Some(ProbeSpillState {
                spill: SpillState::new(&self.io, self.temp_store, partitioning)?,
                mem_used: 0,
                mem_budget: self.mem_budget / 2,
            });
        }

        let partition_idx = partitioning.index(hash);
        let row = NewRow::new(hash, probe_rowid, key_values, &[] as &[ValueRef])?;

        let probe_state = self
            .probe_spill_state
            .as_mut()
            .expect("probe spill state just initialized");

        probe_state.spill.partition_buffers[partition_idx].push_new(&row)?;
        probe_state.mem_used += row.len();

        if let Some(metrics) = metrics {
            metrics.grace_probe_rows_buffered = metrics.grace_probe_rows_buffered.saturating_add(1);
        }

        // If probe buffers exceed budget, spill the largest one
        if probe_state.mem_used > probe_state.mem_budget {
            if let Some(c) = self.spill_largest_probe_partition(None)? {
                if !c.finished() {
                    return Ok(IOResult::IO(IOCompletions(c)));
                }
            }
        }

        Ok(IOResult::Done(()))
    }

    /// Spill the largest probe partition buffer to disk.
    fn spill_largest_probe_partition(
        &mut self,
        metrics: Option<&mut HashJoinMetrics>,
    ) -> Result<Option<Completion>> {
        let probe_state = self
            .probe_spill_state
            .as_ref()
            .expect("probe spill state must exist");

        let largest_idx = probe_state
            .spill
            .partition_buffers
            .iter()
            .enumerate()
            .filter(|(_, p)| !p.is_empty())
            .max_by_key(|(_, p)| p.mem_used())
            .map(|(idx, _)| idx);

        let Some(partition_idx) = largest_idx else {
            return Ok(None);
        };

        self.spill_probe_partition(partition_idx, metrics)
    }

    /// Spill a probe partition buffer to its temp file.
    fn spill_probe_partition(
        &mut self,
        partition_idx: usize,
        mut metrics: Option<&mut HashJoinMetrics>,
    ) -> Result<Option<Completion>> {
        let probe_state = self
            .probe_spill_state
            .as_mut()
            .expect("probe spill state must exist");
        let Some((completion, mem_freed)) =
            probe_state.spill.spill(&[partition_idx], |partition| {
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
        probe_state.mem_used -= mem_freed;
        Ok(Some(completion))
    }

    /// Finalize probe-side spilling after the probe cursor is exhausted.
    /// Flushes remaining in-memory probe buffers for partitions that have spill
    /// chunks, keeps purely in-memory probe buffers as-is.
    pub fn finalize_probe_spill(
        &mut self,
        metrics: Option<&mut HashJoinMetrics>,
    ) -> IOResultOr<()> {
        let mut metrics = metrics;
        let Some(probe_state) = self.probe_spill_state.as_ref() else {
            return Ok(IOResult::Done(()));
        };

        // Wait for any pending probe writes
        for spilled in &probe_state.spill.partitions {
            if matches!(spilled.io_state.get(), SpillIOState::WaitingForWrite) {
                io_yield_one!(Completion::new_yield());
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

        for partition_idx in flush_targets {
            if let Some(c) = self.spill_probe_partition(partition_idx, metrics.as_deref_mut())? {
                if !c.finished() {
                    io_yield_one!(c);
                }
            }
        }

        Ok(IOResult::Done(()))
    }

    /// Initialize grace processing. Builds the list of spilled partitions to process.
    /// Build partitions that never spilled stay resident: the main probe loop already
    /// probed them, and the next probe pass over this table needs them again.
    /// Returns true if there are partitions to process. No IO.
    pub fn grace_begin(&mut self) -> Result<bool> {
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
    pub fn grace_load_current_partition(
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
    pub fn grace_next_probe_entry(&mut self) -> IOResultOr<Option<HashRow<'_>>> {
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
    pub fn grace_advance_partition(&mut self) -> bool {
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

        let Some(probe_state) = self.probe_spill_state.as_ref() else {
            return Ok(IOResult::Done(()));
        };

        // First: check if there are in-memory rows for this partition
        let buffer = &probe_state.spill.partition_buffers[partition_idx];
        if !buffer.is_empty() {
            let grace = self.grace_state.as_mut().expect("grace state");
            for position in 0..buffer.len() {
                grace.probe_rows.push_bytes(buffer.row_bytes(position))?;
            }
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
                    if !c.finished() {
                        io_yield_one!(c);
                    }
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
                let Some((entry_len, varint_size)) = read_varint_partial(&data[offset..])? else {
                    return Err(LimboError::InternalError(
                        "truncated grace probe spill chunk header".into(),
                    ));
                };
                let total_needed = varint_size + entry_len as usize;
                if offset + total_needed > data_len {
                    return Err(LimboError::InternalError(
                        "truncated grace probe spill chunk payload".into(),
                    ));
                }
                let start = offset + varint_size;
                let end = start + entry_len as usize;
                rows.push_bytes(&data[start..end])?;
                offset += total_needed;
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
    pub fn has_grace_partitions(&self) -> bool {
        self.probe_spill_state.is_some()
    }

    /// Close the hash table and free resources.
    pub fn close(&mut self) {
        self.state = HashTableState::Closed;
        self.rows = RowArena::default();
        self.index = BucketIndex::default();
        self.distinct_index = DistinctIndex::default();
        self.num_entries = 0;
        self.mem_used = 0;
        self.loaded_partitions_lru.borrow_mut().clear();
        let _ = self.spill_state.take();
        self.probe_spill_state = None;
        self.grace_state = None;
    }
}

#[inline]
fn probe_rows<'a, V: AsValueRef>(
    rows: &'a RowArena,
    index: &BucketIndex,
    hash: u64,
    probe_keys: &[V],
    collations: &[CollationSeq],
    probe_keys_buf: &mut Vec<u8>,
) -> Result<Option<(HashRow<'a>, Range<usize>, usize)>> {
    let slots = index.bucket(hash);
    if slots.is_empty() {
        return Ok(None);
    }
    let slots_end = slots.end;
    let Some((position, row)) = index.find_in(rows, slots, hash, |row| {
        key_record_equals_values(
            row.keys_record(),
            probe_keys,
            collations,
            NullKeys::NeverEqual,
        )
    })?
    else {
        return Ok(None);
    };
    let remaining = (position + 1)..slots_end;
    if unlikely(!remaining.is_empty()) {
        build_record(probe_keys_buf, probe_keys)?;
    }
    let entry = index.slots[position].entry as usize;
    Ok(Some((row, remaining, entry)))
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
    if matches!(
        place.get(),
        DistinctKeyPlace::InBuffer | DistinctKeyPlace::InBufferAt(_)
    ) {
        *place = PackedDistinctKeyPlace::new(DistinctKeyPlace::OnDisk { offset, len });
    }
}

#[cfg(test)]
mod hashtests {
    use super::*;
    use crate::alloc::vec;
    use crate::io::Buffer;
    use crate::types::Value;
    use crate::MemoryIO;

    const NO_PAYLOAD: &[Value] = &[];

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
        let key1 = vec![Value::from_i64(42), Value::Text("hello".to_string().into())];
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
        let key1: Vec<_> = key1.iter().map(Value::as_ref).try_collect().unwrap();
        assert!(keys_equal(&key1, &key2, &collations));
        assert!(!keys_equal(&key1, &key3, &collations));
    }

    /// The keys of `hash_join_key` can be `Value`s or `ValueRef`s, with the same
    /// hash, and `keys_equal` finds the keys equal to themselves.
    #[test]
    fn test_hash_and_keys_equal_same_for_values_and_value_refs() {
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
            assert!(keys_equal(&refs, &refs, &collations));
        }
    }

    #[test]
    fn test_hash_table_basic() {
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: 1024 * 1024,
            num_keys: 1,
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
            num_keys: 1,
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
        ht.index = BucketIndex::build(&ht.rows).unwrap();
        let collations = [CollationSeq::BINARY];

        // Then BucketIndex::find_in finds every row by its exact hash and rejects tag-only or absent keys
        for i in 0..10 {
            let row_hash = ht.rows.hash(i);
            let mut probe_rec = vec![];
            build_record(&mut probe_rec, &[Value::from_i64(i as i64)]).unwrap();
            let (slot_pos, _) = ht
                .index
                .find_in(&ht.rows, ht.index.bucket(row_hash), row_hash, |row| {
                    key_records_equal(
                        row.keys_record(),
                        &probe_rec,
                        &collations,
                        NullKeys::NeverEqual,
                    )
                })
                .unwrap()
                .expect("colliding key must be found");
            let entry = ht.index.slots[slot_pos].entry as usize;
            assert_eq!(ht.rows.row(entry).rowid, (i as i64) * 100);
        }
        let mut absent_rec = vec![];
        build_record(&mut absent_rec, &[Value::from_i64(999)]).unwrap();
        assert!(ht
            .index
            .find_in(&ht.rows, ht.index.bucket(SHARED_HASH), SHARED_HASH, |row| {
                key_records_equal(
                    row.keys_record(),
                    &absent_rec,
                    &collations,
                    NullKeys::NeverEqual,
                )
            })
            .unwrap()
            .is_none());
    }

    #[test]
    fn test_bucket_slot_is_eight_bytes_and_distinct_collisions_stay_empty() {
        // Given a compact BucketSlot and a DISTINCT table with 2000 non-colliding integer keys
        assert_eq!(std::mem::size_of::<BucketSlot>(), 8);
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: usize::MAX,
            num_keys: 1,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Memory,
            track_matched: false,
            partition_count: None,
        };
        let mut ht = HashTable::new(config, io).unwrap();

        // When inserting 2000 unique keys and probing them again as duplicates
        for key in 0..2000 {
            assert!(insert_distinct_i64(&mut ht, key));
        }
        for key in 0..2000 {
            assert!(!insert_distinct_i64(&mut ht, key));
        }

        // Then the cold collision overflow map allocates zero capacity
        assert!(ht.distinct_index.collisions.is_empty());
        assert_eq!(ht.distinct_index.collisions.capacity(), 0);
    }

    #[test]
    fn test_matched_bits_word_scan_across_word_boundaries() {
        // Given a MatchedBits covering 130 entries (spanning 3 u64 words)
        let mut bits = MatchedBits::new(130).unwrap();
        for pos in 0..130 {
            bits.set(pos);
        }

        // When every entry is matched
        // Then first_unmatched returns None from every starting offset
        for from in 0..=131 {
            assert_eq!(bits.first_unmatched(130, from), None);
        }

        // When only boundary entries 0, 63, 64, 127, 128, and 129 remain unmatched
        bits.clear();
        let expected = [0usize, 63, 64, 127, 128, 129];
        for pos in 0..130 {
            if !expected.contains(&pos) {
                bits.set(pos);
            }
        }
        let mut actual = vec![];
        let mut cursor = 0;
        while let Some(pos) = bits.first_unmatched(130, cursor) {
            actual.push(pos);
            cursor = pos + 1;
        }

        // Then word-at-a-time scanning finds the exact unmatched positions in order
        assert_eq!(actual, expected);
    }

    #[test]
    fn test_hash_table_duplicate_keys() {
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: 1024 * 1024,
            num_keys: 1,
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
            num_keys: 1,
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
            num_keys: 1,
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
            num_keys: 1,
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
            num_keys: 1,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            partition_count: Some(16),
        };
        let mut ht = HashTable::new(config, io.clone()).unwrap();
        let partitioning = Partitioning::new(16);
        let temp_file = TempFile::with_temp_store(&io, crate::TempStore::Default).unwrap();

        let mut partition = SpilledPartition::new(0);
        partition.add_chunk(0, 0, 0).unwrap();

        let mut partition_slots = try_vec![None; partitioning.count].unwrap();
        partition_slots[0] = Some(0);
        let spill_state = SpillState {
            partition_buffers: (0..partitioning.count)
                .map(|_| RowArena::default())
                .try_collect()
                .unwrap(),
            partitions: vec![partition],
            partition_slots,
            next_spill_offset: 0,
            temp_file,
            partitioning,
            distinct_key_places: (0..partitioning.count)
                .map(|_| HashMap::default())
                .try_collect()
                .unwrap(),
            distinct_key_read: None,
        };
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
            num_keys: 1,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            partition_count: Some(16),
        };
        let mut ht = HashTable::new(config, io.clone()).unwrap();

        let mut record = vec![];
        build_record(&mut record, &[Value::from_i64(1)]).unwrap();
        let mut rows = RowArena::default();
        rows.push(1, 7, &record, EMPTY_RECORD).unwrap();
        let row = rows.row_bytes(0);
        let mut buf = std::vec::Vec::new();
        write_varint_to_vec(row.len() as u64, &mut buf);
        buf.extend_from_slice(row);
        let truncated = &buf[..buf.len() - 1];

        let temp_file = TempFile::with_temp_store(&io, crate::TempStore::Default).unwrap();
        let write_buf = Buffer::new_temporary(truncated.len());
        write_buf.as_mut_slice().copy_from_slice(truncated);
        let write_buf = Arc::new(write_buf);
        let completion = temp_file
            .file
            .pwrite(0, write_buf, Completion::new_write(|_| {}))
            .unwrap();
        assert!(completion.finished(), "memory write should complete");

        let partitioning = Partitioning::new(16);
        let mut partition = SpilledPartition::new(0);
        partition.add_chunk(0, truncated.len(), 1).unwrap();

        let mut partition_slots = try_vec![None; partitioning.count].unwrap();
        partition_slots[0] = Some(0);
        let spill_state = SpillState {
            partition_buffers: (0..partitioning.count)
                .map(|_| RowArena::default())
                .try_collect()
                .unwrap(),
            partitions: vec![partition],
            partition_slots,
            next_spill_offset: truncated.len() as u64,
            temp_file,
            partitioning,
            distinct_key_places: (0..partitioning.count)
                .map(|_| HashMap::default())
                .try_collect()
                .unwrap(),
            distinct_key_read: None,
        };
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

        assert!(values_equal(keys1[0], keys2[0], &CollationSeq::NOCASE));
        assert_eq!(
            hash_join_key(&keys1, &nocase_coll),
            hash_join_key(&keys2, &nocase_coll)
        );

        assert!(!values_equal(keys1[0], keys3[0], &CollationSeq::NOCASE));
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
        assert!(!values_equal(h1, h2, &CollationSeq::BINARY));

        // NOCASE: case-insensitive but trailing spaces still matter -> likely false
        assert!(!values_equal(h1, h2, &CollationSeq::NOCASE));

        // RTRIM: ignore trailing spaces, but case is still significant
        let h3 = ValueRef::Text(TextRef::new("Hello", TextSubtype::Text));
        assert!(values_equal(h1, h3, &CollationSeq::RTRIM));
    }

    #[test]
    fn test_keys_equal_with_collations() {
        use crate::types::{TextRef, TextSubtype};

        let key1 = vec![Value::Text("Hello".into())];
        let key1: Vec<_> = key1.iter().map(Value::as_ref).try_collect().unwrap();
        let key2 = vec![ValueRef::Text(TextRef::new("hello", TextSubtype::Text))];

        // Binary: not equal
        assert!(!keys_equal(&key1, &key2, &[CollationSeq::BINARY]));

        // NOCASE: equal
        assert!(keys_equal(&key1, &key2, &[CollationSeq::NOCASE]));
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
            num_keys: 1,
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
            num_keys: 1,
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
            let done = (0..10).any(|_| {
                matches!(
                    ht.insert(key, rowid as i64, payload, None).unwrap(),
                    IOResult::Done(())
                )
            });
            assert!(done, "insert of row {rowid} did not finish");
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
            num_keys: 1,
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

    /// The DISTINCT index grows many times while 2,000 keys are added. Every key
    /// must still be found as a duplicate afterwards.
    #[test]
    fn test_insert_distinct_finds_duplicates_among_many_keys() {
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: usize::MAX,
            num_keys: 1,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Memory,
            track_matched: false,
            partition_count: None,
        };
        let mut ht = HashTable::new(config, io).unwrap();

        for key in 0..2000 {
            assert!(insert_distinct_i64(&mut ht, key), "key {key} not inserted");
        }
        for key in 0..2000 {
            assert!(
                !insert_distinct_i64(&mut ht, key),
                "key {key} inserted twice"
            );
        }
        assert!(!ht.has_spilled());
    }

    /// Different keys with the same hash are rare, so the DISTINCT index links
    /// the entries of one hash. Every key must still be found when all keys
    /// share a hash, and a new key must still be missing.
    #[test]
    fn test_distinct_index_finds_keys_that_share_a_hash() {
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: usize::MAX,
            num_keys: 1,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Memory,
            track_matched: false,
            partition_count: None,
        };
        let mut ht = HashTable::new(config, io).unwrap();
        for key in 0..10 {
            assert!(insert_distinct_i64(&mut ht, key));
        }

        // Give every entry the same hash, as if all keys collided.
        const HASH: u64 = 42;
        ht.distinct_index = DistinctIndex::default();
        ht.rows.set_all_hashes(HASH);
        for position in 0..ht.rows.len() {
            ht.distinct_index.add(HASH, position as u32).unwrap();
        }

        let collations = [CollationSeq::BINARY];
        for key in 0..11 {
            let key_values = [Value::from_i64(key)];
            assert_eq!(
                ht.distinct_index
                    .contains(&ht.rows, HASH, &key_values, &collations)
                    .unwrap(),
                key < 10,
                "key {key}"
            );
        }
    }

    /// An outer join keeps the build rows that no probe matched. Each match must
    /// mark its own row, also when several rows have the same key, and the rows
    /// of one key must come out in insertion order.
    #[test]
    fn test_unmatched_scan_after_matching_half_of_the_keys() {
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: usize::MAX,
            num_keys: 1,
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
            num_keys: 1,
            collations: vec![CollationSeq::NOCASE],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            partition_count: Some(4),
        };
        let mut ht = HashTable::new(config, io).unwrap();
        let mut metrics = HashJoinMetrics::default();

        for key in 0..2048 {
            assert!(insert_distinct_text(
                &mut ht,
                &format!("key{key}"),
                &mut metrics
            ));
        }
        assert!(ht.has_spilled());
        assert!(metrics.spill_chunks > 0, "{metrics:?}");
        assert_eq!(metrics.load_bytes_read, 0, "{metrics:?}");

        for key in 0..2048 {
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
            num_keys: 1,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            partition_count: Some(4),
        };
        let mut ht = HashTable::new(config, io).unwrap();
        let mut metrics = HashJoinMetrics::default();

        for key in 0..2048 {
            assert!(insert_distinct_text(
                &mut ht,
                &format!("key{key}"),
                &mut metrics
            ));
        }
        assert!(ht.has_spilled());

        for key in (0..2048).rev() {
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
            num_keys: 1,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            partition_count: Some(4),
        };
        let mut ht = HashTable::new(config, io).unwrap();
        let mut metrics = HashJoinMetrics::default();

        for key in 0..2048 {
            assert!(insert_distinct_text(
                &mut ht,
                &format!("key{key}"),
                &mut metrics
            ));
        }
        for map in ht
            .spill_state
            .as_mut()
            .unwrap()
            .distinct_key_places
            .iter_mut()
        {
            for stored_place in map.values_mut() {
                *stored_place = PackedDistinctKeyPlace::new(place);
            }
        }

        for key in (0..2048).rev() {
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
        let largest_in_buffer_idx = (PackedDistinctKeyPlace::IN_BUFFER_AT_LIMIT - 1) as u32;
        for place in [
            DistinctKeyPlace::InBuffer,
            DistinctKeyPlace::InBufferAt(0),
            DistinctKeyPlace::InBufferAt(12345),
            DistinctKeyPlace::InBufferAt(largest_in_buffer_idx),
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
        assert_eq!(
            PackedDistinctKeyPlace::new(DistinctKeyPlace::InBufferAt(
                PackedDistinctKeyPlace::IN_BUFFER_AT_LIMIT as u32,
            ))
            .get(),
            DistinctKeyPlace::InBuffer
        );
    }

    #[test]
    fn test_spilled_partition_releases_read_buffer_and_uses_o1_slots() {
        // Given a spilled hash table with 16 partitions where some partitions spill and others stay in memory
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: 1024,
            num_keys: 1,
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

        // Then the staging read buffer is released and find_partition maps directly to the partition
        let spill_state = ht.spill_state.as_ref().unwrap();
        for &pidx in &spilled_indices {
            let partition = spill_state.find_partition(pidx).unwrap();
            assert_eq!(partition.partition_idx, pidx);
            assert!(partition.read_buffer.read().is_none());
        }
        for (slot_idx, partition) in spill_state.partitions.iter().enumerate() {
            assert_eq!(
                spill_state.partition_slots[partition.partition_idx],
                Some(slot_idx)
            );
        }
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
    fn test_partition_lru_eviction() {
        let io = Arc::new(MemoryIO::new());
        // tiny mem_budget so only ~1 partition can stay resident
        let config = HashTableConfig {
            mem_budget: 8 * 1024,
            num_keys: 1,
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
            num_keys: 1,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            partition_count: None,
        };
        let mut ht = HashTable::new(config, io).unwrap();
        insert_many_force_spill(&mut ht, 0, 4096);
        let _ = ht.finalize_build(None).unwrap();
        assert!(ht.has_spilled());

        let mut partitions = vec![];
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
            num_keys: 1,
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
            num_keys: 1,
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
        assert!(!entry1_payload.is_empty());
        assert_eq!(entry1_payload.len(), 3);
        assert_eq!(entry1_payload[0], Value::Text("Alice".into()));
        assert_eq!(entry1_payload[1], Value::from_i64(30));
        assert_eq!(entry1_payload[2], Value::from_f64(1000.50));

        let result = ht.probe(&key2, None).unwrap();
        assert!(result.is_some());
        let entry2 = result.unwrap();
        assert_eq!(entry2.rowid, 200);
        let entry2_payload = entry2.payload_values();
        assert!(!entry2_payload.is_empty());
        assert_eq!(entry2_payload[0], Value::Text("Bob".into()));
        assert_eq!(entry2_payload[1], Value::from_i64(25));
        assert_eq!(entry2_payload[2], Value::from_f64(2000.75));
    }

    #[test]
    fn test_hash_table_payload_with_nulls() {
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: 1024 * 1024,
            num_keys: 1,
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
            num_keys: 2,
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
            num_keys: 1,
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
            num_keys: 1,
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
            num_keys: 1,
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
            let key = vec![Value::from_i64(i)];
            let partition_idx = ht.partition_for_keys(&key).unwrap();
            if !ht.is_partition_loaded(partition_idx) {
                let _ = ht.buffer_probe_row(&key, i + 1000, None).unwrap();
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
            num_keys: 1,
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
            let key = vec![Value::from_i64(i)];
            let partition_idx = ht.partition_for_keys(&key).unwrap();
            if !ht.is_partition_loaded(partition_idx) {
                let _ = ht.buffer_probe_row(&key, i + 500, None).unwrap();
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
            let key = vec![Value::from_i64(i)];
            let partition_idx = ht.partition_for_keys(&key).unwrap();
            if !ht.is_partition_loaded(partition_idx) {
                let _ = ht.buffer_probe_row(&key, i, None).unwrap();
            }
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
        let partition_idx = ht.partition_for_keys(&[Value::from_i64(0)]).unwrap();
        if !ht.is_partition_loaded(partition_idx) {
            // Buffer with a valid key to ensure grace processing runs
            let _ = ht
                .buffer_probe_row(&[Value::from_i64(0)], 999, None)
                .unwrap();
        }
        // Buffer a null key row to the same partition
        let _ = ht.buffer_probe_row(&null_key, 888, None).unwrap();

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
            let key = vec![Value::from_i64(i)];
            let partition_idx = ht.partition_for_keys(&key).unwrap();
            if !ht.is_partition_loaded(partition_idx) {
                let _ = ht.buffer_probe_row(&key, i + 1000, None).unwrap();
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
            num_keys: 1,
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
            let _ = ht
                .buffer_probe_row(&[Value::from_i64(*key)], key + 10_000, None)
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

        let mut unmatched_rowids = vec![];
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
            num_keys: 1,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: true,
            partition_count: Some(16),
        };
        let mut ht = HashTable::new(config, io).unwrap();

        let mut next_rowid = 0i64;
        while !ht.has_spilled() {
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
        let _ = ht.buffer_probe_row(&probe_key, 10_000, None).unwrap();
        assert!(
            ht.has_grace_partitions(),
            "probe buffering should enable grace"
        );

        ht.begin_unmatched_scan();
        let mut actual_unmatched = vec![];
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
            num_keys: 1,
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
            mem_budget: 1024,
            num_keys: 1,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: true,
            partition_count: Some(4),
        };
        let mut ht = HashTable::new(config, io).unwrap();
        for key in 0..200 {
            let k = [Value::from_i64(key)];
            while let IOResult::IO(_) = ht.insert(&k, key, NO_PAYLOAD, None).unwrap() {}
        }
        while let IOResult::IO(_) = ht.finalize_build(None).unwrap() {}
        assert!(ht.has_spilled());

        for key in 0..200 {
            let probe_key = [Value::from_i64(key)];
            let partition_idx = ht.partition_for_keys(&probe_key).unwrap();
            if !ht.is_partition_loaded(partition_idx) {
                while let IOResult::IO(_) = ht.buffer_probe_row(&probe_key, key, None).unwrap() {}
            } else if ht
                .probe_partition(partition_idx, &probe_key, None)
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
        ht.clear().unwrap();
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
    fn test_distinct_clear_frees_oversized_map_after_empty_run() {
        // Given a DISTINCT hash table grown to 2000 keys, cleared once, and left empty for one run
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: usize::MAX,
            num_keys: 1,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Memory,
            track_matched: false,
            partition_count: None,
        };
        let mut ht = HashTable::new(config, io).unwrap();
        for key in 0..2000 {
            assert!(insert_distinct_i64(&mut ht, key));
        }
        let peak_capacity = ht.distinct_index.last_with_hash.capacity();
        assert!(peak_capacity >= 2000);
        ht.clear().unwrap();

        // When clear runs again after an empty run with zero insertions
        ht.clear().unwrap();

        // Then the oversized map is freed and subsequent inserts treat every key as new
        assert_eq!(ht.distinct_index.last_with_hash.capacity(), 0);
        for key in 0..20 {
            assert!(insert_distinct_i64(&mut ht, key));
            assert!(!insert_distinct_i64(&mut ht, key));
        }
    }

    #[test]
    fn test_probe_skips_record_encode_on_miss_and_unique_hit() {
        // Given a hash table with one unique text key and two rows sharing a duplicate text key
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: usize::MAX,
            num_keys: 1,
            collations: vec![CollationSeq::NOCASE],
            temp_store: crate::TempStore::Memory,
            track_matched: false,
            partition_count: None,
        };
        let mut ht = HashTable::new(config, io).unwrap();
        let _ = ht
            .insert(&[Value::Text("UniqueKey".into())], 1, NO_PAYLOAD, None)
            .unwrap();
        let _ = ht
            .insert(&[Value::Text("DupKey".into())], 2, NO_PAYLOAD, None)
            .unwrap();
        let _ = ht
            .insert(&[Value::Text("DUPKEY".into())], 3, NO_PAYLOAD, None)
            .unwrap();
        let _ = ht.finalize_build(None).unwrap();

        // When probing with a NULL key, a missing key, and a unique key with no remaining bucket slots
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

        // Then probe_keys stays completely unallocated across NULL, miss, and unique-key hit
        assert_eq!(ht.probe_keys.capacity(), 0);

        // When probing the duplicate key twice in a row
        let dup_ref = [ValueRef::Text(TextRef::new("dupkey", TextSubtype::Text))];
        let first = ht.probe(&dup_ref, None).unwrap().unwrap().rowid();
        let second = ht.next_match().unwrap().unwrap().rowid();
        assert!(ht.next_match().unwrap().is_none());
        assert_eq!((first, second), (2, 3));
        let ptr_after_first = ht.probe_keys.as_ptr();
        let cap_after_first = ht.probe_keys.capacity();
        assert!(cap_after_first > 0);

        let first2 = ht.probe(&dup_ref, None).unwrap().unwrap().rowid();
        let second2 = ht.next_match().unwrap().unwrap().rowid();
        assert!(ht.next_match().unwrap().is_none());

        // Then the second duplicate probe reuses the probe_keys allocation and finds both rows
        assert_eq!((first2, second2), (2, 3));
        assert_eq!(ht.probe_keys.as_ptr(), ptr_after_first);
        assert_eq!(ht.probe_keys.capacity(), cap_after_first);
    }

    #[test]
    fn test_row_arena_adaptive_chunk0_growth() {
        // Given a fresh RowArena that receives rows spanning 4 KiB, 32 KiB, and 64 KiB+
        let mut arena = RowArena::default();

        // When inserting 100 scalar rows (~2.4 KiB)
        for i in 0..100i64 {
            let v = ValueRef::from_i64(i);
            let len = scalar_record_len(v).unwrap();
            arena.push_scalar_no_payload(i as u64, i, v, len).unwrap();
        }

        // Then chunk 0 stays at ROW_INITIAL_CHUNK_BYTES (4 KiB) instead of allocating 64 KiB
        assert_eq!(arena.chunks.len(), 1);
        assert_eq!(arena.chunks[0].capacity(), ROW_INITIAL_CHUNK_BYTES);

        // When inserting 3500 more rows crossing 4 KiB and 64 KiB into chunk 1
        for i in 100..3600i64 {
            let v = ValueRef::from_i64(i);
            let len = scalar_record_len(v).unwrap();
            arena.push_scalar_no_payload(i as u64, i, v, len).unwrap();
        }

        // Then chunk 0 grew directly to ROW_CHUNK_BYTES, chunk 1 allocated 64 KiB, and every row reads back intact
        assert!(arena.chunks.len() >= 2);
        assert_eq!(arena.chunks[0].capacity(), ROW_CHUNK_BYTES);
        assert_eq!(arena.chunks[1].capacity(), ROW_CHUNK_BYTES);
        for i in 0..3600usize {
            let row = arena.row(i);
            assert_eq!(row.hash, i as u64);
            assert_eq!(row.rowid(), i as i64);
            assert_eq!(row.key_values(), vec![Value::from_i64(i as i64)]);
            assert!(row.payload_values().is_empty());
        }
    }

    #[test]
    fn test_single_payload_fast_path_and_cached_hash_index_build() {
        // Given a 1,000-row table with wide single payloads (>32 KiB total, triggering build_cached_hashes) and edge payload lengths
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
                num_keys: 1,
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
            num_keys: 1,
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

        // Then probe_slots and probe_match are reset so next_match returns None
        assert!(ht.probe_slots.is_empty());
        assert!(ht.probe_match.is_none());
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

        // Then probe_slots and probe_match are reset again
        assert!(ht.probe_slots.is_empty());
        assert!(ht.probe_match.is_none());
    }

    #[test]
    fn test_distinct_clear_after_growth_reaccepts_all_keys() {
        // Given a DISTINCT hash table grown to 2000 keys across multiple map resizes
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: usize::MAX,
            num_keys: 1,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Memory,
            track_matched: false,
            partition_count: None,
        };
        let mut ht = HashTable::new(config, io).unwrap();
        for key in 0..2000 {
            assert!(insert_distinct_i64(&mut ht, key));
        }

        // When clear resets the table and the same 2000 keys are inserted twice
        ht.clear().unwrap();

        // Then every key is accepted on the first pass and rejected on the second pass
        for key in 0..2000 {
            assert!(
                insert_distinct_i64(&mut ht, key),
                "key {key} missing after clear"
            );
        }
        for key in 0..2000 {
            assert!(
                !insert_distinct_i64(&mut ht, key),
                "key {key} inserted twice after clear"
            );
        }
    }

    #[test]
    fn test_row_arena_and_indexes_boundary_sizes() {
        // Given row counts spanning word boundaries (64), arena chunk edges (64 KiB), and empty/tiny tables
        let sizes = [0usize, 1, 2, 15, 16, 17, 63, 64, 65, 1023, 1024, 1025, 3000];
        for &count in &sizes {
            // When building an outer-join hash table and a DISTINCT hash table of exact size `count`
            let io = Arc::new(MemoryIO::new());
            let mut join_ht = HashTable::new(
                HashTableConfig {
                    mem_budget: usize::MAX,
                    num_keys: 1,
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
                    num_keys: 1,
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
                // Leave exact boundary positions unmatched to stress word/chunk edges.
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
        // Given adversarial multi-column datasets with skew, NULLs, int/float equivalence, and collations
        let configs = [
            (usize::MAX, vec![CollationSeq::BINARY], true),
            (2048, vec![CollationSeq::BINARY], true),
            (
                usize::MAX,
                vec![CollationSeq::BINARY, CollationSeq::NOCASE],
                true,
            ),
            (3072, vec![CollationSeq::BINARY, CollationSeq::RTRIM], true),
        ];

        for (case_idx, (mem_budget, collations, with_payload)) in configs.iter().enumerate() {
            let mut rng = XorShift64(0x9E37_79B9_7F4A_7C15 ^ ((case_idx as u64 + 1) * 0xBF58_476D));
            let io = Arc::new(MemoryIO::new());
            let mut ht = HashTable::new(
                HashTableConfig {
                    mem_budget: *mem_budget,
                    num_keys: collations.len(),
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

            // Run two full build/probe/re-probe cycles separated by clear().
            for cycle in 0..2 {
                if cycle > 0 {
                    ht.clear().unwrap();
                }
                let num_build = if cycle == 0 { 320 } else { 140 };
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
                            let probe_refs: SmallVec<[ValueRef; 4]> =
                                probe_keys.iter().map(Value::as_ref).collect();
                            for (idx, (bkeys, rowid)) in build_rows.iter().enumerate() {
                                let build_refs: SmallVec<[ValueRef; 4]> =
                                    bkeys.iter().map(Value::as_ref).collect();
                                if keys_equal(&build_refs, &probe_refs, collations) {
                                    expected.push(*rowid);
                                    oracle_matched[idx] = true;
                                }
                            }
                        }
                        // Then every probe matches the exact same rowids in exact insertion order
                        assert_eq!(
                            actual, expected,
                            "case={case_idx} cycle={cycle} pass={pass} probe={probe_keys:?}"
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
                    if !ht.has_spilled() {
                        assert_eq!(
                            actual_unmatched, expected_unmatched,
                            "in-memory unmatched order mismatch case={case_idx} cycle={cycle} pass={pass}"
                        );
                    } else {
                        actual_unmatched.sort_unstable();
                        expected_unmatched.sort_unstable();
                        assert_eq!(
                            actual_unmatched, expected_unmatched,
                            "spilled unmatched set mismatch case={case_idx} cycle={cycle} pass={pass}"
                        );
                    }
                }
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
                    num_keys: collations.len(),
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
                ht.clear().unwrap();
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
                    let key_refs: SmallVec<[ValueRef; 4]> =
                        key_values.iter().map(Value::as_ref).collect();
                    let actual = loop {
                        if let IOResult::Done(inserted) =
                            ht.insert_distinct(&key_refs, None).unwrap()
                        {
                            break inserted;
                        }
                    };
                    let already_seen = oracle_seen.iter().any(|seen| {
                        let seen_refs: SmallVec<[ValueRef; 4]> =
                            seen.iter().map(Value::as_ref).collect();
                        keys_equal_distinct(&seen_refs, &key_refs, collations)
                    });
                    let expected = !already_seen;
                    if expected {
                        oracle_seen.push(key_values.clone());
                    }
                    // Then insert_distinct agrees with the reference oracle on every single row
                    assert_eq!(
                        actual, expected,
                        "case={case_idx} burst={burst_idx} step={step} keys={key_values:?}"
                    );
                }
            }
        }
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
            if let Some(row) = ht.probe_partition(partition_idx, probe_keys, None).unwrap() {
                if with_payload {
                    assert_eq!(row.payload_values(), vec![Value::from_i64(row.rowid * 3)]);
                }
                rowids.push(row.rowid);
                ht.mark_current_matched();
                while let Some(next) = ht.next_match().unwrap() {
                    if with_payload {
                        assert_eq!(next.payload_values(), vec![Value::from_i64(next.rowid * 3)]);
                    }
                    rowids.push(next.rowid);
                    ht.mark_current_matched();
                }
            }
        } else if let Some(row) = ht.probe(probe_keys, None).unwrap() {
            if with_payload {
                assert_eq!(row.payload_values(), vec![Value::from_i64(row.rowid * 3)]);
            }
            rowids.push(row.rowid);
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
            if let Some(row) = ht.next_unmatched() {
                unmatched.push(row.rowid);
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
            Value::Text("z".repeat(8186).into()),
            Value::from_slice(&[]).unwrap(),
            Value::from_slice(b"abc").unwrap(),
            Value::from_slice(&[0x5Au8; 57]).unwrap(),
            Value::from_slice(&[0x5Au8; 58]).unwrap(),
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

        // When running a full spilled Grace outer join (with duplicate keys, NULLs, payloads, two probe passes, and clear)
        let config = HashTableConfig {
            mem_budget: 1024,
            num_keys: 1,
            collations: vec![CollationSeq::NOCASE],
            temp_store: crate::TempStore::Default,
            track_matched: true,
            partition_count: Some(4),
        };
        let mut ht = HashTable::new(config, io.clone()).unwrap();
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
                .map(|r| match r {
                    IOResult::Done(()) => IOResult::Done(true),
                    IOResult::IO(c) => IOResult::IO(c),
                })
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
                let hash = ht.hash_keys(std::slice::from_ref(pkey));
                let pidx = ht.partition_index(hash);
                if ht.is_partition_loaded(pidx) {
                    if let Some(row) = ht
                        .probe_partition_with_hash(pidx, hash, std::slice::from_ref(pkey), None)
                        .unwrap()
                    {
                        assert_eq!(
                            row.payload_values()[0],
                            Value::Text(build_rows[row.rowid() as usize].2.clone().into())
                        );
                        matched_pairs.push((row.rowid(), probe_idx));
                        matched_build.insert(row.rowid());
                        ht.mark_current_matched();
                        while let Some(next) = ht.next_match().unwrap() {
                            matched_pairs.push((next.rowid(), probe_idx));
                            matched_build.insert(next.rowid());
                            ht.mark_current_matched();
                        }
                    }
                } else {
                    // Mirror op_hash_probe: buffer_probe_row pushes the row before returning
                    // a spill write completion, so await I/O without re-inserting the row.
                    if let IOResult::IO(_) = ht
                        .buffer_probe_row_with_hash(
                            hash,
                            std::slice::from_ref(pkey),
                            probe_idx as i64,
                            None,
                        )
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

            // Collect unmatched from in-memory partitions before grace starts
            ht.begin_unmatched_scan();
            let mut unmatched: std::vec::Vec<i64> = std::vec::Vec::new();
            while let Some(row) = ht.next_unmatched() {
                unmatched.push(row.rowid());
            }

            if ht.grace_begin().unwrap() {
                loop {
                    let has_part =
                        step_until_done(&io, &mut yields, || ht.grace_load_current_partition(None));
                    if !has_part {
                        break;
                    }
                    loop {
                        let maybe_probe: Option<(Vec<Value>, i64)> = loop {
                            match ht.grace_next_probe_entry().unwrap() {
                                IOResult::Done(opt) => {
                                    break opt.map(|r| (r.key_values(), r.rowid()))
                                }
                                IOResult::IO(_) => {
                                    yields += 1;
                                    io.step().unwrap();
                                }
                            }
                        };
                        let Some((keys, probe_rowid)) = maybe_probe else {
                            break;
                        };
                        let pidx = ht.partition_for_keys(&keys).unwrap();
                        if let Some(row) = ht.probe_partition(pidx, &keys, None).unwrap() {
                            assert_eq!(
                                row.payload_values()[0],
                                Value::Text(build_rows[row.rowid() as usize].2.clone().into())
                            );
                            matched_pairs.push((row.rowid(), probe_rowid as usize));
                            matched_build.insert(row.rowid());
                            ht.mark_current_matched();
                            while let Some(next) = ht.next_match().unwrap() {
                                matched_pairs.push((next.rowid(), probe_rowid as usize));
                                matched_build.insert(next.rowid());
                                ht.mark_current_matched();
                            }
                        }
                    }
                    ht.begin_unmatched_scan();
                    while let Some(row) = ht.next_unmatched() {
                        unmatched.push(row.rowid());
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
                        && CollationSeq::NOCASE.eq(bkey.as_ref(), pkey.as_ref())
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

        // When clearing and running a spilled NOCASE DISTINCT workload on the same MemoryYieldIO
        ht.clear().unwrap();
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
                ht.insert_distinct(std::slice::from_ref(&key), None)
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
        assert!(ht.has_spilled());
        assert!(
            distinct_yields > 0,
            "spilled DISTINCT must yield on MemoryYieldIO"
        );
    }

    #[test]
    fn test_spilled_distinct_forced_hash_collisions_across_inbuffer_and_ondisk() {
        // Given a spilled DISTINCT table where distinct keys are forced onto the exact same 64-bit hash
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            mem_budget: 2 * 1024,
            num_keys: 1,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            partition_count: Some(4),
        };
        let mut ht = HashTable::new(config, io).unwrap();
        let mut metrics = HashJoinMetrics::default();

        // Force spill first so subsequent keys enter spilled partition buffers with InBufferAt(idx)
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

        // When aliasing key_a's buffer entry to hash_b (InBufferAt(idx)) and inserting key_b
        let spill_state = ht.spill_state.as_mut().unwrap();
        let DistinctKeyPlace::InBufferAt(idx_a) = spill_state.distinct_key_places[pidx]
            .get(&hash_a)
            .unwrap()
            .get()
        else {
            panic!("key_a should be tracked as InBufferAt");
        };
        spill_state.partition_buffers[pidx].set_hash(idx_a as usize, hash_b);
        spill_state.distinct_key_places[pidx]
            .try_insert(
                hash_b,
                PackedDistinctKeyPlace::new(DistinctKeyPlace::in_buffer_at(idx_a as usize)),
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
    fn test_build_cached_hashes_matches_uncached_at_boundaries() {
        // Given wide-payload RowArenas (>32 KiB) at row counts 1023, 1024, and 1025 with forced 32-bit hash_tag collisions
        let wide_payload = Value::Text("p".repeat(100).into());
        for count in [1023usize, 1024, 1025] {
            let mut arena = RowArena::default();
            for i in 0..count {
                // Force identical upper 32-bit hash_tags across pairs and frequent same-bucket collisions
                let tag = ((i / 3) as u64) << 32;
                let lower = ((i % 17) as u64) | (((i / 17) as u64) << 10);
                let hash = tag | (lower & 0xffff_ffff);
                let key = ValueRef::from_i64(i as i64);
                let klen = scalar_record_len(key).unwrap();
                let plen = single_value_record_len(wide_payload.as_ref()).unwrap();
                arena
                    .push_scalar_key_and_single_payload(
                        hash,
                        i as i64,
                        key,
                        klen,
                        wide_payload.as_ref(),
                        plen,
                    )
                    .unwrap();
            }
            assert!(arena.mem_used() > 32 * 1024);

            // When building BucketIndex via BucketIndex::build (cached for <= 1024) and via an independent reference 2-pass build
            let built = BucketIndex::build(&arena).unwrap();
            let num_buckets = count.next_power_of_two();
            let mask = num_buckets - 1;
            let mut ref_starts: std::vec::Vec<u32> = std::vec![0; num_buckets + 1];
            for pos in 0..count {
                ref_starts[arena.hash(pos) as usize & mask] += 1;
            }
            let mut end = 0u32;
            for s in &mut ref_starts[..num_buckets] {
                end += *s;
                *s = end;
            }
            ref_starts[num_buckets] = count as u32;
            let mut ref_slots: std::vec::Vec<(u32, u32)> = std::vec![(0, 0); count];
            for pos in (0..count as u32).rev() {
                let h = arena.hash(pos as usize);
                let s = &mut ref_starts[h as usize & mask];
                *s -= 1;
                ref_slots[*s as usize] = (BucketSlot::tag(h), pos);
            }

            // Then starts and every (hash_tag, entry) slot match bit-for-bit across the 1023/1024/1025 boundary
            assert_eq!(
                built.starts.as_slice(),
                ref_starts.as_slice(),
                "count={count}"
            );
            let actual_slots: std::vec::Vec<(u32, u32)> =
                built.slots.iter().map(|s| (s.hash_tag, s.entry)).collect();
            assert_eq!(actual_slots, ref_slots, "count={count}");
        }
    }
}
