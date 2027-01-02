use crate::alloc::vec;
use crate::alloc::*;
use crate::types::IOResultOr;
use crate::{
    error::LimboError,
    io::{Buffer, Completion, File, TempFile, IO},
    io_yield_one, return_if_io,
    storage::sqlite3_ondisk::{
        read_varint, read_varint_partial, varint_len, write_varint, write_varint_to_vec,
    },
    sync::{
        atomic::{self, AtomicUsize},
        Arc, RwLock,
    },
    translate::collate::CollationSeq,
    types::{AsValueRef, IOCompletions, IOResult, TextRef, TextSubtype, Value, ValueRef},
    vdbe::metrics::HashJoinMetrics,
    CompletionError, Numeric, Result,
};
use crate::{turso_assert, turso_debug_assert};
use branches::{mark_unlikely, unlikely};
use rapidhash::fast::RapidHasher;
use std::{cell::RefCell, hash::Hasher};
use turso_macros::{turso_assert_eq, AtomicEnum};

const DEFAULT_SEED: u64 = 1337;

// set to a *very* small 32KB, intentionally to trigger frequent spilling during tests
#[cfg(debug_assertions)]
pub const DEFAULT_MEM_BUDGET: usize = 32 * 1024;

/// 64MB default memory budget for hash joins.
/// TODO: make configurable via PRAGMA
#[cfg(not(debug_assertions))]
pub const DEFAULT_MEM_BUDGET: usize = 64 * 1024 * 1024;
const DEFAULT_BUCKETS: usize = 1024;
/// When the in-memory table holds this many entries for each bucket, it doubles
/// its buckets (see [HashTable::grow_buckets_if_full]).
const MAX_ENTRIES_PER_BUCKET: usize = 16;
/// The in-memory table does not grow its buckets before it holds this many
/// entries. The entries of a smaller table stay in the CPU caches, so a long
/// chain costs less than the move of the entries into more buckets.
const MIN_ENTRIES_TO_GROW: usize = DEFAULT_BUCKETS * MAX_ENTRIES_PER_BUCKET;
/// Minimum number of partitions for grace hash join.
const MIN_PARTITIONS: usize = 16;
/// Maximum number of partitions for adaptive partitioning.
const MAX_PARTITIONS: usize = 128;
const NULL_HASH: u8 = 0;
const INT_HASH: u8 = 1;
const FLOAT_HASH: u8 = 2;
const TEXT_HASH: u8 = 3;
const BLOB_HASH: u8 = 4;
#[cfg(feature = "json")]
const JSON_TEXT_HASH: u8 = 5;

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
fn has_null_key<V: AsValueRef>(key_values: &[V]) -> bool {
    key_values
        .iter()
        .any(|v| matches!(v.as_value_ref(), ValueRef::Null))
}

/// Check if the keys of an entry are equal to `key`, taking collation into account.
/// The values of `key` can be `Value`s or `ValueRef`s, as in [hash_join_key].
fn keys_equal<V: AsValueRef>(entry: &HashEntry, key: &[V], collations: &[CollationSeq]) -> bool {
    turso_assert_eq!(key.len(), collations.len());
    let mut entry_keys = entry.values();
    key.iter().zip(collations).all(|(v2, collation)| {
        entry_keys.next_equals(v2.as_value_ref(), |v1, v2| values_equal(v1, v2, collation))
    })
}

/// Check if two values are equal, using the specified collation for text comparison.
/// NOTE: In SQL, NULL = NULL evaluates to NULL (falsy), so this returns false for NULL comparisons.
fn values_equal(v1: ValueRef, v2: ValueRef, collation: &CollationSeq) -> bool {
    match (v1, v2) {
        // NULL = NULL is false in SQL (actually NULL, which is falsy)
        (ValueRef::Null, _) | (_, ValueRef::Null) => false,
        _ => collation.compare(v1, v2).is_eq(),
    }
}

/// DISTINCT equality: NULLs compare equal to NULL.
fn keys_equal_distinct(entry: &HashEntry, key: &[ValueRef], collations: &[CollationSeq]) -> bool {
    turso_assert_eq!(key.len(), collations.len());
    let mut entry_keys = entry.values();
    key.iter().zip(collations).all(|(v2, collation)| {
        entry_keys.next_equals(*v2, |v1, v2| collation.compare(v1, v2).is_eq())
    })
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

/// A probe entry returned by `grace_next_probe_entry()`.
/// The VDBE writes these to registers for HashProbe to use.
#[derive(Debug)]
pub(super) struct GraceProbeEntry {
    pub(super) key_values: Vec<Value>,
    pub(super) probe_rowid: i64,
}

/// A single entry in a hash table bucket.
#[derive(Debug, Clone)]
pub struct HashEntry {
    /// Hash value of the join keys.
    pub hash: u64,
    /// The rowid of the row in the build table.
    /// During probe phase, we'll use SeekRowid to fetch the full row
    /// (unless the payload values contain all needed columns).
    pub rowid: i64,
    /// The join key values, then the optional payload values, in the format of
    /// [append_value]. The payload values are columns from the build table that
    /// are stored directly in the hash entry to avoid SeekRowid during probe
    /// phase. When populated, these are the result columns needed from the build
    /// table, stored in column index order as specified during hash table
    /// construction. The number of join key values is the same for all the
    /// entries of a hash table, thus the table keeps it.
    ///
    /// One block of bytes holds all the values, because a table has one entry for
    /// each row of the build side. A `Value` takes 32 bytes, and a text or a blob
    /// needs an allocation of its own.
    values: BoxedSlice<u8>,
}

impl HashEntry {
    /// An entry with the join key values of its hash table, then the payload
    /// values. `encoded_size` is the first size that [entry_sizes] returns for
    /// these values.
    #[inline(always)]
    fn new<V: AsValueRef>(
        hash: u64,
        keys: &[V],
        payload: &[V],
        rowid: i64,
        encoded_size: usize,
    ) -> Result<Self> {
        let mut bytes = Vec::try_with_capacity_ext(encoded_size)?;
        for values in [keys, payload] {
            for value in values {
                append_value(value.as_value_ref(), &mut bytes);
            }
        }
        turso_debug_assert!(
            bytes.len() == encoded_size,
            "the size of an entry must count all the bytes of its values"
        );
        Ok(Self {
            hash,
            rowid,
            values: bytes.into_boxed_slice(),
        })
    }

    fn values(&self) -> EntryValues<'_> {
        EntryValues { rest: &self.values }
    }

    /// The payload values, after the `num_keys` join key values. Empty when
    /// the entry stores none.
    #[inline]
    pub(super) fn payload(&self, num_keys: usize) -> impl Iterator<Item = ValueRef<'_>> {
        let mut values = self.values();
        for _ in 0..num_keys {
            values.next_encoded();
        }
        values
    }

    /// The size of this entry for the memory budget, as [entry_sizes] returns it.
    fn size_bytes(&self) -> usize {
        ENTRY_HEADER_SIZE + self.values().map(value_budget_size).sum::<usize>()
    }

    /// The bytes of the join key values, the number of payload values, and the
    /// bytes of the payload values.
    fn split_values(&self, num_keys: usize) -> (&[u8], usize, &[u8]) {
        let mut values = self.values();
        for _ in 0..num_keys {
            values.next_encoded();
        }
        let payload = values.rest;
        let mut num_payload = 0;
        while values.next_encoded().is_some() {
            num_payload += 1;
        }
        let keys = &self.values[..self.values.len() - payload.len()];
        (keys, num_payload, payload)
    }

    /// Calculate the exact serialized size of this entry, whose table has
    /// `num_keys` join keys.
    fn serialized_size(&self, num_keys: usize) -> usize {
        // Each value has at least one byte, thus an entry of less than 128 bytes
        // has less than 128 payload values, and their number has one byte.
        let num_payload_size = if self.values.len() < 0x80 {
            1
        } else {
            let (_, num_payload, _) = self.split_values(num_keys);
            varint_len(num_payload as u64)
        };
        8 + 8 // hash + rowid
            + varint_len(num_keys as u64)
            + num_payload_size
            + self.values.len()
    }

    /// Appends the entry to `buf` for disk storage.
    /// Format: [hash:8][rowid:8][num_keys:varint][keys...][num_payload:varint][payload...]
    /// The values have the format of [append_value].
    ///
    /// The caller reserves [Self::serialized_size] bytes of `buf` first, so that
    /// the append does not allocate. `buf` is a `std::vec::Vec` because the
    /// spilled bytes go into a [Buffer], and on `--cfg nightly` builds the `Vec`
    /// of `crate::alloc` has another allocator.
    fn append_to(&self, num_keys: usize, buf: &mut std::vec::Vec<u8>) {
        let mut header = [0; 8 + 8];
        header[..8].copy_from_slice(&self.hash.to_le_bytes());
        header[8..].copy_from_slice(&self.rowid.to_le_bytes());
        buf.extend_from_slice(&header);

        let (keys, num_payload, payload) = self.split_values(num_keys);
        write_varint_to_vec(num_keys as u64, buf);
        buf.extend_from_slice(keys);
        write_varint_to_vec(num_payload as u64, buf);
        buf.extend_from_slice(payload);
    }

    /// Deserialize an entry from bytes, returning (entry, bytes_consumed) or error.
    /// The table of the entry has `num_keys` join keys, and an entry with
    /// another number is corrupt.
    fn deserialize(buf: &[u8], num_keys: usize) -> Result<(Self, usize)> {
        if unlikely(buf.len() < 16) {
            return Err(LimboError::Corrupt(
                "HashEntry: buffer too small for header".to_string(),
            ));
        }

        // buffer len checked above
        let hash = u64::from_le_bytes(buf[0..8].try_into().expect("expect 8 bytes"));
        let rowid = i64::from_le_bytes(buf[8..16].try_into().expect("expect 8 bytes"));
        let mut offset = 16;

        // Read number of keys and key values
        let (stored_num_keys, varint_len) = read_varint(&buf[offset..])?;
        offset += varint_len;
        if unlikely(stored_num_keys != num_keys as u64) {
            return Err(LimboError::Corrupt(format!(
                "HashEntry: {stored_num_keys} join keys, expected {num_keys}"
            )));
        }
        let keys = encoded_values(&buf[offset..], stored_num_keys)?;
        offset += keys.len();

        // Read number of payload values and payload values
        let (num_payload, varint_len) = read_varint(&buf[offset..])?;
        offset += varint_len;
        let payload = encoded_values(&buf[offset..], num_payload)?;
        offset += payload.len();

        let mut values = Vec::try_with_capacity_ext(keys.len() + payload.len())?;
        values.extend_from_slice(keys);
        values.extend_from_slice(payload);
        let entry = Self {
            hash,
            rowid,
            values: values.into_boxed_slice(),
        };
        Ok((entry, offset))
    }
}

/// Reads the values of a [HashEntry], one after the other.
struct EntryValues<'a> {
    rest: &'a [u8],
}

impl<'a> EntryValues<'a> {
    /// Whether the next value is equal to `key`. This function compares two
    /// integers, the usual join keys, because all collations compare them in the
    /// same way. `equal` compares all other values.
    #[inline(always)]
    fn next_equals(
        &mut self,
        key: ValueRef,
        equal: impl FnOnce(ValueRef, ValueRef) -> bool,
    ) -> bool {
        if let ValueRef::Numeric(Numeric::Integer(key)) = key {
            if let Some(integer) = self.next_integer() {
                return integer == key;
            }
        }
        let value = self.next().expect("an entry has all its keys");
        equal(value, key)
    }

    /// The next value if it is an integer. If not, the next value stays the same.
    #[inline(always)]
    fn next_integer(&mut self) -> Option<i64> {
        let (&[value_type, integer @ ..], rest) = self.rest.split_first_chunk::<9>()?;
        if value_type != INT_HASH {
            return None;
        }
        self.rest = rest;
        Some(i64::from_le_bytes(integer))
    }

    /// The type and the data of the next value.
    #[inline(always)]
    fn next_encoded(&mut self) -> Option<(u8, &'a [u8])> {
        if self.rest.is_empty() {
            return None;
        }
        let (value_type, data, rest) =
            split_value(self.rest).expect("an entry has complete values");
        self.rest = rest;
        Some((value_type, data))
    }
}

impl<'a> Iterator for EntryValues<'a> {
    type Item = ValueRef<'a>;

    #[inline(always)]
    fn next(&mut self) -> Option<ValueRef<'a>> {
        let (value_type, data) = self.next_encoded()?;
        let number = || data.try_into().expect("a number has 8 bytes");
        // SAFETY: We serialized this data ourselves, so it should be valid UTF-8.
        // Skipping validation here for performance in the probe and in the
        // spill/reload path. Doing checked utf8 construction here is a massive
        // performance hit.
        let text = || unsafe { std::str::from_utf8_unchecked(data) };
        Some(match value_type {
            NULL_HASH => ValueRef::Null,
            INT_HASH => ValueRef::from_i64(i64::from_le_bytes(number())),
            FLOAT_HASH => ValueRef::from_f64(f64::from_le_bytes(number())),
            TEXT_HASH => ValueRef::Text(TextRef::new(text(), TextSubtype::Text)),
            #[cfg(feature = "json")]
            JSON_TEXT_HASH => ValueRef::Text(TextRef::new(text(), TextSubtype::Json)),
            BLOB_HASH => ValueRef::Blob(data),
            _ => unreachable!("split_value refuses the other types"),
        })
    }
}

/// The size of the hash and the rowid of an entry.
pub(crate) const ENTRY_HEADER_SIZE: usize = 8 + 8;

/// The number of bytes that [append_value] writes for the values of an entry, and
/// the size of the entry for the memory budget of a hash table. The size for the
/// budget is a lightweight estimate, not a precise measurement.
///
/// The hash table needs both sizes of each row, thus one pass over the values
/// gives them.
#[inline(always)]
fn entry_sizes<V: AsValueRef>(keys: &[V], payload: &[V]) -> (usize, usize) {
    let mut encoded_size = 0;
    let mut budget_size = ENTRY_HEADER_SIZE;
    for values in [keys, payload] {
        for value in values {
            let value = value.as_value_ref();
            encoded_size += value_encoded_size(value);
            budget_size += value_budget_size(value);
        }
    }
    (encoded_size, budget_size)
}

/// The size of one value of an entry for the memory budget of a hash table.
#[inline(always)]
pub(crate) fn value_budget_size(value: ValueRef) -> usize {
    match value {
        ValueRef::Null => 1,
        ValueRef::Numeric(_) => 8,
        ValueRef::Text(t) => t.as_str().len(),
        ValueRef::Blob(b) => b.len(),
    }
}

#[inline(always)]
fn value_encoded_size(value: ValueRef) -> usize {
    1 + match value {
        ValueRef::Null => 0,
        ValueRef::Numeric(_) => 8,
        ValueRef::Text(t) => varint_len(t.as_str().len() as u64) + t.as_str().len(),
        ValueRef::Blob(b) => varint_len(b.len() as u64) + b.len(),
    }
}

/// Appends a value of an entry to `buf`: [type:1][len:varint (for text/blob)][data]
#[inline(always)]
fn append_value(value: ValueRef, buf: &mut Vec<u8>) {
    match value {
        ValueRef::Null => buf.push(NULL_HASH),
        ValueRef::Numeric(Numeric::Integer(i)) => append_number(INT_HASH, i.to_le_bytes(), buf),
        ValueRef::Numeric(Numeric::Float(f)) => {
            append_number(FLOAT_HASH, f64::from(f).to_le_bytes(), buf);
        }
        ValueRef::Text(t) => {
            buf.push(match t.subtype {
                TextSubtype::Text => TEXT_HASH,
                #[cfg(feature = "json")]
                TextSubtype::Json => JSON_TEXT_HASH,
            });
            append_bytes(t.as_str().as_bytes(), buf);
        }
        ValueRef::Blob(b) => {
            buf.push(BLOB_HASH);
            append_bytes(b, buf);
        }
    }
}

/// Appends the type and the data with one write, so that `buf` is checked for room
/// only one time.
#[inline(always)]
fn append_number(value_type: u8, number: [u8; 8], buf: &mut Vec<u8>) {
    let mut encoded = [value_type; 9];
    encoded[1..].copy_from_slice(&number);
    buf.extend_from_slice(&encoded);
}

fn append_bytes(bytes: &[u8], buf: &mut Vec<u8>) {
    if bytes.len() < 0x80 {
        // The varint of a value of less than 128 is one byte that is the value itself.
        buf.push(bytes.len() as u8);
    } else {
        let mut len = [0; 9];
        let len_size = write_varint(&mut len, bytes.len() as u64);
        buf.extend_from_slice(&len[..len_size]);
    }
    buf.extend_from_slice(bytes);
}

/// The bytes of the first `count` values of `buf`, in the format of
/// [append_value].
fn encoded_values(buf: &[u8], count: u64) -> Result<&[u8]> {
    let mut rest = buf;
    for _ in 0..count {
        (_, _, rest) = split_value(rest)?;
    }
    Ok(&buf[..buf.len() - rest.len()])
}

/// The type and the data of the value at the start of `buf`, in the format of
/// [append_value], and the bytes after this value.
#[inline(always)]
fn split_value(buf: &[u8]) -> Result<(u8, &[u8], &[u8])> {
    let Some((&value_type, buf)) = buf.split_first() else {
        return Err(corrupt_entry("unexpected end of buffer"));
    };
    let (len, buf) = match value_type {
        NULL_HASH => (0, buf),
        INT_HASH | FLOAT_HASH => (8, buf),
        #[cfg(feature = "json")]
        JSON_TEXT_HASH => split_len(buf)?,
        TEXT_HASH | BLOB_HASH => split_len(buf)?,
        _ => return Err(corrupt_entry("unknown value type")),
    };
    let Some((data, rest)) = buf.split_at_checked(len) else {
        return Err(corrupt_entry("buffer too small for a value"));
    };
    Ok((value_type, data, rest))
}

/// The length at the start of `buf`, and the bytes after it.
#[inline(always)]
fn split_len(buf: &[u8]) -> Result<(usize, &[u8])> {
    let (len, len_size) = read_varint(buf)?;
    Ok((len as usize, &buf[len_size..]))
}

#[cold]
fn corrupt_entry(problem: &str) -> LimboError {
    LimboError::Corrupt(format!("HashEntry: {problem}"))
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

/// A bucket in the hash table. Uses chaining for collision resolution.
#[derive(Debug, Clone)]
struct HashBucket {
    entries: Vec<HashEntry>,
}

impl HashBucket {
    fn new() -> Self {
        Self { entries: vec![] }
    }

    /// Adds `entry`. A full bucket gets room for half as many entries more, and
    /// at least for four. The list would double its room, thus the buckets of a
    /// large table would have room for many entries that never come.
    fn insert(&mut self, entry: HashEntry) -> Result<()> {
        let len = self.entries.len();
        if len == self.entries.capacity() {
            self.entries.try_reserve_exact((len / 2).max(4))?;
        }
        self.entries.push(entry);
        Ok(())
    }

    const fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    fn size_bytes(&self) -> usize {
        self.entries.iter().map(|e| e.size_bytes()).sum()
    }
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
    /// Read buffer for loading partition back
    read_buffer: Arc<RwLock<Vec<u8>>>,
    /// Length of data in read buffer
    buffer_len: Arc<AtomicUsize>,
    /// Hash buckets for this partition (populated after loading)
    buckets: Vec<HashBucket>,
    /// Current chunk being loaded (for multi-chunk reads)
    current_chunk_idx: usize,
    /// Approximate memory used by the resident buckets for this partition
    resident_mem: usize,
    /// Parallel to `buckets`: tracks which entries have been matched (for FULL OUTER JOIN).
    matched_bits: Vec<Vec<bool>>,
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
            read_buffer: Arc::new(RwLock::new(vec![])),
            buffer_len: Arc::new(atomic::AtomicUsize::new(0)),
            buckets: vec![],
            current_chunk_idx: 0,
            resident_mem: 0,
            matched_bits: vec![],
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

    /// Drop the loaded buckets so that the next load reads every chunk from disk.
    /// Returns the resident memory that was freed.
    fn unload(&mut self) -> usize {
        let freed = self.resident_mem;
        self.buckets.clear();
        self.state = PartitionState::OnDisk;
        self.resident_mem = 0;
        self.current_chunk_idx = 0;
        self.buffer_len.store(0, atomic::Ordering::Release);
        self.read_buffer.write().clear();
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
                        let mut persistent_buf = read_buffer_ref.write();
                        persistent_buf.clear();
                        persistent_buf.extend_from_slice(&buf.as_slice()[..bytes_read as usize]);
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

/// In-memory partition buffer for grace hash join.
/// During build phase, entries are first accumulated here before spilling.
struct PartitionBuffer {
    /// Entries in this partition
    entries: Vec<HashEntry>,
    /// Total memory used by entries in this partition
    mem_used: usize,
}

impl PartitionBuffer {
    fn new() -> Self {
        Self {
            entries: vec![],
            mem_used: 0,
        }
    }

    /// Adds `entry`, whose [HashEntry::size_bytes] is `entry_size`.
    fn insert(&mut self, entry: HashEntry, entry_size: usize) -> Result<()> {
        self.mem_used += entry_size;
        self.entries.try_push(entry)?;
        Ok(())
    }

    fn clear(&mut self) {
        self.entries.clear();
        self.mem_used = 0;
    }

    const fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

/// Configuration for the hash table.
#[derive(Debug, Clone)]
pub struct HashTableConfig {
    /// Initial number of buckets (must be power of 2).
    pub initial_buckets: usize,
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
            initial_buckets: DEFAULT_BUCKETS,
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
    /// When spilling is triggered, entries are partitioned by hash before writing.
    partition_buffers: Vec<PartitionBuffer>,
    /// Spilled partitions metadata, tracks what's on disk
    partitions: Vec<SpilledPartition>,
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
    ) -> Result<Self> {
        Ok(SpillState {
            partition_buffers: (0..partitioning.count)
                .map(|_| PartitionBuffer::new())
                .try_collect()?,
            partitions: vec![],
            next_spill_offset: 0,
            temp_file: TempFile::with_temp_store(io, temp_store)?,
            partitioning,
            distinct_key_places: (0..partitioning.count)
                .map(|_| HashMap::default())
                .try_collect()?,
            distinct_key_read: None,
        })
    }

    fn find_partition_mut(&mut self, logical_idx: usize) -> Option<&mut SpilledPartition> {
        self.partitions
            .iter_mut()
            .find(|p| p.partition_idx == logical_idx)
    }

    fn find_partition(&self, logical_idx: usize) -> Option<&SpilledPartition> {
        self.partitions
            .iter()
            .find(|p| p.partition_idx == logical_idx)
    }

    /// Write the buffers of the given partitions to the temp file in one I/O operation,
    /// add one chunk to each partition that had entries, and clear their buffers.
    /// Calls `on_chunk` for each partition after its new chunk is added.
    /// Returns the pending write and the memory that the cleared buffers used.
    fn spill(
        &mut self,
        num_keys: usize,
        partition_indices: &[usize],
        mut on_chunk: impl FnMut(&SpilledPartition),
    ) -> Result<Option<(Completion, usize)>> {
        struct PartitionMeta {
            idx: usize,
            num_entries: usize,
            data_size: usize,
            mem_freed: usize,
            entry_sizes: Vec<usize>,
        }

        // Calculate the sizes first, so that the I/O buffer is allocated once.
        let mut metas = Vec::try_with_capacity_ext(partition_indices.len())?;
        let mut total_size = 0usize;
        for &partition_idx in partition_indices {
            let partition = &self.partition_buffers[partition_idx];
            if partition.is_empty() {
                continue;
            }

            let mut entry_sizes = Vec::try_with_capacity_ext(partition.entries.len())?;
            let mut partition_size = 0usize;
            for entry in &partition.entries {
                let entry_size = entry.serialized_size(num_keys);
                entry_sizes
                    .push_within_capacity(entry_size)
                    .expect("entry sizes vector was preallocated");
                partition_size += varint_len(entry_size as u64) + entry_size;
            }

            metas.try_push(PartitionMeta {
                idx: partition_idx,
                num_entries: partition.entries.len(),
                data_size: partition_size,
                mem_freed: partition.mem_used,
                entry_sizes,
            })?;
            total_size += partition_size;
        }

        if metas.is_empty() {
            return Ok(None);
        }

        // Serialize all partitions into a single I/O buffer. The entries are
        // appended to a Vec that has room for all of them, so the buffer is not
        // filled with zeros that the entries then overwrite.
        let mut data = Vec::new();
        data.try_reserve_exact(total_size)?;
        let base_file_offset = self.next_spill_offset;
        let mut total_mem_freed = 0usize;
        let mut io_states = Vec::try_with_capacity_ext(metas.len())?;

        for meta in &metas {
            let file_offset = base_file_offset + data.len() as u64;
            for (entry, &entry_size) in self.partition_buffers[meta.idx]
                .entries
                .iter()
                .zip(meta.entry_sizes.iter())
            {
                write_varint_to_vec(entry_size as u64, &mut data);
                record_distinct_key_on_disk(
                    &mut self.distinct_key_places[meta.idx],
                    entry.hash,
                    base_file_offset + data.len() as u64,
                    entry_size,
                );
                entry.append_to(num_keys, &mut data);
            }

            self.partition_buffers[meta.idx].clear();
            total_mem_freed += meta.mem_freed;

            let partition = match self
                .partitions
                .iter()
                .position(|p| p.partition_idx == meta.idx)
            {
                Some(pos) => &mut self.partitions[pos],
                None => {
                    self.partitions.try_push(SpilledPartition::new(meta.idx))?;
                    self.partitions
                        .last_mut()
                        .expect("partition was just added")
                }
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
        let completion = Completion::new_write_boxed(write_complete);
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
    /// Current probe entries loaded from disk (one chunk at a time).
    probe_entries: Vec<HashEntry>,
    /// Cursor into probe_entries.
    probe_entry_cursor: usize,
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
/// Each entry stores:
///
/// - the precomputed hash value,
/// - a owned copy of the join key values, and
/// - the rowid of the build-side row, used later to SeekRowid into the build table.
///
/// Collisions within a hash bucket are resolved using simple chaining (a `Vec<HashEntry>`),
/// and equality is determined by comparing the stored key values against probe keys using
/// the same collation-aware comparison logic that was used when hashing.
pub struct HashTable {
    /// Initial bucket count used to reinitialize after spills.
    initial_buckets: usize,
    /// The hash buckets (used when not spilled).
    buckets: Vec<HashBucket>,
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
    /// Current probe position bucket index.
    probe_bucket_idx: usize,
    /// Current probe entry index within bucket.
    probe_entry_idx: usize,
    /// Cached hash of current probe keys (to avoid recomputing)
    current_probe_hash: Option<u64>,
    /// Current probe key values being searched.
    current_probe_keys: Option<Vec<Value>>,
    spill_state: Option<SpillState>,
    /// Index of current spilled partition being probed
    current_spill_partition_idx: usize,
    /// Track non-empty buckets for fast clear in distinct/group-by usage.
    non_empty_buckets: Vec<usize>,
    /// LRU of resident spilled partitions to cap memory for DISTINCT, grace,
    /// and unmatched-scan partition loads.
    loaded_partitions_lru: RefCell<VecDeque<usize>>,
    /// Temp storage mode (memory vs file) for spilled data
    temp_store: crate::TempStore,
    /// Whether to track matched entries (for FULL OUTER JOIN).
    track_matched: bool,
    /// Parallel to `buckets`: one `Vec<bool>` per bucket tracking which entries were matched.
    matched_bits: Vec<Vec<bool>>,
    /// Bucket index for iterating unmatched entries.
    unmatched_scan_bucket: usize,
    /// Entry index within bucket for iterating unmatched entries.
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
        let num_buckets = config.initial_buckets;
        let buckets = (0..num_buckets).map(|_| HashBucket::new()).try_collect()?;
        let matched_bits = if config.track_matched {
            (0..num_buckets).map(|_| vec![]).try_collect()?
        } else {
            vec![]
        };
        Ok(Self {
            initial_buckets: config.initial_buckets,
            buckets,
            num_entries: 0,
            mem_used: 0,
            mem_budget: config.mem_budget,
            num_keys: config.num_keys,
            collations: config.collations,
            state: HashTableState::Building,
            io,
            probe_bucket_idx: 0,
            probe_entry_idx: 0,
            current_probe_keys: None,
            current_probe_hash: None,
            spill_state: None,
            current_spill_partition_idx: 0,
            loaded_partitions_lru: VecDeque::new().into(),
            non_empty_buckets: vec![],
            temp_store: config.temp_store,
            track_matched: config.track_matched,
            matched_bits,
            unmatched_scan_bucket: 0,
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

    /// For a given hash value, get the partition index.
    /// SAFETY: only call this when spill_state is Some.
    fn partition_index(&self, hash: u64) -> usize {
        let spill_state = self.spill_state.as_ref().expect("spill state must exist");
        spill_state.partitioning.index(hash)
    }

    fn record_probe_call(&mut self, metrics: Option<&mut HashJoinMetrics>) {
        if let Some(metrics) = metrics {
            metrics.probe_calls = metrics.probe_calls.saturating_add(1);
        }
    }

    /// The number of join keys of the table, which each entry has at the start
    /// of its values.
    pub(super) const fn num_keys(&self) -> usize {
        self.num_keys
    }

    /// Insert a row into the hash table, returns IOResult because this may spill to disk.
    /// When memory budget is exceeded, triggers grace hash join by partitioning and spilling.
    /// Rows with NULL join keys are skipped since NULL != NULL in SQL.
    /// (This is specific to hash join semantics, not DISTINCT.)
    ///
    /// While the result is IO, the row is not in the table, and the caller calls
    /// the function again with the same row.
    pub fn insert_row<V: AsValueRef>(
        &mut self,
        keys: &[V],
        payload: &[V],
        rowid: i64,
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

        // Skip rows with NULL join keys - they can never match anything since NULL != NULL in SQL.
        // However, when track_matched is enabled (outer joins), we must keep NULL-key entries
        // so they appear as unmatched in the unmatched scan.
        if has_null_key(keys) && !self.track_matched {
            return Ok(IOResult::Done(()));
        }

        // Compute hash of the join keys using collations
        let hash = hash_join_key(keys, &self.collations);
        let (encoded_size, entry_size) = entry_sizes(keys, payload);

        // Check if we would exceed memory budget
        if self.mem_used + entry_size > self.mem_budget {
            if self.spill_state.is_none() {
                tracing::debug!(
                    "Hash table memory budget exceeded (used: {}, budget: {}), spilling to disk",
                    self.mem_used,
                    self.mem_budget
                );
                // First time exceeding budget, trigger spill
                // Move all existing bucket entries into partition buffers
                let partition_count = self.choose_partition_count(entry_size);
                let partitioning = Partitioning::new(partition_count);
                self.spill_state = Some(SpillState::new(&self.io, self.temp_store, partitioning)?);
                self.redistribute_to_partitions()?;
                self.state = HashTableState::Spilled;
            };

            // Spill whole partitions until the new entry fits
            if let Some(c) = self.spill_partitions_for_entry(entry_size, metrics)? {
                // I/O pending, caller will re-enter after completion and retry the insert.
                if !c.finished() {
                    return Ok(IOResult::IO(IOCompletions(c)));
                }
            }
        }

        let entry = HashEntry::new(hash, keys, payload, rowid, encoded_size)?;

        if self.spill_state.is_some() {
            let partition_idx = {
                let spill_state = self.spill_state.as_ref().expect("spill state must exist");
                spill_state.partitioning.index(hash)
            };
            let spill_state = self.spill_state.as_mut().expect("spill state must exist");
            // In spilled mode, insert into partition buffer
            spill_state.partition_buffers[partition_idx].insert(entry, entry_size)?;
        } else {
            self.insert_into_bucket(entry)?;
        }

        self.num_entries += 1;
        self.mem_used += entry_size;

        Ok(IOResult::Done(()))
    }

    /// Inserts a row if it fits the memory budget. Returns `false`, and does
    /// not change the table, if the row does not fit. The table does not spill
    /// through this function: the caller that gets `false` stops the build.
    ///
    /// A row with a NULL join key is not inserted, because NULL is equal to no
    /// value. Such a row always fits.
    pub(super) fn insert_row_in_budget<V: AsValueRef>(
        &mut self,
        keys: &[V],
        payload: &[V],
        rowid: i64,
    ) -> Result<bool> {
        turso_assert!(
            self.state == HashTableState::Building && !self.track_matched,
            "a build that stops at the memory budget does not spill and keeps no match marks",
            { "state": format!("{:?}", self.state) }
        );
        if has_null_key(keys) {
            return Ok(true);
        }
        let hash = hash_join_key(keys, &self.collations);
        let (encoded_size, entry_size) = entry_sizes(keys, payload);
        if self.mem_used + entry_size > self.mem_budget {
            return Ok(false);
        }
        let entry = HashEntry::new(hash, keys, payload, rowid, encoded_size)?;
        self.insert_into_bucket(entry)?;
        self.num_entries += 1;
        self.mem_used += entry_size;
        Ok(true)
    }

    /// Puts `entry` into its bucket of the in-memory table.
    fn insert_into_bucket(&mut self, entry: HashEntry) -> Result<()> {
        self.grow_buckets_if_full()?;
        let bucket_idx = (entry.hash as usize) % self.buckets.len();
        if self.buckets[bucket_idx].entries.is_empty() {
            self.non_empty_buckets.try_push(bucket_idx)?;
        }
        self.buckets[bucket_idx].insert(entry)?;
        if self.track_matched {
            self.matched_bits[bucket_idx].try_push(false)?;
        }
        Ok(())
    }

    /// Insert keys into the hash table if not already present.
    /// Returns true if inserted, false if duplicate found.
    /// Unlike hash join inserts, DISTINCT keeps NULLs and treats NULL==NULL.
    pub fn insert_distinct(
        &mut self,
        key_refs: &[ValueRef],
        mut metrics: Option<&mut HashJoinMetrics>,
    ) -> IOResultOr<bool> {
        turso_assert!(
            self.state == HashTableState::Building || self.state == HashTableState::Spilled,
            "Cannot insert_distinct into hash table in unexpected state",
            { "state": format!("{:?}", self.state) }
        );

        let hash = hash_join_key(key_refs, &self.collations);

        if self.spill_state.is_some() {
            let partition_idx = self.partition_index(hash);
            let place = self
                .spill_state
                .as_ref()
                .expect("spill state exists")
                .distinct_key_places[partition_idx]
                .get(&hash)
                .map(|place| place.get());
            // Check partition buffer for duplicates. Each entry of the buffer
            // has the place InBuffer or SharedByDifferentKeys, so the buffer has
            // no key with this hash when the place is another one. InBuffer
            // means that the buffer has one key with this hash, and its index
            // says where.
            let has_buffer_dup = {
                let spill_state = self.spill_state.as_ref().expect("spill state exists");
                let buffer = &spill_state.partition_buffers[partition_idx];
                let is_dup = |entry: &HashEntry| {
                    entry.hash == hash && keys_equal_distinct(entry, key_refs, &self.collations)
                };
                match place {
                    Some(DistinctKeyPlace::InBuffer { index: Some(index) }) => {
                        let entry = &buffer.entries[index];
                        crate::turso_debug_assert!(
                            entry.hash == hash,
                            "the index of a buffered DISTINCT key points to an entry with its hash"
                        );
                        is_dup(entry)
                    }
                    Some(
                        DistinctKeyPlace::InBuffer { index: None }
                        | DistinctKeyPlace::SharedByDifferentKeys,
                    ) => buffer.entries.iter().any(is_dup),
                    None
                    | Some(
                        DistinctKeyPlace::OnDisk { .. } | DistinctKeyPlace::OnDiskWithoutOffset,
                    ) => {
                        crate::turso_debug_assert!(
                            !buffer.entries.iter().any(|entry| entry.hash == hash),
                            "a buffered DISTINCT key has the place InBuffer or SharedByDifferentKeys"
                        );
                        false
                    }
                }
            };
            if has_buffer_dup {
                return Ok(IOResult::Done(false));
            }

            let has_spilled_dup = match place {
                None | Some(DistinctKeyPlace::InBuffer { .. }) => false,
                Some(DistinctKeyPlace::OnDisk { offset, len }) => {
                    return_if_io!(self.spilled_key_equals(
                        offset,
                        len,
                        key_refs,
                        metrics.as_deref_mut()
                    ))
                }
                Some(
                    DistinctKeyPlace::OnDiskWithoutOffset | DistinctKeyPlace::SharedByDifferentKeys,
                ) => {
                    return_if_io!(self.spilled_partition_has_key(
                        partition_idx,
                        hash,
                        key_refs,
                        metrics.as_deref_mut()
                    ))
                }
            };
            if has_spilled_dup {
                return Ok(IOResult::Done(false));
            }

            let (encoded_size, entry_size) = entry_sizes(key_refs, &[]);
            if let Some(c) = self.spill_partitions_for_entry(entry_size, metrics.as_deref_mut())? {
                if !c.succeeded() {
                    return Ok(IOResult::IO(IOCompletions(c)));
                }
            }

            {
                let spill_state = self.spill_state.as_mut().expect("spill state exists");
                let buffer = &mut spill_state.partition_buffers[partition_idx];
                buffer.insert(
                    HashEntry::new(hash, key_refs, &[], 0, encoded_size)?,
                    entry_size,
                )?;
                let new_place = match place {
                    None => DistinctKeyPlace::InBuffer {
                        index: Some(buffer.entries.len() - 1),
                    },
                    Some(_) => DistinctKeyPlace::SharedByDifferentKeys,
                };
                spill_state.distinct_key_places[partition_idx]
                    .try_insert(hash, PackedDistinctKeyPlace::new(new_place))?;
            }
            self.num_entries += 1;
            self.mem_used += entry_size;
            return Ok(IOResult::Done(true));
        }

        // Non-spilled mode: check main buckets
        self.grow_buckets_if_full()?;
        let bucket_idx = (hash as usize) % self.buckets.len();
        let bucket = &self.buckets[bucket_idx];
        for entry in &bucket.entries {
            if entry.hash == hash && keys_equal_distinct(entry, key_refs, &self.collations) {
                return Ok(IOResult::Done(false));
            }
        }

        let (encoded_size, entry_size) = entry_sizes(key_refs, &[]);
        if self.mem_used + entry_size > self.mem_budget {
            if self.spill_state.is_none() {
                let partition_count = self.choose_partition_count(entry_size);
                let partitioning = Partitioning::new(partition_count);
                self.spill_state = Some(SpillState::new(&self.io, self.temp_store, partitioning)?);
                self.redistribute_to_partitions()?;
                self.record_distinct_key_places()?;
                self.state = HashTableState::Spilled;
            }
            return self.insert_distinct(key_refs, metrics);
        }

        if self.buckets[bucket_idx].entries.is_empty() {
            self.non_empty_buckets.try_push(bucket_idx)?;
        }
        self.buckets[bucket_idx].insert(HashEntry::new(hash, key_refs, &[], 0, encoded_size)?)?;
        self.num_entries += 1;
        self.mem_used += entry_size;
        Ok(IOResult::Done(true))
    }

    /// Doubles the buckets of the in-memory table when it holds
    /// [MAX_ENTRIES_PER_BUCKET] entries for each bucket and at least
    /// [MIN_ENTRIES_TO_GROW] entries. A probe and a DISTINCT insert read all the
    /// entries of one bucket, so without this a large table makes each of them
    /// read a long chain.
    ///
    /// The unmatched scan of an outer join returns the entries in bucket order.
    /// Thus a table that tracks matched entries keeps its buckets, so that the
    /// order of the rows of the join does not change.
    fn grow_buckets_if_full(&mut self) -> Result<()> {
        if self.track_matched
            || self.num_entries < MIN_ENTRIES_TO_GROW
            || self.num_entries < self.buckets.len() * MAX_ENTRIES_PER_BUCKET
        {
            return Ok(());
        }
        self.grow_buckets()
    }

    /// Doubles the number of buckets. `hash % (2 * n)` is `hash % n` or
    /// `hash % n + n`, so bucket `i` splits into buckets `i` and `i + n`. Both
    /// keep the insertion order of their entries, so a probe returns the
    /// entries of a key in the same order as before.
    #[cold]
    #[inline(never)]
    fn grow_buckets(&mut self) -> Result<()> {
        turso_assert!(
            self.spill_state.is_none(),
            "only the in-memory table grows its buckets"
        );
        let old_count = self.buckets.len();
        let new_count = old_count * 2;
        let moves = |idx: usize, entry: &HashEntry| (entry.hash as usize) % new_count != idx;
        // All the memory is reserved before the first entry moves. Thus a failed
        // allocation leaves the table as it was, and not with some buckets split.
        self.non_empty_buckets
            .try_reserve(new_count.saturating_sub(self.non_empty_buckets.len()))?;
        self.buckets.try_reserve_exact(old_count)?;
        self.buckets.resize_with(new_count, HashBucket::new);
        let (low, high) = self.buckets.split_at_mut(old_count);
        let reserved = low.iter().zip(high.iter_mut()).enumerate().try_for_each(
            |(idx, (bucket, new_bucket))| {
                let move_count = bucket.entries.iter().filter(|e| moves(idx, e)).count();
                new_bucket.entries.try_reserve_exact(move_count)
            },
        );
        if let Err(err) = reserved {
            self.buckets.truncate(old_count);
            return Err(err.into());
        }
        for (idx, (bucket, new_bucket)) in low.iter_mut().zip(high.iter_mut()).enumerate() {
            for entry in bucket.entries.extract_if(.., |e| moves(idx, e)) {
                new_bucket.entries.push(entry);
            }
        }
        self.non_empty_buckets.clear();
        for (idx, bucket) in self.buckets.iter().enumerate() {
            if !bucket.is_empty() {
                self.non_empty_buckets.push(idx);
            }
        }
        Ok(())
    }

    fn spilled_key_equals(
        &mut self,
        offset: u64,
        len: usize,
        key_refs: &[ValueRef],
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
        if unlikely(bytes.len() != len) {
            return Err(LimboError::Corrupt("HashEntry: truncated entry".into()).into());
        }
        if let Some(metrics) = metrics {
            metrics.load_bytes_read = metrics.load_bytes_read.saturating_add(len as u64);
        }
        let (entry, consumed) = HashEntry::deserialize(&bytes, self.num_keys)?;
        turso_assert_eq!(consumed, len, "expected to consume entire entry");
        Ok(IOResult::Done(keys_equal_distinct(
            &entry,
            key_refs,
            &self.collations,
        )))
    }

    fn spilled_partition_has_key(
        &mut self,
        partition_idx: usize,
        hash: u64,
        key_refs: &[ValueRef],
        metrics: Option<&mut HashJoinMetrics>,
    ) -> IOResultOr<bool> {
        if !self.is_partition_loaded(partition_idx) {
            return_if_io!(self.load_spilled_partition(partition_idx, metrics));
        }
        let spill_state = self.spill_state.as_ref().expect("spill state exists");
        let Some(partition) = spill_state.find_partition(partition_idx) else {
            return Ok(IOResult::Done(false));
        };
        if partition.buckets.is_empty() {
            return Ok(IOResult::Done(false));
        }
        let bucket = &partition.buckets[(hash as usize) % partition.buckets.len()];
        Ok(IOResult::Done(bucket.entries.iter().any(|entry| {
            entry.hash == hash && keys_equal_distinct(entry, key_refs, &self.collations)
        })))
    }

    fn record_distinct_key_places(&mut self) -> Result<()> {
        let spill_state = self.spill_state.as_mut().expect("spill state must exist");
        for (partition_idx, buffer) in spill_state.partition_buffers.iter().enumerate() {
            for (index, entry) in buffer.entries.iter().enumerate() {
                let place = match spill_state.distinct_key_places[partition_idx].get(&entry.hash) {
                    None => DistinctKeyPlace::InBuffer { index: Some(index) },
                    Some(_) => DistinctKeyPlace::SharedByDifferentKeys,
                };
                spill_state.distinct_key_places[partition_idx]
                    .try_insert(entry.hash, PackedDistinctKeyPlace::new(place))?;
            }
        }
        Ok(())
    }

    /// Clear all entries and reset spill state.
    pub fn clear(&mut self) -> Result<()> {
        if self.num_entries == 0 && self.spill_state.is_none() {
            self.state = HashTableState::Building;
            self.current_probe_keys = None;
            self.current_probe_hash = None;
            self.probe_bucket_idx = 0;
            self.probe_entry_idx = 0;
            self.current_spill_partition_idx = 0;
            self.loaded_partitions_lru.borrow_mut().clear();
            self.non_empty_buckets.clear();
            self.probe_spill_state = None;
            self.grace_state = None;
            return Ok(());
        }

        if self.spill_state.is_some() {
            // Drop spilled partitions and reset buckets.
            self.spill_state = None;
            let bucket_count = self.initial_buckets.max(1);
            self.buckets = (0..bucket_count).map(|_| HashBucket::new()).try_collect()?;
            self.non_empty_buckets.clear();
        } else {
            for &idx in &self.non_empty_buckets {
                self.buckets[idx].entries.clear();
            }
            self.non_empty_buckets.clear();
        }

        self.num_entries = 0;
        self.mem_used = 0;
        self.state = HashTableState::Building;
        self.current_probe_keys = None;
        self.current_probe_hash = None;
        self.probe_bucket_idx = 0;
        self.probe_entry_idx = 0;
        self.current_spill_partition_idx = 0;
        self.loaded_partitions_lru.borrow_mut().clear();
        Ok(())
    }

    /// Redistribute existing bucket entries into partition buffers for grace hash join.
    fn redistribute_to_partitions(&mut self) -> Result<()> {
        let partitioning = {
            let spill_state = self.spill_state.as_ref().expect("spill state must exist");
            spill_state.partitioning
        };
        for bucket in self.buckets.drain(..) {
            for entry in bucket.entries {
                let partition_idx = partitioning.index(entry.hash);
                let entry_size = entry.size_bytes();
                self.spill_state
                    .as_mut()
                    .expect("spill state must exist")
                    .partition_buffers[partition_idx]
                    .insert(entry, entry_size)?;
            }
        }
        // Clear in-memory matched bits; spilled partitions will have their own.
        self.matched_bits.clear();
        Ok(())
    }

    /// Spill the given build partition buffers to disk in one I/O operation and return
    /// the pending completion.
    fn spill_partitions(
        &mut self,
        partition_indices: &[usize],
        mut metrics: Option<&mut HashJoinMetrics>,
    ) -> Result<Option<Completion>> {
        let num_keys = self.num_keys;
        let spill_state = self.spill_state.as_mut().expect("Spill state must exist");
        let Some((completion, mem_freed)) =
            spill_state.spill(num_keys, partition_indices, |partition| {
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
            .map(|(idx, p)| (idx, p.mem_used))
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

    /// Convert a never-spilled partition buffer into in-memory buckets for probing.
    fn materialize_partition_in_memory(&mut self, partition_idx: usize) -> Result<()> {
        let spill_state = self.spill_state.as_mut().expect("spill state must exist");
        if spill_state.find_partition(partition_idx).is_some() {
            return Ok(());
        }

        let partition_buffer = &mut spill_state.partition_buffers[partition_idx];
        if partition_buffer.is_empty() {
            return Ok(());
        }

        let entries = std::mem::replace(&mut partition_buffer.entries, vec![]);
        // we don't change self.mem_used here, as these entries
        // were always in memory. we’re just changing their layout
        partition_buffer.mem_used = 0;

        let bucket_count = entries.len().next_power_of_two().max(64);
        let mut buckets: Vec<_> = (0..bucket_count).map(|_| HashBucket::new()).try_collect()?;
        for entry in entries {
            let bucket_idx = (entry.hash as usize) % bucket_count;
            buckets[bucket_idx].insert(entry)?;
        }

        let matched_bits = if self.track_matched {
            buckets
                .iter()
                .map(|b| vec![false; b.entries.len()])
                .try_collect()?
        } else {
            vec![]
        };
        let mut partition = SpilledPartition::new(partition_idx);
        partition.state = PartitionState::InMemory;
        partition.buckets = buckets;
        partition.matched_bits = matched_bits;
        partition.resident_mem = 0;
        spill_state.partitions.try_push(partition)?;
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
        }
        self.current_spill_partition_idx = 0;
        self.state = HashTableState::Probing;
        Ok(IOResult::Done(()))
    }

    /// Takes the keys of the last probe, so that the next probe can write its
    /// keys over them and give them back to [Self::probe]. The next probe sets
    /// the keys again before a read of them. A spilled table keeps its keys,
    /// because its probes do not always set them.
    #[turso_macros::spec(
        ensures: |keys| keys.is_none() || self.current_probe_keys.is_none(),
    )]
    pub(super) fn take_probe_keys(&mut self) -> Option<Vec<Value>> {
        if self.has_spilled() {
            return None;
        }
        self.current_probe_keys.take()
    }

    /// Probe the hash table with the given keys, returns the first matching entry if found.
    /// NOTE: Calling `probe` on a spilled table requires the relevant partition to be loaded.
    /// Returns None immediately if any probe key is NULL since NULL != NULL in SQL.
    pub fn probe(
        &mut self,
        probe_keys: Vec<Value>,
        metrics: Option<&mut HashJoinMetrics>,
    ) -> Result<Option<&HashEntry>> {
        turso_assert!(
            self.state == HashTableState::Probing,
            "Cannot probe hash table in unexpected state",
            { "state": format!("{:?}", self.state) }
        );

        // Skip probing if any key is NULL - NULL can never match anything in SQL
        if has_null_key(&probe_keys) {
            self.current_probe_keys = Some(probe_keys);
            self.current_probe_hash = None;
            return Ok(None);
        }

        // Compute hash of probe keys using collations
        let hash = hash_join_key(&probe_keys, &self.collations);
        self.current_probe_keys = Some(probe_keys);
        self.current_probe_hash = Some(hash);

        // Reset probe state
        self.probe_entry_idx = 0;

        if self.spill_state.is_some() {
            // In spilled mode, search through loaded entries from spilled partitions
            // that match this probe key's partition
            let partitioning = {
                let spill_state = self.spill_state.as_ref().expect("spill state must exist");
                spill_state.partitioning
            };
            let target_partition = partitioning.index(hash);
            self.record_probe_call(metrics);
            self.touch_partition_lru(target_partition);

            let bucket_idx = {
                let spill_state = self.spill_state.as_ref().expect("spill state must exist");
                let Some(partition) = spill_state.find_partition(target_partition) else {
                    return Ok(None);
                };
                if partition.buckets.is_empty() {
                    return Ok(None);
                }
                (hash as usize) % partition.buckets.len()
            };

            self.probe_bucket_idx = bucket_idx;
            self.current_spill_partition_idx = target_partition;

            let match_idx = {
                let probe_keys = self
                    .current_probe_keys
                    .as_ref()
                    .expect("probe keys were set");
                let spill_state = self.spill_state.as_ref().expect("spill state must exist");
                let Some(partition) = spill_state.find_partition(target_partition) else {
                    return Ok(None);
                };
                let bucket = &partition.buckets[bucket_idx];
                let mut found = None;
                for (idx, entry) in bucket.entries.iter().enumerate() {
                    if entry.hash == hash && keys_equal(entry, probe_keys, &self.collations) {
                        found = Some(idx);
                        break;
                    }
                }
                found
            };

            if let Some(idx) = match_idx {
                self.probe_entry_idx = idx + 1;
                let spill_state = self.spill_state.as_ref().expect("spill state must exist");
                let Some(partition) = spill_state.find_partition(target_partition) else {
                    return Ok(None);
                };
                let bucket = &partition.buckets[bucket_idx];
                return Ok(bucket.entries.get(idx));
            }
            Ok(None)
        } else {
            // Normal mode - search in hash buckets
            self.record_probe_call(metrics);
            let bucket_idx = (hash as usize) % self.buckets.len();
            self.probe_bucket_idx = bucket_idx;
            let match_idx = {
                let probe_keys = self
                    .current_probe_keys
                    .as_ref()
                    .expect("probe keys were set");
                let bucket = &self.buckets[bucket_idx];
                let mut found = None;
                for (idx, entry) in bucket.entries.iter().enumerate() {
                    if entry.hash == hash && keys_equal(entry, probe_keys, &self.collations) {
                        found = Some(idx);
                        break;
                    }
                }
                found
            };

            if let Some(idx) = match_idx {
                self.probe_entry_idx = idx + 1;
                return Ok(self.buckets[bucket_idx].entries.get(idx));
            }
            Ok(None)
        }
    }

    /// The entry that the last [Self::probe] or [Self::next_match] returned.
    /// The table is in memory: a cursor reads this entry as its row, and such
    /// a table does not spill ([Self::insert_row_in_budget]).
    pub(super) fn current_match(&self) -> Option<&HashEntry> {
        turso_assert!(
            self.spill_state.is_none(),
            "a hash table that gives rows to a cursor does not spill"
        );
        let entry_idx = self.probe_entry_idx.checked_sub(1)?;
        self.buckets
            .get(self.probe_bucket_idx)?
            .entries
            .get(entry_idx)
    }

    /// Get the next matching entry for the current probe keys.
    pub fn next_match(&mut self) -> Result<Option<&HashEntry>> {
        turso_assert!(
            self.state == HashTableState::Probing || self.state == HashTableState::GraceProcessing,
            "Cannot get next match in unexpected state",
            { "state": format!("{:?}", self.state) }
        );

        turso_assert!(self.current_probe_keys.is_some(), "probe keys must be set");
        let Some(probe_keys) = self.current_probe_keys.as_ref() else {
            return Ok(None);
        };
        let hash = match self.current_probe_hash {
            Some(h) => h,
            None => {
                let h = hash_join_key(probe_keys, &self.collations);
                self.current_probe_hash = Some(h);
                h
            }
        };

        if let Some(spill_state) = self.spill_state.as_ref() {
            let partition_idx = self.current_spill_partition_idx;

            turso_assert_eq!(partition_idx, self.partition_index(hash));
            let Some(partition) = spill_state.find_partition(partition_idx) else {
                return Ok(None);
            };
            if partition.buckets.is_empty() {
                return Ok(None);
            }

            let bucket = &partition.buckets[self.probe_bucket_idx];
            // Continue from where we left off
            for idx in self.probe_entry_idx..bucket.entries.len() {
                let entry = &bucket.entries[idx];
                if entry.hash == hash && keys_equal(entry, probe_keys, &self.collations) {
                    self.probe_entry_idx = idx + 1;
                    return Ok(Some(entry));
                }
            }
            Ok(None)
        } else {
            // non-spilled case, seach in main buckets
            let bucket = &self.buckets[self.probe_bucket_idx];
            for idx in self.probe_entry_idx..bucket.entries.len() {
                let entry = &bucket.entries[idx];
                if entry.hash == hash && keys_equal(entry, probe_keys, &self.collations) {
                    // update probe entry index for next call
                    self.probe_entry_idx = idx + 1;
                    return Ok(Some(entry));
                }
            }
            Ok(None)
        }
    }

    /// Mark the current matched entry as "matched" for outer join tracking.
    /// Must be called after a successful probe/next_match.
    pub(super) fn mark_current_matched(&mut self) {
        if !self.track_matched {
            return;
        }
        let entry_idx = self
            .probe_entry_idx
            .checked_sub(1)
            .expect("mark_current_matched called without prior probe match");
        let bucket_idx = self.probe_bucket_idx;
        if let Some(spill_state) = &mut self.spill_state {
            let partition_idx = self.current_spill_partition_idx;
            let partition = spill_state
                .find_partition_mut(partition_idx)
                .expect("spilled partition missing during mark_current_matched");
            partition.matched_bits[bucket_idx][entry_idx] = true;
        } else {
            self.matched_bits[bucket_idx][entry_idx] = true;
        }
    }

    /// Reset all matched_bits to false. Called at the start of each outer-loop
    /// iteration so that marks from a previous iteration don't suppress NULL-fill
    /// rows in the current one.
    fn reset_matched_bits(&mut self) {
        if let Some(spill_state) = self.spill_state.as_mut() {
            for partition in &mut spill_state.partitions {
                for bits in &mut partition.matched_bits {
                    bits.fill(false);
                }
            }
        }
        for bits in &mut self.matched_bits {
            bits.fill(false);
        }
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
        self.current_probe_keys = None;
        self.current_probe_hash = None;
        self.probe_bucket_idx = 0;
        self.probe_entry_idx = 0;
        self.current_spill_partition_idx = 0;
        self.reset_matched_bits();
        self.begin_unmatched_scan();
        self.state = HashTableState::Probing;
    }

    /// Reset the unmatched scan state to the beginning.
    pub(super) fn begin_unmatched_scan(&mut self) {
        self.unmatched_scan_bucket = 0;
        self.unmatched_scan_entry = 0;
        self.unmatched_scan_partition = 0;
    }

    /// Advance to the next unmatched entry in the hash table.
    /// Returns the entry if found, or None when the scan is complete
    /// (or a spilled partition needs loading).
    pub(super) fn next_unmatched(&mut self) -> Option<&HashEntry> {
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
        self.next_unmatched_main_buckets()
    }

    fn next_unmatched_main_buckets(&mut self) -> Option<&HashEntry> {
        while self.unmatched_scan_bucket < self.buckets.len() {
            let bucket = &self.buckets[self.unmatched_scan_bucket];
            let matched = &self.matched_bits[self.unmatched_scan_bucket];
            while self.unmatched_scan_entry < bucket.entries.len() {
                let idx = self.unmatched_scan_entry;
                self.unmatched_scan_entry += 1;
                if !matched[idx] {
                    return Some(&bucket.entries[idx]);
                }
            }
            self.unmatched_scan_bucket += 1;
            self.unmatched_scan_entry = 0;
        }
        None
    }

    /// Advance to the next unmatched entry across spilled partitions.
    /// Returns None when a partition needs loading (caller must load and retry).
    fn next_unmatched_spilled(&mut self) -> Option<&HashEntry> {
        let spill_state = self.spill_state.as_ref()?;
        while self.unmatched_scan_partition < spill_state.partitions.len() {
            let partition = &spill_state.partitions[self.unmatched_scan_partition];
            if !partition.is_loaded() {
                // Partition not loaded yet — caller needs to load it.
                // Return None to signal we need I/O; caller will re-enter.
                return None;
            }
            while self.unmatched_scan_bucket < partition.buckets.len() {
                let bucket = &partition.buckets[self.unmatched_scan_bucket];
                let matched = &partition.matched_bits[self.unmatched_scan_bucket];
                while self.unmatched_scan_entry < bucket.entries.len() {
                    let idx = self.unmatched_scan_entry;
                    self.unmatched_scan_entry += 1;
                    if !matched[idx] {
                        return Some(&bucket.entries[idx]);
                    }
                }
                self.unmatched_scan_bucket += 1;
                self.unmatched_scan_entry = 0;
            }
            self.unmatched_scan_partition += 1;
            self.unmatched_scan_bucket = 0;
            self.unmatched_scan_entry = 0;
        }
        None
    }

    /// Scan unmatched rows from partitions that stayed resident in memory after spilling.
    /// These partitions have no disk chunks, so grace never revisits them.
    fn next_unmatched_spilled_in_memory_only(&mut self) -> Option<&HashEntry> {
        let spill_state = self.spill_state.as_ref()?;
        while self.unmatched_scan_partition < spill_state.partitions.len() {
            let partition = &spill_state.partitions[self.unmatched_scan_partition];
            if !partition.chunks.is_empty() {
                self.unmatched_scan_partition += 1;
                self.unmatched_scan_bucket = 0;
                self.unmatched_scan_entry = 0;
                continue;
            }

            turso_assert!(
                partition.is_loaded(),
                "in-memory partition unexpectedly unavailable during unmatched scan",
                { "partition_idx": partition.partition_idx }
            );

            while self.unmatched_scan_bucket < partition.buckets.len() {
                let bucket = &partition.buckets[self.unmatched_scan_bucket];
                let matched = &partition.matched_bits[self.unmatched_scan_bucket];
                while self.unmatched_scan_entry < bucket.entries.len() {
                    let idx = self.unmatched_scan_entry;
                    self.unmatched_scan_entry += 1;
                    if !matched[idx] {
                        return Some(&bucket.entries[idx]);
                    }
                }
                self.unmatched_scan_bucket += 1;
                self.unmatched_scan_entry = 0;
            }

            self.unmatched_scan_partition += 1;
            self.unmatched_scan_bucket = 0;
            self.unmatched_scan_entry = 0;
        }
        None
    }

    /// Scan unmatched entries only for the active grace partition.
    /// Grace unmatched emission happens partition-by-partition before eviction, so
    /// scanning any other loaded partition can duplicate or suppress rows.
    fn next_unmatched_current_grace_partition(&mut self) -> Option<&HashEntry> {
        let partition_idx = self.grace_state.as_ref()?.current_partition_idx()?;
        let spill_state = self.spill_state.as_ref()?;
        let partition = spill_state
            .find_partition(partition_idx)
            .expect("current grace partition missing from spill state");

        if !partition.is_loaded() {
            return None;
        }

        while self.unmatched_scan_bucket < partition.buckets.len() {
            let bucket = &partition.buckets[self.unmatched_scan_bucket];
            let matched = &partition.matched_bits[self.unmatched_scan_bucket];
            while self.unmatched_scan_entry < bucket.entries.len() {
                let idx = self.unmatched_scan_entry;
                self.unmatched_scan_entry += 1;
                if !matched[idx] {
                    return Some(&bucket.entries[idx]);
                }
            }
            self.unmatched_scan_bucket += 1;
            self.unmatched_scan_entry = 0;
        }
        None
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
                                let total_entries = spilled.total_num_entries();
                                let bucket_count = total_entries.next_power_of_two().max(64);
                                spilled.buckets =
                                    (0..bucket_count).map(|_| HashBucket::new()).try_collect()?;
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

    /// Parse entries from the current chunk buffer into buckets for a partition.
    fn parse_partition_chunk(
        &mut self,
        partition_idx: usize,
        mut metrics: Option<&mut HashJoinMetrics>,
    ) -> Result<ParseChunkResult> {
        let num_keys = self.num_keys;
        let (has_more_chunks, resident_mem) = {
            let spill_state = self.spill_state.as_mut().expect("spill state must exist");
            let partition = spill_state
                .find_partition_mut(partition_idx)
                .expect("partition must exist for parsing");

            let data_len = partition.buffer_len();
            if let Some(metrics) = metrics.as_mut() {
                metrics.load_bytes_read = metrics.load_bytes_read.saturating_add(data_len as u64);
            }

            // The read of this chunk is complete, so no completion writes to
            // the read buffer before the next read. The chunk is parsed where
            // it is, without a copy, and the empty buffer goes back at the end.
            let mut chunk = std::mem::replace(&mut *partition.read_buffer.write(), vec![]);
            let combined;
            let parse_buf: &[u8] = if partition.partial_entry.is_empty() {
                &chunk[..data_len]
            } else {
                let data = &chunk[..data_len];
                let mut buf =
                    Vec::try_with_capacity_ext(partition.partial_entry.len() + data.len())?;
                buf.extend_from_slice(&partition.partial_entry);
                buf.extend_from_slice(data);
                combined = buf;
                &combined
            };

            partition.partial_entry.clear();
            partition.buffer_len.store(0, atomic::Ordering::Release);
            partition.io_state.set(SpillIOState::None);

            let mut offset = 0;
            while offset < parse_buf.len() {
                let Some((entry_len, varint_size)) = read_varint_partial(&parse_buf[offset..])?
                else {
                    partition
                        .partial_entry
                        .try_reserve(parse_buf.len() - offset)?;
                    partition
                        .partial_entry
                        .extend_from_slice(&parse_buf[offset..]);
                    break;
                };

                let total_needed = varint_size + entry_len as usize;
                if offset + total_needed > parse_buf.len() {
                    partition
                        .partial_entry
                        .try_reserve(parse_buf.len() - offset)?;
                    partition
                        .partial_entry
                        .extend_from_slice(&parse_buf[offset..]);
                    break;
                }

                let start = offset + varint_size;
                let end = start + entry_len as usize;
                let (entry, consumed) = HashEntry::deserialize(&parse_buf[start..end], num_keys)?;
                turso_assert!(
                    consumed == entry_len as usize,
                    "expected to consume entire entry"
                );

                let bucket_idx = (entry.hash as usize) % partition.buckets.len();
                partition.buckets[bucket_idx].insert(entry)?;
                partition.parsed_entries += 1;
                offset += total_needed;
            }
            chunk.clear();
            *partition.read_buffer.write() = chunk;

            partition.current_chunk_idx += 1;

            if partition.has_more_chunks() {
                (true, 0)
            } else {
                if unlikely(!partition.partial_entry.is_empty()) {
                    return Err(LimboError::Corrupt("HashEntry: truncated entry".into()));
                }
                let total_num_entries = partition.total_num_entries();
                turso_assert!(
                    partition.parsed_entries == total_num_entries,
                    "parsed entry count mismatch"
                );
                if self.track_matched && partition.matched_bits.is_empty() {
                    // Only initialize matched_bits on the first load. On subsequent
                    // reloads (after eviction), the existing bits are preserved so that
                    // probe marks set during earlier passes are not lost.
                    partition.matched_bits = partition
                        .buckets
                        .iter()
                        .map(|b| vec![false; b.entries.len()])
                        .try_collect()?;
                }
                partition.state = PartitionState::Loaded;
                // `record_partition_resident` is the only place that sets `resident_mem`.
                let resident_mem = Self::partition_bucket_mem(&partition.buckets);
                // Release staging buffer to free memory now that buckets are built.
                partition.buffer_len.store(0, atomic::Ordering::SeqCst);
                partition.read_buffer.write().clear();
                (false, resident_mem)
            }
        };

        if has_more_chunks {
            Ok(ParseChunkResult::MoreChunks)
        } else {
            Ok(ParseChunkResult::Done { resident_mem })
        }
    }

    /// Probe a specific partition with the given keys. The partition must be loaded first via `load_spilled_partition`.
    /// VDBE *must* call load_spilled_partition(partition_idx) and get IOResult::Done before calling probe.
    /// Returns None immediately if any probe key is NULL since NULL != NULL in SQL.
    #[turso_macros::spec(requires: has_null_key(probe_keys)
        || self.spill_state.as_ref()
            .and_then(|s| s.find_partition(partition_idx))
            .is_none_or(|p| p.is_loaded()))]
    pub fn probe_partition(
        &mut self,
        partition_idx: usize,
        probe_keys: &[Value],
        metrics: Option<&mut HashJoinMetrics>,
    ) -> Result<Option<&HashEntry>> {
        // Skip probing if any key is NULL - NULL can never match anything in SQL
        if has_null_key(probe_keys) {
            self.current_probe_keys = Some(probe_keys.iter().cloned().try_collect()?);
            self.current_probe_hash = None;
            return Ok(None);
        }

        let hash = hash_join_key(probe_keys, &self.collations);

        // Store probe keys for subsequent next_match calls
        self.current_probe_keys = Some(probe_keys.iter().cloned().try_collect()?);
        self.current_probe_hash = Some(hash);

        self.record_probe_call(metrics);
        self.touch_partition_lru(partition_idx);
        let Some(spill_state) = self.spill_state.as_ref() else {
            return Ok(None);
        };
        let Some(partition) = spill_state.find_partition(partition_idx) else {
            return Ok(None);
        };

        if !partition.is_loaded() || partition.buckets.is_empty() {
            return Ok(None);
        }

        let bucket_idx = (hash as usize) % partition.buckets.len();
        let bucket = &partition.buckets[bucket_idx];

        self.probe_bucket_idx = bucket_idx;
        self.current_spill_partition_idx = partition_idx;

        for (idx, entry) in bucket.entries.iter().enumerate() {
            if entry.hash == hash && keys_equal(entry, probe_keys, &self.collations) {
                self.probe_entry_idx = idx + 1;
                return Ok(Some(entry));
            }
        }
        Ok(None)
    }

    /// Get the partition index for a given probe key hash.
    pub fn partition_for_keys(&self, probe_keys: &[Value]) -> Result<usize> {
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

    /// Approximate memory used by a partition's buckets.
    fn partition_bucket_mem(buckets: &[HashBucket]) -> usize {
        buckets.iter().map(|b| b.size_bytes()).sum()
    }

    /// Touch a resident spilled partition for LRU ordering without changing its
    /// accounted memory.
    fn touch_partition_lru(&self, partition_idx: usize) {
        let mut lru = self.loaded_partitions_lru.borrow_mut();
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
    /// Called from op_hash_probe when `probe_rowid_reg` is Some and the
    /// partition is OnDisk.
    pub(super) fn buffer_probe_row(
        &mut self,
        key_values: &[Value],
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

        let hash = hash_join_key(key_values, &self.collations);
        let partition_idx = partitioning.index(hash);

        let (encoded_size, entry_size) = entry_sizes(key_values, &[]);
        let entry = HashEntry::new(hash, key_values, &[], probe_rowid, encoded_size)?;

        let probe_state = self
            .probe_spill_state
            .as_mut()
            .expect("probe spill state just initialized");

        probe_state.spill.partition_buffers[partition_idx].insert(entry, entry_size)?;
        probe_state.mem_used += entry_size;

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
            .max_by_key(|(_, p)| p.mem_used)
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
        let num_keys = self.num_keys;
        let probe_state = self
            .probe_spill_state
            .as_mut()
            .expect("probe spill state must exist");
        let Some((completion, mem_freed)) =
            probe_state
                .spill
                .spill(num_keys, &[partition_idx], |partition| {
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
    pub(super) fn finalize_probe_spill(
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
            probe_entries: vec![],
            probe_entry_cursor: 0,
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
                    grace.probe_entries.clear();
                    grace.probe_entry_cursor = 0;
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

    /// Advance to next probe entry. Returns keys+rowid or None when exhausted.
    pub(super) fn grace_next_probe_entry(&mut self) -> IOResultOr<Option<GraceProbeEntry>> {
        loop {
            let grace = self.grace_state.as_ref().expect("grace state must exist");
            if grace.probe_entry_cursor < grace.probe_entries.len() {
                let entry = &grace.probe_entries[grace.probe_entry_cursor];
                let mut key_values = Vec::try_with_capacity_ext(self.num_keys)?;
                for value in entry.values().take(self.num_keys) {
                    key_values.push(value.to_owned()?);
                }
                let result = GraceProbeEntry {
                    key_values,
                    probe_rowid: entry.rowid,
                };
                let grace = self.grace_state.as_mut().expect("grace state");
                grace.probe_entry_cursor += 1;
                return Ok(IOResult::Done(Some(result)));
            }

            // Current probe entries exhausted, try loading more
            let grace = self.grace_state.as_ref().expect("grace state");
            let partition_idx = match grace.current_partition_idx() {
                Some(idx) => idx,
                None => return Ok(IOResult::Done(None)),
            };
            match self.grace_try_load_next_probe_chunk(partition_idx)? {
                IOResult::Done(true) => continue,
                IOResult::Done(false) => return Ok(IOResult::Done(None)),
                IOResult::IO(io) => return Ok(IOResult::IO(io)),
            }
        }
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
        grace.probe_entries.clear();
        grace.probe_entry_cursor = 0;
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

    /// Load probe entries for a given partition into grace_state.probe_entries.
    /// Loads from in-memory buffers or from the first spill chunk.
    fn grace_load_probe_entries(&mut self, partition_idx: usize) -> IOResultOr<()> {
        {
            let grace = self.grace_state.as_mut().expect("grace state");
            grace.probe_entries.clear();
            grace.probe_entry_cursor = 0;
        }

        let Some(probe_state) = self.probe_spill_state.as_ref() else {
            return Ok(IOResult::Done(()));
        };

        // First: check if there are in-memory entries for this partition
        let buffer = &probe_state.spill.partition_buffers[partition_idx];
        if !buffer.is_empty() {
            let grace = self.grace_state.as_mut().expect("grace state");
            grace.probe_entries.clone_from(&buffer.entries);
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

    /// Load the next probe spill chunk into grace_state.probe_entries.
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
        let num_keys = self.num_keys;
        let entries = {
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

            let data_guard = partition.read_buffer.read();
            let data = &data_guard[..data_len];
            let mut entries = Vec::try_with_capacity_ext(expected_entries)?;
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
                let (entry, _consumed) = HashEntry::deserialize(&data[start..end], num_keys)?;
                entries.try_push(entry)?;
                offset += total_needed;
            }
            drop(data_guard);

            if unlikely(entries.len() != expected_entries) {
                return Err(LimboError::InternalError(format!(
                    "grace probe spill chunk entry count mismatch: expected {expected_entries}, got {}",
                    entries.len()
                )));
            }

            partition.buffer_len.store(0, atomic::Ordering::Release);
            partition.read_buffer.write().clear();
            partition.io_state.set(SpillIOState::None);
            partition.current_chunk_idx += 1;
            entries
        };

        let grace = self.grace_state.as_mut().expect("grace state");
        grace.probe_entries = entries;
        grace.probe_entry_cursor = 0;
        Ok(!grace.probe_entries.is_empty())
    }

    /// Returns true if grace processing has any spilled partitions to process.
    pub(super) fn has_grace_partitions(&self) -> bool {
        self.probe_spill_state.is_some()
    }

    /// Close the hash table and free resources.
    pub(super) fn close(&mut self) {
        self.state = HashTableState::Closed;
        self.buckets.clear();
        self.num_entries = 0;
        self.mem_used = 0;
        self.loaded_partitions_lru.borrow_mut().clear();
        let _ = self.spill_state.take();
        self.probe_spill_state = None;
        self.grace_state = None;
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

#[cfg(test)]
mod hashtests {
    use super::*;
    use crate::alloc::vec;
    use crate::io::Buffer;
    use crate::MemoryIO;

    /// An entry with the join `key_values` and the `payload_values`.
    fn entry_with_payload(
        hash: u64,
        key_values: Vec<Value>,
        rowid: i64,
        payload_values: Vec<Value>,
    ) -> HashEntry {
        let (encoded_size, _) = entry_sizes(&key_values, &payload_values);
        HashEntry::new(hash, &key_values, &payload_values, rowid, encoded_size).unwrap()
    }

    impl HashEntry {
        fn key_values(&self, num_keys: usize) -> Vec<Value> {
            to_list(self.values().take(num_keys))
        }

        fn payload_values(&self, num_keys: usize) -> Vec<Value> {
            to_list(self.payload(num_keys))
        }
    }

    fn to_list<'a>(values: impl Iterator<Item = ValueRef<'a>>) -> Vec<Value> {
        values.map(|v| v.to_owned().unwrap()).try_collect().unwrap()
    }

    /// An entry with the join key values `key_values` and no payload.
    fn key_entry(key_values: &[Value]) -> HashEntry {
        let (encoded_size, _) = entry_sizes(key_values, &[]);
        HashEntry::new(0, key_values, &[], 0, encoded_size).unwrap()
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
        assert!(keys_equal(&key_entry(&key1), &key2, &collations));
        assert!(!keys_equal(&key_entry(&key1), &key3, &collations));
    }

    /// The first keys have each pair of types. The second keys show that the
    /// compare of the first keys reads all the bytes of the first key.
    #[test]
    fn test_keys_equal_for_each_pair_of_types() {
        let values = [
            Value::Null,
            Value::from_i64(0),
            Value::from_i64(10),
            Value::from_i64(-10),
            Value::from_i64(i64::MIN),
            Value::from_i64(i64::MAX),
            Value::from_f64(-0.0),
            Value::from_f64(10.0),
            Value::from_f64(10.5),
            Value::from_f64(i64::MAX as f64),
            Value::Text("".into()),
            Value::Text("10".into()),
            Value::Text("a long text".into()),
            Value::from_blob(vec![]),
            Value::from_blob(vec![INT_HASH; 9]),
        ];
        let collations = [CollationSeq::BINARY, CollationSeq::BINARY];
        let (last, other_last) = (Value::from_i64(7), Value::from_i64(8));
        for v1 in &values {
            let entry = key_entry(&[v1.clone(), last.clone()]);
            for v2 in &values {
                let equal = v1.as_ref().cmp(&v2.as_ref()).is_eq();
                let has_null = matches!(v1, Value::Null) || matches!(v2, Value::Null);
                let key = [v2.as_ref(), last.as_ref()];
                assert_eq!(
                    keys_equal(&entry, &key, &collations),
                    equal && !has_null,
                    "{v1:?} {v2:?}"
                );
                assert_eq!(
                    keys_equal_distinct(&entry, &key, &collations),
                    equal,
                    "{v1:?} {v2:?}"
                );
                let key = [v2.as_ref(), other_last.as_ref()];
                assert!(!keys_equal(&entry, &key, &collations));
                assert!(!keys_equal_distinct(&entry, &key, &collations));
            }
        }
    }

    /// The keys of `hash_join_key` and the second keys of `keys_equal` can be
    /// `Value`s or `ValueRef`s, with the same results.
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
            assert!(keys_equal(&key_entry(&values), &values, &collations));
            assert!(keys_equal(&key_entry(&values), &refs, &collations));
        }
    }

    #[test]
    fn test_hash_table_basic() {
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            initial_buckets: 4,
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
        let _ = ht.insert_row(&key1, &[], 100, None).unwrap();

        let key2 = vec![Value::from_i64(2)];
        let _ = ht.insert_row(&key2, &[], 200, None).unwrap();

        let _ = ht.finalize_build(None);
        let mut metrics = HashJoinMetrics::default();

        // Probe for key1
        let result = ht.probe(key1, Some(&mut metrics)).unwrap();
        assert!(result.is_some());
        let entry1 = result.unwrap();
        assert_eq!(entry1.key_values(1)[0].as_ref(), ValueRef::from_i64(1));
        assert_eq!(entry1.rowid, 100);

        // Probe for key2
        let result = ht.probe(key2, Some(&mut metrics)).unwrap();
        assert!(result.is_some());
        let entry2 = result.unwrap();
        assert_eq!(entry2.key_values(1)[0].as_ref(), ValueRef::from_i64(2));
        assert_eq!(entry2.rowid, 200);

        // Probe for non-existent key
        let result = ht
            .probe(vec![Value::from_i64(999)], Some(&mut metrics))
            .unwrap();
        assert!(result.is_none());
        assert_eq!(metrics.probe_calls, 3);
    }

    #[test]
    fn insert_in_budget_refuses_the_row_that_does_not_fit_and_does_not_spill() {
        let io = Arc::new(MemoryIO::new());
        // One entry with an integer key and an integer payload value counts as
        // 32 bytes: 16 for the hash and the rowid, and 8 for each value.
        let config = HashTableConfig {
            initial_buckets: 4,
            mem_budget: 3 * 32,
            num_keys: 1,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            partition_count: None,
        };
        let mut ht = HashTable::new(config, io).unwrap();
        for i in 0..3 {
            let fits = ht
                .insert_row_in_budget(&[Value::from_i64(i)], &[Value::from_i64(10 * i)], i)
                .unwrap();
            assert!(fits, "row {i} fits the budget");
        }
        // A row with a NULL key is not stored, so it always fits.
        assert!(ht
            .insert_row_in_budget(&[Value::Null], &[Value::from_i64(0)], 99)
            .unwrap());
        assert!(!ht
            .insert_row_in_budget(&[Value::from_i64(3)], &[Value::from_i64(30)], 3)
            .unwrap());
        assert!(!ht.has_spilled());
        assert_eq!(ht.num_entries, 3);

        // The rows that fit are in the table, and the refused row is not.
        let _ = ht.finalize_build(None);
        for i in 0..3 {
            let entry = ht.probe(vec![Value::from_i64(i)], None).unwrap().unwrap();
            assert_eq!(entry.rowid, i);
            assert_eq!(entry.payload_values(1), vec![Value::from_i64(10 * i)]);
        }
        assert!(ht.probe(vec![Value::from_i64(3)], None).unwrap().is_none());
    }

    #[test]
    fn test_hash_table_collisions() {
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            initial_buckets: 2, // Small number to force collisions
            mem_budget: 1024 * 1024,
            num_keys: 1,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            partition_count: None,
        };
        let mut ht = HashTable::new(config, io).unwrap();

        // Insert multiple entries (late materialization - only store rowids)
        for i in 0..10 {
            let key = vec![Value::from_i64(i)];
            let _ = ht.insert_row(&key, &[], i * 100, None).unwrap();
        }

        let _ = ht.finalize_build(None);

        // Verify all entries can be found
        for i in 0..10 {
            let result = ht.probe(vec![Value::from_i64(i)], None).unwrap();
            assert!(result.is_some());
            let entry = result.unwrap();
            assert_eq!(entry.key_values(1)[0].as_ref(), ValueRef::from_i64(i));
            assert_eq!(entry.rowid, i * 100);
        }
    }

    #[test]
    fn test_hash_table_duplicate_keys() {
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            initial_buckets: 4,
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
            let _ = ht.insert_row(&key, &[], 1000 + i, None).unwrap();
        }

        let _ = ht.finalize_build(None);

        // Probe should return first match
        let result = ht.probe(key, None).unwrap();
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
    fn test_hash_table_grows_buckets_and_keeps_match_order() {
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            initial_buckets: 64,
            mem_budget: usize::MAX,
            num_keys: 1,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            partition_count: None,
        };
        let mut ht = HashTable::new(config, io).unwrap();

        // Each key has three rows. The rows of a key are inserted far apart,
        // so that the buckets grow between them.
        let num_keys = 6000;
        for round in 0..3 {
            for key in 0..num_keys {
                let rowid = round * num_keys + key;
                let _ = ht
                    .insert_row(&[Value::from_i64(key)], &[], rowid, None)
                    .unwrap();
            }
        }
        assert!(ht.buckets.len() > 64, "the buckets should grow");
        assert!(ht.num_entries <= ht.buckets.len() * MAX_ENTRIES_PER_BUCKET);
        let mut non_empty_buckets = ht.non_empty_buckets.clone();
        non_empty_buckets.sort_unstable();
        let expected_non_empty: Vec<usize> = (0..ht.buckets.len())
            .filter(|&idx| !ht.buckets[idx].is_empty())
            .try_collect()
            .unwrap();
        assert_eq!(non_empty_buckets, expected_non_empty);

        let _ = ht.finalize_build(None);
        for key in 0..num_keys {
            let first = ht.probe(vec![Value::from_i64(key)], None).unwrap();
            let mut rowids = vec![first.expect("key should match").rowid];
            while let Some(entry) = ht.next_match().unwrap() {
                rowids.push(entry.rowid);
            }
            assert_eq!(rowids, vec![key, num_keys + key, 2 * num_keys + key]);
        }
    }

    #[test]
    fn test_hash_table_that_tracks_matches_keeps_its_buckets() {
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            initial_buckets: 4,
            mem_budget: usize::MAX,
            num_keys: 1,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: true,
            partition_count: None,
        };
        let mut ht = HashTable::new(config, io).unwrap();
        for i in 0..(MIN_ENTRIES_TO_GROW as i64 + 100) {
            let _ = ht.insert_row(&[Value::from_i64(i)], &[], i, None).unwrap();
        }
        assert_eq!(ht.buckets.len(), 4);
    }

    #[test]
    fn test_hash_table_distinct_grows_buckets() {
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            initial_buckets: DEFAULT_BUCKETS,
            mem_budget: usize::MAX,
            num_keys: 1,
            collations: vec![CollationSeq::NOCASE],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            partition_count: None,
        };
        let mut ht = HashTable::new(config, io).unwrap();
        let mut insert = |text: String| {
            let key_values = vec![Value::Text(text.into())];
            let key_refs: Vec<ValueRef> =
                key_values.iter().map(|v| v.as_ref()).try_collect().unwrap();
            match ht.insert_distinct(&key_refs, None).unwrap() {
                IOResult::Done(inserted) => inserted,
                IOResult::IO(_) => panic!("an in-memory table does not do I/O"),
            }
        };
        let num_keys = MIN_ENTRIES_TO_GROW + 1000;
        for i in 0..num_keys {
            assert!(insert(format!("key_{i}")));
        }
        for i in 0..num_keys {
            assert!(!insert(format!("KEY_{i}")), "NOCASE duplicate of key_{i}");
        }
        assert!(
            ht.buckets.len() > DEFAULT_BUCKETS,
            "the buckets should grow"
        );
        assert_eq!(ht.num_entries, num_keys);
    }

    #[test]
    fn test_hash_entry_serialization() {
        // Test that entries serialize and deserialize correctly
        let entry = entry_with_payload(
            12345,
            vec![
                Value::from_i64(42),
                Value::Text("hello".to_string().into()),
                Value::Null,
                Value::from_f64(std::f64::consts::PI),
            ],
            100,
            vec![],
        );

        let mut buf = std::vec::Vec::new();
        entry.append_to(4, &mut buf);

        let (deserialized, consumed) = HashEntry::deserialize(&buf, 4).unwrap();
        assert_eq!(consumed, buf.len());
        assert_eq!(deserialized.hash, entry.hash);
        assert_eq!(deserialized.rowid, entry.rowid);
        assert_eq!(deserialized.key_values(4).len(), entry.key_values(4).len());

        for (v1, v2) in deserialized
            .key_values(4)
            .iter()
            .zip(entry.key_values(4).iter())
        {
            match (v1, v2) {
                (Value::Numeric(Numeric::Integer(i1)), Value::Numeric(Numeric::Integer(i2))) => {
                    assert_eq!(i1, i2)
                }
                (Value::Text(t1), Value::Text(t2)) => assert_eq!(t1.as_str(), t2.as_str()),
                (Value::Numeric(Numeric::Float(f1)), Value::Numeric(Numeric::Float(f2))) => {
                    assert!((f64::from(*f1) - f64::from(*f2)).abs() < 1e-10)
                }
                (Value::Null, Value::Null) => {}
                _ => panic!("Value type mismatch"),
            }
        }
    }

    #[test]
    fn test_append_to_matches_serialize() {
        // The spill paths append entries with append_to after other bytes
        let entry = entry_with_payload(
            12345,
            vec![
                Value::from_i64(42),
                Value::Text("hello world".to_string().into()),
                Value::Null,
                Value::from_f64(std::f64::consts::PI),
            ],
            100,
            vec![
                Value::from_slice(&[1, 2, 3, 4, 5]).expect(crate::alloc::ALLOC_ERR_MSG),
                Value::from_i64(-999),
            ],
        );

        let mut serialized = std::vec::Vec::new();
        entry.append_to(4, &mut serialized);
        let size = entry.serialized_size(4);
        assert_eq!(
            size,
            serialized.len(),
            "serialized_size must match actual size"
        );

        let prefix = [0xAB, 0xCD, 0xEF];
        let mut appended = prefix.to_vec();
        appended.reserve_exact(size);
        entry.append_to(4, &mut appended);
        assert_eq!(&appended[..prefix.len()], &prefix);
        assert_eq!(
            &appended[prefix.len()..],
            &serialized[..],
            "append_to must append the bytes of serialize"
        );

        // Verify the output is valid by deserializing
        let (deserialized, consumed) =
            HashEntry::deserialize(&appended[prefix.len()..], 4).unwrap();
        assert_eq!(consumed, size);
        assert_eq!(deserialized.hash, entry.hash);
        assert_eq!(deserialized.rowid, entry.rowid);
        assert_eq!(deserialized.key_values(4).len(), entry.key_values(4).len());
        assert_eq!(
            deserialized.payload_values(4).len(),
            entry.payload_values(4).len()
        );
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
            initial_buckets: 4,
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
            initial_buckets: 4,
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
            initial_buckets: 4,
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
            match ht.insert_row(&key, &[], i, None).unwrap() {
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
            initial_buckets: 4,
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

        let spill_state = SpillState {
            partition_buffers: (0..partitioning.count)
                .map(|_| PartitionBuffer::new())
                .try_collect()
                .unwrap(),
            partitions: vec![partition],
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
            initial_buckets: 4,
            mem_budget: 1024,
            num_keys: 1,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            partition_count: Some(16),
        };
        let mut ht = HashTable::new(config, io.clone()).unwrap();

        let entry = entry_with_payload(1, vec![Value::from_i64(1)], 7, vec![]);
        let mut buf = std::vec::Vec::new();
        entry.append_to(1, &mut buf);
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

        let spill_state = SpillState {
            partition_buffers: (0..partitioning.count)
                .map(|_| PartitionBuffer::new())
                .try_collect()
                .unwrap(),
            partitions: vec![partition],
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
        let key2 = vec![ValueRef::Text(TextRef::new("hello", TextSubtype::Text))];

        // Binary: not equal
        assert!(!keys_equal(
            &key_entry(&key1),
            &key2,
            &[CollationSeq::BINARY]
        ));

        // NOCASE: equal
        assert!(keys_equal(
            &key_entry(&key1),
            &key2,
            &[CollationSeq::NOCASE]
        ));
    }

    #[test]
    fn test_hash_entry_deserialization_truncated() {
        let entry = entry_with_payload(
            123,
            vec![Value::from_i64(1), Value::Text("abc".into())],
            42,
            vec![],
        );

        let mut buf = std::vec::Vec::new();
        entry.append_to(2, &mut buf);

        // Cut off the buffer mid-entry
        let truncated = &buf[..buf.len() - 2];

        let res = HashEntry::deserialize(truncated, 2);
        assert!(
            res.is_err(),
            "truncated buffer should be rejected as corrupt"
        );
    }

    #[test]
    fn test_hash_entry_deserialization_garbage_type_tag() {
        let entry = entry_with_payload(1, vec![Value::from_i64(10)], 7, vec![]);
        let mut buf = std::vec::Vec::new();
        entry.append_to(1, &mut buf);

        // Compute the exact offset of the *first* type tag.
        // Layout: [0..8] hash | [8..16] rowid | varint(num_keys) | type | payload...
        let mut corrupted = buf.clone();

        let mut offset = 16;
        let (_num_keys, varint_len) = read_varint(&corrupted[offset..]).unwrap();
        offset += varint_len;
        corrupted[offset] = 0xFF;

        let res = HashEntry::deserialize(&corrupted, 1);
        assert!(
            res.is_err(),
            "invalid type tag should be rejected as corrupt"
        );
    }

    fn insert_many_force_spill(ht: &mut HashTable, start: i64, count: i64) {
        for i in 0..count {
            let rowid = start + i;
            let key = vec![Value::from_i64(rowid)];
            let _ = ht.insert_row(&key, &[], rowid, None);
        }
    }

    #[test]
    fn test_hash_table_spill_and_load_partition_round_trip() {
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            initial_buckets: 4,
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

    #[test]
    fn test_insert_distinct_finds_keys_spilled_after_partition_load() {
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            initial_buckets: 4,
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
            initial_buckets: 4,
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
            initial_buckets: 4,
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
            initial_buckets: 4,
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
    /// duplicate check of insert_distinct reads only that entry of the buffer.
    #[test]
    fn test_insert_distinct_places_point_to_buffered_keys() {
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            initial_buckets: 4,
            mem_budget: 4 * 1024,
            num_keys: 1,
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
        for (buffer, places) in spill_state
            .partition_buffers
            .iter()
            .zip(&spill_state.distinct_key_places)
        {
            for (index, entry) in buffer.entries.iter().enumerate() {
                let place = places[&entry.hash].get();
                assert!(
                    place == DistinctKeyPlace::InBuffer { index: Some(index) }
                        || place == DistinctKeyPlace::SharedByDifferentKeys,
                    "entry {index} of a buffer has the place {place:?}"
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
    fn test_partition_lru_eviction() {
        let io = Arc::new(MemoryIO::new());
        // tiny mem_budget so only ~1 partition can stay resident
        let config = HashTableConfig {
            initial_buckets: 4,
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
            initial_buckets: 4,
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
            initial_buckets: 4,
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
            match ht.insert_row(&key, &[], 1000 + i, None).unwrap() {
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
            initial_buckets: 4,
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
        let _ = ht.insert_row(&key1, &payload1, 100, None).unwrap();

        let key2 = vec![Value::from_i64(2)];
        let payload2 = vec![
            Value::Text("Bob".into()),
            Value::from_i64(25),
            Value::from_f64(2000.75),
        ];
        let _ = ht.insert_row(&key2, &payload2, 200, None).unwrap();

        let _ = ht.finalize_build(None);

        // Probe and verify payload is returned correctly
        let result = ht.probe(key1, None).unwrap();
        assert!(result.is_some());
        let entry1 = result.unwrap();
        assert_eq!(entry1.rowid, 100);
        assert!(!entry1.payload_values(1).is_empty());
        assert_eq!(entry1.payload_values(1).len(), 3);
        assert_eq!(entry1.payload_values(1)[0], Value::Text("Alice".into()));
        assert_eq!(entry1.payload_values(1)[1], Value::from_i64(30));
        assert_eq!(entry1.payload_values(1)[2], Value::from_f64(1000.50));

        let result = ht.probe(key2, None).unwrap();
        assert!(result.is_some());
        let entry2 = result.unwrap();
        assert_eq!(entry2.rowid, 200);
        assert!(!entry2.payload_values(1).is_empty());
        assert_eq!(entry2.payload_values(1)[0], Value::Text("Bob".into()));
        assert_eq!(entry2.payload_values(1)[1], Value::from_i64(25));
        assert_eq!(entry2.payload_values(1)[2], Value::from_f64(2000.75));
    }

    #[test]
    fn test_hash_table_payload_with_nulls() {
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            initial_buckets: 4,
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
        let _ = ht.insert_row(&key, &payload, 100, None).unwrap();

        let _ = ht.finalize_build(None);

        let result = ht.probe(key, None).unwrap();
        assert!(result.is_some());
        let entry = result.unwrap();
        assert_eq!(entry.payload_values(1).len(), 3);
        assert_eq!(entry.payload_values(1)[0], Value::Null);
        assert_eq!(entry.payload_values(1)[1], Value::Text("test".into()));
        assert_eq!(entry.payload_values(1)[2], Value::Null);
    }

    #[test]
    fn test_null_keys_are_skipped() {
        // In SQL, NULL = NULL is false (actually NULL which is falsy).
        // Hash joins should skip rows with NULL keys during both insert and probe.
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            initial_buckets: 4,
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
        let _ = ht.insert_row(&null_key, &[], 100, None).unwrap();

        // Insert entry with non-NULL keys
        let valid_key = vec![Value::from_i64(1), Value::from_i64(2)];
        let _ = ht.insert_row(&valid_key, &[], 200, None).unwrap();

        // Insert another entry where second key is NULL
        let null_key2 = vec![Value::from_i64(1), Value::Null];
        let _ = ht.insert_row(&null_key2, &[], 300, None).unwrap();

        let _ = ht.finalize_build(None);

        // Only one entry should be in the table (the one with valid keys)
        assert_eq!(ht.num_entries, 1);

        // Probing with NULL key should return None
        let result = ht.probe(null_key, None).unwrap();
        assert!(result.is_none());

        // Probing with valid key should return the entry
        let result = ht.probe(valid_key, None).unwrap();
        assert!(result.is_some());
        assert_eq!(result.unwrap().rowid, 200);

        // Probing with NULL in second position should also return None
        let result = ht.probe(null_key2, None).unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn test_hash_table_payload_with_blobs() {
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            initial_buckets: 4,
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
        let _ = ht.insert_row(&key, &payload, 100, None).unwrap();

        let _ = ht.finalize_build(None);

        let result = ht.probe(key, None).unwrap();
        assert!(result.is_some());
        let entry = result.unwrap();
        assert_eq!(entry.payload_values(1).len(), 2);
        assert_eq!(
            entry.payload_values(1)[0],
            Value::from_slice(&blob_data).expect(crate::alloc::ALLOC_ERR_MSG)
        );
        assert_eq!(entry.payload_values(1)[1], Value::from_i64(42));
    }

    #[test]
    fn test_hash_table_payload_duplicate_keys() {
        let io = Arc::new(MemoryIO::new());
        let config = HashTableConfig {
            initial_buckets: 4,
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
            .insert_row(
                &key,
                &[Value::Text("first".into()), Value::from_i64(1)],
                100,
                None,
            )
            .unwrap();
        let _ = ht
            .insert_row(
                &key,
                &[Value::Text("second".into()), Value::from_i64(2)],
                200,
                None,
            )
            .unwrap();
        let _ = ht
            .insert_row(
                &key,
                &[Value::Text("third".into()), Value::from_i64(3)],
                300,
                None,
            )
            .unwrap();

        let _ = ht.finalize_build(None);

        // First probe should return first match
        let result = ht.probe(key, None).unwrap();
        assert!(result.is_some());
        let entry1 = result.unwrap();
        assert_eq!(entry1.rowid, 100);
        assert_eq!(entry1.payload_values(1)[0], Value::Text("first".into()));
        assert_eq!(entry1.payload_values(1)[1], Value::from_i64(1));

        // next_match should return subsequent matches with their payloads
        let entry2 = ht.next_match().unwrap().unwrap();
        assert_eq!(entry2.rowid, 200);
        assert_eq!(entry2.payload_values(1)[0], Value::Text("second".into()));
        assert_eq!(entry2.payload_values(1)[1], Value::from_i64(2));

        let entry3 = ht.next_match().unwrap().unwrap();
        assert_eq!(entry3.rowid, 300);
        assert_eq!(entry3.payload_values(1)[0], Value::Text("third".into()));
        assert_eq!(entry3.payload_values(1)[1], Value::from_i64(3));

        // No more matches
        assert!(ht.next_match().unwrap().is_none());
    }

    #[test]
    fn test_hash_entry_payload_serialization() {
        // Test that payload values survive serialization/deserialization
        let entry = entry_with_payload(
            12345,
            vec![Value::from_i64(1), Value::Text("key".into())],
            100,
            vec![
                Value::Text("payload_text".into()),
                Value::from_i64(999),
                Value::from_f64(std::f64::consts::PI),
                Value::Null,
                Value::from_slice(&[1, 2, 3, 4]).expect(crate::alloc::ALLOC_ERR_MSG),
            ],
        );

        let mut buf = std::vec::Vec::new();
        entry.append_to(2, &mut buf);

        let (deserialized, bytes_consumed) = HashEntry::deserialize(&buf, 2).unwrap();
        assert_eq!(bytes_consumed, buf.len());

        // Verify key values
        assert_eq!(deserialized.hash, entry.hash);
        assert_eq!(deserialized.rowid, entry.rowid);
        assert_eq!(deserialized.key_values(2).len(), 2);
        assert_eq!(deserialized.key_values(2)[0], Value::from_i64(1));
        assert_eq!(deserialized.key_values(2)[1], Value::Text("key".into()));

        // Verify payload values
        assert_eq!(deserialized.payload_values(2).len(), 5);
        assert_eq!(
            deserialized.payload_values(2)[0],
            Value::Text("payload_text".into())
        );
        assert_eq!(deserialized.payload_values(2)[1], Value::from_i64(999));
        assert_eq!(
            deserialized.payload_values(2)[2],
            Value::from_f64(std::f64::consts::PI)
        );
        assert_eq!(deserialized.payload_values(2)[3], Value::Null);
        assert_eq!(
            deserialized.payload_values(2)[4],
            Value::from_slice(&[1, 2, 3, 4]).expect(crate::alloc::ALLOC_ERR_MSG)
        );
    }

    #[test]
    fn test_hash_entry_empty_payload() {
        // Test that entries without payload work correctly
        let entry = entry_with_payload(12345, vec![Value::from_i64(1)], 100, vec![]);

        assert!(entry.payload_values(1).is_empty());
        assert!(entry.payload_values(1).is_empty());

        // Serialization should still work
        let mut buf = std::vec::Vec::new();
        entry.append_to(1, &mut buf);

        let (deserialized, _) = HashEntry::deserialize(&buf, 1).unwrap();
        assert!(deserialized.payload_values(1).is_empty());
        assert!(deserialized.payload_values(1).is_empty());
        assert_eq!(deserialized.rowid, 100);
    }

    #[test]
    fn test_hash_entry_size_includes_payload() {
        let entry_no_payload = entry_with_payload(12345, vec![Value::from_i64(1)], 100, vec![]);

        let entry_with_payload = entry_with_payload(
            12345,
            vec![Value::from_i64(1)],
            100,
            vec![
                Value::Text("a]long payload string".into()),
                Value::from_i64(42),
            ],
        );

        // Entry with payload should have larger size
        assert!(entry_with_payload.size_bytes() > entry_no_payload.size_bytes());
    }

    // ── Grace hash join tests ──────────────────────────────────────

    /// Helper: build a spilled hash table with given keys and payloads
    fn make_spilled_ht_with_payload(
        io: Arc<dyn IO>,
        build_keys: &[(i64, Vec<Value>)], // (rowid, key_values)
        payload: bool,
    ) -> HashTable {
        let config = HashTableConfig {
            initial_buckets: 4,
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
            let _ = ht.insert_row(keys, &payload_values, *rowid, None);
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
                let key_values = entry.key_values;
                let probe_rowid = entry.probe_rowid;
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
            initial_buckets: 4,
            mem_budget: 1024 * 1024,
            num_keys: 1,
            collations: vec![CollationSeq::BINARY],
            temp_store: crate::TempStore::Default,
            track_matched: false,
            ..Default::default()
        };
        let mut ht = HashTable::new(config, io).unwrap();
        for i in 0..10 {
            let _ = ht.insert_row(&[Value::from_i64(i)], &[], i, None);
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
        let num_keys = ht.num_keys();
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
                let key_values = entry.key_values;
                let partition_idx = ht.partition_for_keys(&key_values).unwrap();
                if let Some(build_entry) = ht
                    .probe_partition(partition_idx, &key_values, None)
                    .unwrap()
                {
                    // Check payload was correctly round-tripped
                    let expected_payload = format!("payload_{}", build_entry.rowid);
                    assert_eq!(build_entry.payload_values(num_keys).len(), 1);
                    match &build_entry.payload_values(num_keys)[0] {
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
            initial_buckets: 4,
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
            let _ = ht.insert_row(&key, &[], i, None);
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
            let partition_idx = ht.partition_for_keys(&entry.key_values).unwrap();
            if ht
                .probe_partition(partition_idx, &entry.key_values, None)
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
            initial_buckets: 4,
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
                .insert_row(&[Value::from_i64(next_rowid)], &[], next_rowid, None)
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
                .insert_row(&[Value::from_i64(hot_key)], &[], next_rowid, None)
                .unwrap();
            next_rowid += 1;
        }
        for _ in 0..6 {
            let _ = ht
                .insert_row(&[Value::from_i64(cold_key)], &[], next_rowid, None)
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
                    partition
                        .buckets
                        .iter()
                        .flat_map(|bucket| bucket.entries.iter().map(|entry| entry.rowid))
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
            num_keys: 1,
            collations: vec![CollationSeq::BINARY],
            ..Default::default()
        };
        let mut join = HashTable::new(config.clone(), Arc::new(MemoryIO::new())).unwrap();
        let mut distinct = HashTable::new(config, Arc::new(MemoryIO::new())).unwrap();
        let canonical = Value::from_f64(f64::NAN);
        let _ = join.insert_row(&[canonical.clone()], &[], 7, None).unwrap();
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
                join.probe(vec![value.clone()], None)
                    .unwrap()
                    .unwrap()
                    .rowid,
                7
            );
            let inserted = distinct
                .insert_distinct(&[value.as_value_ref()], None)
                .unwrap();
            assert!(matches!(inserted, IOResult::Done(v) if v == (index == 0)));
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
                    initial_buckets: 64,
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
                while let IOResult::IO(_) = ht.insert_row(&keys, &payload, rowid, None).unwrap() {}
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
                            if keys_equal(&key_entry(bkeys), &probe_keys, collations) {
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
                    initial_buckets: 64,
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
                    let key_refs: smallvec::SmallVec<[ValueRef; 4]> =
                        key_values.iter().map(Value::as_ref).collect();
                    let actual = loop {
                        if let IOResult::Done(inserted) =
                            ht.insert_distinct(&key_refs, None).unwrap()
                        {
                            break inserted;
                        }
                    };
                    let already_seen = oracle_seen
                        .iter()
                        .any(|seen| keys_equal_distinct(&key_entry(seen), &key_refs, collations));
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
            initial_buckets: 64,
            mem_budget: 1024,
            num_keys: 1,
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
            let payload = [Value::Text(payload.into())];
            let key = [key];
            while let IOResult::IO(_) = ht.insert_row(&key, &payload, rowid, None).unwrap() {
                yields += 1;
                io.step().unwrap();
            }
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
            let num_keys = ht.num_keys();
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
                            entry.payload_values(num_keys)[0],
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
                    if let IOResult::IO(_) = ht
                        .buffer_probe_row(&[pkey.try_clone().unwrap()], probe_idx as i64, None)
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
                        let Some(probe) =
                            step_until_done(&io, &mut yields, || ht.grace_next_probe_entry())
                        else {
                            break;
                        };
                        let pidx = ht.partition_for_keys(&probe.key_values).unwrap();
                        if let Some(entry) =
                            ht.probe_partition(pidx, &probe.key_values, None).unwrap()
                        {
                            assert_eq!(
                                entry.payload_values(num_keys)[0],
                                Value::Text(build_rows[entry.rowid as usize].2.clone().into())
                            );
                            matched_pairs.push((entry.rowid, probe.probe_rowid as usize));
                            matched_build.insert(entry.rowid);
                            ht.mark_current_matched();
                            while let Some(next) = ht.next_match().unwrap() {
                                matched_pairs.push((next.rowid, probe.probe_rowid as usize));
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
            let key_refs = [key.as_ref()];
            let inserted = step_until_done(&io, &mut distinct_yields, || {
                distinct_ht.insert_distinct(&key_refs, None)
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
        let num_keys = ht.num_keys();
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
                        entry.payload_values(num_keys),
                        vec![Value::from_i64(entry.rowid * 3)]
                    );
                }
                rowids.push(entry.rowid);
                ht.mark_current_matched();
                while let Some(next) = ht.next_match().unwrap() {
                    if with_payload {
                        assert_eq!(
                            next.payload_values(num_keys),
                            vec![Value::from_i64(next.rowid * 3)]
                        );
                    }
                    rowids.push(next.rowid);
                    ht.mark_current_matched();
                }
            }
        } else {
            let owned_keys: Vec<Value> = probe_keys
                .iter()
                .map(|v| v.try_clone().unwrap())
                .try_collect()
                .unwrap();
            if let Some(entry) = ht.probe(owned_keys, None).unwrap() {
                if with_payload {
                    assert_eq!(
                        entry.payload_values(num_keys),
                        vec![Value::from_i64(entry.rowid * 3)]
                    );
                }
                rowids.push(entry.rowid);
                ht.mark_current_matched();
                while let Some(next) = ht.next_match().unwrap() {
                    if with_payload {
                        assert_eq!(
                            next.payload_values(num_keys),
                            vec![Value::from_i64(next.rowid * 3)]
                        );
                    }
                    rowids.push(next.rowid);
                    ht.mark_current_matched();
                }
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
}
