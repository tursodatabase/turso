use crate::ast::SortOrder;
use crate::types::IOResultOr;
use crate::{turso_assert, turso_assert_eq};
use branches::mark_unlikely;

use crate::sync::RwLock;
use crate::sync::{atomic, Arc};
use bumpalo::Bump;
use smallvec::SmallVec;
use std::alloc::Layout;
use std::cell::RefCell;
use std::cmp::{Eq, Ord, Ordering, PartialEq, PartialOrd, Reverse};
use std::ptr::NonNull;
use std::rc::Rc;

use crate::alloc::vec;
use crate::alloc::*;
use crate::io::TempFile;
#[cfg(anodized_panic)]
use crate::types::compare_immutable_iter;
use crate::types::{cmp_in_column, try_cmp_in_column, IOCompletions, ValueIterator};
use crate::{
    error::LimboError,
    io::{start_in_group, Buffer, Completion, CompletionGroup, File, IO},
    storage::sqlite3_ondisk::{read_varint, try_read_integer, varint_len, write_varint},
    translate::collate::CollationSeq,
    types::{IOResult, ImmutableRecord, KeyInfo, RecordBuf, TextRef, TextSubtype, ValueRef},
    Result,
};
use crate::{io_yield_one, return_if_io, CompletionError};

/// Bit position of the 3-bit class rank in a normalized key.
const NORM_CLASS_SHIFT: u32 = 61;

/// Order-preserving 64-bit prefix of the first sort-key column.
///
/// Layout: 3-bit class rank | 61-bit payload. Class ranks follow the SQL type
/// ordering (NULL < numeric < text < blob), with NULL remapped above blob when
/// the effective NULLS placement requires it. The whole key is bit-inverted for
/// DESC so a plain `u64` comparison applies the sort direction.
///
/// Invariant: `norm < other_norm` implies the full key comparison orders this
/// record first, so the sort comparator only falls back to the full (collation
/// aware) comparison when two normalized keys are equal. The
/// returned `decisive` flag is true when equal normalized keys additionally
/// prove the full keys are equal, letting the comparator skip the fallback.
fn normalized_first_key(
    first_value: Option<&ValueRef<'_>>,
    key_len: usize,
    key_info: &[KeyInfo],
) -> (u64, bool) {
    use crate::numeric::Numeric;
    let (Some(value), Some(key)) = (first_value, key_info.first()) else {
        return (0, false);
    };
    if !matches!(key.collation, CollationSeq::Text(_)) {
        // A type's order: the normalized key cannot mirror it.
        return (0, false);
    }
    let (norm, mut decisive) = match value {
        ValueRef::Null => {
            // Rank NULL above blobs when it must sort after non-NULL values in
            // the pre-inversion key space. With `nulls_order` unset the natural
            // rank is correct for ASC, and the DESC bit inversion below moves
            // NULL last, matching the reversed comparison.
            let rank_high = match (key.nulls_order, key.sort_order) {
                (None, _) => false,
                (Some(crate::ast::NullsOrder::First), SortOrder::Asc) => false,
                (Some(crate::ast::NullsOrder::First), SortOrder::Desc) => true,
                (Some(crate::ast::NullsOrder::Last), SortOrder::Asc) => true,
                (Some(crate::ast::NullsOrder::Last), SortOrder::Desc) => false,
            };
            (
                if rank_high {
                    4u64 << NORM_CLASS_SHIFT
                } else {
                    0
                },
                true,
            )
        }
        ValueRef::Numeric(n) => {
            // Map both integers and floats through the monotone f64 encoding so
            // cross-type comparisons stay ordered (rounding to nearest is
            // monotone). Equal-after-truncation pairs fall back to the exact
            // comparison; `decisive` only covers integers whose f64 form is
            // exact and injective after dropping the low 3 mantissa bits.
            let (f, exact) = match n {
                Numeric::Integer(i) => (*i as f64, i.unsigned_abs() < (1u64 << 49)),
                Numeric::Float(f) => (f64::from(*f), false),
            };
            // Equality treats all NaNs alike. Their sign and payload must not
            // change the prefix or bypass a secondary-column comparison.
            let bits = crate::Double::new(f).canonical_bits();
            let monotone = if bits >> 63 == 1 {
                !bits
            } else {
                bits | (1u64 << 63)
            };
            ((1u64 << NORM_CLASS_SHIFT) | (monotone >> 3), exact)
        }
        ValueRef::Text(t) => {
            if key.collation != CollationSeq::BINARY {
                // Non-binary collation: constant key, always full comparison.
                (2u64 << NORM_CLASS_SHIFT, false)
            } else {
                let bytes = t.value.as_bytes();
                (normalized_prefix(2, bytes), bytes.len() <= 7)
            }
        }
        ValueRef::Blob(b) => (normalized_prefix(3, b), b.len() <= 7),
    };
    decisive &= key_len == 1 && key_info.len() == 1;
    (
        if key.sort_order == SortOrder::Desc {
            !norm
        } else {
            norm
        },
        decisive,
    )
}

/// Packs the first 7 bytes (big-endian) and a length capped at 8 into the
/// 61-bit payload. With equal prefixes the capped length orders a string
/// against its zero-padded extension correctly, and ties beyond the prefix
/// (both lengths >= 8) fall back to the full comparison.
fn normalized_prefix(class: u64, bytes: &[u8]) -> u64 {
    let mut prefix = [0u8; 8];
    let n = bytes.len().min(7);
    prefix[..n].copy_from_slice(&bytes[..n]);
    let p56 = u64::from_be_bytes(prefix) >> 8;
    (class << NORM_CLASS_SHIFT) | (p56 << 5) | (bytes.len().min(8) as u64)
}

#[derive(Debug, Clone, Copy)]
enum SortState {
    Start,
    Flush,
    InitHeap,
    Next,
}

#[derive(Debug, Clone, Copy)]
enum InsertState {
    Start,
    Insert,
}

#[derive(Debug, Clone, Copy)]
enum InitChunkHeapState {
    Start,
    PushChunk { chunk_idx: usize },
}

pub struct Sorter {
    /// Arena allocator for records - provides fast bump allocation and bulk deallocation.
    /// All record data (payload bytes, key columns) is stored here for in-memory sorting.
    arena: Bump,
    /// Records allocated in the arena. Sorting moves only their 8-byte pointers,
    /// which prevents high memmove costs during sorting.
    /// SAFETY: These records are valid as long as the arena hasn't been reset.
    records: Vec<ArenaSortableRecord>,
    /// The current record.
    current: Option<ImmutableRecord>,
    /// The number of values in the key.
    key_len: usize,
    keys: Rc<SorterKeys>,
    /// Sorted chunks stored on disk.
    chunks: Vec<SortedChunk>,
    /// The heap of records consumed from the chunks and their corresponding chunk index.
    /// It holds one record for each chunk, so it moves the records by value: a box for each
    /// record would be one more allocation for each row of the merge.
    chunk_heap: BinaryHeap<(Reverse<BoxedSortableRecord>, usize)>,
    /// The maximum size of the in-memory buffer in bytes before the records are flushed to a chunk file.
    max_buffer_size: usize,
    /// The current size of the in-memory buffer in bytes.
    current_buffer_size: usize,
    /// The minimum size of a chunk read buffer in bytes. The actual buffer size can be larger if the largest
    /// record in the buffer is larger than this value.
    min_chunk_read_buffer_size: usize,
    /// The maximum record payload size in the in-memory buffer.
    max_payload_size_in_buffer: usize,
    /// The IO object.
    io: Arc<dyn IO>,
    /// The temporary file for chunks.
    temp_file: Option<TempFile>,
    /// Offset where the next chunk will be placed in the `temp_file`
    next_chunk_offset: usize,
    /// State machine for [Sorter::sort]
    sort_state: SortState,
    /// State machine for [Sorter::insert]
    insert_state: InsertState,
    /// State machine for [Sorter::init_chunk_heap]
    init_chunk_heap_state: InitChunkHeapState,
    /// Pending IO completion along with the chunk index that needs to be retried after IO completes.
    pending_completion: Option<(Completion, usize)>,
    /// Temp storage mode (memory vs file) for spilled data
    temp_store: crate::TempStore,
}

/// The keys of one sorter, shared by the records of its chunk heap.
struct SorterKeys {
    key_info: Vec<KeyInfo>,
    /// True when a key has a typed dialect's order, whose comparison can fail.
    dialect: bool,
    /// The first comparison error while the chunk heap ordered its records. The heap cannot
    /// return an error, so the sorter checks this after each heap change.
    heap_error: RefCell<Option<LimboError>>,
}

impl Sorter {
    pub fn new(
        order: &[SortOrder],
        collations: Vec<CollationSeq>,
        nulls_orders: Vec<Option<crate::ast::NullsOrder>>,
        max_buffer_size_bytes: usize,
        min_chunk_read_buffer_size_bytes: usize,
        io: Arc<dyn IO>,
        temp_store: crate::TempStore,
    ) -> Result<Self> {
        turso_assert_eq!(order.len(), collations.len());
        let key_info = order
            .iter()
            .zip(collations)
            .zip(nulls_orders)
            .map(|((order, collation), nulls)| KeyInfo {
                sort_order: *order,
                collation,
                nulls_order: nulls,
            })
            .try_collect::<Vec<KeyInfo>>()?;
        let dialect = key_info
            .iter()
            .any(|key| matches!(key.collation, CollationSeq::Dialect(_)));
        let this = Self {
            arena: Bump::new(),
            records: vec![],
            current: None,
            key_len: order.len(),
            keys: Rc::new(SorterKeys {
                key_info,
                dialect,
                heap_error: RefCell::new(None),
            }),
            chunks: vec![],
            chunk_heap: TursoAllocExt::new(),
            max_buffer_size: max_buffer_size_bytes,
            current_buffer_size: 0,
            min_chunk_read_buffer_size: min_chunk_read_buffer_size_bytes,
            max_payload_size_in_buffer: 0,
            io,
            temp_file: None,
            next_chunk_offset: 0,
            sort_state: SortState::Start,
            insert_state: InsertState::Start,
            init_chunk_heap_state: InitChunkHeapState::Start,
            pending_completion: None,
            temp_store,
        };
        Ok(this)
    }

    pub const fn is_empty(&self) -> bool {
        self.records.is_empty() && self.chunks.is_empty()
    }

    pub fn key_info(&self) -> &[KeyInfo] {
        &self.keys.key_info
    }

    /// Fails with the comparison error from when the chunk heap ordered its records.
    fn check_heap_comparisons(&self) -> Result<()> {
        match self.keys.dialect.then(|| self.keys.heap_error.take()) {
            Some(Some(error)) => Err(error),
            _ => Ok(()),
        }
    }

    pub(super) const fn has_more(&self) -> bool {
        self.current.is_some()
    }

    // We do the sorting here since this is what is called by the SorterSort instruction
    #[turso_macros::spec(
        captures: (matches!(self.sort_state, SortState::Start) && self.chunks.is_empty())
            .then_some(self.records.len()) as in_memory_rows,
        ensures: |out| !matches!(out, Ok(IOResult::Done(_))) || in_memory_rows.is_none_or(|rows| {
            self.records.len() + usize::from(self.current.is_some()) == rows
                && records_in_order(self.records.iter().rev(), &self.keys.key_info)
        }),
    )]
    pub fn sort(&mut self) -> IOResultOr<()> {
        loop {
            match self.sort_state {
                SortState::Start => {
                    if self.chunks.is_empty() {
                        // Sort ascending then reverse - we pop from end so this gives ascending output.
                        // NOTE: We can't just sort descending because stable sort preserves insertion
                        // order for equal elements, and descending sort doesn't reverse equal elements.
                        //
                        // The list has room for up to two times as many records. No record comes
                        // after the sort starts, so the list gives this room back before the sort
                        // allocates memory for its work.
                        self.records.shrink_to_fit();
                        self.sort_records()?;
                        self.records.reverse();
                        self.sort_state = SortState::Next;
                    } else {
                        self.sort_state = SortState::Flush;
                    }
                }
                SortState::Flush => {
                    self.sort_state = SortState::InitHeap;
                    if let Some(c) = self.flush()? {
                        io_yield_one!(c);
                    }
                }
                SortState::InitHeap => {
                    // Check for write errors before proceeding
                    if self.chunks.iter().any(|chunk| {
                        matches!(*chunk.io_state.read(), SortedChunkIOState::WriteError)
                    }) {
                        return Err(CompletionError::IOError(
                            std::io::ErrorKind::WriteZero,
                            "sorter write",
                        )
                        .into());
                    }
                    turso_assert!(
                        !self.chunks.iter().any(|chunk| {
                            matches!(*chunk.io_state.read(), SortedChunkIOState::WaitingForWrite)
                        }),
                        "chunks should been written"
                    );
                    return_if_io!(self.init_chunk_heap());
                    self.sort_state = SortState::Next;
                }
                SortState::Next => {
                    return_if_io!(self.next());
                    self.sort_state = SortState::Start;
                    return Ok(IOResult::Done(()));
                }
            }
        }
    }

    #[allow(clippy::should_implement_trait)]
    #[turso_macros::spec(
        ensures: |out| !matches!(out, Ok(IOResult::Done(_))) || self.current_precedes_rest(),
    )]
    pub fn next(&mut self) -> IOResultOr<()> {
        if self.chunks.is_empty() {
            match self.records.pop() {
                Some(arena_record) => {
                    // SAFETY: the record is valid - arena hasn't been reset yet.
                    let payload = unsafe { arena_record.payload() };

                    match &mut self.current {
                        Some(record) => {
                            record.invalidate();
                            record.start_serialization(payload)?;
                        }
                        None => {
                            let mut record = ImmutableRecord::new(payload.len())?;
                            record.start_serialization(payload)?;
                            self.current = Some(record);
                        }
                    }

                    if self.records.is_empty() {
                        self.arena.reset();
                    }
                }
                None => self.current = None,
            }
        } else {
            // Serve from sorted chunk files
            return_if_io!(self.next_from_chunk_heap());
        }
        Ok(IOResult::Done(()))
    }

    /// Returns true when no record that the sorter can return after the current record sorts
    /// before it. In memory, this is the next record to pop. In a merge, these are the heads of
    /// the chunks in the heap. Only the specs use this function.
    #[cfg(anodized_panic)]
    fn current_precedes_rest(&self) -> bool {
        let Some(current) = self.current.as_ref() else {
            return true;
        };
        let current = current.get_payload();
        let not_after = |other: &[u8]| {
            let (Ok(a), Ok(b)) = (ValueIterator::new(current), ValueIterator::new(other)) else {
                return true;
            };
            !matches!(
                compare_immutable_iter(a, b, &self.keys.key_info),
                Ok(Ordering::Greater)
            )
        };
        if self.chunks.is_empty() {
            // SAFETY: the arena is reset only when `records` is empty.
            self.records
                .last()
                .is_none_or(|next| not_after(unsafe { next.payload() }))
        } else {
            self.chunk_heap.iter().all(|(head, _)| {
                head.0.deserialization_error.is_some() || not_after(head.0.record.get_payload())
            })
        }
    }

    pub const fn record(&self) -> Option<&ImmutableRecord> {
        self.current.as_ref()
    }

    /// Moves the current record out of the sorter, seeding the next
    /// [Sorter::next] call with `spent`'s allocation. This lets SorterData
    /// transfer records to a register with no allocation or payload copy.
    pub(super) fn take_current(&mut self, spent: RecordBuf) -> Option<ImmutableRecord> {
        let current = self.current.take();
        if current.is_some() {
            self.current = Some(ImmutableRecord::from_buf(spent));
        }
        current
    }

    pub fn insert(&mut self, record: &ImmutableRecord) -> IOResultOr<()> {
        let payload_size = record.get_payload().len();
        loop {
            match self.insert_state {
                InsertState::Start => {
                    self.insert_state = InsertState::Insert;
                    if self.current_buffer_size + payload_size > self.max_buffer_size {
                        if let Some(c) = self.flush()? {
                            if !c.succeeded() {
                                io_yield_one!(c);
                            }
                        }
                        // Check for write errors immediately after flush completes
                        if self.chunks.iter().any(|chunk| {
                            matches!(*chunk.io_state.read(), SortedChunkIOState::WriteError)
                        }) {
                            return Err(CompletionError::IOError(
                                std::io::ErrorKind::WriteZero,
                                "sorter write",
                            )
                            .into());
                        }
                    }
                }
                InsertState::Insert => {
                    let sortable_record = ArenaSortableRecord::new(
                        &self.arena,
                        record,
                        self.key_len,
                        &self.keys.key_info,
                    )?;
                    self.records.try_push(sortable_record)?;
                    self.current_buffer_size += payload_size;
                    self.max_payload_size_in_buffer =
                        self.max_payload_size_in_buffer.max(payload_size);
                    self.insert_state = InsertState::Start;
                    return Ok(IOResult::Done(()));
                }
            }
        }
    }

    fn init_chunk_heap(&mut self) -> IOResultOr<()> {
        match self.init_chunk_heap_state {
            InitChunkHeapState::Start => {
                turso_assert!(self.records.is_empty());
                self.records = vec![];
                self.arena = Bump::new();
                let read_buffer_size = self.max_buffer_size / self.chunks.len();
                self.chunk_heap.try_reserve(self.chunks.len())?;
                for chunk in self.chunks.iter_mut() {
                    chunk.grow_buffer(read_buffer_size)?;
                }
                let mut group = CompletionGroup::new(|_| {});
                for chunk in self.chunks.iter_mut() {
                    if let Err(e) = chunk.read(Some(&mut group)) {
                        tracing::error!("Failed to read chunk: {e}");
                        group.cancel();
                        self.io.drain_completions(group.completions())?;
                        return Err(e.into());
                    }
                }
                self.init_chunk_heap_state = InitChunkHeapState::PushChunk { chunk_idx: 0 };
                let completion = group.build();
                io_yield_one!(completion);
            }
            InitChunkHeapState::PushChunk { mut chunk_idx } => {
                // Make sure all chunks read at least one record into their buffer.
                turso_assert!(
                    !self.chunks.iter().any(|chunk| matches!(
                        *chunk.io_state.read(),
                        SortedChunkIOState::WaitingForRead
                    )),
                    "chunks should have been read"
                );
                while chunk_idx < self.chunks.len() {
                    if let Some(completion) = self.push_to_chunk_heap(chunk_idx, None)? {
                        io_yield_one!(completion);
                    }
                    chunk_idx += 1;
                    self.init_chunk_heap_state = InitChunkHeapState::PushChunk { chunk_idx };
                }
                self.init_chunk_heap_state = InitChunkHeapState::Start;
                Ok(IOResult::Done(()))
            }
        }
    }

    /// Moves the next record of the chunk heap, in sorted order, into `current`. Sets
    /// `current` to None when the chunks have no more records.
    ///
    /// The heap contains at most one record per chunk. When we pop a record, we try to refill
    /// from that chunk, and the refill reuses the buffer of the popped record. If IO is needed,
    /// we store it in `pending_completion` and wait for it on the next call before popping
    /// again - this ensures all non-exhausted chunks have a record in the heap before we
    /// decide which is smallest.
    fn next_from_chunk_heap(&mut self) -> IOResultOr<()> {
        // If there is a pending IO, we must wait for it before popping from the heap,
        // otherwise we might return records out of order.
        while let Some((completion, chunk_idx)) = self.pending_completion.take() {
            if !completion.succeeded() {
                // IO not complete - put it back and yield
                self.pending_completion = Some((completion.clone(), chunk_idx));
                return Ok(IOResult::IO(IOCompletions(completion)));
            }
            // IO completed - push result to heap and retry
            if let Some(c) = self.push_to_chunk_heap(chunk_idx, None)? {
                self.pending_completion = Some((c, chunk_idx));
            }
        }

        // No pending IO - safe to pop from heap
        let Some((Reverse(head), chunk_idx)) = self.chunk_heap.pop() else {
            // Heap empty and no pending IO - sorter exhausted
            self.current = None;
            return Ok(IOResult::Done(()));
        };
        self.check_heap_comparisons()?;
        if let Some(ref error) = head.deserialization_error {
            return Err(error.clone().into());
        }
        // The key values of the head point into the payload of its record, so they go before
        // the record is used again.
        let record = {
            let BoxedSortableRecord { record, .. } = head;
            record
        };
        let spare = match &mut self.current {
            Some(current) => {
                current.invalidate();
                current.start_serialization(record.get_payload())?;
                Some(record)
            }
            None => {
                self.current = Some(record);
                None
            }
        };
        if let Some(c) = self.push_to_chunk_heap(chunk_idx, spare)? {
            self.pending_completion = Some((c, chunk_idx));
        }
        Ok(IOResult::Done(()))
    }

    /// Pushes the next record of chunk `chunk_idx` onto the heap. The record goes into the
    /// buffer of `spare` when it is given, so that it needs no allocation. If the chunk needs
    /// a read first, the read's completion is returned.
    fn push_to_chunk_heap(
        &mut self,
        chunk_idx: usize,
        spare: Option<ImmutableRecord>,
    ) -> Result<Option<Completion>> {
        let chunk = &mut self.chunks[chunk_idx];

        match chunk.next()? {
            ChunkNextResult::Done(Some(range)) => {
                let payload = &chunk.parsed[range];
                let record = match spare {
                    Some(mut record) => {
                        record.invalidate();
                        record.start_serialization(payload)?;
                        record
                    }
                    None => {
                        let mut record = ImmutableRecord::new(payload.len())?;
                        record.start_serialization(payload)?;
                        record
                    }
                };
                self.chunk_heap.try_push((
                    Reverse(BoxedSortableRecord::new(
                        record,
                        self.key_len,
                        self.keys.clone(),
                    )?),
                    chunk_idx,
                ))?;
                self.check_heap_comparisons()?;
                Ok(None)
            }
            ChunkNextResult::Done(None) => Ok(None),
            ChunkNextResult::IO(io) => Ok(Some(io)),
        }
    }

    #[turso_macros::spec(
        captures: [self.chunks.len() as chunks0, self.records.is_empty() as empty0],
        ensures: |out| match out {
            Ok(Some(_)) => self.records.is_empty() && self.chunks.len() == chunks0 + 1,
            Ok(None) => empty0 && self.chunks.len() == chunks0,
            Err(_) => true,
        },
    )]
    fn flush(&mut self) -> Result<Option<Completion>> {
        if self.records.is_empty() {
            // Dummy completion to not complicate logic handling
            return Ok(None);
        }

        self.sort_records()?;

        let chunk_file = match &self.temp_file {
            Some(temp_file) => temp_file.file.clone(),
            None => {
                let temp_file = TempFile::with_temp_store(&self.io, self.temp_store)?;
                let chunk_file = temp_file.file.clone();
                self.temp_file = Some(temp_file);
                chunk_file
            }
        };

        // Make sure the chunk buffer size can fit the largest record and its size varint.
        let chunk_buffer_size = self
            .min_chunk_read_buffer_size
            .max(self.max_payload_size_in_buffer + 9);

        // The size of the chunk: each record and the varint of its size.
        // SAFETY: All records are valid because they are allocated in the arena,
        // and the arena hasn't been reset.
        let chunk_size = self
            .records
            .iter()
            .map(|record| record_size_in_chunk(unsafe { record.payload() }))
            .sum();

        let mut chunk = SortedChunk::new(chunk_file, self.next_chunk_offset, chunk_buffer_size)?;
        let c = chunk.write(&self.records, chunk_size)?;
        self.chunks.try_push(chunk)?;

        self.records.clear();
        // Each chunk of an arena is two times as large as the chunk before it.
        // A reset keeps only the newest chunk, about half of the memory of this
        // run, so a next run as large as this one adds a chunk two times as
        // large: 1.5 times the memory of this run. One chunk as large as this
        // run adds a chunk two times as large as the run when the next run is a
        // little larger. A new arena grows again from a small chunk, so a next
        // run gets about as much memory as it needs, as this run did.
        self.arena = Bump::new();

        self.current_buffer_size = 0;
        self.max_payload_size_in_buffer = 0;
        // increase offset start for next chunk
        self.next_chunk_offset += chunk_size;

        Ok(Some(c))
    }

    /// Sorts the in-memory records by key. The sort is stable, so records
    /// with equal keys keep the order of their inserts.
    #[turso_macros::spec(ensures: |out| {
        out.is_err() || records_in_order(self.records.iter(), &self.keys.key_info)
    })]
    fn sort_records(&mut self) -> Result<()> {
        let key_info: &[KeyInfo] = &self.keys.key_info;
        if self.keys.dialect {
            // A typed comparison can fail, and the standard sort cannot handle that.
            let mut spare = Vec::try_with_capacity_ext(self.records.len())?;
            // SAFETY: All records are valid (arena hasn't been reset).
            return try_merge_sort(&mut self.records, &mut spare, &mut |a, b| unsafe {
                a.try_full_cmp(b, key_info)
            });
        }
        // SAFETY: All records are valid (arena hasn't been reset).
        self.records
            .sort_by(|a, b| unsafe { a.cmp_keys(b, key_info) });
        Ok(())
    }
}

#[derive(Debug, Clone, Copy)]
enum NextState {
    Start,
    Finish,
}

/// A sorted chunk represents a portion of sorted data that has been written to disk
/// during external merge sort. When the in-memory buffer fills up, records are sorted
/// and flushed to a chunk file. During the merge phase, chunks are read back and merged
/// using a heap to produce the final sorted output.
///
/// # Buffer management
///
/// The chunk uses a read buffer (`buffer`) to read data from disk. The buffer
/// has two relevant sizes:
/// - `buffer.len()` (capacity): The total allocated size of the buffer. It is set at
///   creation and can only grow with [SortedChunk::grow_buffer] before the first read.
/// - `buffer_len`: The amount of valid data currently in the buffer (0 to capacity)
///
/// The difference `buffer.len() - buffer_len` is the free space available for reading
/// more data from disk.
///
/// # Reading progress
///
/// - `chunk_size`: Total bytes of this chunk on disk (set when chunk is written)
/// - `total_bytes_read`: Cumulative bytes read from disk so far (0 to chunk_size)
///
/// The difference `chunk_size - total_bytes_read` is the remaining data on disk that
/// hasn't been read yet. When `total_bytes_read == chunk_size`, we've read all data.
///
/// # Record parsing
///
/// Data flows: disk -> buffer -> records -> caller
///
/// 1. `read()` fills `buffer` from disk, updates `total_bytes_read`
/// 2. `next()` parses records from `buffer` into `records` vec, updates `buffer_len`
/// 3. `next()` returns records one at a time from `records`
///
/// Incomplete records at the end of the buffer are kept (buffer compacted) until
/// more data is read to complete them.
struct SortedChunk {
    /// The file containing the chunk data.
    file: Arc<dyn File>,
    /// Byte offset where this chunk starts in the file.
    start_offset: u64,
    /// Total size of this chunk in bytes (set during write, used to detect EOF during read).
    chunk_size: usize,
    /// Buffer for reading data from disk. The capacity (`buffer.len()`) does not change
    /// once reading starts; use `buffer_len` for the amount of valid data.
    buffer: Arc<RwLock<Vec<u8>>>,
    /// Amount of valid (unparsed) data in `buffer`, from index 0 to buffer_len.
    /// This is separate from buffer.len() because we reuse the same allocation.
    buffer_len: Arc<atomic::AtomicUsize>,
    /// Records parsed from the buffer, waiting to be returned by `next()`, as ranges of
    /// `parsed`. Stored in reverse order so we can efficiently pop from the end.
    records: Vec<std::ops::Range<usize>>,
    /// The bytes of the parsed records. A parse copies each complete record of `buffer` here,
    /// so that the buffer has room for the next read. One buffer for all of them replaces an
    /// allocation for each record.
    parsed: Vec<u8>,
    /// Current async IO state (None, WaitingForRead, ReadComplete, ReadEOF, etc).
    io_state: Arc<RwLock<SortedChunkIOState>>,
    /// Cumulative bytes read from disk. When this equals `chunk_size`, we've read everything.
    total_bytes_read: Arc<atomic::AtomicUsize>,
    /// State machine for the `next()` method.
    next_state: NextState,
}

enum ChunkNextResult {
    /// The range of `parsed` with the payload of the next record, or None at the end of the
    /// chunk.
    Done(Option<std::ops::Range<usize>>),
    IO(Completion),
}

impl SortedChunk {
    fn new(file: Arc<dyn File>, start_offset: usize, buffer_size: usize) -> Result<Self> {
        Ok(Self {
            file,
            start_offset: start_offset as u64,
            chunk_size: 0,
            buffer: Arc::new(RwLock::new(try_vec![0; buffer_size]?)),
            buffer_len: Arc::new(atomic::AtomicUsize::new(0)),
            records: vec![],
            parsed: vec![],
            io_state: Arc::new(RwLock::new(SortedChunkIOState::None)),
            total_bytes_read: Arc::new(atomic::AtomicUsize::new(0)),
            next_state: NextState::Start,
        })
    }

    fn buffer_len(&self) -> usize {
        self.buffer_len.load(atomic::Ordering::SeqCst)
    }

    /// Grows the read buffer to `size` bytes, but never past the size of the
    /// chunk. Must be called before the first read.
    fn grow_buffer(&mut self, size: usize) -> Result<()> {
        turso_assert_eq!(self.total_bytes_read.load(atomic::Ordering::SeqCst), 0);
        let size = size.min(self.chunk_size);
        let mut buffer = self.buffer.write();
        if size > buffer.len() {
            let additional = size - buffer.len();
            buffer.try_reserve_exact(additional)?;
            buffer.resize(size, 0);
        }
        Ok(())
    }

    fn set_buffer_len(&self, len: usize) {
        self.buffer_len.store(len, atomic::Ordering::SeqCst);
    }

    /// Returns the next record from this chunk, or None if exhausted.
    ///
    /// May return `ChunkNextResult::IO` if async IO is needed, in which case
    /// the caller should wait for the completion and call `next()` again.
    ///
    /// Internally manages a two-phase state machine:
    /// - `Start`: Parse records from buffer, issue prefetch read if needed
    /// - `Finish`: Return the next parsed record
    fn next(&mut self) -> Result<ChunkNextResult> {
        loop {
            match self.next_state {
                NextState::Start => {
                    let mut buffer_len = self.buffer_len();
                    if self.records.is_empty() && buffer_len == 0 {
                        return Ok(ChunkNextResult::Done(None));
                    }

                    if self.records.is_empty() {
                        let mut buffer_ref = self.buffer.write();
                        let buffer = buffer_ref.as_mut_slice();
                        let mut buffer_offset = 0;
                        // The caller copied the last record that `next` returned, so the
                        // bytes of the earlier parse are not in use.
                        self.parsed.clear();
                        // The records of the buffer are fewer bytes than the buffer.
                        self.parsed.try_reserve(buffer_len)?;
                        while buffer_offset < buffer_len {
                            // Extract records from the buffer until we run out of the buffer or we hit an incomplete record.
                            let (record_size, bytes_read) =
                                match read_varint(&buffer[buffer_offset..buffer_len]) {
                                    Ok((record_size, bytes_read)) => {
                                        (record_size as usize, bytes_read)
                                    }
                                    Err(LimboError::Corrupt(_))
                                        if *self.io_state.read() != SortedChunkIOState::ReadEOF =>
                                    {
                                        // Failed to decode a partial varint.
                                        break;
                                    }
                                    Err(e) => {
                                        return Err(e);
                                    }
                                };
                            if record_size > buffer_len - (buffer_offset + bytes_read) {
                                if *self.io_state.read() == SortedChunkIOState::ReadEOF {
                                    crate::bail_corrupt_error!("Incomplete record");
                                }
                                break;
                            }
                            buffer_offset += bytes_read;

                            let start = self.parsed.len();
                            self.parsed.extend_from_slice(
                                &buffer[buffer_offset..buffer_offset + record_size],
                            );
                            buffer_offset += record_size;

                            self.records.try_push(start..start + record_size)?;
                        }
                        if buffer_offset < buffer_len {
                            buffer.copy_within(buffer_offset..buffer_len, 0);
                            buffer_len -= buffer_offset;
                        } else {
                            buffer_len = 0;
                        }
                        self.set_buffer_len(buffer_len);

                        self.records.reverse();
                    }

                    self.next_state = NextState::Finish;
                    // Prefetch: if down to last record, try to read more data into the buffer.
                    if self.records.len() == 1
                        && *self.io_state.read() != SortedChunkIOState::ReadEOF
                    {
                        if let Some(c) = self.read(None)? {
                            if !c.succeeded() {
                                return Ok(ChunkNextResult::IO(c));
                            }
                        }
                    }
                }
                NextState::Finish => {
                    self.next_state = NextState::Start;
                    return Ok(ChunkNextResult::Done(self.records.pop()));
                }
            }
        }
    }

    /// Issues an async read to fill the buffer with more data from the chunk file.
    ///
    /// Reads up to `min(free_buffer_space, remaining_chunk_bytes)` bytes. Returns `None`
    /// if there's no room in the buffer or no data left to read (no IO issued).
    ///
    /// On completion, appends data to `buffer` and updates `buffer_len` and `total_bytes_read`.
    /// Reads more of the chunk file into the buffer. The read is added to
    /// `group`, when given, before it is submitted.
    fn read(&mut self, group: Option<&mut CompletionGroup>) -> Result<Option<Completion>> {
        let free_buffer_space = self.buffer.read().len() - self.buffer_len();
        let remaining_chunk_bytes =
            self.chunk_size - self.total_bytes_read.load(atomic::Ordering::SeqCst);
        let read_buffer_size = free_buffer_space.min(remaining_chunk_bytes);

        // If there's no room in the buffer or nothing left to read, skip the read.
        if read_buffer_size == 0 {
            if remaining_chunk_bytes == 0 {
                // No more data in the chunk file.
                *self.io_state.write() = SortedChunkIOState::ReadEOF;
            }
            return Ok(None);
        }

        *self.io_state.write() = SortedChunkIOState::WaitingForRead;

        let read_buffer = Buffer::new_temporary(read_buffer_size);
        let read_buffer_ref = Arc::new(read_buffer);

        let chunk_io_state_copy = self.io_state.clone();
        let stored_buffer_copy = self.buffer.clone();
        let stored_buffer_len_copy = self.buffer_len.clone();
        let total_bytes_read_copy = self.total_bytes_read.clone();
        let read_complete = Box::new(move |res: Result<(Arc<Buffer>, i32), CompletionError>| {
            let Ok((buf, bytes_read)) = res else {
                return None;
            };
            let read_buf = buf.as_slice();

            let bytes_read = bytes_read as usize;
            if bytes_read == 0 {
                *chunk_io_state_copy.write() = SortedChunkIOState::ReadEOF;
                return None;
            }
            *chunk_io_state_copy.write() = SortedChunkIOState::ReadComplete;

            let mut stored_buf_ref = stored_buffer_copy.write();
            let stored_buf = stored_buf_ref.as_mut_slice();
            let mut stored_buf_len = stored_buffer_len_copy.load(atomic::Ordering::SeqCst);

            stored_buf[stored_buf_len..stored_buf_len + bytes_read]
                .copy_from_slice(&read_buf[..bytes_read]);
            stored_buf_len += bytes_read;

            stored_buffer_len_copy.store(stored_buf_len, atomic::Ordering::SeqCst);
            total_bytes_read_copy.fetch_add(bytes_read, atomic::Ordering::SeqCst);
            None
        });

        let c = Completion::new_read_boxed(read_buffer_ref, read_complete);
        let offset =
            self.start_offset + self.total_bytes_read.load(atomic::Ordering::SeqCst) as u64;
        let c = start_in_group(group, c, |c| self.file.pread(offset, c))?;
        Ok(Some(c))
    }

    /// Writes `records` to the chunk file in their order. [Sorter::flush]
    /// sorts them before it calls this function.
    #[turso_macros::spec(requires:
        // SAFETY: the caller keeps the arena of `records` alive.
        chunk_size == records.iter()
            .map(|r| record_size_in_chunk(unsafe { r.payload() }))
            .sum::<usize>(),
    )]
    fn write(&mut self, records: &[ArenaSortableRecord], chunk_size: usize) -> Result<Completion> {
        turso_assert_eq!(*self.io_state.read(), SortedChunkIOState::None);
        *self.io_state.write() = SortedChunkIOState::WaitingForWrite;
        self.chunk_size = chunk_size;

        let buffer = Buffer::new_temporary(self.chunk_size);

        let mut buf_pos = 0;
        let buf = buffer.as_mut_slice();
        for record in records.iter() {
            // SAFETY: All records are valid (arena not reset).
            let payload = unsafe { record.payload() };
            // Write the record size varint. `chunk_size` counts its length, so
            // the buffer has room for it.
            buf_pos += write_varint(&mut buf[buf_pos..], payload.len() as u64);
            // Write the record payload.
            buf[buf_pos..buf_pos + payload.len()].copy_from_slice(payload);
            buf_pos += payload.len();
        }

        let buffer_ref = Arc::new(buffer);

        let buffer_ref_copy = buffer_ref.clone();
        let chunk_io_state_copy = self.io_state.clone();
        let write_complete = Box::new(move |res: Result<i32, CompletionError>| {
            let Ok(bytes_written) = res else {
                *chunk_io_state_copy.write() = SortedChunkIOState::WriteError;
                return;
            };
            let buf_len = buffer_ref_copy.len();
            if bytes_written < buf_len as i32 {
                tracing::error!("wrote({bytes_written}) less than expected({buf_len})");
                *chunk_io_state_copy.write() = SortedChunkIOState::WriteError;
            } else {
                *chunk_io_state_copy.write() = SortedChunkIOState::WriteComplete;
            }
        });

        let c = Completion::new_write_boxed(write_complete);
        let c = self.file.pwrite(self.start_offset, buffer_ref, c)?;
        Ok(c)
    }
}

/// The bytes of a record with `payload` in a chunk file: the varint of its
/// size, then its payload.
fn record_size_in_chunk(payload: &[u8]) -> usize {
    varint_len(payload.len() as u64) + payload.len()
}

/// A pointer to a record for in-memory sorting. The record is one block in the
/// arena: a [RecordHeader], a [KeyColumn] for each column of its key, and then its
/// payload. The arena frees the block, so no Drop is needed.
///
/// The sorter keeps this block for each row that it sorts. One block needs no
/// pointers from the header to the key columns and to the payload.
///
/// The methods that read the block are unsafe: the block is valid only until
/// the arena is reset.
#[derive(Clone, Copy)]
struct ArenaSortableRecord {
    block: NonNull<RecordHeader>,
}

struct RecordHeader {
    /// Order-preserving prefix of the first key column; see [normalized_first_key].
    norm_key: u64,
    payload_len: u32,
    /// The number of key columns.
    key_len: u16,
    /// True when equal `norm_key`s prove the full keys are equal.
    norm_decisive: bool,
}

/// The place and the type of the value of a key column in the payload. A comparison
/// decodes the value from these. A `ValueRef` in the block of each record would need
/// three times the space, and most comparisons need only the normalized key.
#[derive(Clone, Copy)]
struct KeyColumn {
    offset: u32,
    serial_type: u32,
}

/// Where the key columns start in the block of an [ArenaSortableRecord].
const KEY_COLUMNS_OFFSET: usize = size_of::<RecordHeader>();
const _: () = assert!(KEY_COLUMNS_OFFSET % align_of::<KeyColumn>() == 0);
const _: () = assert!(align_of::<RecordHeader>() >= align_of::<KeyColumn>());

impl ArenaSortableRecord {
    fn new(
        arena: &Bump,
        record: &ImmutableRecord,
        key_len: usize,
        index_key_info: &[KeyInfo],
    ) -> Result<Self> {
        let payload = record.get_payload();
        // The offsets and the serial types of the key columns also fit in 32 bits then.
        // A serial type is less than two times the payload size and 14.
        let payload_len = i32::try_from(payload.len()).map_err(|_| LimboError::TooBig)? as u32;
        let header_key_len = u16::try_from(key_len).map_err(|_| LimboError::TooBig)?;
        let payload_offset = Self::payload_offset(key_len);
        let layout =
            Layout::from_size_align(payload_offset + payload.len(), align_of::<RecordHeader>())
                .map_err(|_| LimboError::TooBig)?;
        let block = arena.try_alloc_layout(layout)?;

        // SAFETY: the block has `payload.len()` bytes from `payload_offset` on, and nothing
        // else uses the new block.
        unsafe {
            let start = block.add(payload_offset).as_ptr();
            std::ptr::copy_nonoverlapping(payload.as_ptr(), start, payload.len());
        }
        let mut payload_iter = ValueIterator::new(payload)?;
        // SAFETY: the offset is in the block, and is aligned for a `KeyColumn`.
        let key_columns = unsafe { block.add(KEY_COLUMNS_OFFSET) }.cast::<KeyColumn>();
        let mut first_value = None;
        for i in 0..key_len {
            let header = payload_iter.header_section_ref();
            let offset = payload.len() - payload_iter.data_section_ref().len();
            let value = match payload_iter.next() {
                Some(Ok(v)) => v,
                Some(Err(e)) => return Err(e),
                None => crate::bail_corrupt_error!("Not enough columns in record"),
            };
            let (serial_type, _) = read_varint(header)?;
            let column = KeyColumn {
                offset: offset as u32,
                serial_type: serial_type as u32,
            };
            // SAFETY: the block has room for `key_len` columns before the payload.
            unsafe { key_columns.add(i).write(column) };
            first_value.get_or_insert(value);
        }
        let (norm_key, norm_decisive) =
            normalized_first_key(first_value.as_ref(), key_len, index_key_info);
        let block = block.cast::<RecordHeader>();
        // SAFETY: the block starts with room for the header, and is aligned for it.
        unsafe {
            block.write(RecordHeader {
                norm_key,
                payload_len,
                key_len: header_key_len,
                norm_decisive,
            })
        };
        Ok(Self { block })
    }

    /// Where the payload starts in the block of a record with `key_len` key columns.
    #[inline]
    const fn payload_offset(key_len: usize) -> usize {
        KEY_COLUMNS_OFFSET + key_len * size_of::<KeyColumn>()
    }

    /// # Safety
    /// The arena of the record is not reset while the result is in use.
    #[inline]
    unsafe fn header<'a>(self) -> &'a RecordHeader {
        // SAFETY: valid from construction, arena not reset
        unsafe { self.block.as_ref() }
    }

    /// # Safety
    /// The arena of the record is not reset while the result is in use.
    #[inline]
    unsafe fn key_columns<'a>(self) -> &'a [KeyColumn] {
        // SAFETY: valid from construction, arena not reset. `block` is the pointer to the
        // whole block, so it can read the bytes after the header.
        unsafe {
            let start = self.block.cast::<u8>().add(KEY_COLUMNS_OFFSET);
            std::slice::from_raw_parts(start.as_ptr().cast(), self.header().key_len as usize)
        }
    }

    /// # Safety
    /// The arena of the record is not reset while the result is in use.
    #[inline]
    unsafe fn payload<'a>(self) -> &'a [u8] {
        // SAFETY: as in `key_columns`.
        unsafe {
            let header = self.header();
            let offset = Self::payload_offset(header.key_len as usize);
            let start = self.block.cast::<u8>().add(offset);
            std::slice::from_raw_parts(start.as_ptr(), header.payload_len as usize)
        }
    }

    /// Compares the keys of two records of one sorter. `key_info` is the key
    /// info of that sorter. The records do not keep it, because it is the
    /// same for all of them.
    ///
    /// # Safety
    /// The arena of the two records is not reset.
    #[inline]
    #[turso_macros::spec(ensures: |out| *out == unsafe { self.full_cmp(other, key_info) })]
    unsafe fn cmp_keys(&self, other: &Self, key_info: &[KeyInfo]) -> Ordering {
        // SAFETY: as the caller promises.
        let (header, other_header) = unsafe { (self.header(), other.header()) };
        match header.norm_key.cmp(&other_header.norm_key) {
            Ordering::Equal if header.norm_decisive && other_header.norm_decisive => {
                Ordering::Equal
            }
            // SAFETY: as the caller promises.
            Ordering::Equal => unsafe { self.full_cmp(other, key_info) },
            ord => ord,
        }
    }

    /// Full key comparison; only reached when the normalized keys tie.
    ///
    /// # Safety
    /// The arena of the two records is not reset.
    unsafe fn full_cmp(&self, other: &Self, key_info: &[KeyInfo]) -> Ordering {
        // SAFETY: as the caller promises.
        let (columns, payload) = unsafe { (self.key_columns(), self.payload()) };
        // SAFETY: as the caller promises.
        let (other_columns, other_payload) = unsafe { (other.key_columns(), other.payload()) };
        for ((&column, &other_column), key_info) in columns.iter().zip(other_columns).zip(key_info)
        {
            let cmp = cmp_key_columns(column, payload, other_column, other_payload, key_info);
            if cmp != Ordering::Equal {
                return cmp;
            }
        }

        Ordering::Equal
    }

    /// Compares the full keys, for keys whose comparison can fail.
    ///
    /// # Safety
    /// The arena of the two records is not reset.
    unsafe fn try_full_cmp(&self, other: &Self, key_info: &[KeyInfo]) -> Result<Ordering> {
        // SAFETY: as the caller promises.
        let (columns, payload) = unsafe { (self.key_columns(), self.payload()) };
        // SAFETY: as the caller promises.
        let (other_columns, other_payload) = unsafe { (other.key_columns(), other.payload()) };
        for ((column, other_column), key_info) in columns.iter().zip(other_columns).zip(key_info) {
            let value = column.value(payload);
            let other_value = other_column.value(other_payload);
            let cmp = try_cmp_in_column(&value, &other_value, key_info)?;
            if cmp != Ordering::Equal {
                return Ok(cmp);
            }
        }
        Ok(Ordering::Equal)
    }
}

/// [cmp_in_column] of the values of a key column in the payloads of two records.
/// It compares two texts and two integers, the usual values, without a `ValueRef`.
#[inline(always)]
fn cmp_key_columns(
    column: KeyColumn,
    payload: &[u8],
    other_column: KeyColumn,
    other_payload: &[u8],
    key_info: &KeyInfo,
) -> Ordering {
    let cmp = match &key_info.collation {
        CollationSeq::Text(collation) => {
            if let (Some(text), Some(other_text)) =
                (column.text(payload), other_column.text(other_payload))
            {
                Some(collation.compare_strings(text, other_text))
            } else if let (Some(integer), Some(other_integer)) =
                (column.integer(payload), other_column.integer(other_payload))
            {
                Some(integer.cmp(&other_integer))
            } else {
                None
            }
        }
        CollationSeq::Dialect(_) => None,
    };
    match cmp {
        Some(cmp) if key_info.sort_order == SortOrder::Desc => cmp.reverse(),
        Some(cmp) => cmp,
        None => cmp_in_column(
            &column.value(payload),
            &other_column.value(other_payload),
            key_info,
        ),
    }
}

impl KeyColumn {
    /// The value of the column in `payload`, the payload of its record.
    /// [ArenaSortableRecord::new] decoded this value already, so it is valid.
    fn value(self, payload: &[u8]) -> ValueRef<'_> {
        if let Some(integer) = self.integer(payload) {
            return ValueRef::from_i64(integer);
        }
        if let Some(text) = self.text(payload) {
            return ValueRef::Text(TextRef::new(text, TextSubtype::Text));
        }
        let data = &payload[self.offset as usize..];
        match self.serial_type {
            7 => {
                let bytes = data.first_chunk();
                ValueRef::from_record_real(*bytes.expect("the payload has all 8 bytes of the real"))
            }
            serial_type @ 12.. => ValueRef::Blob(&data[..(serial_type as usize - 12) / 2]),
            _ => ValueRef::Null,
        }
    }

    /// The value, if it is an integer.
    #[inline(always)]
    fn integer(self, payload: &[u8]) -> Option<i64> {
        let serial_type = u8::try_from(self.serial_type).ok()?;
        let (integer, _) = try_read_integer(&payload[self.offset as usize..], serial_type)?;
        Some(integer)
    }

    /// The value, if it is a TEXT.
    #[inline(always)]
    fn text(self, payload: &[u8]) -> Option<&str> {
        if self.serial_type < 13 || self.serial_type % 2 == 0 {
            return None;
        }
        let len = (self.serial_type as usize - 13) / 2;
        let bytes = &payload[self.offset as usize..][..len];
        // SAFETY: the first decode of the value checked that it is UTF-8.
        Some(unsafe { std::str::from_utf8_unchecked(bytes) })
    }
}

/// A stable sort with a comparison that can fail. `spare` is working space.
/// After an error, the order of `items` is undefined.
fn try_merge_sort<T: Copy>(
    items: &mut [T],
    spare: &mut Vec<T>,
    compare: &mut impl FnMut(&T, &T) -> Result<Ordering>,
) -> Result<()> {
    if items.len() < 2 {
        return Ok(());
    }
    let middle = items.len() / 2;
    try_merge_sort(&mut items[..middle], spare, compare)?;
    try_merge_sort(&mut items[middle..], spare, compare)?;
    spare.clear();
    spare.try_reserve(items.len())?;
    let (mut left, mut right) = (0, middle);
    while left < middle && right < items.len() {
        // Take from the right only when it is less, so equal items keep their order.
        if compare(&items[right], &items[left])? == Ordering::Less {
            spare.push(items[right]);
            right += 1;
        } else {
            spare.push(items[left]);
            left += 1;
        }
    }
    spare.extend_from_slice(&items[left..middle]);
    spare.extend_from_slice(&items[right..]);
    items.copy_from_slice(spare);
    Ok(())
}

/// Returns true when each record is not greater than the next one by the full key comparison.
/// Only the specs use this function.
#[cfg(anodized_panic)]
fn records_in_order<'a>(
    records: impl Iterator<Item = &'a ArenaSortableRecord>,
    key_info: &[KeyInfo],
) -> bool {
    let records: Vec<ArenaSortableRecord> = records.copied().collect();
    records.windows(2).all(|pair| {
        // SAFETY: the callers pass records whose arena is not reset.
        !matches!(
            unsafe { pair[0].try_full_cmp(&pair[1], key_info) },
            Ok(Ordering::Greater)
        )
    })
}

/// Heap-allocated record for external merge sort. Used when records are read
/// back from chunk files. Normal Drop semantics apply.
struct BoxedSortableRecord {
    record: ImmutableRecord,
    /// The values of the key, which point into `record`. Most sort keys have one
    /// or two columns (an index key has its column and the rowid), and the
    /// values of such a key need no allocation.
    key_values: SmallVec<[ValueRef<'static>; 2]>,
    keys: Rc<SorterKeys>,
    deserialization_error: Option<LimboError>,
    /// Order-preserving prefix of the first key column; see [normalized_first_key].
    norm_key: u64,
    /// True when equal `norm_key`s prove the full keys are equal.
    norm_decisive: bool,
}

impl BoxedSortableRecord {
    fn new(record: ImmutableRecord, key_len: usize, keys: Rc<SorterKeys>) -> Result<Self> {
        let mut value_iterator = record.iter()?;
        let mut key_values = SmallVec::new();
        key_values
            .try_reserve_exact(key_len)
            .map_err(|_| LimboError::OutOfMemory)?;
        let mut deserialization_error = None;

        for _ in 0..key_len {
            match value_iterator.next() {
                Some(Ok(value)) => {
                    // SAFETY: value points into record which lives as long as this struct
                    let value: ValueRef<'static> = unsafe { std::mem::transmute(value) };
                    // The room for all the values was reserved above.
                    key_values.push(value);
                }
                Some(Err(err)) => {
                    mark_unlikely();
                    deserialization_error = Some(err);
                    break;
                }
                None => {
                    mark_unlikely();
                    deserialization_error = Some(LimboError::Corrupt(
                        "Not enough columns in record".to_string(),
                    ));
                    break;
                }
            }
        }

        let (norm_key, norm_decisive) =
            normalized_first_key(key_values.first(), key_values.len(), &keys.key_info);
        Ok(Self {
            record,
            key_values,
            keys,
            deserialization_error,
            norm_key,
            norm_decisive,
        })
    }
}

impl BoxedSortableRecord {
    /// Full key comparison; only reached when the normalized keys tie.
    fn full_cmp(&self, other: &Self) -> Ordering {
        for ((&self_val, &other_val), key_info) in self
            .key_values
            .iter()
            .zip(other.key_values.iter())
            .zip(self.keys.key_info.iter())
        {
            let cmp = match &key_info.collation {
                CollationSeq::Dialect(_) => {
                    match try_cmp_in_column(&self_val, &other_val, key_info) {
                        Ok(cmp) => cmp,
                        Err(error) => {
                            self.keys.heap_error.borrow_mut().get_or_insert(error);
                            return Ordering::Equal;
                        }
                    }
                }
                _ => cmp_in_column(&self_val, &other_val, key_info),
            };
            if cmp != Ordering::Equal {
                return cmp;
            }
        }
        Ordering::Equal
    }
}

impl Ord for BoxedSortableRecord {
    #[inline]
    #[turso_macros::spec(ensures: |out| {
        self.deserialization_error.is_some()
            || other.deserialization_error.is_some()
            || *out == self.full_cmp(other)
    })]
    fn cmp(&self, other: &Self) -> Ordering {
        if self.deserialization_error.is_some() || other.deserialization_error.is_some() {
            return Ordering::Equal;
        }
        match self.norm_key.cmp(&other.norm_key) {
            Ordering::Equal if self.norm_decisive && other.norm_decisive => Ordering::Equal,
            Ordering::Equal => self.full_cmp(other),
            ord => ord,
        }
    }
}

impl PartialOrd for BoxedSortableRecord {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for BoxedSortableRecord {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for BoxedSortableRecord {}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
enum SortedChunkIOState {
    WaitingForRead,
    ReadComplete,
    WaitingForWrite,
    WriteComplete,
    WriteError,
    ReadEOF,
    None,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::translate::collate::CollationSeq;
    use crate::types::{ImmutableRecord, Value, ValueRef, ValueType};
    use crate::util::IOExt;
    use crate::PlatformIO;
    use rand_chacha::{
        rand_core::{RngCore, SeedableRng},
        ChaCha8Rng,
    };

    fn get_seed() -> u64 {
        std::env::var("SEED").map_or(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis(),
            |v| {
                v.parse()
                    .expect("Failed to parse SEED environment variable as u64")
            },
        ) as u64
    }

    /// A record keeps the place and the type of each key value. The comparison of two
    /// records must be the same as the comparison of the values.
    #[test]
    fn key_columns_compare_like_the_values() {
        use crate::ast::NullsOrder;
        use crate::types::AsValueRef;
        let mut values = std::vec![Value::Null];
        // An integer of each size in a record, and 0 and 1, which have no data bytes.
        for i in [0, 1, 2, 300, 70_000, 20_000_000, 1 << 40, i64::MAX] {
            values.push(Value::from_i64(i));
            values.push(Value::from_i64(-i));
        }
        for f in [0.5, -1.0, 1.0, 1e300, f64::NEG_INFINITY] {
            values.push(Value::from_f64(f));
        }
        for text in [
            "",
            "a",
            "A",
            "a ",
            "abcdefghi",
            "ABCDEFGHI",
            "abcdefghj",
            "é",
        ] {
            values.push(Value::build_text(text));
            values.push(Value::Blob(
                crate::types::value_blob_from_slice(text.as_bytes()).unwrap(),
            ));
        }
        values.push(Value::build_text("long text ".repeat(100)));

        let arena = Bump::new();
        for collation in [CollationSeq::BINARY, CollationSeq::NOCASE] {
            for sort_order in [SortOrder::Asc, SortOrder::Desc] {
                for nulls_order in [None, Some(NullsOrder::First), Some(NullsOrder::Last)] {
                    let key = KeyInfo {
                        sort_order,
                        collation: collation.clone(),
                        nulls_order,
                    };
                    let keys = [key.clone(), key.clone()];
                    // The first key value is always equal, so each comparison also
                    // reads the second one.
                    let records: std::vec::Vec<_> = values
                        .iter()
                        .map(|value| {
                            let row = [Value::build_text("same first value"), value.clone()];
                            let record = ImmutableRecord::from_values(&row, row.len()).unwrap();
                            ArenaSortableRecord::new(&arena, &record, row.len(), &keys).unwrap()
                        })
                        .collect();
                    for (a, record_a) in values.iter().zip(&records) {
                        for (b, record_b) in values.iter().zip(&records) {
                            let expected =
                                cmp_in_column(&a.as_value_ref(), &b.as_value_ref(), &key);
                            // SAFETY: the arena is not reset.
                            let compared = unsafe { record_a.cmp_keys(record_b, &keys) };
                            assert_eq!(compared, expected, "{a:?} and {b:?} with {key:?}");
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn fuzz_normalized_key_invariant() {
        use crate::ast::NullsOrder;
        use crate::types::AsValueRef;
        let seed = get_seed();
        let mut rng = ChaCha8Rng::seed_from_u64(seed);

        // Values chosen to stress every branch: type boundaries, f64 exactness
        // limits, shared prefixes, embedded NULs, lengths straddling 7 bytes.
        let gen_value = |rng: &mut ChaCha8Rng| -> Value {
            match rng.next_u64() % 10 {
                0 => Value::Null,
                1 => Value::from_i64(rng.next_u64() as i64),
                2 => Value::from_i64((rng.next_u64() % 100) as i64 - 50),
                3 => {
                    // Integers around the 2^49..2^53 exactness boundaries.
                    let base = 1i64 << (48 + rng.next_u64() % 8);
                    Value::from_i64(base + (rng.next_u64() % 5) as i64 - 2)
                }
                4 => {
                    let numerator = rng.next_u64() as f64;
                    let denominator = (rng.next_u64() as f64).abs().max(1.0);
                    Value::from_f64(numerator / denominator)
                }
                5 => Value::from_f64(if rng.next_u64() % 2 == 0 { 0.0 } else { -0.0 }),
                6..=8 => {
                    let alphabet = [b'a', b'b', b'\0'];
                    let len = (rng.next_u64() % 10) as usize;
                    let s: String = (0..len)
                        .map(|_| alphabet[(rng.next_u64() % 3) as usize] as char)
                        .collect();
                    Value::build_text(s)
                }
                _ => {
                    let len = (rng.next_u64() % 10) as usize;
                    let mut blob = try_vec![0u8; len].unwrap();
                    rng.fill_bytes(&mut blob);
                    Value::Blob(blob)
                }
            }
        };

        let gen_key = |rng: &mut ChaCha8Rng| KeyInfo {
            sort_order: if rng.next_u64() % 2 == 0 {
                SortOrder::Asc
            } else {
                SortOrder::Desc
            },
            collation: CollationSeq::BINARY,
            nulls_order: match rng.next_u64() % 3 {
                0 => None,
                1 => Some(NullsOrder::First),
                _ => Some(NullsOrder::Last),
            },
        };

        for _ in 0..200_000 {
            // Half the iterations use a two-column key so the multi-column path
            // is covered: the normalized key still encodes only the first
            // column, and `decisive` must never be set (else equal first
            // columns would wrongly short-circuit past the second column).
            let ncols = 1 + (rng.next_u64() % 2) as usize;
            // Fixed-size arrays sliced to `ncols`: the crate's `Vec` alias is
            // allocator-parameterized under the nightly cfg and has no
            // `FromIterator`, so `collect()` into it would not compile.
            let va = [gen_value(&mut rng), gen_value(&mut rng)];
            let vb = [gen_value(&mut rng), gen_value(&mut rng)];
            let keys = [gen_key(&mut rng), gen_key(&mut rng)];
            let ra = [va[0].as_value_ref(), va[1].as_value_ref()];
            let rb = [vb[0].as_value_ref(), vb[1].as_value_ref()];

            let (norm_a, dec_a) = normalized_first_key(ra.first(), ncols, &keys[..ncols]);
            let (norm_b, dec_b) = normalized_first_key(rb.first(), ncols, &keys[..ncols]);
            // The normalized key only ever reflects the first column.
            let a = &ra[0];
            let b = &rb[0];
            let key = &keys[0];
            let reference = cmp_in_column(a, b, key);

            if ncols > 1 {
                assert!(
                    !dec_a && !dec_b,
                    "multi-column keys must never be decisive: {va:?} vs {vb:?} keys {keys:?}"
                );
            }
            match norm_a.cmp(&norm_b) {
                Ordering::Equal => {
                    if dec_a && dec_b {
                        assert_eq!(
                            reference,
                            Ordering::Equal,
                            "decisive equal norms must mean equal keys: {va:?} vs {vb:?} keys {keys:?}"
                        );
                    }
                }
                ord => {
                    // A strict normalized order must match the first-column
                    // reference exactly: it may never contradict the reference,
                    // and it may never separate keys the reference deems equal
                    // (that would split GROUP BY groups or skip a later column).
                    assert_eq!(
                        ord, reference,
                        "strict norm order must match reference: {va:?} vs {vb:?} keys {keys:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn fuzz_external_sort() {
        let seed = get_seed();
        let mut rng = ChaCha8Rng::seed_from_u64(seed);

        let io = Arc::new(PlatformIO::new().unwrap());

        let attempts = 8;
        for _ in 0..attempts {
            let mut sorter = Sorter::new(
                &[SortOrder::Asc],
                try_vec![CollationSeq::BINARY].unwrap(),
                try_vec![None].unwrap(),
                256,
                64,
                io.clone(),
                crate::TempStore::Default,
            )
            .unwrap();

            let num_records = 1000 + rng.next_u64() % 2000;
            let num_records = num_records as i64;

            let num_values = 1 + rng.next_u64() % 4;
            let value_types = generate_value_types(&mut rng, num_values as usize);

            let mut initial_records = Vec::with_capacity(num_records as usize);
            for i in (0..num_records).rev() {
                let mut values = try_vec![Value::from_i64(i)].unwrap();
                values.append(&mut generate_values(&mut rng, &value_types));
                let record = ImmutableRecord::from_values(&values, values.len()).unwrap();

                io.block(|| sorter.insert(&record))
                    .expect("Failed to insert the record");
                initial_records.push(record);
            }

            io.block(|| sorter.sort())
                .expect("Failed to sort the records");

            assert!(!sorter.is_empty());
            assert!(!sorter.chunks.is_empty());

            for i in 0..num_records {
                assert!(sorter.has_more());
                let record = sorter.record().unwrap();
                assert_eq!(record.get_values().unwrap()[0], ValueRef::from_i64(i));
                // Check that the record remained unchanged after sorting.
                assert_eq!(record, &initial_records[(num_records - i - 1) as usize]);

                io.block(|| sorter.next())
                    .expect("Failed to get the next record");
            }
            assert!(!sorter.has_more());
        }
    }

    #[test]
    fn spilled_sort_splits_memory_budget_between_chunk_read_buffers() {
        let io = Arc::new(PlatformIO::new().unwrap());
        let max_buffer_size = 2000 * 1024;
        let min_read_buffer_size = 4096;
        let mut sorter = Sorter::new(
            &[SortOrder::Asc],
            try_vec![CollationSeq::BINARY].unwrap(),
            try_vec![None].unwrap(),
            max_buffer_size,
            min_read_buffer_size,
            io.clone(),
            crate::TempStore::Default,
        )
        .unwrap();

        let n = 4000;
        for i in (0..n).rev() {
            let values =
                try_vec![Value::from_i64(i), Value::Blob(try_vec![0; 1000].unwrap())].unwrap();
            let record = ImmutableRecord::from_values(&values, values.len()).unwrap();
            io.block(|| sorter.insert(&record))
                .expect("Failed to insert the record");
        }

        assert!(sorter.arena.allocated_bytes() > 0);
        assert!(sorter.records.capacity() > 0);

        io.block(|| sorter.sort())
            .expect("Failed to sort the records");
        assert_eq!(
            sorter.arena.allocated_bytes(),
            0,
            "input arena must be released before merging"
        );
        assert_eq!(
            sorter.records.capacity(),
            0,
            "input record capacity must be released before merging"
        );
        assert!(sorter.chunks.len() > 1);
        let read_buffer_size = max_buffer_size / sorter.chunks.len();
        assert!(read_buffer_size > min_read_buffer_size);
        for chunk in sorter.chunks.iter() {
            assert!(chunk.buffer.read().len() >= read_buffer_size.min(chunk.chunk_size));
        }

        for i in 0..n {
            assert!(sorter.has_more());
            let record = sorter.record().unwrap();
            assert_eq!(record.get_values().unwrap()[0], ValueRef::from_i64(i));
            io.block(|| sorter.next())
                .expect("Failed to get the next record");
        }
        assert!(!sorter.has_more());
    }

    #[cfg(all(
        feature = "io_memory_yield",
        feature = "fs",
        not(target_family = "wasm")
    ))]
    #[test]
    fn spilled_sort_resumes_heap_initialization_after_prefetch() {
        for num_records in [3, 6, 7] {
            let io = Arc::new(crate::io::MemoryYieldIO::new());
            let mut sorter = Sorter::new(
                &[SortOrder::Asc],
                try_vec![CollationSeq::BINARY].unwrap(),
                try_vec![None].unwrap(),
                2000 * 1024,
                4096,
                io.clone(),
                crate::TempStore::File,
            )
            .unwrap();
            let payload = try_vec![0; 800_000].unwrap();
            let mut initial_records = Vec::new();
            for i in (0..num_records).rev() {
                let values =
                    try_vec![Value::from_i64(i), Value::from_slice(&payload).unwrap()].unwrap();
                let record = ImmutableRecord::from_values(&values, values.len()).unwrap();
                io.block(|| sorter.insert(&record)).unwrap();
                initial_records.push(record);
            }

            let mut prefetch_yields = 0;
            loop {
                match sorter.sort().unwrap() {
                    IOResult::Done(()) => break,
                    IOResult::IO(completion) => {
                        if sorter.chunks.iter().any(|chunk| {
                            matches!(chunk.next_state, NextState::Finish)
                                && *chunk.io_state.read() == SortedChunkIOState::WaitingForRead
                        }) {
                            prefetch_yields += 1;
                        }
                        completion.wait(io.as_ref()).unwrap();
                    }
                }
            }
            assert!(prefetch_yields > 0);
            assert!(sorter.chunks.len() > 1);

            for expected in initial_records.iter().rev() {
                assert_eq!(sorter.record(), Some(expected));
                io.block(|| sorter.next()).unwrap();
            }
            assert!(!sorter.has_more());
        }
    }

    #[cfg(all(
        feature = "io_memory_yield",
        feature = "fs",
        not(target_family = "wasm")
    ))]
    #[test]
    fn spilled_sort_buffer_growth_failure_does_not_leave_pending_reads() {
        let io = Arc::new(crate::io::MemoryYieldIO::new());
        let mut sorter = Sorter::new(
            &[SortOrder::Asc],
            try_vec![CollationSeq::BINARY].unwrap(),
            try_vec![None].unwrap(),
            2048,
            64,
            io.clone(),
            crate::TempStore::File,
        )
        .unwrap();
        let values = try_vec![Value::Blob(try_vec![0; 1000].unwrap())].unwrap();
        let record = ImmutableRecord::from_values(&values, values.len()).unwrap();
        for _ in 0..3 {
            io.block(|| sorter.insert(&record)).unwrap();
        }
        let completion = sorter.flush().unwrap().unwrap();
        io.drain_completions(&[completion]).unwrap();
        assert_eq!(sorter.chunks.len(), 2);
        assert!(sorter.chunks[0].buffer.read().len() < sorter.chunks[0].chunk_size);

        sorter.max_buffer_size = usize::MAX;
        sorter.chunks[1].chunk_size = usize::MAX;
        let buffers: Vec<_> = sorter
            .chunks
            .iter()
            .map(|chunk| Arc::downgrade(&chunk.buffer))
            .try_collect()
            .unwrap();
        let error = sorter.init_chunk_heap().unwrap_err();
        assert!(matches!(*error, LimboError::OutOfMemory));
        assert_eq!(
            sorter.chunks[0].buffer.read().len(),
            sorter.chunks[0].chunk_size
        );
        drop(sorter);
        for buffer in buffers {
            assert!(
                buffer.upgrade().is_none(),
                "pending read retained its buffer"
            );
        }
    }

    fn generate_value_types<R: RngCore>(rng: &mut R, num_values: usize) -> Vec<ValueType> {
        let mut value_types = <Vec<ValueType> as TursoVecExt<ValueType>>::with_capacity(num_values);

        for _ in 0..num_values {
            let value_type: ValueType = match rng.next_u64() % 4 {
                0 => ValueType::Integer,
                1 => ValueType::Float,
                2 => ValueType::Blob,
                3 => ValueType::Null,
                _ => unreachable!(),
            };
            value_types.push(value_type);
        }

        value_types
    }

    fn generate_values<R: RngCore>(rng: &mut R, value_types: &[ValueType]) -> Vec<Value> {
        let mut values = <Vec<Value> as TursoVecExt<Value>>::with_capacity(value_types.len());
        for value_type in value_types {
            let value = match value_type {
                ValueType::Integer => Value::from_i64(rng.next_u64() as i64),
                ValueType::Float => {
                    let numerator = rng.next_u64() as f64;
                    let denominator = rng.next_u64() as f64;
                    Value::from_f64(numerator / denominator)
                }
                ValueType::Blob => {
                    let mut blob = <Vec<u8> as TursoVecExt<u8>>::with_capacity(
                        (rng.next_u64() % 2047 + 1) as usize,
                    );
                    rng.fill_bytes(&mut blob);
                    Value::Blob(blob)
                }
                ValueType::Null => Value::Null,
                _ => unreachable!(),
            };
            values.push(value);
        }
        values
    }

    fn assert_secondary_key_sort(
        second_order: SortOrder,
        second_nulls: Option<crate::ast::NullsOrder>,
        seconds: &[Value],
        expected: &[ValueRef],
    ) {
        let io = Arc::new(PlatformIO::new().unwrap());
        let mut sorter = Sorter::new(
            &[SortOrder::Asc, second_order],
            try_vec![CollationSeq::BINARY, CollationSeq::BINARY].unwrap(),
            try_vec![None, second_nulls].unwrap(),
            1 << 20,
            64,
            io.clone(),
            crate::TempStore::Default,
        )
        .unwrap();

        for second in seconds {
            let values = try_vec![Value::from_i64(1), second.clone()].unwrap();
            let record = ImmutableRecord::from_values(&values, values.len()).unwrap();
            io.block(|| sorter.insert(&record))
                .expect("Failed to insert the record");
        }

        io.block(|| sorter.sort())
            .expect("Failed to sort the records");
        assert!(sorter.chunks.is_empty());

        let mut idx = 0;
        while sorter.has_more() {
            {
                let record = sorter.record().unwrap();
                let vals = record.get_values().unwrap();
                assert_eq!(vals[0], ValueRef::from_i64(1));
                assert_eq!(vals[1], expected[idx]);
            }
            idx += 1;
            io.block(|| sorter.next())
                .expect("Failed to get the next record");
        }
        assert_eq!(idx, expected.len());
    }

    #[test]
    fn spilled_sort_orders_secondary_key_across_chunks() {
        let io = Arc::new(PlatformIO::new().unwrap());
        let mut sorter = Sorter::new(
            &[SortOrder::Asc, SortOrder::Asc],
            try_vec![CollationSeq::BINARY, CollationSeq::BINARY].unwrap(),
            try_vec![None, None].unwrap(),
            // Tiny buffer so the sorter spills to multiple chunk files.
            256,
            64,
            io.clone(),
            crate::TempStore::Default,
        )
        .unwrap();

        let n = 200;
        // Equal first key, ascending second key on insert.
        for x in 0..n {
            let values = try_vec![Value::from_i64(1), Value::from_i64(x)].unwrap();
            let record = ImmutableRecord::from_values(&values, values.len()).unwrap();
            io.block(|| sorter.insert(&record))
                .expect("Failed to insert the record");
        }

        io.block(|| sorter.sort())
            .expect("Failed to sort the records");
        assert!(
            !sorter.chunks.is_empty(),
            "test requires the sorter to have spilled to chunks"
        );

        let mut idx = 0;
        while sorter.has_more() {
            {
                let record = sorter.record().unwrap();
                let vals = record.get_values().unwrap();
                assert_eq!(vals[0], ValueRef::from_i64(1));
                assert_eq!(
                    vals[1],
                    ValueRef::from_i64(idx),
                    "secondary key out of order at position {idx}"
                );
            }
            idx += 1;
            io.block(|| sorter.next())
                .expect("Failed to get the next record");
        }
        assert_eq!(idx, n);
    }

    #[test]
    fn spilled_sort_places_nulls_last_across_chunks() {
        let io = Arc::new(PlatformIO::new().unwrap());
        let mut sorter = Sorter::new(
            &[SortOrder::Asc, SortOrder::Asc],
            try_vec![CollationSeq::BINARY, CollationSeq::BINARY].unwrap(),
            try_vec![None, Some(crate::ast::NullsOrder::Last)].unwrap(),
            256,
            64,
            io.clone(),
            crate::TempStore::Default,
        )
        .unwrap();

        let n = 200;
        for x in 0..n {
            let second = if x % 2 == 0 {
                Value::Null
            } else {
                Value::from_i64(x)
            };
            let values = try_vec![Value::from_i64(1), second].unwrap();
            let record = ImmutableRecord::from_values(&values, values.len()).unwrap();
            io.block(|| sorter.insert(&record)).unwrap();
        }

        io.block(|| sorter.sort()).unwrap();
        assert!(
            !sorter.chunks.is_empty(),
            "test requires the sorter to have spilled to chunks"
        );

        let mut idx = 0;
        let mut prev = None;
        while sorter.has_more() {
            {
                let record = sorter.record().unwrap();
                let vals = record.get_values().unwrap();
                assert_eq!(vals[0], ValueRef::from_i64(1));
                match vals[1] {
                    ValueRef::Null => {
                        assert!(idx >= n / 2, "NULL emitted before all non-NULL values");
                    }
                    v => {
                        assert!(idx < n / 2, "non-NULL value {v:?} emitted after NULL block");
                        let current = match v {
                            ValueRef::Numeric(crate::numeric::Numeric::Integer(i)) => i,
                            other => panic!("unexpected value {other:?}"),
                        };
                        if let Some(prev) = prev {
                            assert!(current > prev);
                        }
                        prev = Some(current);
                    }
                }
            }
            idx += 1;
            io.block(|| sorter.next()).unwrap();
        }
        assert_eq!(idx, n);
    }

    #[test]
    fn in_memory_sort_applies_desc_on_secondary_key() {
        let seconds = try_vec![
            Value::from_i64(10),
            Value::from_i64(40),
            Value::from_i64(20),
            Value::from_i64(30)
        ]
        .unwrap();
        assert_secondary_key_sort(
            SortOrder::Desc,
            None,
            &seconds,
            &[
                ValueRef::from_i64(40),
                ValueRef::from_i64(30),
                ValueRef::from_i64(20),
                ValueRef::from_i64(10),
            ],
        );
    }

    #[test]
    fn in_memory_sort_places_nulls_last_on_desc_secondary_key() {
        let seconds = try_vec![
            Value::Null,
            Value::from_i64(10),
            Value::Null,
            Value::from_i64(20)
        ]
        .unwrap();
        assert_secondary_key_sort(
            SortOrder::Desc,
            Some(crate::ast::NullsOrder::Last),
            &seconds,
            &[
                ValueRef::from_i64(20),
                ValueRef::from_i64(10),
                ValueRef::Null,
                ValueRef::Null,
            ],
        );
    }

    #[test]
    fn nan_representations_have_one_sort_prefix() {
        for sort_order in [SortOrder::Asc, SortOrder::Desc] {
            let keys: [KeyInfo; 2] = std::array::from_fn(|_| KeyInfo {
                sort_order,
                collation: CollationSeq::BINARY,
                nulls_order: None,
            });
            let canonical = [ValueRef::from_f64(f64::NAN), ValueRef::from_i64(1)];
            let expected = normalized_first_key(canonical.first(), canonical.len(), &keys);
            assert!(!expected.1, "NaNs must fall back to the secondary column");
            for bits in [
                0x7ff8_0000_0000_0000u64,
                0xfff8_0000_0000_0001,
                0x7ff0_0000_0000_0001,
                0x7fff_ffff_ffff_ffff,
            ] {
                let values = [
                    ValueRef::from_f64(f64::from_bits(bits)),
                    ValueRef::from_i64(2),
                ];
                assert_eq!(
                    normalized_first_key(values.first(), values.len(), &keys),
                    expected
                );
            }
            let infinity = [ValueRef::from_f64(f64::INFINITY), ValueRef::from_i64(1)];
            let infinity = normalized_first_key(infinity.first(), infinity.len(), &keys);
            let cmp = expected.0.cmp(&infinity.0);
            assert_eq!(
                cmp,
                if sort_order == SortOrder::Asc {
                    Ordering::Greater
                } else {
                    Ordering::Less
                }
            );
        }
    }
}
