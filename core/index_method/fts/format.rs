//! On-disk format for FTS backing storage: the segment registry.
//!
//! One backing B-tree holds every row of an FTS index. Rows are key-only
//! (the whole `(path, chunk_no, bytes)` record is the index key), so the
//! format is strictly append-only: a row is inserted once and deleted once
//! (by merge), never rewritten in place. Row kinds are
//! distinguished by the `path` prefix:
//!
//! ```text
//! ("fts2/control",              0,      control_blob)     rare index-level facts
//! ("fts2/seg/<uuid>",           0,      descriptor_blob)  segment registry entry
//! ("fts2/chunk/<uuid>/<ord>",   n,      chunk_bytes)      segment file content
//! ("fts2/tomb/<identity>",      0,      [])               document tombstone
//! ```
//!
//! `<uuid>` is Tantivy's 32-char lowercase hex segment id, so two
//! transactions' rows can never collide, and appends by different
//! transactions commute under MVCC. There is no `meta.json` on disk: the
//! visible descriptor rows *are* the meta, and `meta.json` is synthesized
//! per snapshot (see [`synthesize_meta_json`]).
//!
//! `<identity>` is the document's identity as 32 lowercase hex digits. The
//! identity is a u128 that the index assigns when it first indexes the
//! document. The segment stores it as two u64 fast fields (columns that Tantivy
//! reads by document number). A merge copies the identity with the
//! document, so the identity stays the same after every merge. A tombstone
//! (a row that marks a document as deleted) names the document, not the
//! segment that holds it. So a merge that moves the document to a new
//! segment does not break a tombstone that another transaction writes at
//! the same time. A reader hides the document in whichever segment holds
//! it now.
//!
//! The code refuses older stores with a rebuild hint and never converts
//! them. The pre-registry code stored a whole Tantivy directory keyed by
//! file name, without the `fts2/` prefix.

use rustc_hash::{FxHashMap as HashMap, FxHashSet as HashSet};
use std::collections::BTreeSet;
use std::io::Write;
use tantivy::{index::SegmentId, schema::Schema, Index, IndexMeta, IndexSettings};

use super::directory::FileBytes;
use crate::alloc::{DynAllocator, DynVec, TursoFromIterator, TursoVecInExt};
use crate::sync::Arc;
use crate::{LimboError, Result};

/// Storage format version stored in the control row.
pub(super) const FTS_STORAGE_FORMAT_VERSION: u32 = 2;

pub(super) const FTS2_CONTROL_PATH: &str = "fts2/control";
pub(super) const FTS2_SEGMENT_PREFIX: &str = "fts2/seg/";
const FTS2_CHUNK_PREFIX: &str = "fts2/chunk/";
pub(super) const FTS2_TOMB_PREFIX: &str = "fts2/tomb/";

/// Every row path starts with this; a stored row without it was written
/// by the pre-registry implementation.
pub(super) const FTS2_PATH_PREFIX: &str = "fts2/";

const FTS2_CONTROL_MAGIC: &[u8; 8] = b"TFTSCTL2";
const FTS2_SEGMENT_MAGIC: &[u8; 8] = b"TFTSSEG2";

/// Delete opstamp used for every synthesized delete meta. Tantivy only uses
/// it to name the `.del` file (`<uuid>.<opstamp>.del`); tombstone rows are
/// the real delete state, so one constant value is enough.
const FTS2_TOMBSTONE_DELETE_OPSTAMP: u64 = 1;

/// The number the index gives a document when it first indexes it. A merge
/// copies it with the document, so it names the same document in every
/// segment that ever holds it. Segment positions do not: a merge renumbers.
/// Tombstones name documents by it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(super) struct DocumentIdentity(u128);

impl DocumentIdentity {
    pub fn new(raw: u128) -> Self {
        Self(raw)
    }

    /// The identity `count` documents after this one in the same build.
    pub(super) fn plus(self, count: u32) -> Self {
        Self(self.0.wrapping_add(u128::from(count)))
    }

    /// The number represented by the segment's two identity fast fields.
    pub fn raw(self) -> u128 {
        self.0
    }
}

pub(super) fn segment_registry_path(segment_id: &SegmentId) -> String {
    format!("{FTS2_SEGMENT_PREFIX}{}", segment_id.uuid_string())
}

pub(super) fn segment_chunk_path(segment_id: &SegmentId, file_ord: u32) -> String {
    format!(
        "{FTS2_CHUNK_PREFIX}{}/{file_ord:04}",
        segment_id.uuid_string()
    )
}

pub(super) fn segment_chunk_prefix(segment_id: &SegmentId) -> String {
    format!("{FTS2_CHUNK_PREFIX}{}/", segment_id.uuid_string())
}

pub(super) fn document_tombstone_path(identity: DocumentIdentity) -> String {
    format!("{FTS2_TOMB_PREFIX}{:032x}", identity.raw())
}

pub(super) fn parse_segment_id(hex: &str) -> Result<SegmentId> {
    SegmentId::from_uuid_string(hex)
        .map_err(|_| LimboError::Corrupt(format!("FTS row carries a malformed segment id: {hex}")))
}

pub(super) fn parse_document_identity(hex: &str) -> Result<DocumentIdentity> {
    let malformed = || {
        LimboError::Corrupt(format!(
            "FTS tombstone row carries a malformed document identity: {hex}"
        ))
    };
    if hex.len() != 32 {
        return Err(malformed());
    }
    u128::from_str_radix(hex, 16)
        .map(DocumentIdentity::new)
        .map_err(|_| malformed())
}

fn fts2_checksum(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(0x100_0000_01b3)
    })
}

fn take<const N: usize>(bytes: &[u8], offset: &mut usize) -> Result<[u8; N]> {
    let end = offset
        .checked_add(N)
        .ok_or_else(|| LimboError::Corrupt("FTS record offset overflow".into()))?;
    let value = bytes
        .get(*offset..end)
        .ok_or_else(|| LimboError::Corrupt("truncated FTS record".into()))?;
    *offset = end;
    Ok(value.try_into().expect("slice length checked"))
}

fn append_checksum(mut bytes: Vec<u8>) -> Vec<u8> {
    let checksum = fts2_checksum(&bytes);
    bytes.extend_from_slice(&checksum.to_le_bytes());
    bytes
}

fn verify_checksum<'a>(bytes: &'a [u8], what: &str) -> Result<&'a [u8]> {
    if bytes.len() < 8 {
        return Err(LimboError::Corrupt(format!("truncated FTS {what} record")));
    }
    let payload_len = bytes.len() - 8;
    let expected = u64::from_le_bytes(bytes[payload_len..].try_into().expect("length checked"));
    if fts2_checksum(&bytes[..payload_len]) != expected {
        return Err(LimboError::Corrupt(format!(
            "FTS {what} record checksum mismatch"
        )));
    }
    Ok(&bytes[..payload_len])
}

/// Rare index-level facts. Written once when the index is created and
/// never rewritten; its presence marks a registry-format store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct FtsControl {
    format_version: u32,
    /// Distinguishes drop/recreate lifetimes of the same index name.
    pub(super) index_incarnation: u64,
}

/// A decoded control row. It is either one this code can use, or one that
/// a different format version wrote. The row layout is the same across
/// versions, so the version is always readable. The segment and tombstone
/// rows behind it differ, so the code refuses a store of another version
/// instead of reading it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum ControlRecord {
    Current(FtsControl),
    OtherVersion(u32),
}

impl FtsControl {
    pub fn new(index_incarnation: u64) -> Self {
        Self {
            format_version: FTS_STORAGE_FORMAT_VERSION,
            index_incarnation,
        }
    }

    pub(super) fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(8 + 4 + 8 + 8);
        bytes.extend_from_slice(FTS2_CONTROL_MAGIC);
        bytes.extend_from_slice(&self.format_version.to_le_bytes());
        bytes.extend_from_slice(&self.index_incarnation.to_le_bytes());
        append_checksum(bytes)
    }

    pub(super) fn decode(bytes: &[u8]) -> Result<ControlRecord> {
        let payload = verify_checksum(bytes, "control")?;
        let mut offset = 0;
        if take::<8>(payload, &mut offset)? != *FTS2_CONTROL_MAGIC {
            return Err(LimboError::Corrupt(
                "unrecognized FTS control record".into(),
            ));
        }
        let format_version = u32::from_le_bytes(take(payload, &mut offset)?);
        if format_version != FTS_STORAGE_FORMAT_VERSION {
            return Ok(ControlRecord::OtherVersion(format_version));
        }
        let index_incarnation = u64::from_le_bytes(take(payload, &mut offset)?);
        if offset != payload.len() {
            return Err(LimboError::Corrupt(
                "FTS control record has trailing payload bytes".into(),
            ));
        }
        Ok(ControlRecord::Current(Self {
            format_version,
            index_incarnation,
        }))
    }
}

/// One file of an immutable segment, as recorded in its descriptor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct SegmentFileEntry {
    /// Tantivy file name, e.g. `<uuid>.term`.
    pub name: String,
    pub size: u64,
    pub(super) num_chunks: u32,
}

/// A segment's registry entry. Inserting this row *is* publishing the
/// segment; deleting it (merge) retires the segment. The segment id lives
/// in the row path, not the blob.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct SegmentDescriptor {
    pub(super) segment_id: SegmentId,
    pub(super) max_doc: u32,
    pub(super) files: Vec<SegmentFileEntry>,
}

impl SegmentDescriptor {
    pub(super) fn encode(&self) -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(FTS2_SEGMENT_MAGIC);
        bytes.extend_from_slice(&self.max_doc.to_le_bytes());
        let file_count = u32::try_from(self.files.len()).map_err(|_| {
            LimboError::InternalError("FTS segment descriptor has too many files".into())
        })?;
        bytes.extend_from_slice(&file_count.to_le_bytes());
        for file in &self.files {
            let name_len = u32::try_from(file.name.len()).map_err(|_| {
                LimboError::InternalError("FTS segment file name is too long".into())
            })?;
            bytes.extend_from_slice(&name_len.to_le_bytes());
            bytes.extend_from_slice(file.name.as_bytes());
            bytes.extend_from_slice(&file.size.to_le_bytes());
            bytes.extend_from_slice(&file.num_chunks.to_le_bytes());
        }
        Ok(append_checksum(bytes))
    }

    pub(super) fn decode(segment_id: SegmentId, bytes: &[u8]) -> Result<Self> {
        let mut files = Vec::new();
        let max_doc = Self::parse(bytes, |file_count, name, size, num_chunks| {
            if files.is_empty() {
                files.reserve_exact(file_count.min(64));
            }
            files.push(SegmentFileEntry {
                name: name.to_string(),
                size,
                num_chunks,
            });
        })?;
        Ok(Self {
            segment_id,
            max_doc,
            files,
        })
    }

    /// The document count of a registry row. It checks the row as
    /// [Self::decode] does, but it makes no list of the files of the segment.
    pub(super) fn decode_max_doc(bytes: &[u8]) -> Result<u32> {
        Self::parse(bytes, |_, _, _, _| {})
    }

    /// Checks the checksum and the format of a registry row, and gives the
    /// number of files and the name, size and chunk count of each file entry
    /// to `file`. Returns the document count of the segment.
    fn parse(bytes: &[u8], mut file: impl FnMut(usize, &str, u64, u32)) -> Result<u32> {
        let payload = verify_checksum(bytes, "segment descriptor")?;
        let mut offset = 0;
        if take::<8>(payload, &mut offset)? != *FTS2_SEGMENT_MAGIC {
            return Err(LimboError::Corrupt(
                "unrecognized FTS segment descriptor".into(),
            ));
        }
        let max_doc = u32::from_le_bytes(take(payload, &mut offset)?);
        let file_count = u32::from_le_bytes(take(payload, &mut offset)?) as usize;
        for _ in 0..file_count {
            let name_len = u32::from_le_bytes(take(payload, &mut offset)?) as usize;
            let name_end = offset
                .checked_add(name_len)
                .ok_or_else(|| LimboError::Corrupt("FTS file name offset overflow".into()))?;
            let name_bytes = payload
                .get(offset..name_end)
                .ok_or_else(|| LimboError::Corrupt("truncated FTS segment file name".into()))?;
            offset = name_end;
            let name = std::str::from_utf8(name_bytes)
                .map_err(|_| LimboError::Corrupt("FTS segment file name is not UTF-8".into()))?;
            let size = u64::from_le_bytes(take(payload, &mut offset)?);
            let num_chunks = u32::from_le_bytes(take(payload, &mut offset)?);
            if num_chunks == 0 {
                return Err(LimboError::Corrupt(format!(
                    "FTS segment file {name} has zero chunks"
                )));
            }
            file(file_count, name, size, num_chunks);
        }
        if offset != payload.len() {
            return Err(LimboError::Corrupt(
                "FTS segment descriptor has trailing payload bytes".into(),
            ));
        }
        Ok(max_doc)
    }
}

/// Every document identity of one immutable segment, readable in both
/// directions. Position (the document's number inside the segment) to
/// identity is for writing a tombstone. Identity to position is for applying
/// one. The code builds it once per segment load and caches it with the
/// segment bytes, because a segment never changes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum SegmentIdentities {
    /// The identities of a segment from one build, which gives consecutive
    /// identities to its documents: position `p` has the identity
    /// `first.plus(p)`, for each of the `len` positions.
    Consecutive { first: DocumentIdentity, len: u32 },
    /// Any other identities, such as those of a merged segment.
    Listed {
        by_position: Vec<DocumentIdentity>,
        /// Positions sorted by their identity, for binary search. Empty when
        /// `by_position` is sorted, because a binary search of `by_position`
        /// then gives the position.
        positions_by_identity: Vec<u32>,
    },
}

impl SegmentIdentities {
    /// The identities of the positions of `by_position`. Consecutive
    /// identities keep only the first one.
    pub fn new(by_position: Vec<DocumentIdentity>) -> Self {
        if let Some(&first) = by_position.first() {
            let consecutive = by_position
                .iter()
                .zip(0u32..)
                .all(|(identity, position)| *identity == first.plus(position));
            if consecutive {
                return Self::Consecutive {
                    first,
                    len: by_position.len() as u32,
                };
            }
        }
        Self::listed(by_position)
    }

    /// The identities of the positions of `by_position` as a list, for a
    /// caller that knows that they are not consecutive.
    pub(super) fn listed(by_position: Vec<DocumentIdentity>) -> Self {
        let positions_by_identity = if by_position.is_sorted() {
            Vec::new()
        } else {
            let mut positions: Vec<u32> = (0..by_position.len() as u32).collect();
            positions.sort_unstable_by_key(|position| by_position[*position as usize]);
            positions
        };
        Self::Listed {
            by_position,
            positions_by_identity,
        }
    }

    /// The number of documents of the segment.
    fn len(&self) -> u32 {
        match self {
            Self::Consecutive { len, .. } => *len,
            Self::Listed { by_position, .. } => by_position.len() as u32,
        }
    }

    /// The size that the byte cache of the segments counts for the
    /// identities, which is not the memory that they use: an identity and a
    /// position for each document, also when the identities keep less. Thus
    /// the cache keeps the same segments, and the cost estimate of an FTS
    /// scan, which reads this count, does not change.
    fn counted_bytes(&self) -> usize {
        self.len() as usize * (size_of::<DocumentIdentity>() + size_of::<u32>())
    }

    pub(super) fn identity_of(&self, position: u32) -> Option<DocumentIdentity> {
        match self {
            Self::Consecutive { first, len } => (position < *len).then(|| first.plus(position)),
            Self::Listed { by_position, .. } => by_position.get(position as usize).copied(),
        }
    }

    fn position_of(&self, identity: DocumentIdentity) -> Option<u32> {
        match self {
            Self::Consecutive { first, len } => {
                // `plus` wraps, so the offset of an identity of the segment
                // also wraps.
                let offset = identity.raw().wrapping_sub(first.raw());
                (offset < u128::from(*len)).then_some(offset as u32)
            }
            Self::Listed {
                by_position,
                positions_by_identity,
            } if positions_by_identity.is_empty() => by_position
                .binary_search(&identity)
                .ok()
                .map(|position| position as u32),
            Self::Listed {
                by_position,
                positions_by_identity,
            } => positions_by_identity
                .binary_search_by_key(&identity, |position| by_position[*position as usize])
                .ok()
                .map(|index| positions_by_identity[index]),
        }
    }

    /// The positions of every document whose identity is in `tombstones`.
    /// Walks whichever side is smaller: the tombstone set or the segment.
    pub(super) fn tombstoned_positions(
        &self,
        tombstones: &HashSet<DocumentIdentity>,
    ) -> BTreeSet<u32> {
        if tombstones.len() < self.len() as usize {
            tombstones
                .iter()
                .filter_map(|identity| self.position_of(*identity))
                .collect()
        } else {
            (0..self.len())
                .filter(|position| {
                    self.identity_of(*position)
                        .is_some_and(|identity| tombstones.contains(&identity))
                })
                .collect()
        }
    }
}

/// The resident bytes of one immutable segment: each file's contents by
/// file name, plus its document identities. Connections share it, keyed by
/// segment id. A segment never changes, so the cache needs no snapshot
/// identity.
#[derive(Debug)]
pub(super) struct SegmentData {
    pub(super) files: HashMap<String, FileBytes>,
    pub(super) identities: SegmentIdentities,
    pub(super) total_bytes: usize,
}

impl SegmentData {
    pub fn new(files: HashMap<String, FileBytes>, identities: SegmentIdentities) -> Self {
        let total_bytes =
            files.values().map(|data| data.capacity()).sum::<usize>() + identities.counted_bytes();
        Self {
            files,
            identities,
            total_bytes,
        }
    }
}

/// One segment as seen by a cursor's snapshot: immutable bytes plus the
/// tombstoned doc ids visible at (or created by) this transaction.
///
/// It keeps the id and the document count of the descriptor of the segment,
/// but not the list of its files: `data` holds the files, and each query opens
/// a new cursor that would decode the list again.
#[derive(Debug, Clone)]
pub(super) struct LoadedSegment {
    segment_id: SegmentId,
    pub(super) max_doc: u32,
    pub data: Arc<SegmentData>,
    /// Doc ids whose postings are dead at this snapshot. Ordered so cache
    /// identity comparisons and bitset builds are deterministic.
    pub deleted: BTreeSet<u32>,
}

impl LoadedSegment {
    pub fn new(
        segment_id: SegmentId,
        max_doc: u32,
        data: Arc<SegmentData>,
        deleted: BTreeSet<u32>,
    ) -> Self {
        Self {
            segment_id,
            max_doc,
            data,
            deleted,
        }
    }

    pub fn id(&self) -> SegmentId {
        self.segment_id
    }

    /// The size of the files of the segment. The load of a segment checks
    /// that each file has the size of the descriptor.
    pub(super) fn file_bytes(&self) -> u64 {
        self.data
            .files
            .values()
            .map(|bytes| bytes.len() as u64)
            .sum()
    }

    pub(super) fn live_docs(&self) -> u64 {
        u64::from(self.max_doc).saturating_sub(self.deleted.len() as u64)
    }

    /// The identities of the documents that are deleted at this snapshot.
    pub(super) fn tombstoned_identities(&self) -> impl Iterator<Item = DocumentIdentity> + '_ {
        self.deleted
            .iter()
            .filter_map(|position| self.data.identities.identity_of(*position))
    }

    pub(super) fn meta_spec(&self) -> SegmentMetaSpec {
        SegmentMetaSpec::new(self.id(), self.max_doc, self.deleted.len() as u32)
    }
}

/// What `synthesize_meta_json` records about one segment.
#[derive(Debug, Clone, Copy)]
pub(super) struct SegmentMetaSpec {
    segment_id: SegmentId,
    max_doc: u32,
    num_deleted: u32,
}

impl SegmentMetaSpec {
    pub fn new(segment_id: SegmentId, max_doc: u32, num_deleted: u32) -> Self {
        Self {
            segment_id,
            max_doc,
            num_deleted,
        }
    }

    pub fn id(&self) -> SegmentId {
        self.segment_id
    }

    fn max_doc(&self) -> u32 {
        self.max_doc
    }

    fn num_deleted(&self) -> u32 {
        self.num_deleted
    }

    fn has_deleted_documents(&self) -> bool {
        self.num_deleted > 0
    }
}

/// Serialize an alive bitset in Tantivy's `.del` format:
/// `[u32 max_value LE][ceil(max_value/64) x u64 words LE]`, bit set = alive.
#[turso_macros::allocation_site(crate::alloc::FtsAllocationSite::SnapshotTombstone)]
pub(super) fn alive_bitset_bytes(
    max_doc: u32,
    deleted: &BTreeSet<u32>,
    allocator: &DynAllocator,
) -> Result<DynVec<u8>> {
    let words = (max_doc as usize).div_ceil(64);
    let mut bytes = DynVec::try_with_capacity_in(4 + words * 8, allocator.clone())?;
    bytes.try_extend(max_doc.to_le_bytes())?;
    let mut word_buf = DynVec::try_with_capacity_in(words, allocator.clone())?;
    word_buf.try_extend(std::iter::repeat_n(u64::MAX, words))?;
    // Clear bits at or beyond max_doc in the last word so num_alive_docs is
    // exact; every earlier word is fully below max_doc.
    let tail_bits = max_doc % 64;
    if tail_bits != 0 {
        if let Some(last) = word_buf.last_mut() {
            *last = (1u64 << tail_bits) - 1;
        }
    }
    for doc in deleted {
        if *doc < max_doc {
            word_buf[(*doc / 64) as usize] &= !(1u64 << (*doc % 64));
        }
    }
    for word in word_buf {
        bytes.try_extend(word.to_le_bytes())?;
    }
    Ok(bytes)
}

#[cfg(test)]
fn alive_bitset(max_doc: u32, deleted: &BTreeSet<u32>) -> tantivy::fastfield::AliveBitSet {
    let bytes = alive_bitset_bytes(max_doc, deleted, &DynAllocator::default()).unwrap();
    tantivy::fastfield::AliveBitSet::open(tantivy::directory::OwnedBytes::new(
        bytes.into_iter().collect::<Vec<_>>(),
    ))
}

/// Build the `meta.json` bytes for a snapshot's visible segment set.
///
/// `meta.json` survives as an interface, not a file: Tantivy's `Index::open`
/// wants to deserialize an `IndexMeta`, so we serialize one built from the
/// registry rows. Segments with tombstones get a delete meta pointing at a
/// synthesized `.del` file the snapshot directory serves from the same
/// tombstone set (see `directory`), which makes every query path — including
/// `TopDocs` — honor tombstones at the `SegmentReader` level.
///
/// `scratch` is any index with no meaning of its own; it only mints
/// `SegmentMeta` values (their serialized form is independent of the index
/// they were minted from). `IndexSettings` must be identical across every
/// transaction or a mixed searcher could not read old segments; we pin the
/// default everywhere.
#[turso_macros::allocation_site(crate::alloc::FtsAllocationSite::SnapshotMetadata)]
pub(super) fn synthesize_meta_json(
    scratch: &Index,
    schema: &Schema,
    segments: &[SegmentMetaSpec],
    allocator: &DynAllocator,
) -> Result<DynVec<u8>> {
    let metas = segments
        .iter()
        .map(|segment| {
            let meta = scratch.new_segment_meta(segment.id(), segment.max_doc());
            if segment.has_deleted_documents() {
                meta.with_delete_meta(segment.num_deleted(), FTS2_TOMBSTONE_DELETE_OPSTAMP)
            } else {
                meta
            }
        })
        .collect();
    let meta = IndexMeta {
        index_settings: IndexSettings::default(),
        persisted_custom_extensions: Vec::new(),
        segments: metas,
        schema: schema.clone(),
        opstamp: 0,
        payload: None,
    };
    let mut bytes = FallibleBytesWriter(<DynVec<u8> as TursoVecInExt<u8, DynAllocator>>::new_in(
        allocator.clone(),
    ));
    bytes.write_json(&meta, "FTS meta synthesis failed")?;
    Ok(bytes.0)
}

struct FallibleBytesWriter(DynVec<u8>);

impl FallibleBytesWriter {
    fn write_json(&mut self, value: &impl serde::Serialize, context: &str) -> Result<()> {
        serde_json::to_writer(&mut *self, value).map_err(|error| {
            if error.io_error_kind() == Some(std::io::ErrorKind::OutOfMemory) {
                LimboError::OutOfMemory
            } else {
                LimboError::InternalError(format!("{context}: {error}"))
            }
        })
    }
}

impl Write for FallibleBytesWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0
            .try_extend(buf.iter().copied())
            .map_err(|error| std::io::Error::new(std::io::ErrorKind::OutOfMemory, error))?;
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The synthesized `.del` file name for a segment
/// (`<uuid>.<FTS2_TOMBSTONE_DELETE_OPSTAMP>.del`).
pub(super) fn tombstone_del_file_name(segment_id: &SegmentId) -> String {
    format!(
        "{}.{}.del",
        segment_id.uuid_string(),
        FTS2_TOMBSTONE_DELETE_OPSTAMP
    )
}

/// Append Tantivy's per-file footer (`<json {version, crc}> <u32 len>
/// <u32 magic>`) to synthesized file bytes.
///
/// Every file served through a Tantivy index is read via `ManagedDirectory`,
/// which validates and strips this footer. Segment files captured from a
/// build already carry one; only files we synthesize ourselves (the `.del`
/// bytes derived from tombstone rows) need it added.
const FOOTER_MAGIC_NUMBER: u32 = 1337;

#[turso_macros::allocation_site(crate::alloc::FtsAllocationSite::SnapshotTombstone)]
pub(super) fn with_tantivy_footer(body: DynVec<u8>) -> Result<DynVec<u8>> {
    let crc = crc32fast::hash(&body);
    let footer = serde_json::json!({ "version": tantivy::version(), "crc": crc });
    let payload_start = body.len();
    let mut bytes = FallibleBytesWriter(body);
    bytes.write_json(&footer, "FTS footer synthesis failed")?;
    let payload_len = u32::try_from(bytes.0.len() - payload_start)
        .map_err(|_| LimboError::InternalError("FTS footer payload is too long".into()))?;
    bytes.0.try_extend(payload_len.to_le_bytes())?;
    bytes.0.try_extend(FOOTER_MAGIC_NUMBER.to_le_bytes())?;
    Ok(bytes.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn control_record_round_trips_and_detects_corruption() {
        let control = FtsControl::new(0xdead_beef);
        let bytes = control.encode();
        assert_eq!(
            FtsControl::decode(&bytes).unwrap(),
            ControlRecord::Current(control)
        );

        assert!(FtsControl::decode(&bytes[..bytes.len() - 1]).is_err());
        let mut corrupted = bytes;
        corrupted[9] ^= 0xff;
        assert!(FtsControl::decode(&corrupted).is_err());
    }

    #[test]
    fn control_record_of_another_format_version_reports_its_version() {
        let mut older = FtsControl::new(7);
        older.format_version = 1;
        assert_eq!(
            FtsControl::decode(&older.encode()).unwrap(),
            ControlRecord::OtherVersion(1)
        );
    }

    #[test]
    fn document_tombstone_path_round_trips_the_identity() {
        for raw in [0u128, 1, 0x0123456789abcdef_fedcba9876543210, u128::MAX] {
            let identity = DocumentIdentity::new(raw);
            let path = document_tombstone_path(identity);
            let hex = path.strip_prefix(FTS2_TOMB_PREFIX).unwrap();
            assert_eq!(hex.len(), 32);
            assert_eq!(parse_document_identity(hex).unwrap(), identity);
        }
        assert_eq!(
            document_tombstone_path(DocumentIdentity::new(0x0123456789abcdef_fedcba9876543210)),
            "fts2/tomb/0123456789abcdeffedcba9876543210"
        );
        assert!(parse_document_identity("abc").is_err());
        assert!(parse_document_identity("0123456789abcdef").is_err());
        assert!(parse_document_identity("zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz").is_err());
    }

    #[test]
    fn document_identity_addition_carries_into_high_bits() {
        let identity = DocumentIdentity::new(0x0123456789abcdef_fffffffffffffffe);
        assert_eq!(identity.plus(1).raw(), 0x0123456789abcdef_ffffffffffffffff);
        assert_eq!(identity.plus(2).raw(), 0x0123456789abcdf0_0000000000000000);
        assert_eq!(DocumentIdentity::new(u128::MAX).plus(1).raw(), 0);
    }

    #[test]
    fn segment_identities_map_both_ways_and_find_tombstoned_positions() {
        let identity = DocumentIdentity::new;
        let identities = SegmentIdentities::new(vec![
            identity(500),
            identity(20),
            identity(9_000),
            identity(3),
        ]);
        assert_eq!(identities.identity_of(2), Some(identity(9_000)));
        assert_eq!(identities.identity_of(4), None);
        assert_eq!(identities.position_of(identity(3)), Some(3));
        assert_eq!(identities.position_of(identity(500)), Some(0));
        assert_eq!(identities.position_of(identity(42)), None);

        let few = HashSet::from_iter([identity(20), identity(42)]);
        assert_eq!(identities.tombstoned_positions(&few), BTreeSet::from([1]));
        let many = HashSet::from_iter([3, 20, 500, 9_000, 1, 2].map(identity));
        assert_eq!(
            identities.tombstoned_positions(&many),
            BTreeSet::from([0, 1, 2, 3])
        );
        assert!(identities
            .tombstoned_positions(&HashSet::default())
            .is_empty());
    }

    #[test]
    fn identity_lookup_distinguishes_high_bits() {
        let low = DocumentIdentity::new(7);
        let high = DocumentIdentity::new((1 << 100) | 7);
        let identities = SegmentIdentities::new(vec![high, low]);
        assert_eq!(identities.position_of(high), Some(0));
        assert_eq!(identities.position_of(low), Some(1));
        for tombstones in [
            HashSet::from_iter([high]),
            HashSet::from_iter([high, DocumentIdentity::new(99)]),
        ] {
            assert_eq!(
                identities.tombstoned_positions(&tombstones),
                BTreeSet::from([0])
            );
        }
        assert_eq!(identities.counted_bytes(), 40);
    }

    #[test]
    fn consecutive_identities_keep_only_the_first_one() {
        // A carry into the high 64 bits, and a wrap at the largest identity.
        for first in [u128::from(u64::MAX) - 1, u128::MAX - 1] {
            let first = DocumentIdentity::new(first);
            let identities =
                SegmentIdentities::new((0..4).map(|position| first.plus(position)).collect());
            assert_eq!(identities, SegmentIdentities::Consecutive { first, len: 4 });
            assert_eq!(identities.counted_bytes(), 80);
            for position in 0..4 {
                assert_eq!(identities.identity_of(position), Some(first.plus(position)));
                assert_eq!(identities.position_of(first.plus(position)), Some(position));
            }
            assert_eq!(identities.identity_of(4), None);
            assert_eq!(identities.position_of(first.plus(4)), None);
            assert_eq!(identities.position_of(first.plus(u32::MAX)), None);
            assert_eq!(identities.position_of(DocumentIdentity::new(7)), None);

            let few = HashSet::from_iter([first.plus(1), first.plus(3), DocumentIdentity::new(7)]);
            assert_eq!(
                identities.tombstoned_positions(&few),
                BTreeSet::from([1, 3])
            );
            let many = HashSet::from_iter((0..6).map(|position| first.plus(position)));
            assert_eq!(
                identities.tombstoned_positions(&many),
                BTreeSet::from([0, 1, 2, 3])
            );
        }
    }

    #[test]
    fn sorted_identities_map_both_ways_without_a_position_list() {
        let identity = DocumentIdentity::new;
        let identities = SegmentIdentities::new(vec![
            identity(3),
            identity(20),
            identity(500),
            identity(9_000),
        ]);
        assert!(matches!(
            &identities,
            SegmentIdentities::Listed { positions_by_identity, .. }
                if positions_by_identity.is_empty()
        ));
        assert_eq!(identities.counted_bytes(), 80);
        assert_eq!(identities.identity_of(2), Some(identity(500)));
        assert_eq!(identities.identity_of(4), None);
        assert_eq!(identities.position_of(identity(3)), Some(0));
        assert_eq!(identities.position_of(identity(9_000)), Some(3));
        assert_eq!(identities.position_of(identity(42)), None);

        let few = HashSet::from_iter([identity(20), identity(42)]);
        assert_eq!(identities.tombstoned_positions(&few), BTreeSet::from([1]));
        let many = HashSet::from_iter([3, 20, 500, 9_000, 1, 2].map(identity));
        assert_eq!(
            identities.tombstoned_positions(&many),
            BTreeSet::from([0, 1, 2, 3])
        );
    }

    #[test]
    fn segment_descriptor_round_trips() {
        let segment_id = SegmentId::generate_random();
        let descriptor = SegmentDescriptor {
            segment_id,
            max_doc: 42,
            files: vec![
                SegmentFileEntry {
                    name: format!("{}.term", segment_id.uuid_string()),
                    size: 1234,
                    num_chunks: 1,
                },
                SegmentFileEntry {
                    name: format!("{}.store", segment_id.uuid_string()),
                    size: 5 * 1024 * 1024,
                    num_chunks: 10,
                },
            ],
        };
        let bytes = descriptor.encode().unwrap();
        assert_eq!(
            SegmentDescriptor::decode(segment_id, &bytes).unwrap(),
            descriptor
        );
        assert_eq!(SegmentDescriptor::decode_max_doc(&bytes).unwrap(), 42);

        let mut corrupted = bytes;
        *corrupted.last_mut().unwrap() ^= 0x01;
        assert!(SegmentDescriptor::decode(segment_id, &corrupted).is_err());
        assert!(SegmentDescriptor::decode_max_doc(&corrupted).is_err());

        // A row with a file of zero chunks is refused by both readers.
        let zero_chunks = SegmentDescriptor {
            segment_id,
            max_doc: 42,
            files: vec![SegmentFileEntry {
                name: format!("{}.term", segment_id.uuid_string()),
                size: 0,
                num_chunks: 0,
            }],
        }
        .encode()
        .unwrap();
        assert!(SegmentDescriptor::decode(segment_id, &zero_chunks).is_err());
        assert!(SegmentDescriptor::decode_max_doc(&zero_chunks).is_err());
    }

    #[test]
    fn alive_bitset_marks_exactly_the_tombstoned_docs() {
        let deleted = BTreeSet::from([0u32, 3, 64, 129]);
        let bitset = alive_bitset(130, &deleted);
        assert_eq!(bitset.num_alive_docs(), 130 - deleted.len());
        for doc in 0..130 {
            assert_eq!(
                bitset.is_deleted(doc),
                deleted.contains(&doc),
                "doc {doc} has the wrong liveness"
            );
        }
    }

    #[test]
    fn alive_bitset_with_no_tombstones_keeps_every_doc() {
        let bitset = alive_bitset(65, &BTreeSet::new());
        assert_eq!(bitset.num_alive_docs(), 65);
        assert!(!bitset.is_deleted(64));
    }
}
