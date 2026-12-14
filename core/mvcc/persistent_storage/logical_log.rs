//! MVCC logical log: file format, recovery rules, and durability contract.
//!
//! ## What this file is for
//!
//! The logical log stores committed MVCC operations that are not checkpointed into the main
//! SQLite database file yet. On restart, recovery replays those operations.
//!
//! In normal operation:
//! - commits append transaction frames to `.db-log`;
//! - checkpoint copies data into the DB file, then truncates `.db-log` to 0.
//!
//! ## File layout
//!
//! A logical log file has:
//! - one fixed-size header (`LOG_HDR_SIZE = 56` bytes), then
//! - zero or more transaction frames.
//!
//! ```text
//!     ┌─────────────────────────────────────────┐
//!     │         Log Header (56 bytes)           │
//!     │  magic(4) | ver(1) | flags(1) | len(2)  │
//!     │  salt(8) | reserved(36) | crc32c(4)     │
//!     ├─────────────────────────────────────────┤
//!     │         TX Frame 0                      │
//!     ├─────────────────────────────────────────┤
//!     │         TX Frame 1                      │
//!     ├─────────────────────────────────────────┤
//!     │         ...                             │
//!     └─────────────────────────────────────────┘
//! ```
//!
//! ### Transaction frame (TX Frame)
//!
//! ```text
//!     ┌─────────────────────────────────────────┐
//!     │       TX Header (24 bytes)              │
//!     │  frame_magic(4) | payload_size(8)       │
//!     │  op_count(4) | commit_ts(8)             │
//!     ├─────────────────────────────────────────┤
//!     │       Payload (variable)                │
//!     │                                         │
//!     │  Unencrypted:                           │
//!     │    op entries serialized directly       │
//!     │                                         │
//!     │  Encrypted:                             │
//!     │    chunk_0(ciphertext+tag | nonce)      │
//!     │    chunk_1(ciphertext+tag | nonce)      │
//!     │    ...                                  │
//!     ├─────────────────────────────────────────┤
//!     │       TX Trailer (8 bytes)              │
//!     │  crc32c(4) | end_magic(4)               │
//!     └─────────────────────────────────────────┘
//! ```
//!
//! When encryption is enabled, the recovery payload and any extension block are
//! encrypted together. The log header, TX header, and TX trailer are always
//! written in plaintext. The log header's salt and TX header fields (op_count,
//! commit_ts, and the final chunk's encrypted plaintext size) are bound to the
//! ciphertext as AEAD additional data, so tampering with them will cause
//! decryption to fail. The CRC in the trailer covers the TX header and the body
//! as written on disk (i.e. the ciphertext when encrypted).
//!
//! ### Header fields (56 bytes, little-endian)
//! - `magic: u32` (`LOG_MAGIC`)
//! - `version: u8` (`LOG_VERSION`)
//! - `flags: u8` (bits 1..7 must be zero; bit 0 is currently reserved/ignored)
//! - `hdr_len: u16` (`>= 56`)
//! - `salt: u64` (random salt, regenerated on each log truncation)
//! - `reserved: [u8; 36]` (must be zero for current format)
//! - `hdr_crc32c: u32` (CRC32C of the header with this field zeroed)
//!
//! ### TX Header (`TX_HEADER_SIZE = 24`, `TX_EXT_HEADER_SIZE = 40`)
//! - `frame_magic: u32` (`FRAME_MAGIC` for compact recovery frames,
//!   `EXT_FRAME_MAGIC` when a portable extension block precedes the recovery
//!   payload)
//! - `payload_size: u64` (total bytes of all op entries, pre-encryption)
//! - `op_count: u32`
//! - `commit_ts: u64`
//! - `extension_size: u64` (extension frames only)
//! - `extension_record_count: u32` (extension frames only)
//! - `frame_flags: u32` (extension frames only)
//!
//! ### Payload
//! - When **unencrypted** and no extension block is present: `op_count` operation
//!   entries serialized directly:
//!   - `tag: u8` (`OP_*`)
//!   - `flags: u8` (`OP_FLAG_BTREE_RESIDENT`, `OP_FLAG_PORTABLE_EXTENSION`)
//!   - `table_id: i32` (must be negative)
//!   - `payload_len: sqlite varint`
//!   - `payload: [u8; payload_len]`
//!   - if `OP_FLAG_PORTABLE_EXTENSION` is set:
//!     `extension_len: sqlite varint || extension: [u8; extension_len]`
//! - When an extension block is present, the transaction body is:
//!   `extension_block || recovery_payload`
//! - When **encrypted**: extension block plus recovery payload is split into
//!   fixed-size plaintext chunks
//!   (`ENCRYPTED_PAYLOAD_CHUNK_SIZE`, except the final remainder chunk)
//!   - each chunk is written as `ciphertext(chunk_plain_len + tag_size) | nonce(nonce_size)`
//!   - AEAD additional data:
//!     `salt(8) || plaintext_size_or_zero(8) || op_count(4) || commit_ts(8) || chunk_index(4)` (little-endian)
//!     where the plaintext-size slot is zero for non-final chunks and carries the encrypted
//!     plaintext size only in the final chunk
//!
//! ### TX Trailer (`TX_TRAILER_SIZE = 8`)
//! - `crc32c: u32` (chained CRC32C: `crc32c_append(prev_frame_crc, tx_header || payload)`;
//!   the first frame uses `crc32c(salt.to_le_bytes())` as its seed)
//! - `end_magic: u32` (`END_MAGIC`)
//!
//! ## Operation encoding
//!
//! - `OP_UPSERT_TABLE`: `rowid_varint || table_record_bytes`
//! - `OP_DELETE_TABLE`: `rowid_varint`
//! - `OP_UPSERT_INDEX`: serialized index key record
//! - `OP_DELETE_INDEX`: serialized index key record
//!
//! `OP_FLAG_BTREE_RESIDENT` means the row existed in the B-tree before MVCC started tracking it.
//! Recovery preserves this bit because checkpoint/GC logic depends on it.
//!
//! `OP_FLAG_PORTABLE_EXTENSION` means the op has protobuf-style extension bytes immediately after
//! its main recovery payload. Recovery may ignore those bytes, but the parser must consume them as
//! part of the op.
//!
//! ## Validation behavior
//!
//! The read path (`LogDecoder::parse_next_transaction`) performs strict structural validation (header/trailer
//! fields, reserved bits, table-id sign, op payload shape) plus chained CRC verification.
//!
//! Validation is availability-focused, mirroring SQLite WAL prefix semantics:
//! - torn/incomplete tail at end-of-file is accepted as EOF (previous validated frames remain);
//! - first invalid frame encountered during forward scan is treated as an invalid tail and ignored;
//! - only header corruption fails closed.
//!
//! ## Recovery behavior
//!
//! Recovery (reader + MVCC replay) does this:
//! - validates header first (empty/0-byte file treated as no log);
//! - accepts a valid header with no frames (size `<= LOG_HDR_SIZE`);
//! - reads `persistent_tx_ts_max` from `__turso_internal_mvcc_meta` (the durable replay boundary);
//! - streams frames in commit order until first torn tail;
//! - applies only validated frames whose `commit_ts > persistent_tx_ts_max`;
//! - sets clock to `max(persistent_tx_ts_max, max_replayed_commit_ts) + 1`;
//! - restores writer offset to `last_valid_offset` so torn-tail bytes are overwritten.
//!
//! ## Durability and checkpoint ordering
//!
//! Commit durability:
//! - Append completion must succeed.
//! - Fsync behavior depends on sync mode (`Full` fsyncs per commit; lower modes may defer).
//!
//! Checkpoint ordering (enforced by checkpoint state machine):
//! 1. write committed MVCC versions into pager (WAL);
//! 2. commit pager transaction (data + metadata row in same WAL txn);
//! 3. checkpoint WAL pages into DB file;
//! 4. fsync DB file (unless `SyncMode::Off`);
//! 5. truncate logical log to 0 (regenerates salt in memory; header written with next frame);
//! 6. truncate WAL last.
//!
//! WAL-last is intentional: if crash happens mid-checkpoint, WAL remains a safety net until
//! the DB file is durable.
//!
//! The logical log needs no fsync after step 5. If a crash loses the truncation, the old
//! frames come back, but their `commit_ts` is at or below `persistent_tx_ts_max`, so recovery
//! skips them. A switch from MVCC to WAL mode is different: it fsyncs the log after the
//! checkpoint, before it writes the WAL-mode header, because a database in WAL mode does not
//! open while its logical log has frames.
//!
//! ### Frame Layout: Unencrypted vs Encrypted
//!
//! ```text
//! Unencrypted:
//! ┌──────────────┬──────────────────────────────┬───────────┐
//! │ TX Header    │ Payload                      │ Trailer   │
//! │ (24B plain)  │ Op₀ | Op₁ | Op₂ | ...        │ CRC + End │
//! └──────────────┴──────────────────────────────┴───────────┘
//!
//! Encrypted (chunked):
//! ┌──────────────┬──────────┬──────────┬──────────┬───────────┐
//! │ TX Header    │ Chunk 0  │ Chunk 1  │ Chunk N  │ Trailer   │
//! │ (24B plain)  │ ct|n     │ ct|n     │ ct|n     │ CRC + End │
//! └──────────────┴──────────┴──────────┴──────────┴───────────┘
//!                     │
//!                     ▼
//!               ┌───────────────────────────┬───────┐
//!               │ ciphertext (plain + tag)  │ nonce │
//!               └───────────────────────────┴───────┘
//! ```
//!
//! Each chunk encrypted with AAD (32B):
//! ```text
//! ┌────────┬────────────────────┬──────────┬────────────┬─────────────┐
//! │salt (8)│plaintext_size_or_0 │op_cnt (4)│commit_ts(8)│chunk_idx (4)│
//! └────────┴────────────────────┴──────────┴────────────┴─────────────┘
//!           ↑
//!           └── encrypted plaintext size only in final chunk; zero for all others
//! ```
//!
//! ### How Plaintext Payload Is Split Into Chunks
//!
//! ```text
//! Plaintext payload for a frame without a transaction extension
//! (serialized ops, payload_size bytes):
//!
//! ┌──────┬──────┬────────────┬──────────┬──────┬────────────┬──────┬──────┬──────┬───────┐
//! │ Op₀  │ Op₁  │    Op₂     │   Op₃    │ Op₄  │    Op₅     │ Op₆  │ Op₇  │ Op₈  │ Op₉   │
//! └──────┴──────┴─────┼──────┴──────────┴──────┴──────┼─────┴──────┴──────┴──────┴───────┘
//!                     │                               │
//!               32 KB boundary                   64 KB boundary
//!
//! Chunking splits at fixed 32 KB boundaries — ops may straddle them:
//!
//!   Chunk 0 (32 KB)              Chunk 1 (32 KB)              Chunk 2 (remainder)
//! ┌──────┬──────┬──────┐     ┌──────┬──────┬──────┬──────┐   ┌──────┬──────┬──────┬──────┐
//! │ Op₀  │ Op₁  │ Op₂▌ │     │▐Op₂  │ Op₃  │ Op₄  │ Op₅▌ │   │▐Op₅  │ Op₆  │ Op₇  │ ...  │
//! └──────┴──────┴──────┘     └──────┴──────┴──────┴──────┘   └──────┴──────┴──────┴──────┘
//!                ├─── Op₂ split across chunks 0 & 1 ───┤              │
//!                                          ├── Op₅ split across chunks 1 & 2 ──┤
//!
//!   Op₂ starts in chunk 0, ends in chunk 1.  The reader decrypts every chunk
//!   of the frame into one plaintext buffer before parsing ops from it.
//!
//!             │                          │                       │
//!             ▼                          ▼                       ▼
//!       ┌───────────┬────┐         ┌───────────┬────┐     ┌───────────┬────┐
//!       │ciphertext₀│ N₀ │         │ciphertext₁│ N₁ │     │ciphertext₂│ N₂ │
//!       │(32KB+tag) │    │         │(32KB+tag) │    │     │(rem+tag)  │    │
//!       └───────────┴────┘         └───────────┴────┘     └───────────┴────┘
//!        on-disk chunk blob         on-disk chunk blob     on-disk chunk blob
//!
//! Each chunk is encrypted independently with AEAD. The reader decrypts the chunks
//! in order into one plaintext buffer, so an op that straddles a chunk boundary
//! is contiguous when it is parsed.
//! ```
//!
//! ## Non-goal
//!
//! Frame-level atomicity only: torn tails are discarded; partially written frames are not salvaged.

use crate::io::{FileSyncType, SharedBufferData};
use crate::sync::atomic::{AtomicUsize, Ordering};
use crate::sync::Arc;
use crate::turso_assert;
use crate::types::IOResultOr;
use crate::{
    alloc::ConcurrentAllocator,
    io::{start_in_group, CompletionGroup, ReadComplete},
    io_yield_one,
    mvcc::database::{LogRecord, MVTableId, Row, RowID, RowKey, RowVersion, SortableIndexKey},
    storage::sqlite3_ondisk::{
        read_varint, read_varint_partial, varint_len, write_varint, DatabaseHeader,
    },
    types::{IOCompletions, IOResult, IndexInfo},
    util::IOExt as _,
    Buffer, Completion, CompletionError, LimboError, Result,
};
use turso_macros::spec;

use crate::storage::encryption::EncryptionContext;
use crate::File;

mod decoder;
#[cfg(feature = "conn_raw_api")]
pub mod frame_codec;
mod serializer;
use decoder::{Decode, DecodeResult, LogDecoder};
use serializer::EncryptedPayload;
#[cfg(feature = "conn_raw_api")]
use serializer::{
    extension_record_len, ExtensionRecord, PortableChangePayload, PortableEndOffsetCtx,
};
pub(crate) use serializer::{log_write, LogBufferWrite, LogChunkStream, LogSerializer};
#[cfg(feature = "conn_raw_api")]
pub(crate) use serializer::{
    ProtoKey, ProtoSint64, ProtoVarint, PROTO_WIRE_LENGTH_DELIMITED, PROTO_WIRE_VARINT,
};

/// Logical log size in bytes at which a committing transaction will trigger a checkpoint.
/// Default to the size of 1000 SQLite WAL frames; disable by setting a negative value.
pub const DEFAULT_LOG_CHECKPOINT_THRESHOLD: i64 = 4120 * 1000;

/// Chain state of a serialized logical-log frame, delivered to
/// [`OnSerializationComplete`] observers.
///
/// `start_crc32c` is the committed running CRC immediately before this frame
/// (the chain seed for the frame), and `end_crc32c` is the running CRC after
/// it. For a deferred write these describe the *pending* chain position: the
/// log's own running CRC only advances to `end_crc32c` once the commit is
/// accepted via `advance_offset_after_success`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LogTxFrameInfo {
    /// Writer offset of the frame's first byte (the log's `offset` before this
    /// write; includes the 56-byte log-header region for the first write).
    pub logical_start_offset: u64,
    /// Committed running CRC immediately before this frame.
    pub start_crc32c: u32,
    /// Running CRC after this frame (equals the frame's trailer CRC).
    pub end_crc32c: u32,
}

/// Optional callback invoked after serialization with shared ownership of the
/// serialized frame bytes and the frame's chain state, before the disk write.
pub type OnSerializationComplete<'a> =
    Option<&'a dyn Fn(SharedBufferData, LogTxFrameInfo) -> crate::Result<()>>;

const LOG_MAGIC: u32 = 0x4C4D4C32; // "LML2" in LE
const LOG_VERSION_V2: u8 = 2;
const LOG_VERSION: u8 = 3;
pub const LOG_HDR_SIZE: usize = 56;
const LOG_HDR_SALT_START: usize = 8;
const LOG_HDR_SALT_SIZE: usize = 8;
const LOG_HDR_RESERVED_START: usize = LOG_HDR_SALT_START + LOG_HDR_SALT_SIZE; // 16
const LOG_HDR_CRC_START: usize = 52;
const LOG_HDR_RESERVED_SIZE: usize = LOG_HDR_CRC_START - LOG_HDR_RESERVED_START; // 36
pub const FRAME_MAGIC: u32 = 0x5854564D; // "MVTX" in LE
pub const EXT_FRAME_MAGIC: u32 = 0x5845564D; // "MVEX" in LE
const END_MAGIC: u32 = 0x4554564D; // "MVTE" in LE

// Size of each chunk before encryption (i.e. before tag/nonce overhead is added)
pub const ENCRYPTED_PAYLOAD_CHUNK_SIZE: usize = 32 * 1024;
// Fixed AAD width for one encrypted chunk:
// salt(8) + payload_size_or_zero(8) + op_count(4) + commit_ts(8) + chunk_index(4).
const ENCRYPTED_CHUNK_AAD_SIZE: usize = 32;

const OP_UPSERT_TABLE: u8 = 0;
const OP_DELETE_TABLE: u8 = 1;
const OP_UPSERT_INDEX: u8 = 2;
const OP_DELETE_INDEX: u8 = 3;
/// Frame-local database-header mutation (payload = serialized `DatabaseHeader`).
const OP_UPDATE_HEADER: u8 = 4;

const OP_FLAG_BTREE_RESIDENT: u8 = 1 << 0;
const OP_FLAG_PORTABLE_EXTENSION: u8 = 1 << 1;
const OP_ALLOWED_FLAGS: u8 = OP_FLAG_BTREE_RESIDENT | OP_FLAG_PORTABLE_EXTENSION;
const OP_EXT_FIELD_DELETE_IDENTITY_RECORD: u64 = 1;
const OP_EXT_FIELD_DELETE_PK_RECORD: u64 = 2;
const OP_EXT_FIELD_DELETE_ROWID: u64 = 3;

struct DeletePortableExtension {
    identity_record: crate::ValueBlob,
    pk_record: crate::ValueBlob,
}

impl Default for DeletePortableExtension {
    fn default() -> Self {
        Self {
            identity_record: crate::alloc::vec![],
            pk_record: crate::alloc::vec![],
        }
    }
}

const TX_HEADER_SIZE_V2: usize = 24; // FRAME_MAGIC(4) + payload_size(8) + op_count(4) + commit_ts(8)
const TX_HEADER_SIZE: usize = TX_HEADER_SIZE_V2;
// LML3 extension frames keep the recovery fields first, then append portable
// metadata. Compact frames use the 24-byte recovery header and normal
// FRAME_MAGIC; extension frames use EXT_FRAME_MAGIC and this 40-byte header.
pub(crate) const TX_EXT_HEADER_SIZE: usize =
    TX_HEADER_SIZE + 8 /* extension_size */ + 4 /* extension_record_count */ + 4 /* frame_flags */;
const TX_TRAILER_SIZE: usize = 8; // crc32c(4) + END_MAGIC(4)
const TX_MIN_FRAME_SIZE: usize = TX_HEADER_SIZE + TX_TRAILER_SIZE; // 32
const TX_FRAME_FLAG_HAS_EXTENSION_BLOCK: u32 = 1 << 0;
const EXTENSION_RECORD_HEADER_SIZE: usize = 8; // type(u16) + flags(u16) + len(u32)
const EXTENSION_TYPE_PORTABLE_CHANGES: u16 = 1;

/// Total bytes pre-reserved at the front of a `LogRecord::buf`.
pub(crate) const LOG_RECORD_PREFIX_SIZE: usize = LOG_HDR_SIZE + TX_HEADER_SIZE;

fn encrypted_payload_chunk_count(payload_size: usize, chunk_size: usize) -> usize {
    if payload_size == 0 {
        0
    } else {
        payload_size.div_ceil(chunk_size)
    }
}

/// Returns how many plaintext bytes belong to `chunk_index` before encryption.
/// If the payload fits within a chunk, then that is the length.
/// If a payload spans over multiple chunks, then except the last chunk rest of the chunks
/// will have `chunk_size` plaintext and the last one will have the remainder.
fn encrypted_chunk_plaintext_len(
    payload_size: usize,
    chunk_index: usize,
    chunk_size: usize,
) -> Result<usize> {
    let chunk_start = chunk_index.checked_mul(chunk_size).ok_or_else(|| {
        LimboError::Corrupt(format!(
            "encrypted chunk offset overflow: chunk_index={chunk_index}, chunk_size={chunk_size}"
        ))
    })?;
    if chunk_start >= payload_size {
        return Err(LimboError::Corrupt(format!(
            "encrypted chunk index {chunk_index} out of range for payload_size={payload_size}"
        )));
    }
    Ok((payload_size - chunk_start).min(chunk_size))
}

/// On-disk size of one encrypted chunk: `plaintext_len + tag + nonce`.
fn encrypted_chunk_blob_size(
    plaintext_len: usize,
    tag_size: usize,
    nonce_size: usize,
) -> Result<usize> {
    plaintext_len
        .checked_add(tag_size)
        .and_then(|size| size.checked_add(nonce_size))
        .ok_or_else(|| {
            LimboError::Corrupt(format!(
                "encrypted chunk size overflow: plaintext={plaintext_len}, tag={tag_size}, nonce={nonce_size}"
            ))
        })
}

/// Total on-disk size of an encrypted payload: the sum of every chunk's
/// `plaintext_len + tag + nonce`. The last chunk may be shorter than `chunk_size`.
fn encrypted_payload_blob_size(
    payload_size: usize,
    chunk_size: usize,
    tag_size: usize,
    nonce_size: usize,
) -> Result<usize> {
    let chunk_count = encrypted_payload_chunk_count(payload_size, chunk_size);
    if chunk_count == 0 {
        return Ok(0);
    }

    let full_chunk_on_disk = encrypted_chunk_blob_size(chunk_size, tag_size, nonce_size)?;
    let full_chunks_total = full_chunk_on_disk
        .checked_mul(chunk_count.saturating_sub(1))
        .ok_or_else(|| LimboError::Corrupt("encrypted payload total size overflow".to_string()))?;
    let last_plaintext_len =
        encrypted_chunk_plaintext_len(payload_size, chunk_count - 1, chunk_size)?;
    let last_chunk_on_disk = encrypted_chunk_blob_size(last_plaintext_len, tag_size, nonce_size)?;
    full_chunks_total
        .checked_add(last_chunk_on_disk)
        .ok_or_else(|| LimboError::Corrupt("encrypted payload total size overflow".to_string()))
}

fn build_encrypted_chunk_aad(
    salt: u64,
    payload_size_in_aad: Option<u64>,
    op_count: u32,
    commit_ts: u64,
    chunk_index: u32,
) -> [u8; ENCRYPTED_CHUNK_AAD_SIZE] {
    let mut aad = [0u8; ENCRYPTED_CHUNK_AAD_SIZE];
    aad[..8].copy_from_slice(&salt.to_le_bytes());
    if let Some(payload_size) = payload_size_in_aad {
        aad[8..16].copy_from_slice(&payload_size.to_le_bytes());
    }
    aad[16..20].copy_from_slice(&op_count.to_le_bytes());
    aad[20..28].copy_from_slice(&commit_ts.to_le_bytes());
    aad[28..32].copy_from_slice(&chunk_index.to_le_bytes());
    aad
}

/// Log's Header, the first 56 bytes of any logical log file.
#[derive(Clone, Debug)]
pub struct LogHeader {
    version: u8,
    flags: u8,
    hdr_len: u16,
    pub(crate) salt: u64,
    hdr_crc32c: u32,
    reserved: [u8; LOG_HDR_RESERVED_SIZE],
}

impl LogHeader {
    pub(crate) fn new(io: &Arc<dyn crate::IO>) -> Self {
        Self::new_with_version(io, LOG_VERSION)
    }

    fn new_with_version(io: &Arc<dyn crate::IO>, version: u8) -> Self {
        turso_assert!(
            version == LOG_VERSION_V2 || version == LOG_VERSION,
            "unsupported logical log header version: {version}"
        );
        Self {
            version,
            flags: 0,
            hdr_len: LOG_HDR_SIZE as u16,
            salt: io.generate_random_number() as u64,
            hdr_crc32c: 0,
            reserved: [0; LOG_HDR_RESERVED_SIZE],
        }
    }

    fn encode(&self) -> [u8; LOG_HDR_SIZE] {
        let mut buf = [0u8; LOG_HDR_SIZE];
        buf[0..4].copy_from_slice(&LOG_MAGIC.to_le_bytes());
        buf[4] = self.version;
        buf[5] = self.flags;
        buf[6..8].copy_from_slice(&self.hdr_len.to_le_bytes());
        buf[LOG_HDR_SALT_START..LOG_HDR_SALT_START + LOG_HDR_SALT_SIZE]
            .copy_from_slice(&self.salt.to_le_bytes());
        buf[LOG_HDR_RESERVED_START..LOG_HDR_CRC_START].copy_from_slice(&self.reserved);

        let crc = crc32c::crc32c(&buf);
        buf[LOG_HDR_CRC_START..LOG_HDR_SIZE].copy_from_slice(&crc.to_le_bytes());
        buf
    }

    fn decode(buf: &[u8]) -> Result<Self> {
        if buf.len() < LOG_HDR_SIZE {
            return Err(LimboError::Corrupt(
                "Logical log header too small".to_string(),
            ));
        }
        let magic = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]);
        if magic != LOG_MAGIC {
            return Err(LimboError::Corrupt("Invalid logical log magic".to_string()));
        }
        let version = buf[4];
        if version != LOG_VERSION && version != LOG_VERSION_V2 {
            return Err(LimboError::Corrupt(format!(
                "Unsupported logical log version {version}"
            )));
        }
        let flags = buf[5];
        if flags & 0b1111_1110 != 0 {
            return Err(LimboError::Corrupt(
                "Invalid logical log header flags".to_string(),
            ));
        }
        let hdr_len = u16::from_le_bytes([buf[6], buf[7]]);
        if hdr_len as usize != LOG_HDR_SIZE {
            return Err(LimboError::Corrupt(format!(
                "Invalid logical log header length {hdr_len}"
            )));
        }
        if buf.len() < hdr_len as usize {
            return Err(LimboError::Corrupt(
                "Logical log header shorter than hdr_len".to_string(),
            ));
        }
        let hdr_crc32c = u32::from_le_bytes([
            buf[LOG_HDR_CRC_START],
            buf[LOG_HDR_CRC_START + 1],
            buf[LOG_HDR_CRC_START + 2],
            buf[LOG_HDR_CRC_START + 3],
        ]);
        let mut crc_buf = [0u8; LOG_HDR_SIZE];
        crc_buf.copy_from_slice(&buf[..LOG_HDR_SIZE]);
        crc_buf[LOG_HDR_CRC_START..LOG_HDR_SIZE].fill(0);
        let expected_crc = crc32c::crc32c(&crc_buf);
        if expected_crc != hdr_crc32c {
            return Err(LimboError::Corrupt(
                "Logical log header checksum mismatch".to_string(),
            ));
        }

        let salt = u64::from_le_bytes([
            buf[LOG_HDR_SALT_START],
            buf[LOG_HDR_SALT_START + 1],
            buf[LOG_HDR_SALT_START + 2],
            buf[LOG_HDR_SALT_START + 3],
            buf[LOG_HDR_SALT_START + 4],
            buf[LOG_HDR_SALT_START + 5],
            buf[LOG_HDR_SALT_START + 6],
            buf[LOG_HDR_SALT_START + 7],
        ]);

        let mut reserved = [0u8; LOG_HDR_RESERVED_SIZE];
        reserved.copy_from_slice(&buf[LOG_HDR_RESERVED_START..LOG_HDR_CRC_START]);
        if reserved.iter().any(|b| *b != 0) {
            return Err(LimboError::Corrupt(
                "Logical log header reserved bytes must be zero".to_string(),
            ));
        }

        Ok(Self {
            version,
            flags,
            hdr_len,
            salt,
            hdr_crc32c,
            reserved,
        })
    }
}

/// Derives the initial CRC seed from the header salt.
/// The salt is mixed into a 32-bit CRC state that seeds the first frame's checksum.
fn derive_initial_crc(salt: u64) -> u32 {
    crc32c::crc32c(&salt.to_le_bytes())
}

/// A file operation that changes the log header, issued but not yet published
/// to the in-memory log state.
struct PendingHeaderChange {
    /// Becomes `LogicalLog::header` once `completion` succeeded.
    header: LogHeader,
    /// The header write, or the truncate that empties the file.
    completion: Completion,
    /// `completion` truncates the file to zero bytes, so once it succeeded the
    /// log holds no frames.
    empties_log: bool,
}

#[cfg_attr(feature = "aristo-instr", derive(aristo::instrument::Inspect))]
pub struct LogicalLog {
    pub file: Arc<dyn File>,
    io: Arc<dyn crate::IO>,
    pub offset: u64,
    #[cfg_attr(feature = "aristo-instr", inspect(ret = Option<u8>, with = |h| h.as_ref().map(|x| x.version), name = "header_version"))]
    header: Option<LogHeader>,
    /// Running CRC state for chained checksums. Seeded from the header salt;
    /// updated after each committed frame. The next frame's CRC is computed as
    /// `crc32c_append(running_crc, frame_bytes)`.
    pub running_crc: u32,
    /// Pending CRC from a deferred-offset write. Applied by
    /// `advance_offset_after_success` so that an abandoned write
    /// doesn't corrupt the chain.
    #[cfg_attr(feature = "aristo-instr", inspect(name = "pending_running_crc"))]
    pending_running_crc: Option<u32>,
    /// A header write or truncate whose result has not been looked at yet; see
    /// `publish_finished_header_change`.
    pending_header_change: Option<PendingHeaderChange>,
    encryption_ctx: Option<EncryptionContext>,
    /// Plaintext bytes per encrypted payload chunk. Production uses the fixed format constant;
    /// tests may override via `new_with_encrypted_payload_chunk_size_for_test`.
    encrypted_payload_chunk_size: usize,
    max_appended_commit_ts: u64,
}

#[cfg(feature = "aristo-instr")]
impl LogicalLog {
    /// Harness accessor: the logical-log write cursor and running CRC as one
    /// owned snapshot, read by the durability-ordering (DOI) differential tests.
    /// Both underlying fields are already `pub`; this pairs them under the exact
    /// symbol the routed conformance tests expect.
    pub fn read_logicallog_offset_crc(&self) -> (u64, u32) {
        (self.offset, self.running_crc)
    }
}

impl LogicalLog {
    fn new_internal(
        file: Arc<dyn File>,
        io: Arc<dyn crate::IO>,
        encryption_ctx: Option<EncryptionContext>,
        encrypted_payload_chunk_size: usize,
    ) -> Self {
        Self {
            file,
            io,
            offset: 0,
            header: None,
            running_crc: 0,
            pending_running_crc: None,
            pending_header_change: None,
            encryption_ctx,
            encrypted_payload_chunk_size,
            max_appended_commit_ts: 0,
        }
    }

    pub fn new(
        file: Arc<dyn File>,
        io: Arc<dyn crate::IO>,
        encryption_ctx: Option<EncryptionContext>,
    ) -> Self {
        Self::new_internal(file, io, encryption_ctx, ENCRYPTED_PAYLOAD_CHUNK_SIZE)
    }

    #[cfg(test)]
    fn new_with_payload_chunk_size(
        file: Arc<dyn File>,
        io: Arc<dyn crate::IO>,
        encryption_ctx: Option<EncryptionContext>,
        encrypted_payload_chunk_size: usize,
    ) -> Self {
        Self::new_internal(file, io, encryption_ctx, encrypted_payload_chunk_size)
    }

    pub(crate) fn set_header(&mut self, header: LogHeader) {
        self.finish_pending_header_change();
        self.running_crc = derive_initial_crc(header.salt);
        self.header = Some(header);
    }

    pub(crate) fn encryption_ctx(&self) -> Option<&EncryptionContext> {
        self.encryption_ctx.as_ref()
    }

    /// Wraps the pre-serialized payload (`tx.buf`) with the log/TX framing
    /// — optional log header, TX header, optional chunked encryption, CRC
    /// trailer — and pwrites the resulting frame to disk.
    ///
    /// `advance_offset_immediately`: when true, the writer offset advances right
    /// after the pwrite (checkpoint path). When false, the offset stays behind
    /// until `advance_offset_after_success` is called (MVCC commit path).
    #[spec(
        requires: self.pending_running_crc.is_none(),
        // A finished header write or truncate that the body publishes first can
        // move the offset, so the offset is checked only when none was pending.
        captures: [
            self.offset as old_offset,
            self.pending_header_change.is_some() as header_change_pending,
        ],
        ensures: |out| match out {
            Ok((_, bytes)) if advance_offset_immediately => {
                (header_change_pending || self.offset == old_offset + *bytes)
                    && self.pending_running_crc.is_none()
            }
            Ok(_) => {
                (header_change_pending || self.offset == old_offset)
                    && self.pending_running_crc.is_some()
            }
            Err(_) => true,
        },
    )]
    fn frame_and_pwrite_tx(
        &mut self,
        mut tx: LogRecord,
        advance_offset_immediately: bool,
        on_serialization_complete: OnSerializationComplete<'_>,
    ) -> Result<(Completion, u64)> {
        self.finish_pending_header_change();
        let op_count = tx.op_count;
        let commit_ts = tx.tx_timestamp;
        self.max_appended_commit_ts = self.max_appended_commit_ts.max(commit_ts);
        // `tx.buf` is laid out as:
        //   [LOG_HDR slot (56B, zeros)] [TX_HEADER slot (24B, zeros)] [payload]
        debug_assert!(
            tx.buf.len() >= LOG_RECORD_PREFIX_SIZE,
            "LogRecord buf missing pre-reserved framing prefix"
        );
        let payload_size = tx.buf.len() - LOG_RECORD_PREFIX_SIZE;
        let payload_size_u64 = payload_size as u64;

        // Every commit from a portable-enabled writer gets an extension block,
        // including one whose portable object map is empty. A transaction that
        // touches only internal objects (`turso_sync_*`, `turso_cdc*`,
        // `sqlite_*`, indexes) would otherwise be written as a plain frame with
        // recovery ops, which is byte-identical to pre-portable LML2 history: a
        // reader planning a logical sync range cannot tell "no user-visible
        // changes here" from "user data this reader cannot replay", so it must
        // refuse the range. Emitting the block makes the empty change set
        // explicit; readers that decode it produce no ops for the frame.
        #[cfg(feature = "conn_raw_api")]
        let portable_changes_enabled = tx.portable_changes_enabled
            || tx.portable_changes_required
            || !tx.portable_changes.is_empty();
        #[cfg(not(feature = "conn_raw_api"))]
        let portable_changes_enabled = false;
        let has_portable_changes = portable_changes_enabled;

        // 1. Ensure we have a log header object (created lazily on first write).
        // The first frame of an empty log is always written under an LML3
        // header, so a later portable frame never needs the header rewritten.
        let is_first_write = self.offset == 0;
        if is_first_write && self.header.is_none() {
            let header = LogHeader::new(&self.io);
            self.running_crc = derive_initial_crc(header.salt);
            self.header = Some(header);
        }
        let header = self
            .header
            .as_mut()
            .expect("log header must be set before writing");
        if header.version == LOG_VERSION_V2 {
            if is_first_write {
                header.version = LOG_VERSION;
            } else if portable_changes_enabled {
                return Err(LimboError::InternalError(
                    "portable logical changes require logical log header upgrade before append"
                        .to_string(),
                ));
            }
        }
        if has_portable_changes {
            LogSerializer::new(&mut tx.buf).insert(
                LOG_RECORD_PREFIX_SIZE,
                [0u8; TX_EXT_HEADER_SIZE - TX_HEADER_SIZE],
            )?;
        }

        let tx_header_size = if has_portable_changes {
            TX_EXT_HEADER_SIZE
        } else {
            TX_HEADER_SIZE
        };
        let frame_payload_start = LOG_HDR_SIZE + tx_header_size;

        #[cfg(feature = "conn_raw_api")]
        let extension_size = if has_portable_changes {
            let encryption_overhead = self
                .encryption_ctx
                .as_ref()
                .map(|enc_ctx| (enc_ctx.tag_size(), enc_ctx.nonce_size()));
            let portable_changes = PortableChangePayload::with_stable_end_offset(
                PortableEndOffsetCtx {
                    write_offset: self.offset,
                    includes_log_header: is_first_write,
                    tx_header_size,
                    recovery_payload_size: payload_size,
                    encrypted_payload_chunk_size: self.encrypted_payload_chunk_size,
                    encryption_overhead,
                },
                tx.tx_timestamp,
                &tx.portable_changes,
            )?;
            let extension =
                ExtensionRecord::new(EXTENSION_TYPE_PORTABLE_CHANGES, 0, portable_changes);
            let extension_size =
                u64::try_from(extension_record_len(&extension)?).map_err(|_| {
                    LimboError::InternalError("Logical log extension size exceeds u64".to_string())
                })?;
            LogSerializer::new(&mut tx.buf)
                .insert_portable_extension(frame_payload_start, extension)?;
            extension_size
        } else {
            0
        };
        #[cfg(not(feature = "conn_raw_api"))]
        let extension_size = 0u64;
        let plaintext_size = tx.buf.len() - frame_payload_start;

        // 2. Build the on-disk payload. Unencrypted is the zero-shift fast
        // path: plaintext is already after the TX header. Extension frames are
        // laid out as `extension_block || recovery_payload`, so raw-log
        // consumers can load transaction metadata before scanning recovery ops.
        // Encrypted frames encrypt both parts as one authenticated body.
        if let Some(enc_ctx) = &self.encryption_ctx {
            let salt = self
                .header
                .as_ref()
                .expect("log header must be set before writing")
                .salt;
            LogSerializer::new(&mut tx.buf).encrypt_payload_in_place(EncryptedPayload {
                enc_ctx,
                payload_start: frame_payload_start,
                plaintext_size,
                chunk_size: self.encrypted_payload_chunk_size,
                salt,
                op_count,
                commit_ts,
            })?;
        }
        // Unencrypted: plaintext bytes are already in place after the TX header.

        // 3. Backfill TX HEADER at offset LOG_HDR_SIZE:
        //    FRAME_MAGIC(4) | payload_size(8) | op_count(4) | commit_ts(8)
        // Extension frames use EXT_FRAME_MAGIC and append:
        //    | extension_size(8) | extension_record_count(4) | frame_flags(4)
        let tx_header_start = LOG_HDR_SIZE;
        let frame_magic = if has_portable_changes {
            EXT_FRAME_MAGIC
        } else {
            FRAME_MAGIC
        };
        tx.buf[tx_header_start..tx_header_start + 4].copy_from_slice(&frame_magic.to_le_bytes());
        tx.buf[tx_header_start + 4..tx_header_start + 12]
            .copy_from_slice(&payload_size_u64.to_le_bytes());
        tx.buf[tx_header_start + 12..tx_header_start + 16].copy_from_slice(&op_count.to_le_bytes());
        tx.buf[tx_header_start + 16..tx_header_start + 24]
            .copy_from_slice(&commit_ts.to_le_bytes());
        if has_portable_changes {
            tx.buf[tx_header_start + 24..tx_header_start + 32]
                .copy_from_slice(&extension_size.to_le_bytes());
            tx.buf[tx_header_start + 32..tx_header_start + 36].copy_from_slice(&1u32.to_le_bytes());
            tx.buf[tx_header_start + 36..tx_header_start + 40]
                .copy_from_slice(&TX_FRAME_FLAG_HAS_EXTENSION_BLOCK.to_le_bytes());
        }

        // 4. TX TRAILER (8 bytes): crc32c(4, le u32) | END_MAGIC(4)
        // CRC is chained: seeded from running_crc (salt-derived, or previous
        // frame's CRC), covers TX_HEADER (24 B) + payload (encrypted or plain).
        // The log header is NOT part of the CRC chain — it has its own header
        // CRC stored within its 56 bytes.
        let payload_end = tx.buf.len();
        let crc = crc32c::crc32c_append(self.running_crc, &tx.buf[tx_header_start..payload_end]);
        LogSerializer::new(&mut tx.buf).serialize_tx_trailer(crc)?;

        // 5. Fill the LOG_HDR slot (first-write only). Non-first-write
        // commits leave it as zeros; those bytes never reach disk because
        // the shared view exposes only `data[LOG_HDR_SIZE..]` below.
        if is_first_write {
            let header_bytes = self.header.as_ref().unwrap().encode();
            tx.buf[..LOG_HDR_SIZE].copy_from_slice(&header_bytes);
        }

        // 6. Observer hook: gets shared ownership of a zero-copy view into the
        // on-disk bytes.
        let raw = Arc::new(tx.buf.into_boxed_slice());
        let shared = if is_first_write {
            SharedBufferData::new(raw)
        } else {
            SharedBufferData::new_view(raw, LOG_HDR_SIZE)
        };
        if let Some(cb) = on_serialization_complete {
            // `self.running_crc` has not been touched yet in this write: it is
            // still the committed pre-frame chain value (seeded from the salt
            // above on first write), so it is the frame's start CRC.
            cb(
                shared.clone(),
                LogTxFrameInfo {
                    logical_start_offset: self.offset,
                    start_crc32c: self.running_crc,
                    end_crc32c: crc,
                },
            )?;
        }

        // 7. Hand off `tx.buf` to the I/O layer without copying. For
        // non-first-write commits, the Buffer wrapper exposes only
        // `data[LOG_HDR_SIZE..]` so the unused 56-byte prefix never reaches
        // disk: a single pwrite, no shift.
        let buffer = Arc::new(Buffer::new_shared_data(shared));
        let buffer_len = buffer.len();
        let c = Completion::new_write(move |res: Result<i32, CompletionError>| {
            let Ok(bytes_written) = res else {
                return;
            };
            turso_assert!(
                bytes_written == buffer_len as i32,
                "wrote({bytes_written}) != expected({buffer_len})"
            );
        });

        let c = self.file.pwrite(self.offset, buffer, c)?;
        if advance_offset_immediately {
            self.offset += buffer_len as u64;
            self.running_crc = crc;
        } else {
            self.pending_running_crc = Some(crc);
        }
        Ok((c, buffer_len as u64))
    }

    /// Writes a transaction to the log and immediately advances the writer offset.
    /// Used for checkpoint-initiated writes where no two-phase commit is needed.
    pub fn log_tx(&mut self, tx: LogRecord) -> Result<Completion> {
        let (c, _) = self.frame_and_pwrite_tx(tx, true, None)?;
        Ok(c)
    }

    pub fn upgrade_header_for_log_tx(&mut self, tx: &LogRecord) -> Result<Option<Completion>> {
        #[cfg(feature = "conn_raw_api")]
        let portable_changes_enabled =
            tx.portable_changes_enabled || !tx.portable_changes.is_empty();
        #[cfg(not(feature = "conn_raw_api"))]
        let portable_changes_enabled = {
            let _ = tx;
            false
        };

        // A frame must not be written while a header write or truncate is in
        // flight: its offset and CRC chain depend on whether that operation
        // succeeds, and a truncate could cut it.
        self.publish_finished_header_change();
        if let Some(pending) = &self.pending_header_change {
            return Ok(Some(pending.completion.clone()));
        }

        if !portable_changes_enabled || self.offset == 0 {
            return Ok(None);
        }

        let header = self.header.as_ref().ok_or_else(|| {
            LimboError::InternalError(
                "Logical log header not initialized before portable upgrade".to_string(),
            )
        })?;
        if header.version != LOG_VERSION_V2 {
            return Ok(None);
        }
        let mut upgraded_header = header.clone();
        upgraded_header.version = LOG_VERSION;

        let c = self.write_header_and_publish_on_success(upgraded_header, None)?;
        Ok(Some(c))
    }

    /// Writes a transaction to the log but does NOT advance the writer offset.
    /// Returns `(completion, bytes_written)`. The caller must call
    /// `advance_offset_after_success(bytes)` after confirming the commit succeeded.
    ///
    /// If `on_serialization_complete` is provided, it is called with shared
    /// ownership of the framed bytes and the frame's [`LogTxFrameInfo`] chain
    /// state after framing but before the disk write.
    pub fn log_tx_deferred_offset(
        &mut self,
        tx: LogRecord,
        on_serialization_complete: OnSerializationComplete<'_>,
    ) -> Result<(Completion, u64)> {
        self.frame_and_pwrite_tx(tx, false, on_serialization_complete)
    }

    #[aristo::intent("the in-memory log offset advances only after the corresponding frame pwrite has completed durably", id = "aristos:logical_log_inmemory_offset_advances_after_durable_write", verify = "full")]
    pub fn advance_offset_after_success(&mut self, bytes: u64) {
        self.offset = self
            .offset
            .checked_add(bytes)
            .expect("logical log offset overflow");
        self.running_crc = self
            .pending_running_crc
            .take()
            .expect("advance_offset_after_success called without pending deferred write");
    }

    /// Discard the pending running CRC staged by a deferred write whose
    /// two-phase commit aborted before the offset advanced.
    ///
    /// This must be called on the abort path so no later write chains its
    /// running CRC from a value staged for a write that never confirmed.
    pub fn discard_pending_write(&mut self) {
        self.pending_running_crc = None;
    }

    pub fn sync(&mut self, sync_type: FileSyncType) -> Result<Completion> {
        let completion = Completion::new_sync(move |_| {
            tracing::debug!("logical_log_sync finish");
        });
        let c = self.file.sync(completion, sync_type)?;
        Ok(c)
    }

    fn current_or_new_header(&self) -> Result<LogHeader> {
        if let Some(header) = self.header.clone() {
            return Ok(header);
        }
        if self.offset == 0 {
            // Valid path: checkpoint can run before the first logical-log append.
            return Ok(LogHeader::new(&self.io));
        }
        Err(LimboError::InternalError(
            "Logical log header not initialized".to_string(),
        ))
    }

    /// Writes `header` to the start of the file. It becomes the in-memory
    /// header only after the write succeeded: right away when the file
    /// completes the write synchronously, otherwise the next time the log
    /// looks at its header. The write is added to `group`, when given, before
    /// it is submitted.
    fn write_header_and_publish_on_success(
        &mut self,
        header: LogHeader,
        group: Option<&mut CompletionGroup>,
    ) -> Result<Completion> {
        let (header, c) = self.write_header(header, group)?;
        self.pending_header_change = Some(PendingHeaderChange {
            header,
            completion: c.clone(),
            empties_log: false,
        });
        self.publish_finished_header_change();
        Ok(c)
    }

    /// Issues the header write and returns the header with its CRC filled in.
    fn write_header(
        &self,
        mut header: LogHeader,
        group: Option<&mut CompletionGroup>,
    ) -> Result<(LogHeader, Completion)> {
        let header_bytes = header.encode();
        header.hdr_crc32c = u32::from_le_bytes([
            header_bytes[LOG_HDR_CRC_START],
            header_bytes[LOG_HDR_CRC_START + 1],
            header_bytes[LOG_HDR_CRC_START + 2],
            header_bytes[LOG_HDR_CRC_START + 3],
        ]);

        let buffer = Arc::new(Buffer::new(header_bytes.to_vec()));
        let c = Completion::new_write({
            let buffer_len = buffer.len();
            move |res: Result<i32, CompletionError>| {
                let Ok(bytes_written) = res else {
                    return;
                };
                turso_assert!(
                    bytes_written == buffer_len as i32,
                    "wrote({bytes_written}) != expected({buffer_len})"
                );
            }
        });
        let c = start_in_group(group, c, |c| self.file.pwrite(0, buffer, c))?;
        Ok((header, c))
    }

    pub fn update_header(&mut self) -> Result<Completion> {
        self.finish_pending_header_change();
        let header = self.current_or_new_header()?;
        self.write_header_and_publish_on_success(header, None)
    }

    #[aristo::intent("the running CRC of the log is reseeded only after the truncate operation has completed durably", id = "aristos:logical_log_truncate_crc_reseed_after_completion", verify = "full")]
    fn truncate_to_zero(&mut self) -> Result<Completion> {
        // The truncate supersedes a header write still in flight.
        self.pending_header_change = None;
        let mut header = self.current_or_new_header()?;
        // Regenerate salt so stale frames (from before truncation) cannot validate
        // against the new CRC chain.
        header.salt = self.io.generate_random_number() as u64;
        header.version = LOG_VERSION;

        let completion = Completion::new_trunc(move |result| {
            if let Err(err) = result {
                tracing::error!("logical_log_truncate failed: {}", err);
            }
        });
        // The log keeps its offset, CRC chain and header until the truncate
        // succeeded: if it fails, the file still holds the old frames and the
        // next frame must be chained after them.
        let c = self.file.truncate(0, completion)?;
        self.pending_header_change = Some(PendingHeaderChange {
            header,
            completion: c.clone(),
            empties_log: true,
        });
        self.publish_finished_header_change();
        Ok(c)
    }

    /// Truncate when `max_appended_commit_ts <= boundary`. Checkpoints that collected
    /// without the blocking lock pass `durable_txid_max_new` so later commits survive;
    /// the blocking TRUNCATE path passes `u64::MAX` (always empty after checkpoint).
    pub fn truncate(
        &mut self,
        checkpointed_through_ts: u64,
    ) -> Result<(Completion, super::LogicalLogTruncateOutcome)> {
        use super::LogicalLogTruncateOutcome;
        self.publish_finished_header_change();
        if self.max_appended_commit_ts > checkpointed_through_ts {
            // Uncheckpointed frames remain — skip truncation.
            let c = Completion::new_trunc(|_| {});
            c.complete(0);
            return Ok((c, LogicalLogTruncateOutcome::Retained));
        }
        let c = self.truncate_to_zero()?;
        Ok((c, LogicalLogTruncateOutcome::Truncated))
    }

    /// Reset the log to a header-only file and return one completion for the
    /// header write plus truncate.
    ///
    /// This intentionally truncates to `LOG_HDR_SIZE`, not zero, so the header
    /// write and truncate can run as a group without an ordering dependency.
    /// Either completion order leaves a header-sized file with the fresh header
    /// bytes at offset zero.
    pub fn reset_to_fresh_header(&mut self) -> Result<Completion> {
        // Regenerate salt so stale frames from before the reset cannot validate
        // against this new CRC chain.
        self.finish_pending_header_change();
        let mut header = self.current_or_new_header()?;
        // The log is empty after the reset, so the CRC chain restarts from the
        // header salt: the current salt until the new header is written, the
        // new salt once that write succeeded.
        self.offset = 0;
        self.pending_running_crc = None;
        self.running_crc = derive_initial_crc(header.salt);
        header.salt = self.io.generate_random_number() as u64;
        header.version = LOG_VERSION;

        let mut group = CompletionGroup::new(|_| {});
        let _header_c = self.write_header_and_publish_on_success(header, Some(&mut group))?;
        let c = Completion::new_trunc(move |result| {
            if let Err(err) = result {
                tracing::error!("logical_log_truncate failed: {}", err);
            }
        });
        let _truncate_c = start_in_group(Some(&mut group), c, |c| {
            self.file.truncate(LOG_HDR_SIZE as u64, c)
        })?;
        Ok(group.build())
    }

    /// Publishes a finished header write or truncate and checks that none is
    /// still in flight. Used before the header is read or rewritten by a path
    /// that never runs while a header write or truncate is in progress.
    fn finish_pending_header_change(&mut self) {
        self.publish_finished_header_change();
        turso_assert!(
            self.pending_header_change.is_none(),
            "logical log header was used while a header write or truncate was in flight"
        );
    }

    /// Makes the header of a finished, successful header write or truncate the
    /// in-memory header; a successful truncate also empties the log. A failed
    /// operation leaves the log state as it was, so no later frame is chained
    /// against a header or offset the file does not have. An operation still
    /// in flight stays pending.
    #[aristo::intent("the in-memory log header is published only after the on-disk header pwrite has completed durably", id = "aristos:logical_log_header_publish_after_fsync", verify = "full")]
    pub fn publish_finished_header_change(&mut self) {
        let Some(pending) = self.pending_header_change.take() else {
            return;
        };
        if !pending.completion.finished() {
            self.pending_header_change = Some(pending);
            return;
        }
        if !pending.completion.succeeded() {
            return;
        }
        let PendingHeaderChange {
            header,
            empties_log,
            ..
        } = pending;
        if empties_log {
            self.offset = 0;
            self.pending_running_crc = None;
            self.max_appended_commit_ts = 0;
        }
        if self.offset == 0 {
            // No frame is chained yet, so the CRC chain starts from this
            // header's salt.
            self.running_crc = derive_initial_crc(header.salt);
        }
        self.header = Some(header);
    }
}

/// Serializes one logical-log operation for the serialization benchmark.
#[cfg(feature = "bench")]
pub fn benchmark_serialize_op_entry(
    buffer: &mut Vec<u8>,
    row_id: &RowID,
    row_version: &RowVersion,
    portable_extension: Option<&[u8]>,
) -> Result<()> {
    LogSerializer::new(buffer).serialize_op_entry(row_id, row_version, portable_extension)
}

fn read_proto_varint_from_buf(bytes: &[u8], offset: &mut usize) -> Result<u64> {
    let mut value = 0u64;
    let mut shift = 0;
    while *offset < bytes.len() {
        let byte = bytes[*offset];
        *offset += 1;
        value |= ((byte & 0x7f) as u64) << shift;
        if byte & 0x80 == 0 {
            return Ok(value);
        }
        shift += 7;
        if shift >= 64 {
            return Err(LimboError::Corrupt("protobuf varint overflows u64".into()));
        }
    }
    Err(LimboError::Corrupt("truncated protobuf varint".into()))
}

fn skip_proto_field(bytes: &[u8], offset: &mut usize, wire_type: u64) -> Result<()> {
    match wire_type {
        0 => {
            let _ = read_proto_varint_from_buf(bytes, offset)?;
        }
        2 => {
            let len = read_proto_varint_from_buf(bytes, offset)?;
            let len = usize::try_from(len)
                .map_err(|_| LimboError::Corrupt("protobuf field length overflows usize".into()))?;
            let end = offset
                .checked_add(len)
                .ok_or_else(|| LimboError::Corrupt("protobuf field length overflow".into()))?;
            if end > bytes.len() {
                return Err(LimboError::Corrupt(
                    "protobuf length-delimited field exceeds extension".into(),
                ));
            }
            *offset = end;
        }
        other => {
            return Err(LimboError::Corrupt(format!(
                "unsupported protobuf wire type in op extension: {other}"
            )));
        }
    }
    Ok(())
}

fn read_proto_sint64_from_buf(bytes: &[u8], offset: &mut usize) -> Result<i64> {
    let value = read_proto_varint_from_buf(bytes, offset)?;
    Ok(((value >> 1) as i64) ^ (-((value & 1) as i64)))
}

fn decode_delete_portable_extension(extension: &[u8]) -> Result<DeletePortableExtension> {
    let mut offset = 0usize;
    let mut decoded = DeletePortableExtension::default();
    while offset < extension.len() {
        let key = read_proto_varint_from_buf(extension, &mut offset)?;
        let field = key >> 3;
        let wire_type = key & 7;
        match (field, wire_type) {
            (OP_EXT_FIELD_DELETE_IDENTITY_RECORD, 2) => {
                let len = read_proto_varint_from_buf(extension, &mut offset)?;
                let len = usize::try_from(len).map_err(|_| {
                    LimboError::Corrupt("delete identity record length overflows usize".into())
                })?;
                let end = offset.checked_add(len).ok_or_else(|| {
                    LimboError::Corrupt("delete identity record length overflow".into())
                })?;
                if end > extension.len() {
                    return Err(LimboError::Corrupt(
                        "delete identity record exceeds op extension".into(),
                    ));
                }
                decoded.identity_record =
                    crate::types::value_blob_from_slice(&extension[offset..end])?;
                offset = end;
            }
            (OP_EXT_FIELD_DELETE_PK_RECORD, 2) => {
                let len = read_proto_varint_from_buf(extension, &mut offset)?;
                let len = usize::try_from(len).map_err(|_| {
                    LimboError::Corrupt("delete PK record length overflows usize".into())
                })?;
                let end = offset.checked_add(len).ok_or_else(|| {
                    LimboError::Corrupt("delete PK record length overflow".into())
                })?;
                if end > extension.len() {
                    return Err(LimboError::Corrupt(
                        "delete PK record exceeds op extension".into(),
                    ));
                }
                decoded.pk_record = crate::types::value_blob_from_slice(&extension[offset..end])?;
                offset = end;
            }
            (OP_EXT_FIELD_DELETE_ROWID, 0) => {
                let _ = read_proto_sint64_from_buf(extension, &mut offset)?;
            }
            _ => skip_proto_field(extension, &mut offset, wire_type)?,
        }
    }
    Ok(decoded)
}

/// Validate all extension records and collect payloads of the requested type.
/// With `wanted_type = None`, validate without collecting payload bytes.
fn find_extension_payload(
    extension_block: &[u8],
    extension_record_count: u32,
    wanted_type: Option<u16>,
) -> Result<Vec<u8>> {
    let mut offset = 0usize;
    let mut payload = Vec::new();
    for _ in 0..extension_record_count {
        let Some(header_end) = offset.checked_add(EXTENSION_RECORD_HEADER_SIZE) else {
            return Err(LimboError::Corrupt(
                "extension record header offset overflow".to_string(),
            ));
        };
        if header_end > extension_block.len() {
            return Err(LimboError::Corrupt(
                "extension record header is truncated".to_string(),
            ));
        }
        let extension_type =
            u16::from_le_bytes(extension_block[offset..offset + 2].try_into().unwrap());
        let extension_flags =
            u16::from_le_bytes(extension_block[offset + 2..offset + 4].try_into().unwrap());
        if extension_flags != 0 {
            return Err(LimboError::Corrupt(format!(
                "unsupported extension flags for type {extension_type}: {extension_flags:#x}"
            )));
        }
        let extension_len = u32::from_le_bytes(
            extension_block[offset + 4..offset + EXTENSION_RECORD_HEADER_SIZE]
                .try_into()
                .unwrap(),
        ) as usize;
        let payload_start = header_end;
        let Some(payload_end) = payload_start.checked_add(extension_len) else {
            return Err(LimboError::Corrupt(
                "extension record payload offset overflow".to_string(),
            ));
        };
        if payload_end > extension_block.len() {
            return Err(LimboError::Corrupt(
                "extension record payload is truncated".to_string(),
            ));
        }
        if Some(extension_type) == wanted_type {
            payload.extend_from_slice(&extension_block[payload_start..payload_end]);
        }
        offset = payload_end;
    }
    if offset != extension_block.len() {
        return Err(LimboError::Corrupt(
            "extension block has trailing bytes".to_string(),
        ));
    }
    Ok(payload)
}

/// Parse all ops from a decrypted plaintext buffer.
/// Validates that `plaintext.len() == payload_size` and that every byte is consumed.
pub(crate) fn parse_ops_from_plaintext(
    plaintext: &[u8],
    payload_size: usize,
    op_count: u32,
    commit_ts: u64,
) -> Result<Vec<ParsedOp>> {
    if plaintext.len() != payload_size {
        return Err(LimboError::Corrupt(format!(
            "decrypted size ({}) != payload_size ({payload_size})",
            plaintext.len()
        )));
    }
    let mut ops = Vec::with_capacity((op_count as usize).min(1024));
    let mut cursor = 0usize;
    for _ in 0..op_count {
        match try_parse_one_op_from_buf(&plaintext[cursor..], commit_ts)? {
            OpParse::Op(op, consumed) => {
                cursor += consumed;
                ops.push(op);
            }
            OpParse::Short { .. } => {
                return Err(LimboError::Corrupt(
                    "incomplete op in decrypted payload".into(),
                ));
            }
        }
    }
    if cursor != plaintext.len() {
        return Err(LimboError::Corrupt(format!(
            "trailing bytes after ops: consumed {cursor}, total {}",
            plaintext.len()
        )));
    }
    Ok(ops)
}

/// The result of the parse of one op from a slice.
enum OpParse {
    /// The op, and the count of bytes that it has in the slice.
    Op(ParsedOp, usize),
    /// The slice ends before the end of the op. The parser can continue only
    /// with a slice of `need` bytes or more. `need` is always larger than the
    /// length of the slice. It is not always the full size of the op,
    /// because the parser learns the lengths of the op step by step.
    Short { need: usize },
}

/// Parse one op entry from a contiguous byte slice (no IO). The slice can
/// continue after the end of the op. Returns `Err` on structural corruption.
///
/// Op layout: tag(1) | flags(1) | table_id(4, le i32) | payload_len(varint) | payload(variable)
/// | when OP_FLAG_PORTABLE_EXTENSION is set: extension_len(varint) | extension(variable)
///
/// A length that overflows `usize` gives `Short` with a `need` that no log
/// can supply, so a caller that reads a log sees the end of the log.
fn try_parse_one_op_from_buf(buf: &[u8], commit_ts: u64) -> Result<OpParse> {
    if buf.len() < 6 {
        return Ok(OpParse::Short { need: 6 });
    }

    let tag = buf[0];
    let flags = buf[1];
    let table_id_i32 = i32::from_le_bytes([buf[2], buf[3], buf[4], buf[5]]);

    let table_id: Option<MVTableId> = match tag {
        OP_UPSERT_TABLE | OP_DELETE_TABLE | OP_UPSERT_INDEX | OP_DELETE_INDEX => {
            if flags & !OP_ALLOWED_FLAGS != 0 || table_id_i32 >= 0 {
                return Err(LimboError::Corrupt(
                    "Invalid op flags or non-negative table_id".into(),
                ));
            }
            Some(MVTableId::from(table_id_i32 as i64))
        }
        OP_UPDATE_HEADER => {
            if flags != 0 || table_id_i32 != 0 {
                return Err(LimboError::Corrupt(
                    "Invalid UPDATE_HEADER flags/table_id".into(),
                ));
            }
            None
        }
        _ => return Err(LimboError::Corrupt(format!("Unknown op tag: {tag}"))),
    };
    let btree_resident = (flags & OP_FLAG_BTREE_RESIDENT) != 0;

    let Some((payload_len_u64, varint_bytes)) = read_varint_partial(&buf[6..])? else {
        return Ok(OpParse::Short {
            need: buf.len() + 1,
        });
    };
    let payload_len = match usize::try_from(payload_len_u64) {
        Ok(v) => v,
        Err(_) => return Err(LimboError::Corrupt("payload_len overflows usize".into())),
    };

    let fixed = 6 + varint_bytes;
    let total = fixed.saturating_add(payload_len);
    if buf.len() < total {
        return Ok(OpParse::Short { need: total });
    }

    let payload = &buf[fixed..total];
    let (extension, total) = if flags & OP_FLAG_PORTABLE_EXTENSION == 0 {
        (&[][..], total)
    } else {
        let Some((extension_len_u64, extension_len_bytes)) = read_varint_partial(&buf[total..])?
        else {
            return Ok(OpParse::Short {
                need: buf.len() + 1,
            });
        };
        let extension_len = usize::try_from(extension_len_u64)
            .map_err(|_| LimboError::Corrupt("op extension length overflows usize".into()))?;
        let extension_start = total + extension_len_bytes;
        let extension_end = extension_start.saturating_add(extension_len);
        if buf.len() < extension_end {
            return Ok(OpParse::Short {
                need: extension_end,
            });
        }
        (&buf[extension_start..extension_end], extension_end)
    };

    let parsed_op = match tag {
        OP_UPSERT_TABLE => {
            let table_id = table_id.expect("table op must have table_id");
            let (rowid_u64, rowid_len) = read_varint(payload)
                .map_err(|_| LimboError::Corrupt("Bad rowid varint in UPSERT_TABLE".into()))?;
            if rowid_len > payload.len() {
                return Err(LimboError::Corrupt("rowid_len > payload".into()));
            }
            let record_bytes = crate::types::value_blob_from_slice(&payload[rowid_len..])?;
            let rowid = RowID::new(table_id, RowKey::Int(rowid_u64 as i64));
            ParsedOp::UpsertTable {
                table_id,
                rowid,
                record_bytes,
                commit_ts,
                btree_resident,
            }
        }
        OP_DELETE_TABLE => {
            let table_id = table_id.expect("table op must have table_id");
            let (rowid_u64, rowid_len) = read_varint(payload)
                .map_err(|_| LimboError::Corrupt("Bad rowid varint in DELETE_TABLE".into()))?;
            if rowid_len > payload.len() {
                return Err(LimboError::Corrupt(
                    "DELETE_TABLE payload size mismatch".into(),
                ));
            }
            let mut record_bytes = crate::types::value_blob_from_slice(&payload[rowid_len..])?;
            let mut pk_record_bytes = crate::alloc::vec![];
            if !extension.is_empty() {
                let decoded = decode_delete_portable_extension(extension)?;
                if record_bytes.is_empty() {
                    record_bytes = decoded.identity_record;
                }
                pk_record_bytes = decoded.pk_record;
            }
            let rowid = RowID::new(table_id, RowKey::Int(rowid_u64 as i64));
            ParsedOp::DeleteTable {
                rowid,
                record_bytes,
                pk_record_bytes,
                commit_ts,
                btree_resident,
            }
        }
        OP_UPSERT_INDEX => ParsedOp::UpsertIndex {
            table_id: table_id.expect("index op must have table_id"),
            payload: crate::types::value_blob_from_slice(payload)?,
            commit_ts,
            btree_resident,
        },
        OP_DELETE_INDEX => ParsedOp::DeleteIndex {
            table_id: table_id.expect("index op must have table_id"),
            payload: crate::types::value_blob_from_slice(payload)?,
            commit_ts,
            btree_resident,
        },
        OP_UPDATE_HEADER => {
            if payload.len() != DatabaseHeader::SIZE {
                return Err(LimboError::Corrupt(
                    "UPDATE_HEADER wrong payload size".into(),
                ));
            }
            let mut bytes = [0u8; DatabaseHeader::SIZE];
            bytes.copy_from_slice(payload);
            let header = *bytemuck::from_bytes::<DatabaseHeader>(&bytes);
            if header.magic != *b"SQLite format 3\0" {
                return Err(LimboError::Corrupt("UPDATE_HEADER bad SQLite magic".into()));
            }
            ParsedOp::UpdateHeader { header, commit_ts }
        }
        _ => unreachable!("tag validated above"),
    };

    Ok(OpParse::Op(parsed_op, total))
}

#[derive(Debug)]
pub enum StreamingResult {
    UpsertTableRow {
        row: Row,
        rowid: RowID,
        commit_ts: u64,
        btree_resident: bool,
    },
    DeleteTableRow {
        rowid: RowID,
        commit_ts: u64,
        btree_resident: bool,
    },
    UpsertIndexRow {
        row: Row,
        rowid: RowID,
        commit_ts: u64,
        btree_resident: bool,
    },
    DeleteIndexRow {
        row: Row,
        rowid: RowID,
        commit_ts: u64,
        btree_resident: bool,
    },
    UpdateHeader {
        header: DatabaseHeader,
        commit_ts: u64,
    },
}

/// Result of attempting to read and validate the logical log file header.
#[derive(Debug, Clone)]
pub enum HeaderReadResult {
    /// Header is well-formed: magic, version, flags, reserved, and CRC all valid.
    Valid(LogHeader),
    /// File is smaller than `LOG_HDR_SIZE` — no log exists (first run or truncated to zero).
    NoLog,
    /// Header exists but is corrupt (bad magic, version, flags, CRC, non-zero reserved, or truncated).
    Invalid,
}

/// A read that the decoder asked for and that is not complete. The reader
/// yields on its completion and does not issue the read again.
struct InFlightRead {
    completion: Completion,
    buf: Arc<Buffer>,
    /// The number of bytes that the read put into `buf`. The callback of
    /// the read sets it, because a completion does not keep the count.
    bytes_read: Arc<AtomicUsize>,
}

/// Reads a logical log from a file. This type does only the IO: it issues
/// the reads and yields on their completions. [`LogDecoder`] has the rules
/// of the format and gets the bytes from this type.
pub struct StreamingLogicalLogReader {
    file: Arc<dyn File>,
    decoder: LogDecoder,
    in_flight_read: Option<InFlightRead>,
}

impl StreamingLogicalLogReader {
    fn new_internal(
        file: Arc<dyn File>,
        encryption_ctx: Option<EncryptionContext>,
        encrypted_payload_chunk_size: usize,
    ) -> Self {
        Self {
            file,
            decoder: LogDecoder::new(encryption_ctx, encrypted_payload_chunk_size),
            in_flight_read: None,
        }
    }

    #[cfg(feature = "conn_raw_api")]
    pub(crate) fn validate_encryption_key(mut self, io: &Arc<dyn crate::IO>) -> Result<()> {
        if matches!(self.try_read_header(io)?, HeaderReadResult::Valid(_)) {
            while io.block(|| self.next_frame())?.is_some() {}
        }
        Ok(())
    }

    pub fn new(file: Arc<dyn File>, encryption_ctx: Option<EncryptionContext>) -> Self {
        Self::new_internal(file, encryption_ctx, ENCRYPTED_PAYLOAD_CHUNK_SIZE)
    }

    #[cfg(test)]
    fn new_with_payload_chunk_size(
        file: Arc<dyn File>,
        encryption_ctx: Option<EncryptionContext>,
        encrypted_payload_chunk_size: usize,
    ) -> Self {
        Self::new_internal(file, encryption_ctx, encrypted_payload_chunk_size)
    }

    /// Returns the byte offset just past the last fully validated transaction frame.
    /// After recovery, the log writer should resume from this offset so any torn-tail
    /// bytes beyond it are overwritten by the next append.
    pub fn last_valid_offset(&self) -> usize {
        self.decoder.last_valid_offset()
    }

    /// Returns the running CRC state after all validated frames. Used during recovery
    /// to hand off the chain state to the writer so it can continue appending.
    pub fn running_crc(&self) -> u32 {
        self.decoder.running_crc()
    }

    pub fn read_header(&mut self, io: &Arc<dyn crate::IO>) -> Result<()> {
        match self.try_read_header(io)? {
            HeaderReadResult::Valid(_) => Ok(()),
            HeaderReadResult::NoLog => Err(LimboError::Corrupt(
                "Logical log header incomplete".to_string(),
            )),
            HeaderReadResult::Invalid => Err(LimboError::Corrupt(
                "Logical log header corrupt".to_string(),
            )),
        }
    }

    /// Blocking shim — retained for tests and the synchronous
    /// `MvStore::bootstrap` callers that have not yet been lifted to
    /// IOResult. The open state machine prefers
    /// [`StreamingLogicalLogReader::try_read_header_nonblock`] so the
    /// MVCC log-header read on open does not block.
    pub(crate) fn try_read_header(&mut self, io: &Arc<dyn crate::IO>) -> Result<HeaderReadResult> {
        let io = io.clone();
        io.block(|| self.try_read_header_nonblock())
    }

    pub(crate) fn try_read_header_nonblock(&mut self) -> IOResultOr<HeaderReadResult> {
        let log_size = self.file.size()? as usize;
        self.drive_decoder(|decoder| decoder.read_header(log_size))
    }

    #[cfg(test)]
    pub(crate) fn next_frame_blocking(
        &mut self,
        io: &Arc<dyn crate::IO>,
    ) -> Result<Option<Vec<ParsedOp>>> {
        let io = io.clone();
        io.block(|| self.next_frame())
    }

    /// Reads the operations of every remaining transaction frame.
    #[cfg(feature = "test_helper")]
    pub fn read_ops_for_testing(
        &mut self,
        io: &Arc<dyn crate::IO>,
    ) -> Result<Vec<LogOpForTesting>> {
        let mut ops = Vec::new();
        while let Some(frame) = io.block(|| self.next_frame())? {
            ops.extend(frame.into_iter().map(|op| match op {
                ParsedOp::DeleteTable {
                    rowid,
                    record_bytes,
                    pk_record_bytes,
                    ..
                } => LogOpForTesting::DeleteTable {
                    rowid,
                    record_bytes,
                    pk_record_bytes,
                },
                ParsedOp::UpdateHeader { .. } => LogOpForTesting::UpdateHeader,
                ParsedOp::UpsertTable { .. }
                | ParsedOp::UpsertIndex { .. }
                | ParsedOp::DeleteIndex { .. } => LogOpForTesting::Other,
            }));
        }
        Ok(ops)
    }

    /// Reads the next complete transaction frame.
    ///
    /// Recovery needs the whole frame so it can decide which schema snapshot should decode each
    /// index op. Empty parsed frames are skipped, so callers that receive Some(frame) can
    /// rely on `frame` being non-empty.
    pub(crate) fn next_frame(&mut self) -> IOResultOr<Option<Vec<ParsedOp>>> {
        self.drive_decoder(LogDecoder::next_frame)
    }

    #[cfg(test)]
    fn parse_next_transaction(&mut self) -> IOResultOr<ParseResult> {
        self.drive_decoder(LogDecoder::parse_next_transaction)
    }

    /// Runs one call of the decoder to its end. When the decoder needs bytes
    /// of the log, reads them from the file and feeds them to the decoder.
    ///
    /// Does not block: when a read is not complete, returns its completion.
    /// The next call with the same `call` continues from that read.
    fn drive_decoder<T>(
        &mut self,
        mut call: impl FnMut(&mut LogDecoder) -> DecodeResult<T>,
    ) -> IOResultOr<T> {
        loop {
            if let Some(read) = &self.in_flight_read {
                if let Some(err) = read.completion.get_error() {
                    // Forget the failed read, so that the next call issues
                    // it again and does not wait on this completion.
                    self.in_flight_read = None;
                    return Err(LimboError::from(err).into());
                }
                if !read.completion.succeeded() {
                    let c = read.completion.clone();
                    io_yield_one!(c);
                }
                let read = self.in_flight_read.take().expect("a read is in flight");
                let bytes_read = read.bytes_read.load(Ordering::Acquire);
                self.decoder.feed(&read.buf.as_slice()[..bytes_read])?;
            }

            let request = match call(&mut self.decoder)? {
                Decode::Done(value) => return Ok(IOResult::Done(value)),
                Decode::NeedData(request) => request,
            };
            let buf = Arc::new(Buffer::new_temporary(request.len));
            let bytes_read = Arc::new(AtomicUsize::new(0));
            let bytes_read_in_callback = bytes_read.clone();
            let completion: Box<ReadComplete> = Box::new(move |res| match res {
                Ok((_, n)) => {
                    bytes_read_in_callback.store(n.max(0) as usize, Ordering::Release);
                    None
                }
                Err(err) => Some(err),
            });
            let completion = Completion::new_read(buf.clone(), completion);
            let completion = self.file.pread(request.offset, completion)?;
            self.in_flight_read = Some(InFlightRead {
                completion,
                buf,
                bytes_read,
            });
        }
    }

    pub(crate) fn parsed_op_to_streaming_in<A: ConcurrentAllocator>(
        &self,
        parsed_op: ParsedOp,
        get_index_info: &mut impl FnMut(MVTableId, IndexOpKind) -> Result<Arc<IndexInfo>>,
        alloc: A,
    ) -> Result<StreamingResult> {
        match parsed_op {
            ParsedOp::UpsertTable {
                table_id,
                rowid,
                record_bytes,
                commit_ts,
                btree_resident,
            } => {
                let row = crate::with_mv_store_allocation_site!(
                    RowPayload,
                    Row::new_table_row_in(
                        RowID::new(table_id, rowid.row_id.clone()),
                        &record_bytes,
                        alloc,
                    )?
                );
                Ok(StreamingResult::UpsertTableRow {
                    row,
                    rowid,
                    commit_ts,
                    btree_resident,
                })
            }
            ParsedOp::DeleteTable {
                rowid,
                record_bytes: _,
                pk_record_bytes: _,
                commit_ts,
                btree_resident,
            } => Ok(StreamingResult::DeleteTableRow {
                rowid,
                commit_ts,
                btree_resident,
            }),
            ParsedOp::UpsertIndex {
                table_id,
                payload,
                commit_ts,
                btree_resident,
            } => {
                let key_record = crate::types::ImmutableRecordRef::from_bin_record(&payload);
                let index_info = get_index_info(table_id, IndexOpKind::Upsert)?;
                let key = Arc::new(SortableIndexKey::new_from_payload_in(
                    key_record, index_info, alloc,
                )?);
                let rowid = RowID::new(table_id, RowKey::Record(key));
                let row = Row::new_index_row(rowid.clone());
                Ok(StreamingResult::UpsertIndexRow {
                    row,
                    rowid,
                    commit_ts,
                    btree_resident,
                })
            }
            ParsedOp::DeleteIndex {
                table_id,
                payload,
                commit_ts,
                btree_resident,
            } => {
                let key_record = crate::types::ImmutableRecordRef::from_bin_record(&payload);
                let index_info = get_index_info(table_id, IndexOpKind::Delete)?;
                let key = Arc::new(SortableIndexKey::new_from_payload_in(
                    key_record, index_info, alloc,
                )?);
                let rowid = RowID::new(table_id, RowKey::Record(key));
                let row = Row::new_index_row(rowid.clone());
                Ok(StreamingResult::DeleteIndexRow {
                    row,
                    rowid,
                    commit_ts,
                    btree_resident,
                })
            }
            ParsedOp::UpdateHeader { header, commit_ts } => {
                Ok(StreamingResult::UpdateHeader { header, commit_ts })
            }
        }
    }
}

fn valid_extension_header(size: u64, count: u32, flags: u32) -> bool {
    flags & !TX_FRAME_FLAG_HAS_EXTENSION_BLOCK == 0
        && (size != 0 || count == 0)
        && (size == 0 || flags & TX_FRAME_FLAG_HAS_EXTENSION_BLOCK != 0)
}

#[cfg_attr(test, derive(Debug))]
enum ParseResult {
    /// A fully validated transaction frame was parsed.
    Frame(ParsedFrame),
    /// True end-of-file: not enough bytes remain to form a complete frame.
    Eof,
    /// An invalid frame was encountered (bad magic, CRC mismatch, structural error).
    /// Handled the same as EOF (stop scanning, keep previously validated frames),
    /// but semantically distinct: the data exists but is not a valid frame.
    /// `last_valid_offset` is set to the start of the invalid frame before returning this.
    InvalidFrame,
}

#[cfg_attr(test, derive(Debug))]
pub struct ParsedFrame {
    ops: Vec<ParsedOp>,
    pub portable_changes: Vec<u8>,
    pub extension_record_count: u32,
    pub frame_flags: u32,
    pub commit_ts: u64,
    pub end_offset: usize,
}

#[cfg_attr(test, derive(Debug, PartialEq, Eq))]
pub(crate) enum ParsedOp {
    UpsertTable {
        table_id: MVTableId,
        rowid: RowID,
        record_bytes: crate::ValueBlob,
        commit_ts: u64,
        btree_resident: bool,
    },
    // Schema recovery (feature `conn_raw_api`) reads `record_bytes`, and
    // `read_ops_for_testing` (feature `test_helper`) reads `pk_record_bytes`.
    #[cfg_attr(not(feature = "test_helper"), allow(dead_code))]
    DeleteTable {
        rowid: RowID,
        record_bytes: crate::ValueBlob,
        pk_record_bytes: crate::ValueBlob,
        commit_ts: u64,
        btree_resident: bool,
    },
    UpsertIndex {
        table_id: MVTableId,
        payload: crate::ValueBlob,
        commit_ts: u64,
        btree_resident: bool,
    },
    DeleteIndex {
        table_id: MVTableId,
        payload: crate::ValueBlob,
        commit_ts: u64,
        btree_resident: bool,
    },
    UpdateHeader {
        header: DatabaseHeader,
        commit_ts: u64,
    },
}

/// A logical log operation, as [`StreamingLogicalLogReader::read_ops_for_testing`]
/// returns it to integration tests.
#[cfg(feature = "test_helper")]
#[derive(Debug)]
pub enum LogOpForTesting {
    DeleteTable {
        rowid: RowID,
        /// The deleted row's record, which a delete may leave out.
        record_bytes: crate::ValueBlob,
        /// A record of the deleted row's primary key values.
        pk_record_bytes: crate::ValueBlob,
    },
    UpdateHeader,
    /// Any operation that is not one of the above.
    Other,
}

impl ParsedOp {
    /// Spec helper: the commit timestamp of the transaction that wrote this op.
    #[cfg(anodized_panic)]
    pub(crate) fn commit_ts(&self) -> u64 {
        match self {
            ParsedOp::UpsertTable { commit_ts, .. }
            | ParsedOp::DeleteTable { commit_ts, .. }
            | ParsedOp::UpsertIndex { commit_ts, .. }
            | ParsedOp::DeleteIndex { commit_ts, .. }
            | ParsedOp::UpdateHeader { commit_ts, .. } => *commit_ts,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum IndexOpKind {
    Upsert,
    Delete,
}

#[cfg(test)]
mod tests {
    use super::decoder::{Decode, LogDecoder, ReadRequest};
    use crate::types::IOResult;
    use crate::util::IOExt as _;
    use std::cell::RefCell;
    use std::sync::Once;

    use quickcheck_macros::quickcheck;
    use rand::{random_range, rng, Rng};
    use rand_chacha::{
        rand_core::{RngCore, SeedableRng},
        ChaCha8Rng,
    };

    use crate::io::MemoryIO;
    use crate::sync::Arc;
    use crate::{
        mvcc::database::{
            tests::generate_simple_string_row, MVTableId, Row, RowID, RowKey, SortableIndexKey,
        },
        storage::sqlite3_ondisk::{read_varint_partial, varint_len, write_varint, DatabaseHeader},
        types::{ImmutableRecord, IndexInfo, Text},
        Buffer, Completion, SharedBufferData, Value,
    };

    use super::{
        build_encrypted_chunk_aad, derive_initial_crc, encrypted_chunk_blob_size,
        encrypted_chunk_plaintext_len, encrypted_payload_blob_size, encrypted_payload_chunk_count,
        HeaderReadResult, LogHeader, LogSerializer, LogTxFrameInfo, LogicalLog, ParseResult,
        ParsedOp, StreamingLogicalLogReader, ENCRYPTED_CHUNK_AAD_SIZE,
        ENCRYPTED_PAYLOAD_CHUNK_SIZE, END_MAGIC, EXT_FRAME_MAGIC, FRAME_MAGIC, LOG_HDR_CRC_START,
        LOG_HDR_RESERVED_START, LOG_HDR_SIZE, LOG_VERSION, LOG_VERSION_V2, TX_EXT_HEADER_SIZE,
        TX_HEADER_SIZE, TX_HEADER_SIZE_V2, TX_TRAILER_SIZE,
    };
    #[cfg(feature = "conn_raw_api")]
    use super::{EXTENSION_RECORD_HEADER_SIZE, EXTENSION_TYPE_PORTABLE_CHANGES, OP_UPSERT_TABLE};
    use crate::OpenFlags;
    use crate::{turso_assert, turso_assert_less_than};
    use tracing_subscriber::EnvFilter;

    fn init_tracing() {
        static INIT: Once = Once::new();
        INIT.call_once(|| {
            let _ = tracing_subscriber::fmt()
                .with_env_filter(EnvFilter::from_default_env())
                .try_init();
        });
    }

    fn write_single_table_tx(
        io: &Arc<dyn crate::IO>,
        file_name: &str,
        commit_ts: u64,
    ) -> (Arc<dyn crate::File>, usize) {
        let file = io.open_file(file_name, OpenFlags::Create, false).unwrap();
        let mut log = LogicalLog::new(file.clone(), io.clone(), None);

        let mut tx =
            crate::mvcc::database::LogRecord::new(commit_ts, crate::alloc::DynAllocator::default())
                .unwrap();
        let row = generate_simple_string_row((-2).into(), 1, "foo");
        let version = crate::mvcc::database::RowVersion {
            id: 1,
            begin: crate::mvcc::database::PackedTs::pack(Some(
                crate::mvcc::database::TxTimestampOrID::Timestamp(commit_ts),
            )),
            end: crate::mvcc::database::PackedTs::pack(None),
            data: row.data.clone(),
            btree_resident: false,
            materialized_at: crate::mvcc::database::WalPos::ORIGIN,
        };
        tx.push_row_version_for_test(&row.id, &version, None);
        let c = log.log_tx(tx).unwrap();
        io.wait_for_completion(c).unwrap();

        let rowid_len = varint_len(1);
        let payload_len = rowid_len + row.payload().len();
        let payload_len_len = varint_len(payload_len as u64);
        let op_size = 6 + payload_len_len + payload_len;
        (file, op_size)
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    enum ExpectedTableOp {
        Upsert {
            rowid: i64,
            payload: crate::ValueBlob,
            commit_ts: u64,
            btree_resident: bool,
        },
        Delete {
            rowid: i64,
            commit_ts: u64,
            btree_resident: bool,
        },
    }

    fn read_table_ops(file: Arc<dyn crate::File>, io: &Arc<dyn crate::IO>) -> Vec<ExpectedTableOp> {
        let mut reader = StreamingLogicalLogReader::new(file, None);
        reader.read_header(io).unwrap();
        let mut ops = Vec::new();
        while let Some(frame) = reader.next_frame_blocking(io).unwrap() {
            for op in frame {
                match op {
                    ParsedOp::UpsertTable {
                        rowid,
                        record_bytes,
                        commit_ts,
                        btree_resident,
                        ..
                    } => {
                        ops.push(ExpectedTableOp::Upsert {
                            rowid: rowid.row_id.to_int_or_panic(),
                            payload: record_bytes,
                            commit_ts,
                            btree_resident,
                        });
                    }
                    ParsedOp::DeleteTable {
                        rowid,
                        commit_ts,
                        btree_resident,
                        ..
                    } => {
                        ops.push(ExpectedTableOp::Delete {
                            rowid: rowid.row_id.to_int_or_panic(),
                            commit_ts,
                            btree_resident,
                        });
                    }
                    other => panic!("unexpected op: {other:?}"),
                }
            }
        }
        ops
    }

    fn read_file_range_bytes(
        file: &Arc<dyn crate::File>,
        io: &Arc<dyn crate::IO>,
        pos: u64,
        len: usize,
    ) -> Vec<u8> {
        let buf = Arc::new(Buffer::new_temporary(len));
        let c = file
            .pread(pos, Completion::new_read(buf.clone(), |_| None))
            .unwrap();
        io.wait_for_completion(c).unwrap();
        buf.as_slice().to_vec()
    }

    #[expect(clippy::too_many_arguments)]
    fn append_single_table_op_tx(
        log: &mut LogicalLog,
        io: &Arc<dyn crate::IO>,
        table_id: crate::mvcc::database::MVTableId,
        rowid: i64,
        commit_ts: u64,
        is_delete: bool,
        btree_resident: bool,
        payload_text: &str,
    ) {
        let row = generate_simple_string_row(table_id, rowid, payload_text);
        let row_version = crate::mvcc::database::RowVersion {
            id: commit_ts,
            begin: crate::mvcc::database::PackedTs::pack(Some(
                crate::mvcc::database::TxTimestampOrID::Timestamp(commit_ts),
            )),
            end: crate::mvcc::database::PackedTs::pack(if is_delete {
                Some(crate::mvcc::database::TxTimestampOrID::Timestamp(commit_ts))
            } else {
                None
            }),
            data: row.data,
            btree_resident,
            materialized_at: crate::mvcc::database::WalPos::ORIGIN,
        };
        let tx =
            crate::mvcc::database::LogRecord::for_test(commit_ts, &[(row.id, row_version)], None);
        let c = log.log_tx(tx).unwrap();
        io.wait_for_completion(c).unwrap();
    }

    /// A test `File` that DEFERS every pread and SHORT-READS at most `max_read`
    /// bytes per call, so the streaming reader actually yields mid-frame (and is
    /// re-entered) and a single op spans many reads. Owns the full log bytes;
    /// reads complete only via an explicit `step()`, letting the test drive the
    /// reader's state machine one IO at a time and observe peak buffer usage.
    /// `MemoryIO` completes preads synchronously and fully, so it cannot exercise
    /// the mid-frame yield/resume paths — this can.
    struct SlowReadFile {
        data: Vec<u8>,
        max_read: usize,
        pending: std::sync::Mutex<std::collections::VecDeque<(u64, Completion)>>,
    }

    impl SlowReadFile {
        fn new(data: Vec<u8>, max_read: usize) -> Self {
            Self {
                data,
                max_read,
                pending: std::sync::Mutex::new(std::collections::VecDeque::new()),
            }
        }

        /// Complete the oldest pending pread with a short read. Returns false if
        /// nothing is pending (a stall — the reader expected more IO).
        fn step(&self) -> bool {
            self.step_with(self.max_read)
        }

        /// Completes the oldest pending pread with an error. Returns false
        /// if nothing is pending.
        fn fail_step(&self) -> bool {
            let Some((_, c)) = self.pending.lock().unwrap().pop_front() else {
                return false;
            };
            c.error(crate::error::CompletionError::Aborted);
            true
        }

        /// Completes the oldest pending pread with at most `max_read` bytes.
        /// Returns false if nothing is pending.
        fn step_with(&self, max_read: usize) -> bool {
            let Some((pos, c)) = self.pending.lock().unwrap().pop_front() else {
                return false;
            };
            let pos = pos as usize;
            let read = c.as_read();
            let cap = read.buf().len();
            let avail = self.data.len().saturating_sub(pos);
            let n = cap.min(max_read).min(avail);
            if n > 0 {
                read.buf().as_mut_slice()[..n].copy_from_slice(&self.data[pos..pos + n]);
            }
            c.complete(n as i32);
            true
        }
    }

    impl crate::File for SlowReadFile {
        fn lock_file(&self, _exclusive: bool) -> crate::Result<()> {
            Ok(())
        }
        fn unlock_file(&self) -> crate::Result<()> {
            Ok(())
        }
        fn pread(&self, pos: u64, c: Completion) -> crate::Result<Completion> {
            self.pending.lock().unwrap().push_back((pos, c.clone()));
            Ok(c)
        }
        fn pwrite(
            &self,
            _pos: u64,
            _buffer: Arc<Buffer>,
            _c: Completion,
        ) -> crate::Result<Completion> {
            unimplemented!("SlowReadFile is read-only")
        }
        fn sync(
            &self,
            _c: Completion,
            _sync_type: crate::io::FileSyncType,
        ) -> crate::Result<Completion> {
            unimplemented!("SlowReadFile is read-only")
        }
        fn size(&self) -> crate::Result<u64> {
            Ok(self.data.len() as u64)
        }
        fn truncate(&self, _len: u64, _c: Completion) -> crate::Result<Completion> {
            unimplemented!("SlowReadFile is read-only")
        }
    }

    struct HeaderWriteFailingFile {
        inner: Arc<dyn crate::File>,
        fail_header_write: std::sync::atomic::AtomicBool,
    }

    impl crate::File for HeaderWriteFailingFile {
        fn lock_file(&self, exclusive: bool) -> crate::Result<()> {
            self.inner.lock_file(exclusive)
        }
        fn unlock_file(&self) -> crate::Result<()> {
            self.inner.unlock_file()
        }
        fn pread(&self, pos: u64, c: Completion) -> crate::Result<Completion> {
            self.inner.pread(pos, c)
        }
        fn pwrite(
            &self,
            pos: u64,
            buffer: Arc<Buffer>,
            c: Completion,
        ) -> crate::Result<Completion> {
            if pos == 0
                && self
                    .fail_header_write
                    .load(std::sync::atomic::Ordering::SeqCst)
            {
                c.error(crate::CompletionError::IOError(
                    std::io::ErrorKind::Other,
                    "injected header write failure",
                ));
                return Ok(c);
            }
            self.inner.pwrite(pos, buffer, c)
        }
        fn sync(
            &self,
            c: Completion,
            sync_type: crate::io::FileSyncType,
        ) -> crate::Result<Completion> {
            self.inner.sync(c, sync_type)
        }
        fn size(&self) -> crate::Result<u64> {
            self.inner.size()
        }
        fn truncate(&self, len: u64, c: Completion) -> crate::Result<Completion> {
            self.inner.truncate(len, c)
        }
    }

    /// Holds each truncate until the test finishes it with `finish_truncate`,
    /// or fails it as soon as it is issued while `fail_on_issue` is set.
    struct HeldTruncateFile {
        inner: Arc<dyn crate::File>,
        held: std::sync::Mutex<Option<(u64, Completion)>>,
        fail_on_issue: std::sync::atomic::AtomicBool,
    }

    impl HeldTruncateFile {
        fn new(inner: Arc<dyn crate::File>) -> Self {
            Self {
                inner,
                held: std::sync::Mutex::new(None),
                fail_on_issue: std::sync::atomic::AtomicBool::new(false),
            }
        }

        fn finish_truncate(&self, succeed: bool) {
            let (len, c) = self.held.lock().unwrap().take().unwrap();
            if succeed {
                let inner_c = self.inner.truncate(len, Completion::new_trunc(|_| {}));
                assert!(inner_c.unwrap().succeeded());
                c.complete(0);
            } else {
                c.error(crate::CompletionError::IOError(
                    std::io::ErrorKind::Other,
                    "injected truncate failure",
                ));
            }
        }
    }

    impl crate::File for HeldTruncateFile {
        fn lock_file(&self, exclusive: bool) -> crate::Result<()> {
            self.inner.lock_file(exclusive)
        }
        fn unlock_file(&self) -> crate::Result<()> {
            self.inner.unlock_file()
        }
        fn pread(&self, pos: u64, c: Completion) -> crate::Result<Completion> {
            self.inner.pread(pos, c)
        }
        fn pwrite(
            &self,
            pos: u64,
            buffer: Arc<Buffer>,
            c: Completion,
        ) -> crate::Result<Completion> {
            self.inner.pwrite(pos, buffer, c)
        }
        fn sync(
            &self,
            c: Completion,
            sync_type: crate::io::FileSyncType,
        ) -> crate::Result<Completion> {
            self.inner.sync(c, sync_type)
        }
        fn size(&self) -> crate::Result<u64> {
            self.inner.size()
        }
        fn truncate(&self, len: u64, c: Completion) -> crate::Result<Completion> {
            if self.fail_on_issue.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(crate::LimboError::InternalError(
                    "injected truncate failure".to_string(),
                ));
            }
            *self.held.lock().unwrap() = Some((len, c.clone()));
            Ok(c)
        }
    }

    /// Read an entire (synchronous) file into a `Vec`.
    fn read_file_to_vec(file: &Arc<dyn crate::File>) -> Vec<u8> {
        let size = file.size().unwrap() as usize;
        let out = Arc::new(std::sync::Mutex::new(Vec::new()));
        let sink = out.clone();
        let buf = Arc::new(Buffer::new_temporary(size));
        let c = Completion::new_read(buf, move |res| {
            if let Ok((b, n)) = res {
                sink.lock()
                    .unwrap()
                    .extend_from_slice(&b.as_slice()[..n as usize]);
            }
            None
        });
        let _completion = file.pread(0, c).unwrap();
        let bytes = out.lock().unwrap().clone();
        assert_eq!(bytes.len(), size, "expected a synchronous full read");
        bytes
    }

    fn table_row_version(
        table_id: MVTableId,
        rowid: i64,
        commit_ts: u64,
        data: &str,
    ) -> (RowID, crate::mvcc::database::RowVersion) {
        let row = generate_simple_string_row(table_id, rowid, data);
        (
            row.id,
            crate::mvcc::database::RowVersion {
                id: commit_ts,
                begin: crate::mvcc::database::PackedTs::pack(Some(
                    crate::mvcc::database::TxTimestampOrID::Timestamp(commit_ts),
                )),
                end: crate::mvcc::database::PackedTs::pack(None),
                data: row.data,
                btree_resident: false,
                materialized_at: crate::mvcc::database::WalPos::ORIGIN,
            },
        )
    }

    /// Recover all ops through `SlowReadFile`, driving the reader one deferred IO
    /// at a time. Returns the recovered ops and the peak `buffer` length observed
    /// across the whole recovery.
    fn recover_with_forced_yields(data: Vec<u8>, max_read: usize) -> (Vec<ParsedOp>, usize) {
        recover_with_forced_yields_inner(data, max_read, None)
    }

    fn recover_with_forced_yields_inner(
        data: Vec<u8>,
        max_read: usize,
        encryption: Option<(crate::storage::encryption::EncryptionContext, usize)>,
    ) -> (Vec<ParsedOp>, usize) {
        let slow = Arc::new(SlowReadFile::new(data, max_read));
        let mut reader = prop_reader(slow.clone(), encryption.as_ref());
        let mut peak = 0usize;

        // Header.
        loop {
            match reader.try_read_header_nonblock().unwrap() {
                IOResult::Done(HeaderReadResult::Valid(_)) => break,
                IOResult::Done(other) => panic!("unexpected header result: {other:?}"),
                IOResult::IO(_) => assert!(slow.step(), "stalled reading header"),
            }
            peak = peak.max(reader.decoder.buffered_len());
        }

        // Frames.
        let mut ops = Vec::new();
        loop {
            let result = reader.next_frame().unwrap();
            peak = peak.max(reader.decoder.buffered_len());
            match result {
                IOResult::Done(Some(frame_ops)) => ops.extend(frame_ops),
                IOResult::Done(None) => break,
                IOResult::IO(_) => {
                    assert!(slow.step(), "stalled reading frame");
                    peak = peak.max(reader.decoder.buffered_len());
                }
            }
        }
        (ops, peak)
    }

    /// What this test checks: streaming recovery is correctly re-entrant when IO
    /// yields at every read boundary, and the read buffer compacts per-op so a
    /// large multi-op frame is not forced wholesale into memory.
    /// Why this matters: recovery runs on a cooperative event loop, so a frame
    /// must resume identically across yields; and a huge transaction must not
    /// blow up memory during replay (the buffer is bounded to ~one op, not the
    /// whole frame).
    #[test]
    fn test_logical_log_streaming_recovery_forced_yields_bounded_memory() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let file = io
            .open_file("logical_log_forced_yields", OpenFlags::Create, false)
            .unwrap();
        let mut log = LogicalLog::new(file.clone(), io.clone(), None);

        let table_id: MVTableId = (-100).into();

        // A small frame, then one large frame with many sizable ops, then a
        // multi-op small frame. The large frame is what would dominate memory if
        // the whole frame had to stay buffered for re-parse.
        let big_payload = "x".repeat(3000);
        let frames: Vec<Vec<(RowID, crate::mvcc::database::RowVersion)>> = vec![
            vec![table_row_version(table_id, 1, 10, "first")],
            (0..40)
                .map(|i| table_row_version(table_id, 100 + i as i64, 20, &big_payload))
                .collect(),
            vec![
                table_row_version(table_id, 2, 30, "a"),
                table_row_version(table_id, 3, 30, "b"),
            ],
        ];
        for (idx, rows) in frames.iter().enumerate() {
            let commit_ts = (idx as u64 + 1) * 10;
            let tx = crate::mvcc::database::LogRecord::for_test(commit_ts, rows, None);
            let c = log.log_tx(tx).unwrap();
            io.wait_for_completion(c).unwrap();
        }

        // Expected ops via the straightforward synchronous (full-read) path.
        let mut expected_reader = StreamingLogicalLogReader::new(file.clone(), None);
        expected_reader.read_header(&io).unwrap();
        let mut expected = Vec::new();
        while let Some(frame) = expected_reader.next_frame_blocking(&io).unwrap() {
            expected.extend(frame);
        }
        assert_eq!(expected.len(), 1 + 40 + 2);

        // Recover the same bytes with deferred, short (64-byte) reads so every
        // `try_consume_*` yields and a single op spans dozens of reads.
        let bytes = read_file_to_vec(&file);
        let (recovered, peak) = recover_with_forced_yields(bytes, 64);

        assert_eq!(
            recovered, expected,
            "forced-yield recovery must match the synchronous path exactly"
        );

        // The large frame is ~40 * ~3KB ≈ 120KB. With per-op checkpointing the
        // buffer holds at most ~one op plus a read chunk; the whole-frame rewind
        // model would keep the entire frame resident. Assert a bound far below
        // the frame size.
        assert!(
            peak < 16 * 1024,
            "peak buffer {peak} bytes should be bounded to ~one op, not the whole frame"
        );
    }

    /// What this test checks: encrypted recovery is correctly re-entrant when IO
    /// yields at every read boundary. The encrypted payload is parsed wholesale
    /// (rewind-and-rebuild from the payload start), so this exercises that the
    /// post-header checkpoint + payload-start resume decrypts identically across
    /// yields. (Memory is intentionally not bounded for encrypted frames — the
    /// plaintext is accumulated contiguously by design — so only correctness is
    /// asserted here.)
    /// Why this matters: the refactor changed the encrypted resume point from the
    /// frame start to the payload start; this guards that change under yields,
    /// which `MemoryIO`-based tests cannot reach.
    #[test]
    fn test_encrypted_log_recovery_forced_yields() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let enc_ctx = test_enc_ctx();
        const TEST_CHUNK_SIZE: usize = 2 * 1024;

        // Two transactions; the first has a multi-op payload large enough to span
        // several encrypted chunks, the second is small.
        let big = "z".repeat(2500);
        let tx0 = crate::mvcc::database::LogRecord::for_test(
            100,
            &[
                make_test_row_version((-2).into(), 1, &big, 100),
                make_test_row_version((-2).into(), 2, &big, 100),
                make_test_row_version((-2).into(), 3, "small", 100),
            ],
            None,
        );
        let tx1 = crate::mvcc::database::LogRecord::for_test(
            200,
            &[make_test_row_version((-2).into(), 4, "tail", 200)],
            None,
        );
        let file = write_encrypted_txs_with_chunk_size_for_test(
            &io,
            "enc-forced-yields.db-log",
            &enc_ctx,
            TEST_CHUNK_SIZE,
            vec![tx0, tx1],
        );

        let expected: Vec<ParsedOp> = parse_all_encrypted_tx_ops_with_chunk_size_for_test(
            file.clone(),
            &io,
            &enc_ctx,
            TEST_CHUNK_SIZE,
        )
        .unwrap()
        .into_iter()
        .flatten()
        .collect();
        assert_eq!(expected.len(), 4);

        let bytes = read_file_to_vec(&file);
        let (recovered, _peak) =
            recover_with_forced_yields_inner(bytes, 64, Some((enc_ctx.clone(), TEST_CHUNK_SIZE)));

        assert_eq!(
            recovered, expected,
            "encrypted forced-yield recovery must match the synchronous path exactly"
        );
    }

    /// What this test checks: If the last frame is torn, recovery keeps the valid prefix and ignores only the incomplete tail.
    /// Why this matters: Crashes commonly leave partial EOF writes; we need safe prefix recovery instead of full failure.
    #[test]
    fn test_logical_log_torn_tail_stops_cleanly() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let file = io
            .open_file("test.db-log", crate::OpenFlags::Create, false)
            .unwrap();
        let mut log = LogicalLog::new(file.clone(), io.clone(), None);

        let row = generate_simple_string_row((-2).into(), 1, "foo");
        let rowid_len = varint_len(1);
        let payload_len = rowid_len + row.payload().len();
        let payload_len_len = varint_len(payload_len as u64);
        let op_size = 6 + payload_len_len + payload_len;
        let frame_size = TX_HEADER_SIZE + op_size + TX_TRAILER_SIZE;

        let mut tx1 =
            crate::mvcc::database::LogRecord::new(10, crate::alloc::DynAllocator::default())
                .unwrap();
        tx1.push_row_version_for_test(
            &row.id,
            &crate::mvcc::database::RowVersion {
                id: 1,
                begin: crate::mvcc::database::PackedTs::pack(Some(
                    crate::mvcc::database::TxTimestampOrID::Timestamp(10),
                )),
                end: crate::mvcc::database::PackedTs::pack(None),
                data: row.data.clone(),
                btree_resident: false,
                materialized_at: crate::mvcc::database::WalPos::ORIGIN,
            },
            None,
        );
        let c = log.log_tx(tx1).unwrap();
        io.wait_for_completion(c).unwrap();

        let mut tx2 =
            crate::mvcc::database::LogRecord::new(20, crate::alloc::DynAllocator::default())
                .unwrap();
        tx2.push_row_version_for_test(
            &row.id,
            &crate::mvcc::database::RowVersion {
                id: 2,
                begin: crate::mvcc::database::PackedTs::pack(Some(
                    crate::mvcc::database::TxTimestampOrID::Timestamp(20),
                )),
                end: crate::mvcc::database::PackedTs::pack(None),
                data: row.data,
                btree_resident: false,
                materialized_at: crate::mvcc::database::WalPos::ORIGIN,
            },
            None,
        );
        let c = log.log_tx(tx2).unwrap();
        io.wait_for_completion(c).unwrap();

        let file_size = file.size().unwrap() as usize;
        let last_frame_start = LOG_HDR_SIZE + frame_size;

        // Truncate the file at every offset within the last frame.
        for cut in (last_frame_start..file_size).rev() {
            let c = file
                .truncate(cut as u64, Completion::new_trunc(|_| {}))
                .unwrap();
            io.wait_for_completion(c).unwrap();

            let mut reader = StreamingLogicalLogReader::new(file.clone(), None);
            reader.read_header(&io).unwrap();
            let mut seen = 0;
            loop {
                match reader.next_frame_blocking(&io) {
                    Ok(Some(frame)) => {
                        for op in frame {
                            match op {
                                ParsedOp::UpsertTable { .. } => seen += 1,
                                other => panic!("unexpected op: {other:?}"),
                            }
                        }
                    }
                    Ok(None) => break,
                    Err(err) => panic!("unexpected error: {err:?}"),
                }
            }
            assert_eq!(seen, 1, "should apply only the first transaction");
        }
    }

    /// What this test checks: With many frames, a torn tail still preserves all earlier complete frames.
    /// Why this matters: Durable commits before the crash boundary must survive regardless of tail damage.
    #[test]
    fn test_logical_log_torn_tail_multiple_frames_stops_cleanly() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let file = io
            .open_file(
                "logical_log_torn_tail_multi_frame",
                OpenFlags::Create,
                false,
            )
            .unwrap();
        let mut log = LogicalLog::new(file.clone(), io.clone(), None);

        append_single_table_op_tx(&mut log, &io, (-2).into(), 1, 1, false, false, "a");
        append_single_table_op_tx(&mut log, &io, (-2).into(), 2, 2, false, false, "b");
        let after_tx2 = log.offset as usize;
        append_single_table_op_tx(&mut log, &io, (-2).into(), 3, 3, false, false, "c");
        let after_tx3 = log.offset as usize;

        let partial_tail_len = (after_tx3 - after_tx2) / 2;
        let trunc_offset = (after_tx2 + partial_tail_len) as u64;
        let c = file
            .truncate(trunc_offset, Completion::new_trunc(|_| {}))
            .unwrap();
        io.wait_for_completion(c).unwrap();

        let read_back = read_table_ops(file.clone(), &io);
        assert_eq!(read_back.len(), 2);
        assert_eq!(
            read_back[0],
            ExpectedTableOp::Upsert {
                rowid: 1,
                payload: crate::types::value_blob_from_slice(
                    generate_simple_string_row((-2).into(), 1, "a").payload(),
                )
                .expect(crate::alloc::ALLOC_ERR_MSG),
                commit_ts: 1,
                btree_resident: false,
            }
        );
        assert_eq!(
            read_back[1],
            ExpectedTableOp::Upsert {
                rowid: 2,
                payload: crate::types::value_blob_from_slice(
                    generate_simple_string_row((-2).into(), 2, "b").payload(),
                )
                .expect(crate::alloc::ALLOC_ERR_MSG),
                commit_ts: 2,
                btree_resident: false,
            }
        );
    }

    /// What this test checks: The parser accepts the full valid negative table-id range, including i32::MIN.
    /// Why this matters: Edge ID handling must be stable to avoid replay panics/corruption on valid inputs.
    #[test]
    fn test_logical_log_read_i32_min_table_id() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let file = io
            .open_file("logical_log_i32_min_table_id", OpenFlags::Create, false)
            .unwrap();
        let mut log = LogicalLog::new(file.clone(), io.clone(), None);
        let table_id = crate::mvcc::database::MVTableId::from(i32::MIN as i64);

        append_single_table_op_tx(&mut log, &io, table_id, 7, 11, false, false, "min");

        let mut reader = StreamingLogicalLogReader::new(file, None);
        reader.read_header(&io).unwrap();
        let frame = reader
            .next_frame_blocking(&io)
            .unwrap()
            .expect("expected one frame");
        assert_eq!(frame.len(), 1);
        match &frame[0] {
            ParsedOp::UpsertTable { rowid, .. } => {
                assert_eq!(rowid.table_id, table_id);
                assert_eq!(rowid.row_id.to_int_or_panic(), 7);
            }
            other => panic!("unexpected op: {other:?}"),
        }
    }

    /// What this test checks: Rowid varint encoding/decoding is consistent for negative i64-style
    /// values, and the deferred-offset write path (log_tx_deferred_offset) does not advance the
    /// writer offset until advance_offset_after_success is called, after which all frames are
    /// readable with a valid CRC chain.
    /// Why this matters: Rowid decoding mismatches would replay to the wrong keys.
    ///   The MVCC commit path uses deferred writes so an aborted commit can be silently overwritten;
    ///   the offset must not advance before confirmation.
    #[test]
    fn test_logical_log_rowid_negative_varint_roundtrip() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let file = io
            .open_file(
                "logical_log_negative_rowid_roundtrip",
                OpenFlags::Create,
                false,
            )
            .unwrap();
        let mut log = LogicalLog::new(file.clone(), io.clone(), None);

        append_single_table_op_tx(&mut log, &io, (-2).into(), -1, 1, false, false, "neg");
        append_single_table_op_tx(&mut log, &io, (-2).into(), -1, 2, true, false, "neg");
        let offset_after_frame2 = log.offset;

        // Frame 3: deferred path — offset must not advance until confirmed.
        let row3 = generate_simple_string_row((-2).into(), 3, "deferred");
        let tx3 = crate::mvcc::database::LogRecord::for_test(
            3,
            &[(
                row3.id,
                crate::mvcc::database::RowVersion {
                    id: 3,
                    begin: crate::mvcc::database::PackedTs::pack(Some(
                        crate::mvcc::database::TxTimestampOrID::Timestamp(3),
                    )),
                    end: crate::mvcc::database::PackedTs::pack(None),
                    data: row3.data,
                    btree_resident: false,
                    materialized_at: crate::mvcc::database::WalPos::ORIGIN,
                },
            )],
            None,
        );
        let (c, bytes_written) = log.log_tx_deferred_offset(tx3, None).unwrap();
        io.wait_for_completion(c).unwrap();

        assert_eq!(
            log.offset, offset_after_frame2,
            "deferred write must not advance offset before advance_offset_after_success"
        );
        log.advance_offset_after_success(bytes_written);
        assert_eq!(
            log.offset,
            offset_after_frame2 + bytes_written,
            "offset must advance by exactly bytes_written after confirmation"
        );

        let read_back = read_table_ops(file, &io);
        assert_eq!(read_back.len(), 3);
        match &read_back[0] {
            ExpectedTableOp::Upsert { rowid, .. } => assert_eq!(*rowid, -1),
            other => panic!("unexpected op: {other:?}"),
        }
        match &read_back[1] {
            ExpectedTableOp::Delete { rowid, .. } => assert_eq!(*rowid, -1),
            other => panic!("unexpected op: {other:?}"),
        }
        match &read_back[2] {
            ExpectedTableOp::Upsert { rowid, .. } => assert_eq!(*rowid, 3),
            other => panic!("unexpected op: {other:?}"),
        }
    }

    #[test]
    fn test_on_serialization_complete_gets_shared_write_bytes() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let file = io
            .open_file(
                "serialization-callback-shared.db-log",
                OpenFlags::Create,
                false,
            )
            .unwrap();
        let mut log = LogicalLog::new(file.clone(), io.clone(), None);
        let captured = RefCell::new(Vec::<(SharedBufferData, LogTxFrameInfo)>::new());
        let callback = |bytes: SharedBufferData, info: LogTxFrameInfo| {
            captured.borrow_mut().push((bytes, info));
            Ok(())
        };

        let row1 = generate_simple_string_row((-2).into(), 1, "first");
        let tx1 = crate::mvcc::database::LogRecord::for_test(
            1,
            &[(
                row1.id,
                crate::mvcc::database::RowVersion {
                    id: 1,
                    begin: crate::mvcc::database::PackedTs::pack(Some(
                        crate::mvcc::database::TxTimestampOrID::Timestamp(1),
                    )),
                    end: crate::mvcc::database::PackedTs::pack(None),
                    data: row1.data,
                    btree_resident: false,
                    materialized_at: crate::mvcc::database::WalPos::ORIGIN,
                },
            )],
            None,
        );
        let (c, first_len) = log.log_tx_deferred_offset(tx1, Some(&callback)).unwrap();
        io.wait_for_completion(c).unwrap();
        log.advance_offset_after_success(first_len);

        let row2 = generate_simple_string_row((-2).into(), 2, "second");
        let tx2 = crate::mvcc::database::LogRecord::for_test(
            2,
            &[(
                row2.id,
                crate::mvcc::database::RowVersion {
                    id: 2,
                    begin: crate::mvcc::database::PackedTs::pack(Some(
                        crate::mvcc::database::TxTimestampOrID::Timestamp(2),
                    )),
                    end: crate::mvcc::database::PackedTs::pack(None),
                    data: row2.data,
                    btree_resident: false,
                    materialized_at: crate::mvcc::database::WalPos::ORIGIN,
                },
            )],
            None,
        );
        let (c, second_len) = log.log_tx_deferred_offset(tx2, Some(&callback)).unwrap();
        io.wait_for_completion(c).unwrap();
        log.advance_offset_after_success(second_len);

        let captured = captured.borrow();
        assert_eq!(captured.len(), 2);
        assert_eq!(captured[0].0.len(), first_len as usize);
        assert_eq!(captured[1].0.len(), second_len as usize);
        assert!(matches!(&captured[0].0, SharedBufferData::Full(_)));
        assert!(matches!(&captured[1].0, SharedBufferData::View(_)));

        let first_on_disk = read_file_range_bytes(&file, &io, 0, first_len as usize);
        let second_on_disk = read_file_range_bytes(&file, &io, first_len, second_len as usize);
        assert_eq!(captured[0].0.as_slice(), first_on_disk.as_slice());
        assert_eq!(captured[1].0.as_slice(), second_on_disk.as_slice());
        assert_eq!(
            captured[0].1.end_crc32c,
            u32::from_le_bytes(
                captured[0].0.as_slice()[captured[0].0.len() - TX_TRAILER_SIZE
                    ..captured[0].0.len() - TX_TRAILER_SIZE + 4]
                    .try_into()
                    .unwrap()
            )
        );
        assert_eq!(
            captured[1].1.end_crc32c,
            u32::from_le_bytes(
                captured[1].0.as_slice()[captured[1].0.len() - TX_TRAILER_SIZE
                    ..captured[1].0.len() - TX_TRAILER_SIZE + 4]
                    .try_into()
                    .unwrap()
            )
        );

        // Frame chain state: frame 1 starts at offset 0 seeded from the salt,
        // frame 2 starts where frame 1 ended and chains from its end CRC.
        assert_eq!(captured[0].1.logical_start_offset, 0);
        assert_eq!(captured[1].1.logical_start_offset, first_len);
        let salt = log
            .header
            .as_ref()
            .expect("header created on first write")
            .salt;
        assert_eq!(captured[0].1.start_crc32c, derive_initial_crc(salt));
        assert_eq!(captured[1].1.start_crc32c, captured[0].1.end_crc32c);
        assert_eq!(log.running_crc, captured[1].1.end_crc32c);
    }

    /// What this test checks: A payload bit flip in a fully present tail frame is ignored as invalid tail.
    /// Why this matters: Availability-focused recovery keeps the valid prefix even when newest tail bytes are bad.
    #[test]
    fn test_logical_log_corruption_detected() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let file = io
            .open_file("corrupt.db-log", crate::OpenFlags::Create, false)
            .unwrap();
        let mut log = LogicalLog::new(file.clone(), io.clone(), None);

        let mut tx =
            crate::mvcc::database::LogRecord::new(123, crate::alloc::DynAllocator::default())
                .unwrap();
        let row = generate_simple_string_row((-2).into(), 1, "foo");
        let version = crate::mvcc::database::RowVersion {
            id: 1,
            begin: crate::mvcc::database::PackedTs::pack(Some(
                crate::mvcc::database::TxTimestampOrID::Timestamp(123),
            )),
            end: crate::mvcc::database::PackedTs::pack(None),
            data: row.data,
            btree_resident: false,
            materialized_at: crate::mvcc::database::WalPos::ORIGIN,
        };
        tx.push_row_version_for_test(&row.id, &version, None);
        let c = log.log_tx(tx).unwrap();
        io.wait_for_completion(c).unwrap();

        // Flip one byte in the op data (varint payload_len).
        let mut reader = StreamingLogicalLogReader::new(file.clone(), None);
        reader.read_header(&io).unwrap();
        // Skip the log header, the frame header (TX_HEADER_SIZE) and the fixed op prefix
        // (tag+flags+table_id = 6 bytes).
        let offset = LOG_HDR_SIZE + TX_HEADER_SIZE + 6; // first byte of varint payload_len
        let buf = Arc::new(Buffer::new(vec![0xFF]));
        let c = file
            .pwrite(offset as u64, buf, Completion::new_write(|_| {}))
            .unwrap();
        io.wait_for_completion(c).unwrap();

        let mut reader = StreamingLogicalLogReader::new(file.clone(), None);
        reader.read_header(&io).unwrap();
        let res = reader.next_frame_blocking(&io);
        assert!(res.unwrap().is_none());
    }

    /// What this test checks: Malformed payload-length varint in newest frame is treated as invalid tail.
    /// Why this matters: Recovery must preserve already-validated commits instead of failing hard.
    #[test]
    fn test_logical_log_payload_len_varint_corrupt_tail_keeps_prefix() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let file = io
            .open_file(
                "payload-len-varint-corrupt.db-log",
                OpenFlags::Create,
                false,
            )
            .unwrap();
        let mut log = LogicalLog::new(file.clone(), io.clone(), None);

        append_single_table_op_tx(&mut log, &io, (-2).into(), 1, 1, false, false, "first");
        let frame2_start = log.offset;
        append_single_table_op_tx(&mut log, &io, (-2).into(), 2, 2, false, false, "second");

        // Corrupt frame-2 payload_len varint into an invalid 9-byte varint sequence.
        let payload_len_offset = frame2_start + (TX_HEADER_SIZE + 6) as u64;
        let mut bad_varint = vec![0x80; 8];
        bad_varint.push(0x00);
        let c = file
            .pwrite(
                payload_len_offset,
                Arc::new(Buffer::new(bad_varint)),
                Completion::new_write(|_| {}),
            )
            .unwrap();
        io.wait_for_completion(c).unwrap();

        let read_back = read_table_ops(file, &io);
        assert_eq!(read_back.len(), 1);
        assert_eq!(
            read_back[0],
            ExpectedTableOp::Upsert {
                rowid: 1,
                payload: crate::types::value_blob_from_slice(
                    generate_simple_string_row((-2).into(), 1, "first").payload(),
                )
                .expect(crate::alloc::ALLOC_ERR_MSG),
                commit_ts: 1,
                btree_resident: false,
            }
        );
    }

    /// What this test checks: Frames with invalid trailer end-magic are treated as invalid tail.
    /// Why this matters: End-magic damage in newest bytes should not fail startup.
    #[test]
    fn test_logical_log_end_magic_corruption() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let (file, op_size) = write_single_table_tx(&io, "end-magic.db-log", 100);
        let trailer_offset = LOG_HDR_SIZE + TX_HEADER_SIZE + op_size;
        // TX trailer layout: [crc32c(4)][END_MAGIC(4)]; END_MAGIC is at offset +4.
        let bad = Arc::new(Buffer::new(0u32.to_le_bytes().to_vec()));
        let c = file
            .pwrite(
                (trailer_offset + 4) as u64,
                bad,
                Completion::new_write(|_| {}),
            )
            .unwrap();
        io.wait_for_completion(c).unwrap();

        let mut reader = StreamingLogicalLogReader::new(file.clone(), None);
        reader.read_header(&io).unwrap();
        let res = reader.next_frame_blocking(&io);
        assert!(res.unwrap().is_none());
    }

    /// What this test checks: Header payload-size mismatch in the newest frame is treated as invalid tail.
    /// Why this matters: Prefix-preserving recovery should not hard-fail on newest damaged frame.
    #[test]
    fn test_logical_log_payload_size_corruption() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let (file, op_size) = write_single_table_tx(&io, "payload-size.db-log", 101);
        // TX header layout: [FRAME_MAGIC(4)][payload_size(8)][op_count(4)][commit_ts(8)]
        // payload_size is at byte 4 of the frame (right after FRAME_MAGIC).
        let bad_payload_size = (op_size as u64 + 1).to_le_bytes().to_vec();
        let bad = Arc::new(Buffer::new(bad_payload_size));
        let c = file
            .pwrite(
                (LOG_HDR_SIZE + 4) as u64,
                bad,
                Completion::new_write(|_| {}),
            )
            .unwrap();
        io.wait_for_completion(c).unwrap();

        let mut reader = StreamingLogicalLogReader::new(file.clone(), None);
        reader.read_header(&io).unwrap();
        let res = reader.next_frame_blocking(&io);
        assert!(res.unwrap().is_none());
    }

    /// What this test checks: Invalid frame-magic at newest frame boundary is treated as invalid tail.
    /// Why this matters: Recovery should stop at last valid frame instead of failing startup.
    #[test]
    fn test_logical_log_frame_magic_corruption() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let (file, _) = write_single_table_tx(&io, "frame-magic.db-log", 103);

        // TX header layout: [FRAME_MAGIC(4)][payload_size(8)][op_count(4)][commit_ts(8)]
        // FRAME_MAGIC is at offset +0 from frame start.
        let bad = Arc::new(Buffer::new(0u32.to_le_bytes().to_vec()));
        let c = file
            .pwrite(LOG_HDR_SIZE as u64, bad, Completion::new_write(|_| {}))
            .unwrap();
        io.wait_for_completion(c).unwrap();

        let mut reader = StreamingLogicalLogReader::new(file.clone(), None);
        reader.read_header(&io).unwrap();
        let res = reader.next_frame_blocking(&io);
        assert!(res.unwrap().is_none());
    }

    /// What this test checks: Corrupting only the stored CRC field turns newest frame into invalid tail.
    /// Why this matters: Prefix must remain replayable under tail checksum damage.
    #[test]
    fn test_logical_log_crc_field_corruption() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let (file, op_size) = write_single_table_tx(&io, "crc-field.db-log", 104);
        let trailer_offset = LOG_HDR_SIZE + TX_HEADER_SIZE + op_size;
        // TX trailer layout: [crc32c(4)][END_MAGIC(4)]; crc32c is at offset +0.
        let bad = Arc::new(Buffer::new(0u32.to_le_bytes().to_vec()));
        let c = file
            .pwrite(trailer_offset as u64, bad, Completion::new_write(|_| {}))
            .unwrap();
        io.wait_for_completion(c).unwrap();

        let mut reader = StreamingLogicalLogReader::new(file.clone(), None);
        reader.read_header(&io).unwrap();
        let res = reader.next_frame_blocking(&io);
        assert!(res.unwrap().is_none());
    }

    /// What this test checks: A corrupted newest frame is dropped while older valid frames still replay.
    /// Why this matters: Prefix-preserving behavior is required for SQLite-style availability recovery.
    #[test]
    fn test_logical_log_corrupt_tail_keeps_valid_prefix() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let file = io
            .open_file(
                "corrupt-tail-prefix.db-log",
                crate::OpenFlags::Create,
                false,
            )
            .unwrap();
        let mut log = LogicalLog::new(file.clone(), io.clone(), None);

        append_single_table_op_tx(&mut log, &io, (-2).into(), 1, 10, false, false, "a");
        let after_first = log.offset as usize;
        append_single_table_op_tx(&mut log, &io, (-2).into(), 2, 20, false, false, "b");
        let after_second = log.offset as usize;
        let second_frame_len = after_second - after_first;

        // TX trailer layout: [crc32c(4)][END_MAGIC(4)]; crc32c is at trailer offset +0.
        let second_trailer_crc_offset = after_first + second_frame_len - TX_TRAILER_SIZE;
        let c = file
            .pwrite(
                second_trailer_crc_offset as u64,
                Arc::new(Buffer::new(vec![0xDE, 0xAD, 0xBE, 0xEF])),
                Completion::new_write(|_| {}),
            )
            .unwrap();
        io.wait_for_completion(c).unwrap();

        let ops = read_table_ops(file, &io);
        assert_eq!(
            ops,
            vec![ExpectedTableOp::Upsert {
                rowid: 1,
                payload: crate::types::value_blob_from_slice(
                    generate_simple_string_row((-2).into(), 1, "a").payload(),
                )
                .expect(crate::alloc::ALLOC_ERR_MSG),
                commit_ts: 10,
                btree_resident: false,
            }]
        );
    }

    /// What this test checks: Corrupted file-header bytes are detected before replay starts.
    /// Why this matters: Header trust is foundational for offsets and version checks.
    #[test]
    fn test_logical_log_header_corruption_detected() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let file = io
            .open_file("header-corrupt.db-log", crate::OpenFlags::Create, false)
            .unwrap();
        let mut log = LogicalLog::new(file.clone(), io.clone(), None);
        let tx = crate::mvcc::database::LogRecord::for_test(77, &[], None);
        let c = log.log_tx(tx).unwrap();
        io.wait_for_completion(c).unwrap();

        // Corrupt magic bytes in the file header.
        let bad = Arc::new(Buffer::new(0u32.to_le_bytes().to_vec()));
        let c = file.pwrite(0, bad, Completion::new_write(|_| {})).unwrap();
        io.wait_for_completion(c).unwrap();

        let mut reader = StreamingLogicalLogReader::new(file.clone(), None);
        let res = reader.read_header(&io);
        assert!(res.is_err());
    }

    /// What this test checks: Unknown/invalid header flag bits are rejected.
    /// Why this matters: Fail-closed flag handling prevents old readers from misinterpreting new format states.
    #[test]
    fn test_logical_log_header_flags_rejected() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let (file, _) = write_single_table_tx(&io, "header-flags.db-log", 105);

        // Header flags byte at offset 5 must not have reserved bits set.
        let c = file
            .pwrite(
                5,
                Arc::new(Buffer::new(vec![0b0000_0010])),
                Completion::new_write(|_| {}),
            )
            .unwrap();
        io.wait_for_completion(c).unwrap();

        let mut reader = StreamingLogicalLogReader::new(file.clone(), None);
        let res = reader.read_header(&io);
        assert!(res.is_err());
    }

    /// What this test checks: v2 headers must use the fixed 56-byte length and a known version byte.
    /// Why this matters: Accepting larger lengths can misalign frame parsing and drop valid commits.
    ///   Unknown versions must not be silently misread.
    #[test]
    fn test_logical_log_header_non_default_len_rejected() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let (file, _) = write_single_table_tx(&io, "header-len.db-log", 106);

        let header_buf = Arc::new(Buffer::new_temporary(LOG_HDR_SIZE));
        let c = file
            .pread(0, Completion::new_read(header_buf.clone(), |_| None))
            .unwrap();
        io.wait_for_completion(c).unwrap();
        let original_header_bytes = header_buf.as_slice()[..LOG_HDR_SIZE].to_vec();

        // Test 1: non-default header length (LOG_HDR_SIZE + 1) with valid CRC is rejected.
        let mut header_bytes = original_header_bytes.clone();
        header_bytes[6..8].copy_from_slice(&(LOG_HDR_SIZE as u16 + 1).to_le_bytes());
        header_bytes[LOG_HDR_CRC_START..LOG_HDR_SIZE].fill(0);
        let new_crc = crc32c::crc32c(&header_bytes);
        header_bytes[LOG_HDR_CRC_START..LOG_HDR_SIZE].copy_from_slice(&new_crc.to_le_bytes());

        let c = file
            .pwrite(
                0,
                Arc::new(Buffer::new(header_bytes)),
                Completion::new_write(|_| {}),
            )
            .unwrap();
        io.wait_for_completion(c).unwrap();

        let mut reader = StreamingLogicalLogReader::new(file.clone(), None);
        let res = reader.read_header(&io);
        assert!(res.is_err());

        // Test 2: unknown version byte (99) with valid CRC is rejected as Invalid.
        let mut header_bytes = original_header_bytes;
        header_bytes[4] = 99; // unknown version
        header_bytes[LOG_HDR_CRC_START..LOG_HDR_SIZE].fill(0);
        let new_crc = crc32c::crc32c(&header_bytes);
        header_bytes[LOG_HDR_CRC_START..LOG_HDR_SIZE].copy_from_slice(&new_crc.to_le_bytes());

        let c = file
            .pwrite(
                0,
                Arc::new(Buffer::new(header_bytes)),
                Completion::new_write(|_| {}),
            )
            .unwrap();
        io.wait_for_completion(c).unwrap();

        let mut reader = StreamingLogicalLogReader::new(file, None);
        let result = reader.try_read_header(&io).unwrap();
        assert!(
            matches!(result, HeaderReadResult::Invalid),
            "unknown version header must be rejected as Invalid, got {result:?}"
        );
    }

    /// What this test checks: Non-zero reserved bytes in the file header are rejected for this format version.
    /// Why this matters: Reserved-region discipline preserves forward-compatibility and corruption detection.
    #[test]
    fn test_logical_log_header_reserved_bytes_rejected() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let (file, _) = write_single_table_tx(&io, "header-reserved.db-log", 106);

        // Read existing header bytes so we can corrupt reserved and recompute CRC.
        let header_buf = Arc::new(Buffer::new_temporary(LOG_HDR_SIZE));
        let c = file
            .pread(0, Completion::new_read(header_buf.clone(), |_| None))
            .unwrap();
        io.wait_for_completion(c).unwrap();
        let mut header_bytes = header_buf.as_slice()[..LOG_HDR_SIZE].to_vec();

        // Corrupt reserved region (bytes 16-51). Reserved region starts at offset 16 (after salt at 8-15).
        header_bytes[LOG_HDR_RESERVED_START] = 1;

        // Recompute CRC with CRC field zeroed, then fill in the new CRC.
        header_bytes[LOG_HDR_CRC_START..LOG_HDR_SIZE].fill(0);
        let new_crc = crc32c::crc32c(&header_bytes);
        header_bytes[LOG_HDR_CRC_START..LOG_HDR_SIZE].copy_from_slice(&new_crc.to_le_bytes());

        // Write the corrupted header back.
        let c = file
            .pwrite(
                0,
                Arc::new(Buffer::new(header_bytes)),
                Completion::new_write(|_| {}),
            )
            .unwrap();
        io.wait_for_completion(c).unwrap();

        let mut reader = StreamingLogicalLogReader::new(file.clone(), None);
        let res = reader.read_header(&io);
        assert!(res.is_err());
    }

    /// What this test checks: Unknown op reserved-flag bits in newest frame are treated as invalid tail.
    /// Why this matters: Prefix frames must remain usable after tail damage.
    #[test]
    fn test_logical_log_op_reserved_flags_rejected() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let (file, _) = write_single_table_tx(&io, "op-flags.db-log", 108);

        // First op flags byte at frame offset: TX header + tag byte.
        let c = file
            .pwrite(
                (LOG_HDR_SIZE + TX_HEADER_SIZE + 1) as u64,
                Arc::new(Buffer::new(vec![0b0000_0010])),
                Completion::new_write(|_| {}),
            )
            .unwrap();
        io.wait_for_completion(c).unwrap();

        let mut reader = StreamingLogicalLogReader::new(file.clone(), None);
        reader.read_header(&io).unwrap();
        let res = reader.next_frame_blocking(&io);
        assert!(res.unwrap().is_none());
    }

    /// What this test checks: Non-negative table_id in newest frame is treated as invalid tail.
    /// Why this matters: Bad tail metadata should not make the entire log unreadable.
    #[test]
    fn test_logical_log_non_negative_table_id_rejected() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let (file, _) = write_single_table_tx(&io, "table-id-sign.db-log", 109);

        // First op table_id starts after tag+flags.
        let c = file
            .pwrite(
                (LOG_HDR_SIZE + TX_HEADER_SIZE + 2) as u64,
                Arc::new(Buffer::new(1i32.to_le_bytes().to_vec())),
                Completion::new_write(|_| {}),
            )
            .unwrap();
        io.wait_for_completion(c).unwrap();

        let mut reader = StreamingLogicalLogReader::new(file.clone(), None);
        reader.read_header(&io).unwrap();
        let res = reader.next_frame_blocking(&io);
        assert!(res.unwrap().is_none());
    }

    /// What this test checks: Zero-operation frames are silently skipped by the reader, and a
    /// LogRecord carrying a DatabaseHeader round-trips as UpdateHeader with all fields intact.
    /// Why this matters: Edge-case frame shapes must remain parseable to keep format handling robust.
    ///   UPDATE_HEADER is a distinct op type with its own fixed-size payload, zero-flags constraint,
    ///   zero-table_id constraint, and magic validation — none of which the table/index op tests cover.
    #[test]
    fn test_logical_log_empty_transaction_frame() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let file = io
            .open_file("empty-tx.db-log", crate::OpenFlags::Create, false)
            .unwrap();
        let mut log = LogicalLog::new(file.clone(), io.clone(), None);

        // Frame 1: empty tx (no ops). The reader must skip it silently (ops.is_empty() → continue).
        let tx = crate::mvcc::database::LogRecord::for_test(200, &[], None);
        let c = log.log_tx(tx).unwrap();
        io.wait_for_completion(c).unwrap();

        // Frame 2: header-only tx. DatabaseHeader::default() has the SQLite magic that passes
        // the reader's magic validation check.
        let commit_ts = 201u64;
        let db_header = DatabaseHeader::default();
        let header_tx = crate::mvcc::database::LogRecord::for_test(commit_ts, &[], Some(db_header));
        let c = log.log_tx(header_tx).unwrap();
        io.wait_for_completion(c).unwrap();

        let mut reader = StreamingLogicalLogReader::new(file.clone(), None);
        reader.read_header(&io).unwrap();

        // The reader skips the empty frame and returns the UpdateHeader from frame 2.
        let frame = reader
            .next_frame_blocking(&io)
            .unwrap()
            .expect("expected UpdateHeader frame after empty tx");
        assert_eq!(frame.len(), 1);
        match &frame[0] {
            ParsedOp::UpdateHeader {
                header: recovered,
                commit_ts: recovered_ts,
            } => {
                assert_eq!(*recovered_ts, commit_ts);
                assert_eq!(recovered.magic, db_header.magic);
            }
            other => panic!("expected UpdateHeader, got {other:?}"),
        }

        // Nothing left after frame 2.
        assert!(reader.next_frame_blocking(&io).unwrap().is_none());
    }

    /// What this test checks: Every single-bit flip in a full frame is either detected or safely rejected.
    /// Why this matters: This gives strong confidence that integrity checks catch realistic media faults.
    #[test]
    fn test_logical_log_bitflip_integrity_exhaustive_single_frame() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let file = io
            .open_file("bitflip.db-log", crate::OpenFlags::Create, false)
            .unwrap();
        let mut log = LogicalLog::new(file.clone(), io.clone(), None);
        let mut tx =
            crate::mvcc::database::LogRecord::new(300, crate::alloc::DynAllocator::default())
                .unwrap();
        let row = generate_simple_string_row((-2).into(), 42, "flip");
        tx.push_row_version_for_test(
            &row.id,
            &crate::mvcc::database::RowVersion {
                id: 1,
                begin: crate::mvcc::database::PackedTs::pack(Some(
                    crate::mvcc::database::TxTimestampOrID::Timestamp(300),
                )),
                end: crate::mvcc::database::PackedTs::pack(None),
                data: row.data.clone(),
                btree_resident: false,
                materialized_at: crate::mvcc::database::WalPos::ORIGIN,
            },
            None,
        );
        let c = log.log_tx(tx).unwrap();
        io.wait_for_completion(c).unwrap();

        let size = file.size().unwrap() as usize;
        let mut original = vec![0u8; size];
        let read_buf = Arc::new(Buffer::new_temporary(size));
        let c = file
            .pread(0, Completion::new_read(read_buf.clone(), |_| None))
            .unwrap();
        io.wait_for_completion(c).unwrap();
        original.copy_from_slice(&read_buf.as_slice()[..size]);

        for (i, original_byte) in original.iter().enumerate().take(size).skip(LOG_HDR_SIZE) {
            for bit in 0..8u8 {
                let mutated = original_byte ^ (1 << bit);
                let c = file
                    .pwrite(
                        i as u64,
                        Arc::new(Buffer::new(vec![mutated])),
                        Completion::new_write(|_| {}),
                    )
                    .unwrap();
                io.wait_for_completion(c).unwrap();

                let mut reader = StreamingLogicalLogReader::new(file.clone(), None);
                reader.read_header(&io).unwrap();
                let res = reader.next_frame_blocking(&io);
                match res {
                    Err(_) | Ok(None) => {}
                    Ok(Some(frame)) => {
                        panic!("bit flip at offset={i}, bit={bit} produced valid frame: {frame:?}")
                    }
                }

                let c = file
                    .pwrite(
                        i as u64,
                        Arc::new(Buffer::new(vec![*original_byte])),
                        Completion::new_write(|_| {}),
                    )
                    .unwrap();
                io.wait_for_completion(c).unwrap();
            }
        }
    }

    /// What this test checks: Random table upsert/delete sequences round-trip through serialize + parse.
    /// Why this matters: Randomized coverage validates invariants across many payload/order combinations.
    #[test]
    fn test_logical_log_roundtrip_random_table_ops() {
        init_tracing();
        let seed = 0xA11CE55u64;
        let mut rng = ChaCha8Rng::seed_from_u64(seed);
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let file = io
            .open_file("roundtrip-rand.db-log", crate::OpenFlags::Create, false)
            .unwrap();
        let mut log = LogicalLog::new(file.clone(), io.clone(), None);

        let mut expected = Vec::new();
        for tx_i in 0..128u64 {
            let mut tx = crate::mvcc::database::LogRecord::new(
                1_000 + tx_i,
                crate::alloc::DynAllocator::default(),
            )
            .unwrap();
            let op_count = (rng.next_u64() % 4) as usize;
            for _ in 0..op_count {
                let rowid = (rng.next_u64() % 64) as i64 + 1;
                let btree_resident = (rng.next_u32() & 1) == 1;
                let is_delete = (rng.next_u32() & 1) == 1;
                if is_delete {
                    let row = Row::new_table_row(RowID::new((-2).into(), RowKey::Int(rowid)), &[])
                        .unwrap();
                    tx.push_row_version_for_test(
                        &row.id,
                        &crate::mvcc::database::RowVersion {
                            id: 0,
                            begin: crate::mvcc::database::PackedTs::pack(None),
                            end: crate::mvcc::database::PackedTs::pack(Some(
                                crate::mvcc::database::TxTimestampOrID::Timestamp(tx.tx_timestamp),
                            )),
                            data: row.data.clone(),
                            btree_resident,
                            materialized_at: crate::mvcc::database::WalPos::ORIGIN,
                        },
                        None,
                    );
                    expected.push(ExpectedTableOp::Delete {
                        rowid,
                        commit_ts: tx.tx_timestamp,
                        btree_resident,
                    });
                } else {
                    let payload = format!("r-{tx_i}-{rowid}");
                    let row = generate_simple_string_row((-2).into(), rowid, &payload);
                    tx.push_row_version_for_test(
                        &row.id,
                        &crate::mvcc::database::RowVersion {
                            id: 0,
                            begin: crate::mvcc::database::PackedTs::pack(Some(
                                crate::mvcc::database::TxTimestampOrID::Timestamp(tx.tx_timestamp),
                            )),
                            end: crate::mvcc::database::PackedTs::pack(None),
                            data: row.data.clone(),
                            btree_resident,
                            materialized_at: crate::mvcc::database::WalPos::ORIGIN,
                        },
                        None,
                    );
                    expected.push(ExpectedTableOp::Upsert {
                        rowid,
                        payload: crate::types::value_blob_from_slice(row.payload())
                            .expect(crate::alloc::ALLOC_ERR_MSG),
                        commit_ts: tx.tx_timestamp,
                        btree_resident,
                    });
                }
            }
            let c = log.log_tx(tx).unwrap();
            io.wait_for_completion(c).unwrap();
        }

        // Large-payload frame: 30 rows × 200 bytes ≈ 6 KB — well above the 4096-byte internal
        // read-chunk boundary. This verifies the reader stitches together multiple pread results
        // correctly when a single frame spans chunk boundaries.
        let large_commit_ts = 1_000 + 128u64;
        let large_text: String = "x".repeat(200);
        let mut large_tx = crate::mvcc::database::LogRecord::new(
            large_commit_ts,
            crate::alloc::DynAllocator::default(),
        )
        .unwrap();
        for rowid in 1..=30i64 {
            let row = generate_simple_string_row((-3).into(), rowid, &large_text);
            expected.push(ExpectedTableOp::Upsert {
                rowid,
                payload: crate::types::value_blob_from_slice(row.payload())
                    .expect(crate::alloc::ALLOC_ERR_MSG),
                commit_ts: large_commit_ts,
                btree_resident: false,
            });
            large_tx.push_row_version_for_test(
                &row.id,
                &crate::mvcc::database::RowVersion {
                    id: rowid as u64,
                    begin: crate::mvcc::database::PackedTs::pack(Some(
                        crate::mvcc::database::TxTimestampOrID::Timestamp(large_commit_ts),
                    )),
                    end: crate::mvcc::database::PackedTs::pack(None),
                    data: row.data,
                    btree_resident: false,
                    materialized_at: crate::mvcc::database::WalPos::ORIGIN,
                },
                None,
            );
        }
        let c = log.log_tx(large_tx).unwrap();
        io.wait_for_completion(c).unwrap();

        let got = read_table_ops(file.clone(), &io);
        assert_eq!(got, expected);
    }

    /// What this property checks: For arbitrary event sequences, write/read round-trip preserves operation intent.
    #[quickcheck]
    fn prop_logical_log_roundtrip_sequence(events: Vec<(bool, i64, bool)>) -> bool {
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let file = match io.open_file(
            "logical_log_prop_roundtrip_sequence",
            OpenFlags::Create,
            false,
        ) {
            Ok(f) => f,
            Err(_) => return false,
        };
        let mut log = LogicalLog::new(file.clone(), io.clone(), None);
        let mut expected = Vec::new();

        for (idx, (is_delete, rowid, btree_resident)) in events.into_iter().take(64).enumerate() {
            let commit_ts = (idx + 1) as u64;
            let payload_text = format!("v{idx}");
            let row = generate_simple_string_row((-2).into(), rowid, &payload_text);
            let row_version = crate::mvcc::database::RowVersion {
                id: commit_ts,
                begin: crate::mvcc::database::PackedTs::pack(Some(
                    crate::mvcc::database::TxTimestampOrID::Timestamp(commit_ts),
                )),
                end: crate::mvcc::database::PackedTs::pack(if is_delete {
                    Some(crate::mvcc::database::TxTimestampOrID::Timestamp(commit_ts))
                } else {
                    None
                }),
                data: row.data.clone(),
                btree_resident,
                materialized_at: crate::mvcc::database::WalPos::ORIGIN,
            };
            expected.push(if is_delete {
                ExpectedTableOp::Delete {
                    rowid,
                    commit_ts,
                    btree_resident,
                }
            } else {
                ExpectedTableOp::Upsert {
                    rowid,
                    payload: crate::types::value_blob_from_slice(row.payload())
                        .expect(crate::alloc::ALLOC_ERR_MSG),
                    commit_ts,
                    btree_resident,
                }
            });
            let tx = crate::mvcc::database::LogRecord::for_test(
                commit_ts,
                &[(row.id, row_version)],
                None,
            );
            let Ok(c) = log.log_tx(tx) else {
                return false;
            };
            if io.wait_for_completion(c).is_err() {
                return false;
            }
        }

        if expected.is_empty() {
            return file.size().expect("file.size() failed") == 0;
        }

        read_table_ops(file, &io) == expected
    }

    /// The full result of the decode of a log: what the header was, the
    /// frames before the end or the first error, and the state that recovery
    /// gives to the log writer.
    #[derive(Debug, PartialEq)]
    struct DecodedLog {
        header: String,
        frames: Vec<Vec<ParsedOp>>,
        error: Option<String>,
        last_valid_offset: usize,
        running_crc: u32,
    }

    type TestEncryption = (crate::storage::encryption::EncryptionContext, usize);

    /// Decodes `log` with the decoder only, with no file and no IO. Each
    /// answer to a request of the decoder has at most `feed_size()` bytes.
    /// A size of 0 gives an empty feed, as a read at the end of a file
    /// does. Also checks that each request is for bytes that the log has
    /// and that the decoder does not have.
    fn decode_log_without_io(
        log: &[u8],
        encryption: Option<&TestEncryption>,
        mut feed_size: impl FnMut() -> usize,
    ) -> DecodedLog {
        let (enc_ctx, chunk_size) = match encryption {
            Some((enc_ctx, chunk_size)) => (Some(enc_ctx.clone()), *chunk_size),
            None => (None, ENCRYPTED_PAYLOAD_CHUNK_SIZE),
        };
        let mut decoder = LogDecoder::new(enc_ctx, chunk_size);
        let mut frames = Vec::new();
        let mut error = None;
        // Answers a request of the decoder. Checks that the request is for
        // bytes that the log has and that the decoder does not have.
        let mut fed = 0usize;
        let mut feed = |decoder: &mut LogDecoder, request: ReadRequest| {
            let start = request.offset as usize;
            assert_eq!(start, fed, "request does not continue the log");
            assert!(request.len > 0, "request for no bytes");
            assert!(start + request.len <= log.len(), "request past the log end");
            let len = feed_size().min(request.len);
            fed += len;
            decoder.feed(&log[start..start + len])
        };
        let header = loop {
            match decoder.read_header(log.len()) {
                Ok(Decode::Done(header)) => break Ok(header),
                Ok(Decode::NeedData(request)) => {
                    if let Err(err) = feed(&mut decoder, request) {
                        break Err(err.to_string());
                    }
                }
                Err(err) => break Err(err.to_string()),
            }
        };
        if matches!(header, Ok(HeaderReadResult::Valid(_))) {
            let mut last_valid_offset = decoder.last_valid_offset();
            loop {
                let step = decoder.next_frame();
                assert!(
                    decoder.last_valid_offset() >= last_valid_offset,
                    "last_valid_offset went back"
                );
                last_valid_offset = decoder.last_valid_offset();
                assert!(last_valid_offset <= log.len());
                match step {
                    Ok(Decode::Done(Some(frame))) => frames.push(frame),
                    Ok(Decode::Done(None)) => {
                        // The end is final: more calls change nothing.
                        let running_crc = decoder.running_crc();
                        for _ in 0..3 {
                            assert!(
                                matches!(decoder.next_frame(), Ok(Decode::Done(None))),
                                "a call after the end did not return the end"
                            );
                            assert_eq!(decoder.last_valid_offset(), last_valid_offset);
                            assert_eq!(decoder.running_crc(), running_crc);
                        }
                        break;
                    }
                    Ok(Decode::NeedData(request)) => {
                        if let Err(err) = feed(&mut decoder, request) {
                            error = Some(err.to_string());
                            break;
                        }
                    }
                    Err(err) => {
                        error = Some(err.to_string());
                        break;
                    }
                }
            }
        }
        DecodedLog {
            header: format!("{header:?}"),
            frames,
            error,
            last_valid_offset: decoder.last_valid_offset(),
            running_crc: decoder.running_crc(),
        }
    }

    /// Decodes `log` with the reader that does IO, from a file in memory.
    fn decode_log_with_io(log: &[u8], encryption: Option<&TestEncryption>) -> DecodedLog {
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let file = open_test_file(&io, "logical_log_prop_decode_with_io");
        overwrite_file_bytes(file.clone(), &io, log);
        let mut reader = prop_reader(file, encryption);
        let mut frames = Vec::new();
        let mut error = None;
        let header = reader.try_read_header(&io);
        if matches!(header, Ok(HeaderReadResult::Valid(_))) {
            loop {
                match io.block(|| reader.next_frame()) {
                    Ok(Some(frame)) => frames.push(frame),
                    Ok(None) => break,
                    Err(err) => {
                        error = Some(err.to_string());
                        break;
                    }
                }
            }
        }
        DecodedLog {
            header: format!("{:?}", header.map_err(|err| err.to_string())),
            frames,
            error,
            last_valid_offset: reader.last_valid_offset(),
            running_crc: reader.running_crc(),
        }
    }

    fn prop_reader(
        file: Arc<dyn crate::File>,
        encryption: Option<&TestEncryption>,
    ) -> StreamingLogicalLogReader {
        match encryption {
            Some((enc_ctx, chunk_size)) => StreamingLogicalLogReader::new_with_payload_chunk_size(
                file,
                Some(enc_ctx.clone()),
                *chunk_size,
            ),
            None => StreamingLogicalLogReader::new(file, None),
        }
    }

    /// What a read of [`decode_log_with_slow_io`] does.
    enum SlowRead {
        /// The read returns at most this number of bytes.
        Bytes(usize),
        /// The read fails.
        Fail,
    }

    /// Decodes `log` with the reader that does IO, from a file whose reads
    /// are never complete when they are issued. `next_read` says what each
    /// read does. After a read that failed, the reader must return an error
    /// one time and then continue. Returns the result and the number of
    /// errors.
    fn decode_log_with_slow_io(
        log: &[u8],
        encryption: Option<&TestEncryption>,
        mut next_read: impl FnMut() -> SlowRead,
    ) -> (DecodedLog, usize) {
        let slow = Arc::new(SlowReadFile::new(log.to_vec(), usize::MAX));
        let mut reader = prop_reader(slow.clone(), encryption);
        let mut read_errors = 0usize;
        let mut failed = false;
        // Runs one call of the reader to its end.
        macro_rules! drive {
            ($call:expr) => {
                loop {
                    match $call {
                        Ok(IOResult::Done(value)) => {
                            assert!(!failed, "the reader hid the error of a read");
                            break Ok(value);
                        }
                        Ok(IOResult::IO(_)) => {
                            assert!(!failed, "the reader waits on a read that failed");
                            match next_read() {
                                SlowRead::Bytes(len) => {
                                    assert!(slow.step_with(len.max(1)), "the reader issued no read")
                                }
                                SlowRead::Fail => {
                                    assert!(slow.fail_step(), "the reader issued no read");
                                    failed = true;
                                }
                            }
                        }
                        Err(err) if failed => {
                            assert!(
                                matches!(*err, crate::LimboError::CompletionError(_)),
                                "{err}"
                            );
                            failed = false;
                            read_errors += 1;
                        }
                        Err(err) => break Err(err.to_string()),
                    }
                }
            };
        }
        let mut frames = Vec::new();
        let mut error = None;
        let header: std::result::Result<HeaderReadResult, String> =
            drive!(reader.try_read_header_nonblock());
        if matches!(header, Ok(HeaderReadResult::Valid(_))) {
            loop {
                match drive!(reader.next_frame()) {
                    Ok(Some(frame)) => frames.push(frame),
                    Ok(None) => break,
                    Err(err) => {
                        error = Some(err);
                        break;
                    }
                }
            }
        }
        let decoded = DecodedLog {
            header: format!("{header:?}"),
            frames,
            error,
            last_valid_offset: reader.last_valid_offset(),
            running_crc: reader.running_crc(),
        };
        (decoded, read_errors)
    }

    type PropTx = Vec<(i64, u16)>;

    /// A generated log and what its writer put in it.
    struct PropLog {
        bytes: Vec<u8>,
        /// The frames, in the form that the decoder returns them.
        frames: Vec<Vec<ParsedOp>>,
        /// The offset of the end of each frame.
        frame_ends: Vec<usize>,
    }

    impl PropLog {
        /// The offset of the first byte of frame `index`. With an index of
        /// the number of frames, the end of the log.
        fn frame_start(&self, index: usize) -> usize {
            match index {
                0 => LOG_HDR_SIZE,
                _ => self.frame_ends[index - 1],
            }
        }
    }

    /// Keeps a generated list of transactions small and removes the empty
    /// transactions, because the writer and the decoder skip them.
    fn prop_txs(txs: Vec<PropTx>) -> Vec<PropTx> {
        txs.into_iter()
            .take(6)
            .map(|ops| ops.into_iter().take(5).collect::<Vec<_>>())
            .filter(|ops| !ops.is_empty())
            .collect()
    }

    fn open_prop_log(
        file: Arc<dyn crate::File>,
        io: &Arc<dyn crate::IO>,
        encryption: Option<&TestEncryption>,
    ) -> LogicalLog {
        match encryption {
            Some((enc_ctx, chunk_size)) => LogicalLog::new_with_payload_chunk_size(
                file,
                io.clone(),
                Some(enc_ctx.clone()),
                *chunk_size,
            ),
            None => LogicalLog::new(file, io.clone(), None),
        }
    }

    /// Appends one transaction for each entry of `txs`. An op is an upsert
    /// of a rowid, and a number sets the length of the row text. Some rows
    /// are longer than a read of the decoder and than an encrypted chunk.
    /// Returns the frames as the decoder must return them, and the offset
    /// of the end of each frame.
    fn append_prop_txs(
        log: &mut LogicalLog,
        io: &Arc<dyn crate::IO>,
        txs: &[PropTx],
        first_commit_ts: u64,
    ) -> (Vec<Vec<ParsedOp>>, Vec<usize>) {
        let mut frames = Vec::new();
        let mut frame_ends = Vec::new();
        for (tx_index, ops) in txs.iter().enumerate() {
            let commit_ts = first_commit_ts + tx_index as u64;
            let mut frame = Vec::new();
            let mut row_versions = Vec::new();
            for (rowid, text_len) in ops {
                let text_len = match text_len % 8 {
                    0 => 5000 + (*text_len as usize % 4000),
                    _ => *text_len as usize % 300,
                };
                let (row_id, row_version) =
                    make_test_row_version((-2).into(), *rowid, &"x".repeat(text_len), commit_ts);
                frame.push(ParsedOp::UpsertTable {
                    table_id: (-2).into(),
                    rowid: row_id.clone(),
                    record_bytes: crate::types::value_blob_from_slice(
                        row_version.data.as_ref().unwrap(),
                    )
                    .expect(crate::alloc::ALLOC_ERR_MSG),
                    commit_ts,
                    btree_resident: false,
                });
                row_versions.push((row_id, row_version));
            }
            let tx = crate::mvcc::database::LogRecord::for_test(commit_ts, &row_versions, None);
            let c = log.log_tx(tx).unwrap();
            io.wait_for_completion(c).unwrap();
            frames.push(frame);
            frame_ends.push(log.offset as usize);
        }
        (frames, frame_ends)
    }

    fn write_prop_log(txs: &[PropTx], encryption: Option<&TestEncryption>) -> PropLog {
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let file = open_test_file(&io, "logical_log_prop_decode_source");
        let mut log = open_prop_log(file.clone(), &io, encryption);
        let (frames, frame_ends) = append_prop_txs(&mut log, &io, txs, 1);
        PropLog {
            bytes: read_file_to_vec(&file),
            frames,
            frame_ends,
        }
    }

    /// Checks one generated log. See the two properties below.
    fn check_decode_does_not_depend_on_feed_sizes(
        txs: Vec<PropTx>,
        feed_sizes: Vec<u16>,
        flips: Vec<(u32, u8)>,
        truncate_at: Option<u32>,
        encryption: Option<TestEncryption>,
    ) {
        let encryption = encryption.as_ref();
        let written = write_prop_log(&prop_txs(txs), encryption);
        let mut log = written.bytes;

        let whole = decode_log_without_io(&log, encryption, || usize::MAX);
        assert_eq!(whole.error, None);
        assert_eq!(whole.frames, written.frames, "the decoder changed a frame");
        assert_eq!(whole.last_valid_offset, log.len());

        if let Some(truncate_at) = truncate_at {
            log.truncate(truncate_at as usize % (log.len() + 1));
        }
        for (position, mask) in flips.into_iter().take(3) {
            if !log.is_empty() {
                let position = position as usize % log.len();
                log[position] ^= mask;
            }
        }

        let whole = decode_log_without_io(&log, encryption, || usize::MAX);
        let mut feed_sizes = feed_sizes.into_iter().cycle();
        let in_pieces = decode_log_without_io(&log, encryption, || {
            feed_sizes.next().map_or(1, |size| (size as usize).max(1))
        });
        assert_eq!(in_pieces, whole, "the feed sizes changed the result");
        let byte_by_byte = decode_log_without_io(&log, encryption, || 1);
        assert_eq!(byte_by_byte, whole, "feeds of one byte changed the result");
        let with_io = decode_log_with_io(&log, encryption);
        assert_eq!(with_io, whole, "the reader with IO changed the result");
        // Each read is short, and each seventh read fails.
        let mut reads = 0usize;
        let mut failed_reads = 0usize;
        let (with_slow_io, read_errors) = decode_log_with_slow_io(&log, encryption, || {
            reads += 1;
            if reads % 7 == 0 {
                failed_reads += 1;
                return SlowRead::Fail;
            }
            SlowRead::Bytes(feed_sizes.next().map_or(1, |size| size as usize))
        });
        assert_eq!(
            with_slow_io, whole,
            "short and failed reads changed the result"
        );
        assert_eq!(
            read_errors, failed_reads,
            "the reader hid the error of a read"
        );
    }

    /// What this property checks: the decoder gives the same frames, the
    /// same error, the same last valid offset and the same CRC for each way
    /// to split the bytes of a log into feeds. The reader that does IO gives
    /// that result too, also when its reads are not complete at once, are
    /// short, or fail and are issued again. The reader returns the error of
    /// each read that failed. The log can be truncated and can have changed
    /// bytes.
    /// Why this matters: recovery must not depend on how many bytes each
    /// read returns, also when the tail of the log is torn or corrupt.
    #[quickcheck]
    fn prop_decoder_result_does_not_depend_on_feed_sizes(
        txs: Vec<PropTx>,
        feed_sizes: Vec<u16>,
        flips: Vec<(u32, u8)>,
        truncate_at: Option<u32>,
    ) {
        check_decode_does_not_depend_on_feed_sizes(txs, feed_sizes, flips, truncate_at, None);
    }

    /// The same property for an encrypted log with small payload chunks.
    #[quickcheck]
    fn prop_encrypted_decoder_result_does_not_depend_on_feed_sizes(
        txs: Vec<PropTx>,
        feed_sizes: Vec<u16>,
        flips: Vec<(u32, u8)>,
        truncate_at: Option<u32>,
    ) {
        let encryption = (test_enc_ctx(), 2 * 1024);
        check_decode_does_not_depend_on_feed_sizes(
            txs,
            feed_sizes,
            flips,
            truncate_at,
            Some(encryption),
        );
    }

    /// How a generated log is damaged before recovery.
    #[derive(Debug, Clone, Copy)]
    enum PropDamage {
        /// The log ends at this offset, as after a torn write.
        Truncate(usize),
        /// The byte at this offset is changed with this mask.
        Flip(usize, u8),
        /// The bytes from this offset to the end of the log are zero, as in
        /// a file that was made longer before its data was written.
        ZeroTail(usize),
        /// The bytes from this offset to the end of the log are random.
        RandomTail(usize, u64),
        /// This number of bytes at this offset are random.
        RandomRange(usize, usize, u64),
        /// This number of zero bytes follow the last frame.
        AppendZeros(usize),
        /// This number of random bytes follow the last frame.
        AppendRandom(usize, u64),
        /// The frame with this index is in the log two times.
        DuplicateFrame(usize),
        /// The frame with this index is not in the log.
        DropFrame(usize),
        /// The frame with this index and the next frame are exchanged.
        SwapFrames(usize),
    }

    /// The generated numbers that select a [`PropDamage`].
    type PropDamageSeed = (u8, u32, u16, u64);

    impl PropDamage {
        /// Makes a damage for `log` from generated numbers. Returns `None`
        /// when the log is empty.
        fn new(log: &PropLog, (kind, position, len, seed): PropDamageSeed) -> Option<Self> {
            if log.bytes.is_empty() {
                return None;
            }
            let offset = position as usize % log.bytes.len();
            let len = len as usize % 9000 + 1;
            let frame = position as usize % log.frame_ends.len();
            Some(match kind % 10 {
                0 => Self::Truncate(offset),
                1 => Self::Flip(offset, (seed as u8).max(1)),
                2 => Self::ZeroTail(offset),
                3 => Self::RandomTail(offset, seed),
                4 => Self::RandomRange(offset, len, seed),
                5 => Self::AppendZeros(len),
                6 => Self::AppendRandom(len, seed),
                7 => Self::DuplicateFrame(frame),
                8 => Self::DropFrame(frame),
                _ => Self::SwapFrames(frame),
            })
        }

        fn apply(self, log: &PropLog) -> Vec<u8> {
            let mut bytes = log.bytes.clone();
            let random = |bytes: &mut [u8], seed: u64| ChaCha8Rng::seed_from_u64(seed).fill(bytes);
            let frame = |index: usize| log.frame_start(index)..log.frame_ends[index];
            match self {
                Self::Truncate(len) => bytes.truncate(len),
                Self::Flip(offset, mask) => bytes[offset] ^= mask,
                Self::ZeroTail(offset) => bytes[offset..].fill(0),
                Self::RandomTail(offset, seed) => random(&mut bytes[offset..], seed),
                Self::RandomRange(offset, len, seed) => {
                    let end = (offset + len).min(bytes.len());
                    random(&mut bytes[offset..end], seed);
                }
                Self::AppendZeros(len) => bytes.resize(bytes.len() + len, 0),
                Self::AppendRandom(len, seed) => {
                    let end = bytes.len();
                    bytes.resize(end + len, 0);
                    random(&mut bytes[end..], seed);
                }
                Self::DuplicateFrame(index) => {
                    let copy = bytes[frame(index)].to_vec();
                    let end = log.frame_ends[index];
                    bytes.splice(end..end, copy);
                }
                Self::DropFrame(index) => {
                    bytes.drain(frame(index));
                }
                Self::SwapFrames(index) => {
                    if index + 1 < log.frame_ends.len() {
                        let first = bytes[frame(index)].to_vec();
                        let second = bytes[frame(index + 1)].to_vec();
                        let start = log.frame_start(index);
                        bytes.truncate(start);
                        bytes.extend(second);
                        bytes.extend(first);
                        bytes.extend(&log.bytes[log.frame_ends[index + 1]..]);
                    }
                }
            }
            bytes
        }
    }

    /// Decodes a damaged log and checks that the result is exactly the
    /// frames before the first byte that the damage changed. Returns the
    /// damaged bytes and the result, or `None` when the damage is in the
    /// log header.
    fn decode_damaged_prop_log(
        written: &PropLog,
        damage: PropDamage,
        encryption: Option<&TestEncryption>,
    ) -> Option<(Vec<u8>, DecodedLog)> {
        let log = damage.apply(written);
        // A damage can write the bytes that were there. The first byte that
        // is different is where the damage starts.
        let damage_start = std::iter::zip(&log, &written.bytes)
            .position(|(damaged, original)| damaged != original)
            .unwrap_or_else(|| log.len().min(written.bytes.len()));
        let decoded = decode_log_without_io(&log, encryption, || usize::MAX);
        if damage_start < LOG_HDR_SIZE {
            assert!(
                !decoded.header.starts_with("Ok(Valid"),
                "a damaged header was accepted: {damage:?}"
            );
            assert!(decoded.frames.is_empty());
            return None;
        }

        // The frames that end at or before the damage are whole.
        let whole_frames = written
            .frame_ends
            .iter()
            .filter(|end| **end <= damage_start)
            .count();
        assert_eq!(
            decoded.frames,
            written.frames[..whole_frames],
            "{damage:?} did not leave exactly the frames before it"
        );
        assert_eq!(decoded.error, None, "{damage:?}");
        let prefix_end = written.frame_start(whole_frames);
        assert_eq!(decoded.last_valid_offset, prefix_end, "{damage:?}");
        let prefix = decode_log_without_io(&written.bytes[..prefix_end], encryption, || usize::MAX);
        assert_eq!(decoded.running_crc, prefix.running_crc, "{damage:?}");
        Some((log, decoded))
    }

    /// Checks one generated log. See the two properties below.
    fn check_recovery_of_damaged_log(
        txs: Vec<PropTx>,
        new_txs: Vec<PropTx>,
        damage: PropDamageSeed,
        encryption: Option<TestEncryption>,
    ) {
        let encryption = encryption.as_ref();
        let written = write_prop_log(&prop_txs(txs), encryption);
        let Some(damage) = PropDamage::new(&written, damage) else {
            return;
        };
        let Some((damaged, decoded)) = decode_damaged_prop_log(&written, damage, encryption) else {
            return;
        };

        // Continue the log as recovery does: the writer starts at the last
        // valid offset with the CRC of the last valid frame. The new commit
        // timestamps are not in the first log, so a new frame is never
        // equal to a frame that the damage removed.
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let file = open_test_file(&io, "logical_log_prop_recovered");
        overwrite_file_bytes(file.clone(), &io, &damaged);
        let mut log = open_prop_log(file.clone(), &io, encryption);
        log.set_header(LogHeader::decode(&damaged[..LOG_HDR_SIZE]).unwrap());
        log.offset = decoded.last_valid_offset as u64;
        log.running_crc = decoded.running_crc;
        let (new_frames, new_frame_ends) = append_prop_txs(&mut log, &io, &prop_txs(new_txs), 1000);

        let continued = decode_log_without_io(&read_file_to_vec(&file), encryption, || usize::MAX);
        let mut expected_frames = decoded.frames;
        expected_frames.extend(new_frames);
        assert_eq!(continued.frames, expected_frames, "{damage:?}");
        assert_eq!(continued.error, None, "{damage:?}");
        assert_eq!(
            continued.last_valid_offset,
            new_frame_ends
                .last()
                .copied()
                .unwrap_or(decoded.last_valid_offset),
            "{damage:?}"
        );
    }

    /// What this property checks: when a log has a damage, the decoder
    /// returns exactly the frames before the damage, and no error. See
    /// [`PropDamage`] for the types of damage. Its last valid offset and its CRC are
    /// those of the end of these frames. When the writer continues from
    /// that offset and CRC, the decoder returns these frames and then the
    /// new frames, and no bytes of the old tail.
    /// Why this matters: recovery must keep each transaction before a torn
    /// or corrupt tail, must not replay a damaged or stale frame, and must
    /// leave the log in a state that the writer can append to.
    #[quickcheck]
    fn prop_recovery_keeps_exactly_the_frames_before_damage(
        txs: Vec<PropTx>,
        new_txs: Vec<PropTx>,
        damage: PropDamageSeed,
    ) {
        check_recovery_of_damaged_log(txs, new_txs, damage, None);
    }

    /// The same property for an encrypted log with small payload chunks.
    #[quickcheck]
    fn prop_encrypted_recovery_keeps_exactly_the_frames_before_damage(
        txs: Vec<PropTx>,
        new_txs: Vec<PropTx>,
        damage: PropDamageSeed,
    ) {
        let encryption = (test_enc_ctx(), 2 * 1024);
        check_recovery_of_damaged_log(txs, new_txs, damage, Some(encryption));
    }

    /// What this property checks: bytes of one frame are changed, and then
    /// the CRC of that frame and of each later frame is made correct again.
    /// Thus the CRC does not find the change, and the decoder must find a
    /// bad field with its own checks. The decoder must not panic. It must
    /// return the frames before the changed frame as they were written.
    /// Its result must not depend on the feed sizes or on the IO.
    /// Why this matters: a log from a writer with a defect, or a log that
    /// an attacker made, can have a correct CRC and bad content. Recovery
    /// must refuse it or decode it, and must not crash or read a frame in
    /// two different ways.
    #[quickcheck]
    fn prop_decoder_accepts_or_refuses_bad_frame_with_correct_crc(
        txs: Vec<PropTx>,
        changes: Vec<(u32, u8)>,
        frame: u8,
        feed_sizes: Vec<u16>,
    ) {
        let written = write_prop_log(&prop_txs(txs), None);
        if written.frames.is_empty() {
            return;
        }
        let frame = frame as usize % written.frames.len();
        let frame_start = written.frame_start(frame);
        let crc_start = written.frame_ends[frame] - TX_TRAILER_SIZE;
        let mut log = written.bytes.clone();
        for (position, value) in changes.into_iter().take(3) {
            log[frame_start + position as usize % (crc_start - frame_start)] = value;
        }
        reseal_prop_frames(&mut log, &written, frame);

        let whole = decode_log_without_io(&log, None, || usize::MAX);
        assert!(whole.frames.len() >= frame);
        assert_eq!(whole.frames[..frame], written.frames[..frame]);
        assert!(whole.last_valid_offset >= frame_start);
        if log == written.bytes {
            assert_eq!(whole.frames, written.frames);
        }

        let mut feed_sizes = feed_sizes.into_iter().cycle();
        let in_pieces = decode_log_without_io(&log, None, || {
            feed_sizes.next().map_or(1, |size| (size as usize).max(1))
        });
        assert_eq!(in_pieces, whole, "the feed sizes changed the result");
        let with_io = decode_log_with_io(&log, None);
        assert_eq!(with_io, whole, "the reader with IO changed the result");
    }

    /// Makes the CRC of frame `first` of `log`, and of each later frame,
    /// correct again. `written` gives the offsets of the frames.
    fn reseal_prop_frames(log: &mut [u8], written: &PropLog, first: usize) {
        // The CRC of a frame is the seed of the CRC of the next frame.
        let prefix = &log[..written.frame_start(first)];
        let mut crc = decode_log_without_io(prefix, None, || usize::MAX).running_crc;
        for index in first..written.frames.len() {
            let crc_start = written.frame_ends[index] - TX_TRAILER_SIZE;
            crc = crc32c::crc32c_append(crc, &log[written.frame_start(index)..crc_start]);
            log[crc_start..crc_start + 4].copy_from_slice(&crc.to_le_bytes());
        }
    }

    /// What this test checks: a delete op with a portable extension, in a
    /// frame that is not encrypted, decodes to the same op with each feed
    /// size. A log that is cut in that frame ends at the frame before it.
    /// Why this matters: the parser learns the lengths of such an op in
    /// four steps, and each step can end at the end of the fed bytes. A
    /// wrong count of the bytes that a step needs would stop the decode or
    /// lose the op.
    #[test]
    fn decoder_reads_an_op_extension_with_each_feed_size() {
        let written = write_prop_log(&[vec![(1, 10)]], None);
        let seed = decode_log_without_io(&written.bytes, None, || usize::MAX).running_crc;
        let mut log = written.bytes;
        let frame_start = log.len();

        let pk_record = vec![7u8; 300];
        // The extension has one field: the key of the field (the field
        // number and wire type 2), the length 300 as a varint, the bytes.
        let mut extension = vec![
            (super::OP_EXT_FIELD_DELETE_PK_RECORD as u8) << 3 | 2,
            0xac,
            0x02,
        ];
        extension.extend_from_slice(&pk_record);
        let mut extension_len = [0u8; 9];
        let extension_len_size = write_varint(&mut extension_len, extension.len() as u64);
        assert_eq!(extension_len_size, 2, "the length must have 2 bytes");
        let mut op = vec![super::OP_DELETE_TABLE, super::OP_FLAG_PORTABLE_EXTENSION];
        op.extend_from_slice(&(-2i32).to_le_bytes());
        // The payload is the varint of rowid 5, with no record.
        op.extend_from_slice(&[1, 5]);
        op.extend_from_slice(&extension_len[..extension_len_size]);
        op.extend_from_slice(&extension);

        log.extend_from_slice(&FRAME_MAGIC.to_le_bytes());
        log.extend_from_slice(&(op.len() as u64).to_le_bytes());
        log.extend_from_slice(&1u32.to_le_bytes());
        log.extend_from_slice(&99u64.to_le_bytes());
        log.extend_from_slice(&op);
        let crc = crc32c::crc32c_append(seed, &log[frame_start..]);
        log.extend_from_slice(&crc.to_le_bytes());
        log.extend_from_slice(&END_MAGIC.to_le_bytes());

        let whole = decode_log_without_io(&log, None, || usize::MAX);
        assert_eq!(whole.error, None);
        assert_eq!(whole.last_valid_offset, log.len());
        assert_eq!(whole.frames.len(), 2);
        assert!(
            matches!(
                &whole.frames[1][..],
                [ParsedOp::DeleteTable { pk_record_bytes, commit_ts: 99, .. }]
                    if pk_record_bytes[..] == pk_record[..]
            ),
            "wrong op: {:?}",
            whole.frames[1]
        );

        for feed_size in 1..=log.len() - frame_start {
            let split = decode_log_without_io(&log, None, || feed_size);
            assert_eq!(split, whole, "feed size {feed_size} changed the result");
        }
        for cut in frame_start..log.len() {
            let torn = decode_log_without_io(&log[..cut], None, || 3);
            assert_eq!(torn.frames.len(), 1, "cut at {cut}");
            assert_eq!(torn.last_valid_offset, frame_start, "cut at {cut}");
        }
    }

    /// What this test checks: one field of a frame gets a value that the
    /// format does not permit, and the CRC of the frame is made correct
    /// again. The decoder must refuse the frame for each such field, and
    /// must return the frames before it.
    /// Why this matters: the CRC does not protect against a writer with a
    /// defect. Each check of a field is the only thing that stops recovery
    /// from the replay of a bad frame, so each check needs a test that
    /// fails when the check is removed.
    #[test]
    fn decoder_refuses_each_bad_frame_field_with_correct_crc() {
        let txs = [vec![(1, 10)], vec![(2, 20), (3, 30)], vec![(4, 40)]];
        let written = write_prop_log(&txs, None);
        let frame = written.frame_start(1);
        let op = frame + TX_HEADER_SIZE;
        let end_magic = written.frame_ends[1] - 4;
        let payload_size =
            u64::from_le_bytes(written.bytes[frame + 4..frame + 12].try_into().unwrap());
        // The name of the change, its offset, the new bytes, and whether
        // the decoder must accept the frame.
        let changes: Vec<(&str, usize, Vec<u8>, bool)> = vec![
            ("no change", frame, FRAME_MAGIC.to_le_bytes().to_vec(), true),
            ("frame magic", frame, 0u32.to_le_bytes().to_vec(), false),
            (
                "payload size + 1",
                frame + 4,
                (payload_size + 1).to_le_bytes().to_vec(),
                false,
            ),
            (
                "payload size - 1",
                frame + 4,
                (payload_size - 1).to_le_bytes().to_vec(),
                false,
            ),
            (
                "op count - 1",
                frame + 12,
                1u32.to_le_bytes().to_vec(),
                false,
            ),
            (
                "op count + 1",
                frame + 12,
                3u32.to_le_bytes().to_vec(),
                false,
            ),
            ("unknown op tag", op, vec![0xff], false),
            ("unknown op flag", op + 1, vec![0x80], false),
            ("table id 0", op + 2, 0i32.to_le_bytes().to_vec(), false),
            ("table id 1", op + 2, 1i32.to_le_bytes().to_vec(), false),
            ("end magic", end_magic, 0u32.to_le_bytes().to_vec(), false),
        ];
        for (name, offset, bytes, accepted) in changes {
            let mut log = written.bytes.clone();
            log[offset..offset + bytes.len()].copy_from_slice(&bytes);
            reseal_prop_frames(&mut log, &written, 1);
            let decoded = decode_log_without_io(&log, None, || usize::MAX);
            let frames = if accepted { 3 } else { 1 };
            assert_eq!(decoded.error, None, "{name}");
            assert_eq!(decoded.frames, written.frames[..frames], "{name}");
            assert_eq!(
                decoded.last_valid_offset,
                written.frame_start(frames),
                "{name}"
            );
            let byte_by_byte = decode_log_without_io(&log, None, || 1);
            assert_eq!(byte_by_byte, decoded, "{name}");
            assert_eq!(decode_log_with_io(&log, None), decoded, "{name}");
        }
    }

    /// What this test checks: the decoder accepts a frame with an extension
    /// header only in a log of the current version, and only when the
    /// fields of the extension header agree with each other.
    /// Why this matters: a log of version 2 has no extension frames, and an
    /// extension header with a bad field shows a writer with a defect. The
    /// CRC of such a frame can be correct.
    #[test]
    fn decoder_checks_the_extension_header_of_a_frame() {
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let has_block = super::TX_FRAME_FLAG_HAS_EXTENSION_BLOCK;
        // The log version, the size of the extension block, its record
        // count, the frame flags, and whether the decoder must accept the
        // frame.
        let cases = [
            (LOG_VERSION, 0usize, 0u32, 0u32, true),
            (LOG_VERSION, 0, 0, has_block, true),
            (LOG_VERSION_V2, 0, 0, 0, false),
            (LOG_VERSION_V2, 0, 0, has_block, false),
            (LOG_VERSION, 0, 0, 1 << 1, false),
            (LOG_VERSION, 0, 1, 0, false),
            (LOG_VERSION, 8, 0, 0, false),
        ];
        for (version, extension_size, record_count, flags, accepted) in cases {
            let mut log = LogHeader::new_with_version(&io, version).encode().to_vec();
            let seed = decode_log_without_io(&log, None, || usize::MAX).running_crc;
            // A frame with no ops, at commit timestamp 1.
            let mut frame = vec![0u8; TX_EXT_HEADER_SIZE + extension_size];
            frame[..4].copy_from_slice(&EXT_FRAME_MAGIC.to_le_bytes());
            frame[16..24].copy_from_slice(&1u64.to_le_bytes());
            frame[24..32].copy_from_slice(&(extension_size as u64).to_le_bytes());
            frame[32..36].copy_from_slice(&record_count.to_le_bytes());
            frame[36..40].copy_from_slice(&flags.to_le_bytes());
            let crc = crc32c::crc32c_append(seed, &frame);
            frame.extend(crc.to_le_bytes());
            frame.extend(END_MAGIC.to_le_bytes());
            log.extend(frame);

            let case = format!(
                "version={version} size={extension_size} count={record_count} flags={flags}"
            );
            let decoded = decode_log_without_io(&log, None, || 1);
            assert_eq!(decoded.error, None, "{case}");
            let end = if accepted { log.len() } else { LOG_HDR_SIZE };
            assert_eq!(decoded.last_valid_offset, end, "{case}");
        }
    }

    /// What the generator put in the log for one op: the type of the op,
    /// the flag for a row that is in the B-tree, and the primary key record
    /// from the portable extension of the op. The generator makes this
    /// value from its input and not from the bytes of the log, so it is an
    /// independent check of the decoder.
    type OpShape = (&'static str, bool, Vec<u8>);

    fn op_shape(op: &ParsedOp) -> OpShape {
        match op {
            ParsedOp::UpsertTable { btree_resident, .. } => {
                ("upsert table", *btree_resident, vec![])
            }
            ParsedOp::DeleteTable {
                btree_resident,
                pk_record_bytes,
                ..
            } => ("delete table", *btree_resident, pk_record_bytes.to_vec()),
            ParsedOp::UpsertIndex { btree_resident, .. } => {
                ("upsert index", *btree_resident, vec![])
            }
            ParsedOp::DeleteIndex { btree_resident, .. } => {
                ("delete index", *btree_resident, vec![])
            }
            ParsedOp::UpdateHeader { .. } => ("update header", false, vec![]),
        }
    }

    /// Writes a log with one transaction for each entry of `txs`, and
    /// returns the bytes of the log and the shape of each op of each frame.
    /// The log has each thing that the format permits in a frame:
    ///
    /// - upserts and deletes of table rows and of index keys, with and
    ///   without the flag for a row that is in the B-tree;
    /// - rows that are longer than 64 KiB;
    /// - deletes of table rows with a portable extension, whose length
    ///   takes one or two bytes;
    /// - an op that updates the database header;
    /// - with the `conn_raw_api` feature and not `lml2`, frames with an
    ///   extension header and an extension block.
    ///
    /// `lml2` gives a log with a version 2 header, as older versions wrote.
    fn write_mixed_prop_log(
        txs: &[PropTx],
        encryption: Option<&TestEncryption>,
        lml2: bool,
    ) -> (Vec<u8>, Vec<Vec<OpShape>>) {
        use crate::mvcc::database::{PackedTs, TxTimestampOrID};
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let file = open_test_file(&io, "logical_log_prop_mixed_ops");
        let mut log = match lml2 {
            true => {
                assert!(
                    encryption.is_none(),
                    "the test log of version 2 is not encrypted"
                );
                lml2_logical_log(file.clone(), &io)
            }
            false => open_prop_log(file.clone(), &io, encryption),
        };
        let mut shapes = Vec::new();
        for (tx_index, ops) in txs.iter().enumerate() {
            let commit_ts = 1 + tx_index as u64;
            let mut tx = crate::mvcc::database::LogRecord::for_test(commit_ts, &[], None);
            let mut frame = Vec::new();
            for (rowid, seed) in ops {
                let text_len = match seed % 16 {
                    0 => 70_000,
                    1 => 5000 + (*seed as usize % 4000),
                    _ => *seed as usize % 300,
                };
                let text = "x".repeat(text_len);
                let is_index = rowid.rem_euclid(4) < 2;
                let is_delete = rowid.rem_euclid(2) == 1;
                let (row_id, mut row_version) = match is_index {
                    true => make_test_index_row_version((-3).into(), *rowid, &text, commit_ts),
                    false => make_test_row_version((-2).into(), *rowid, &text, commit_ts),
                };
                if is_delete {
                    // A version with an end is a delete.
                    row_version.end = PackedTs::pack(Some(TxTimestampOrID::Timestamp(commit_ts)));
                }
                row_version.btree_resident = seed % 3 == 0;
                // The extension has one field: the key of the field (the
                // field number and wire type 2), the length of the record
                // as a protobuf varint, and the record.
                let pk_record = match !is_index && is_delete && seed % 2 == 0 {
                    true => vec![7u8; 1 + *seed as usize % 400],
                    false => vec![],
                };
                let mut extension = vec![(super::OP_EXT_FIELD_DELETE_PK_RECORD as u8) << 3 | 2];
                match pk_record.len() {
                    len @ 0..128 => extension.push(len as u8),
                    len => extension.extend_from_slice(&[len as u8 | 0x80, (len >> 7) as u8]),
                }
                extension.extend_from_slice(&pk_record);
                let extension = (!pk_record.is_empty()).then_some(extension.as_slice());
                tx.push_row_version_for_test(&row_id, &row_version, extension);
                let kind = match (is_index, is_delete) {
                    (false, false) => "upsert table",
                    (false, true) => "delete table",
                    (true, false) => "upsert index",
                    (true, true) => "delete index",
                };
                frame.push((kind, row_version.btree_resident, pk_record));
            }
            let first_seed = ops.first().map_or(0, |(_, seed)| *seed);
            if first_seed % 4 == 0 {
                tx.set_header_for_test(&DatabaseHeader::default());
                frame.push(("update header", false, vec![]));
            }
            #[cfg(feature = "conn_raw_api")]
            if !lml2 && first_seed % 5 < 2 {
                tx.portable_changes = crate::alloc::vec![0x1a, 0x00];
            }
            let c = log.log_tx(tx).unwrap();
            io.wait_for_completion(c).unwrap();
            shapes.push(frame);
        }
        (read_file_to_vec(&file), shapes)
    }

    /// What this property checks: the same transactions are written to a
    /// log that is not encrypted and to an encrypted log. From the two
    /// logs, for each chunk size and for each way to split the bytes into
    /// feeds, the decoder returns the same ops, and these are the ops that
    /// the generator wrote. The transactions have each type of op and of
    /// frame that the format permits. Sometimes the log that is not
    /// encrypted has a version 2 header.
    /// Why this matters: recovery must not depend on the encryption, on
    /// the version of the log or on the sizes of the reads. The other
    /// properties write only upserts of table rows, so this property is
    /// the one that reaches the other types of op and the extension parts
    /// of a frame.
    #[quickcheck]
    fn prop_plain_and_encrypted_logs_decode_to_the_same_ops(
        txs: Vec<PropTx>,
        chunk_size: u8,
        feed_sizes: Vec<u16>,
        lml2: bool,
    ) {
        let txs = prop_txs(txs);
        let chunk_size = [64, 2 * 1024, 64 * 1024][chunk_size as usize % 3];
        let encryption = (test_enc_ctx(), chunk_size);
        let mut feed_sizes = feed_sizes.into_iter().cycle();
        let mut decode = |encryption: Option<&TestEncryption>| {
            // A frame with an extension header is not permitted in a log
            // of version 2, so the two logs then have no such frame.
            let (log, shapes) =
                write_mixed_prop_log(&txs, encryption, lml2 && encryption.is_none());
            let whole = decode_log_without_io(&log, encryption, || usize::MAX);
            assert_eq!(whole.error, None);
            assert_eq!(whole.last_valid_offset, log.len());
            let decoded_shapes: Vec<Vec<OpShape>> = whole
                .frames
                .iter()
                .map(|frame| frame.iter().map(op_shape).collect())
                .collect();
            assert_eq!(decoded_shapes, shapes, "the decoder changed an op");
            let in_pieces = decode_log_without_io(&log, encryption, || {
                feed_sizes.next().map_or(1, |size| (size as usize).max(1))
            });
            assert_eq!(in_pieces, whole, "the feed sizes changed the result");
            whole.frames
        };
        let plain = decode(None);
        let encrypted = decode(Some(&encryption));
        assert_eq!(plain, encrypted);
    }

    /// Checks one generated log. See the two properties below.
    fn check_empty_feed_stops_decode(
        txs: Vec<PropTx>,
        feeds_before_empty: u8,
        encryption: Option<TestEncryption>,
    ) {
        let encryption = encryption.as_ref();
        let written = write_prop_log(&prop_txs(txs), encryption);
        // Count the feeds of a full decode, so that the empty feed is one
        // of them.
        let mut feed_count = 0usize;
        decode_log_without_io(&written.bytes, encryption, || {
            feed_count += 1;
            600
        });
        if feed_count == 0 {
            return;
        }
        let feeds_before_empty = feeds_before_empty as usize % feed_count;
        let mut feeds = 0usize;
        let decoded = decode_log_without_io(&written.bytes, encryption, || {
            feeds += 1;
            match feeds > feeds_before_empty {
                true => 0,
                false => 600,
            }
        });
        // The empty feed is the answer to a request for the log header or
        // for a frame.
        if decoded.header.starts_with("Err") {
            assert!(
                decoded.header.contains("read 0 bytes"),
                "{}",
                decoded.header
            );
            assert!(decoded.frames.is_empty());
            assert_eq!(decoded.last_valid_offset, 0);
            return;
        }
        assert!(
            decoded
                .error
                .as_ref()
                .is_some_and(|error| error.contains("read 0 bytes")),
            "{:?}",
            decoded.error
        );
        // The decoder asked for bytes, so at least one frame was not
        // complete.
        assert!(decoded.frames.len() < written.frames.len());
        assert_eq!(decoded.frames, written.frames[..decoded.frames.len()]);
        assert_eq!(
            decoded.last_valid_offset,
            written.frame_start(decoded.frames.len())
        );
    }

    /// What this property checks: when a read returns no bytes before the
    /// end of the log, the decode stops with an error. The decoder returns
    /// only whole frames from before that read, and its last valid offset
    /// is the end of these frames.
    /// Why this matters: a file that is shorter than its reported size must
    /// not make recovery wait for bytes without end or replay a partial
    /// frame. It is also not a torn tail: if recovery cut the log there, it
    /// would lose the frames that a later read can return.
    #[quickcheck]
    fn prop_empty_feed_stops_decode(txs: Vec<PropTx>, feeds_before_empty: u8) {
        check_empty_feed_stops_decode(txs, feeds_before_empty, None);
    }

    /// The same property for an encrypted log with small payload chunks.
    #[quickcheck]
    fn prop_encrypted_empty_feed_stops_decode(txs: Vec<PropTx>, feeds_before_empty: u8) {
        let encryption = (test_enc_ctx(), 2 * 1024);
        check_empty_feed_stops_decode(txs, feeds_before_empty, Some(encryption));
    }

    /// What this test checks: The btree_resident flag survives write/read round-trip unchanged,
    /// and the on-disk frame header has the correct binary layout (FRAME_MAGIC at [0..4],
    /// payload_size as u64 at [4..12]).
    /// Why this matters: This flag affects tombstone and checkpoint behavior after recovery.
    ///   The frame layout check is baseline confirmation that the serialized format is self-consistent.
    #[test]
    fn test_logical_log_btree_resident_roundtrip() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let file = io
            .open_file("btree.db-log", crate::OpenFlags::Create, false)
            .unwrap();
        let mut log = LogicalLog::new(file.clone(), io.clone(), None);

        let mut tx =
            crate::mvcc::database::LogRecord::new(55, crate::alloc::DynAllocator::default())
                .unwrap();
        let mut row = generate_simple_string_row((-2).into(), 1, "foo");
        row.id.table_id = (-2).into();
        let version = crate::mvcc::database::RowVersion {
            id: 1,
            begin: crate::mvcc::database::PackedTs::pack(Some(
                crate::mvcc::database::TxTimestampOrID::Timestamp(55),
            )),
            end: crate::mvcc::database::PackedTs::pack(None),
            data: row.data,
            btree_resident: true,
            materialized_at: crate::mvcc::database::WalPos::ORIGIN,
        };
        tx.push_row_version_for_test(&row.id, &version, None);
        let c = log.log_tx(tx).unwrap();
        io.wait_for_completion(c).unwrap();

        // Verify the on-disk frame header binary layout.
        let frame_hdr_buf = Arc::new(Buffer::new_temporary(TX_HEADER_SIZE));
        let c = file
            .pread(
                LOG_HDR_SIZE as u64,
                Completion::new_read(frame_hdr_buf.clone(), |_| None),
            )
            .unwrap();
        io.wait_for_completion(c).unwrap();
        let frame_hdr = frame_hdr_buf.as_slice()[..TX_HEADER_SIZE].to_vec();
        assert_eq!(
            u32::from_le_bytes(frame_hdr[0..4].try_into().unwrap()),
            FRAME_MAGIC,
            "FRAME_MAGIC at bytes [0..4]"
        );
        assert!(
            u64::from_le_bytes(frame_hdr[4..12].try_into().unwrap()) > 0,
            "payload_size at bytes [4..12] must be non-zero for a non-empty op"
        );

        let mut reader = StreamingLogicalLogReader::new(file.clone(), None);
        reader.read_header(&io).unwrap();
        let frame = reader
            .next_frame_blocking(&io)
            .unwrap()
            .expect("expected one frame");
        assert_eq!(frame.len(), 1);
        match &frame[0] {
            ParsedOp::UpsertTable { btree_resident, .. } => {
                assert!(*btree_resident);
            }
            other => panic!("unexpected op: {other:?}"),
        }
    }

    /// What this test checks: Header rewrites remain durable and parseable across truncate/reopen cycles.
    /// Why this matters: Recovery depends on header validity even when the log body is empty.
    #[test]
    fn test_logical_log_header_persistence() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let file = io
            .open_file("header.db-log", crate::OpenFlags::Create, false)
            .unwrap();
        let mut log = LogicalLog::new(file.clone(), io.clone(), None);

        let mut tx =
            crate::mvcc::database::LogRecord::new(10, crate::alloc::DynAllocator::default())
                .unwrap();
        let row = generate_simple_string_row((-2).into(), 1, "foo");
        let version = crate::mvcc::database::RowVersion {
            id: 1,
            begin: crate::mvcc::database::PackedTs::pack(Some(
                crate::mvcc::database::TxTimestampOrID::Timestamp(10),
            )),
            end: crate::mvcc::database::PackedTs::pack(None),
            data: row.data,
            btree_resident: false,
            materialized_at: crate::mvcc::database::WalPos::ORIGIN,
        };
        tx.push_row_version_for_test(&row.id, &version, None);
        let c = log.log_tx(tx).unwrap();
        io.wait_for_completion(c).unwrap();

        let c = file
            .truncate(LOG_HDR_SIZE as u64, Completion::new_trunc(|_| {}))
            .unwrap();
        io.wait_for_completion(c).unwrap();

        let mut reader = StreamingLogicalLogReader::new(file.clone(), None);
        reader.read_header(&io).unwrap();
        let header = reader.decoder.header().unwrap();
        assert_eq!(header.version, LOG_VERSION);
        // Verify the on-disk CRC matches a fresh computation over the header bytes
        let encoded = header.encode();
        let mut check_buf = [0u8; LOG_HDR_SIZE];
        check_buf.copy_from_slice(&encoded);
        check_buf[LOG_HDR_CRC_START..LOG_HDR_SIZE].copy_from_slice(&[0; 4]);
        let expected_crc = crc32c::crc32c(&check_buf);
        assert_eq!(header.hdr_crc32c, expected_crc);
    }

    /// What this test checks: Header encode/decode with CRC validation round-trips cleanly, including salt.
    /// Why this matters: Header integrity verification must be deterministic across writes/restarts.
    #[test]
    fn test_logical_log_header_crc_roundtrip() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let header = LogHeader::new(&io);
        assert_eq!(header.version, LOG_VERSION);
        assert_ne!(header.salt, 0, "salt should be non-zero from IO RNG");
        let bytes = header.encode();
        // Verify CRC: zero out the CRC field and recompute
        let mut check_buf = bytes;
        check_buf[LOG_HDR_CRC_START..LOG_HDR_SIZE].copy_from_slice(&[0; 4]);
        let expected_crc = crc32c::crc32c(&check_buf);
        let decoded = LogHeader::decode(&bytes).unwrap();
        assert_eq!(decoded.version, header.version);
        assert_eq!(decoded.salt, header.salt);
        assert_eq!(decoded.hdr_crc32c, expected_crc);
    }

    /// What this test checks: try_read_header classifies malformed headers as Invalid (recoverable path) instead of hard-failing immediately.
    /// Why this matters: Bootstrap logic needs this distinction to decide between body-scan fallback and fatal errors.
    #[test]
    fn test_try_read_header_reports_invalid_not_corrupt() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let file = io
            .open_file(
                "try-read-header-invalid.db-log",
                crate::OpenFlags::Create,
                false,
            )
            .unwrap();
        let mut log = LogicalLog::new(file.clone(), io.clone(), None);

        append_single_table_op_tx(&mut log, &io, (-2).into(), 1, 11, false, false, "foo");
        let c = file
            .pwrite(
                0,
                Arc::new(Buffer::new(vec![0])),
                Completion::new_write(|_| {}),
            )
            .unwrap();
        io.wait_for_completion(c).unwrap();

        let mut reader = StreamingLogicalLogReader::new(file, None);
        let result = reader.try_read_header(&io).unwrap();
        assert!(matches!(result, HeaderReadResult::Invalid));
    }

    /// What this test checks: Truncation regenerates the salt and old frames can't validate with the new salt.
    /// Why this matters: Salt rotation on truncation ensures stale data from a previous log epoch
    /// cannot accidentally validate against the new CRC chain.
    #[test]
    fn test_truncation_regenerates_salt() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let file = io
            .open_file("salt-regen.db-log", crate::OpenFlags::Create, false)
            .unwrap();
        let mut log = LogicalLog::new(file.clone(), io.clone(), None);

        // Write a frame and capture the salt
        append_single_table_op_tx(&mut log, &io, (-2).into(), 1, 10, false, false, "a");
        let salt_before = log.header.as_ref().unwrap().salt;

        // Truncate to 0 (simulates checkpoint truncation); header with new salt
        // will be written together with the next frame. u64::MAX boundary => all
        // frames are considered checkpointed, so it truncates unconditionally.
        let (c, outcome) = log.truncate(u64::MAX).unwrap();
        assert_eq!(
            outcome,
            crate::mvcc::persistent_storage::LogicalLogTruncateOutcome::Truncated
        );
        io.wait_for_completion(c).unwrap();

        let salt_after = log.header.as_ref().unwrap().salt;
        assert_ne!(salt_before, salt_after, "salt must change on truncation");
        assert_eq!(log.offset, 0, "offset must be 0 after truncation");

        // Write a new frame — this also writes the header with the new salt
        append_single_table_op_tx(&mut log, &io, (-2).into(), 2, 20, false, false, "b");

        // Reader should see only the new frame (old data was truncated)
        let mut reader = StreamingLogicalLogReader::new(file, None);
        assert!(matches!(
            reader.try_read_header(&io).unwrap(),
            HeaderReadResult::Valid(_)
        ));
        let header = reader.decoder.header().unwrap();
        assert_eq!(header.salt, salt_after);

        match io.block(|| reader.parse_next_transaction()) {
            Ok(ParseResult::Frame(frame)) => {
                let ops = frame.ops;
                assert!(!ops.is_empty(), "expected at least one op");
            }
            Ok(ParseResult::Eof) => panic!("expected ops, got EOF"),
            Ok(ParseResult::InvalidFrame) => panic!("expected ops, got InvalidFrame"),
            Err(e) => panic!("expected ops, got error: {e:?}"),
        }
        assert!(matches!(
            io.block(|| reader.parse_next_transaction()),
            Ok(ParseResult::Eof)
        ));
    }

    /// Passive truncate must report Retained (and leave salt/offset alone) when commits
    /// remain above the checkpoint boundary.
    #[test]
    fn test_truncate_retained_when_uncheckpointed_frames_remain() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let file = io
            .open_file("truncate-retained.db-log", crate::OpenFlags::Create, false)
            .unwrap();
        let mut log = LogicalLog::new(file, io.clone(), None);

        append_single_table_op_tx(&mut log, &io, (-2).into(), 1, 10, false, false, "a");
        append_single_table_op_tx(&mut log, &io, (-2).into(), 2, 20, false, false, "b");
        let salt_before = log.header.as_ref().unwrap().salt;
        let offset_before = log.offset;

        // Boundary below max_appended_commit_ts (20) => retain the live tail.
        let (c, outcome) = log.truncate(10).unwrap();
        assert_eq!(
            outcome,
            crate::mvcc::persistent_storage::LogicalLogTruncateOutcome::Retained
        );
        io.wait_for_completion(c).unwrap();
        assert_eq!(log.header.as_ref().unwrap().salt, salt_before);
        assert_eq!(log.offset, offset_before);
    }

    /// What this test checks: Corrupting frame 1 in a multi-frame log invalidates frame 2 even
    /// though frame 2's bytes are intact, because the CRC chain is broken.
    /// Why this matters: Chained CRC guarantees prefix integrity — any corruption stops the entire
    /// suffix from validating, not just the corrupted frame.
    #[test]
    fn test_crc_chain_invalidates_suffix_on_corruption() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let file = io
            .open_file("crc-chain.db-log", crate::OpenFlags::Create, false)
            .unwrap();
        let mut log = LogicalLog::new(file.clone(), io.clone(), None);

        // Write 3 frames
        append_single_table_op_tx(&mut log, &io, (-2).into(), 1, 10, false, false, "aaa");
        let after_first = log.offset as usize;
        append_single_table_op_tx(&mut log, &io, (-2).into(), 2, 20, false, false, "bbb");
        append_single_table_op_tx(&mut log, &io, (-2).into(), 3, 30, false, false, "ccc");

        // Without corruption, all 3 frames should read back
        let mut reader = StreamingLogicalLogReader::new(file.clone(), None);
        assert!(matches!(
            reader.try_read_header(&io).unwrap(),
            HeaderReadResult::Valid(_)
        ));
        let mut count = 0;
        while let Ok(ParseResult::Frame(_)) = io.block(|| reader.parse_next_transaction()) {
            count += 1;
        }
        assert_eq!(count, 3);

        // Corrupt one byte in frame 1's payload (not the CRC field itself)
        let corrupt_offset = LOG_HDR_SIZE + TX_HEADER_SIZE + 1; // inside frame 1 payload
        let c = file
            .pwrite(
                corrupt_offset as u64,
                Arc::new(Buffer::new(vec![0xFF])),
                Completion::new_write(|_| {}),
            )
            .unwrap();
        io.wait_for_completion(c).unwrap();

        // Now frame 1 should fail CRC, and frames 2+3 should NOT be returned
        // (chained CRC means the reader stops at the first invalid frame)
        let mut reader = StreamingLogicalLogReader::new(file, None);
        assert!(matches!(
            reader.try_read_header(&io).unwrap(),
            HeaderReadResult::Valid(_)
        ));
        // Frame 1 is corrupted — CRC mismatch on structurally complete frame
        match io.block(|| reader.parse_next_transaction()) {
            Ok(ParseResult::InvalidFrame) => {}
            other => panic!("expected InvalidFrame after corrupted frame 1, got {other:?}"),
        }
        // Verify we didn't somehow get frame 2 or 3
        let valid_offset = reader.last_valid_offset();
        assert!(
            valid_offset <= after_first,
            "valid offset {valid_offset} should be <= first frame end {after_first}",
        );
    }

    /// What this test checks: A structurally valid tx frame from one log cannot be spliced
    /// into another log and pass CRC validation, because the two logs have different salts
    /// and therefore different CRC chains.
    /// Why this matters: Salt-seeded chained CRC prevents cross-log frame replay attacks —
    /// an adversary cannot copy frames between logs to forge commit history.
    #[test]
    fn test_splice_frame_from_different_log_rejected() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());

        // --- Log A: write one frame ---
        let file_a = io
            .open_file("splice-a.db-log", crate::OpenFlags::Create, false)
            .unwrap();
        let mut log_a = LogicalLog::new(file_a.clone(), io.clone(), None);
        append_single_table_op_tx(&mut log_a, &io, (-2).into(), 1, 10, false, false, "aaa");
        let log_a_end = log_a.offset as usize;

        // --- Log B: write one frame (different salt → different CRC chain) ---
        let file_b = io
            .open_file("splice-b.db-log", crate::OpenFlags::Create, false)
            .unwrap();
        let mut log_b = LogicalLog::new(file_b.clone(), io.clone(), None);
        append_single_table_op_tx(&mut log_b, &io, (-2).into(), 2, 20, false, false, "bbb");
        let log_b_end = log_b.offset as usize;

        // Verify the two logs have different salts
        let salt_a = log_a.header.as_ref().unwrap().salt;
        let salt_b = log_b.header.as_ref().unwrap().salt;
        assert_ne!(
            salt_a, salt_b,
            "two independent logs should have different salts"
        );

        // Read raw frame bytes from log B (everything after the header)
        let frame_b_len = log_b_end - LOG_HDR_SIZE;
        let read_buf = Arc::new(Buffer::new_temporary(frame_b_len));
        let c = file_b
            .pread(
                LOG_HDR_SIZE as u64,
                Completion::new_read(read_buf.clone(), |_| None),
            )
            .unwrap();
        io.wait_for_completion(c).unwrap();
        let frame_b_bytes: Vec<u8> = read_buf.as_slice()[..frame_b_len].to_vec();

        // Splice log B's frame onto the end of log A
        let c = file_a
            .pwrite(
                log_a_end as u64,
                Arc::new(Buffer::new(frame_b_bytes)),
                Completion::new_write(|_| {}),
            )
            .unwrap();
        io.wait_for_completion(c).unwrap();

        // Read log A — should get 1 valid frame (A's own), then reject the spliced frame
        let mut reader = StreamingLogicalLogReader::new(file_a, None);
        assert!(matches!(
            reader.try_read_header(&io).unwrap(),
            HeaderReadResult::Valid(_)
        ));

        // Frame 1 from log A should validate fine
        match io.block(|| reader.parse_next_transaction()) {
            Ok(ParseResult::Frame(frame)) => assert!(!frame.ops.is_empty()),
            other => panic!("expected log A's frame to parse, got {other:?}"),
        }

        // The spliced frame from log B should fail CRC validation
        match io.block(|| reader.parse_next_transaction()) {
            Ok(ParseResult::InvalidFrame) => {}
            other => {
                panic!("spliced frame from a different log should NOT validate, got {other:?}")
            }
        }
    }

    #[cfg(feature = "conn_raw_api")]
    #[test]
    fn strict_frame_codec_matches_reader_for_empty_extension_blocks() {
        use super::frame_codec::*;
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        for version in [LOG_VERSION_V2, LOG_VERSION] {
            for flags in [0, super::TX_FRAME_FLAG_HAS_EXTENSION_BLOCK] {
                let bytes = LogHeader::new_with_version(&io, version).encode();
                let header = validate_log_header(&bytes).unwrap();
                let mut frame = vec![0; TX_EXT_HEADER_SIZE];
                frame[..4].copy_from_slice(&EXT_FRAME_MAGIC.to_le_bytes());
                frame[16..24].copy_from_slice(&1u64.to_le_bytes());
                frame[36..40].copy_from_slice(&flags.to_le_bytes());
                let crc = crc32c::crc32c_append(header.initial_crc(), &frame);
                frame.extend(crc.to_le_bytes());
                frame.extend(END_MAGIC.to_le_bytes());
                let file = open_test_file(&io, &format!("empty-extension-{version}-{flags}"));
                let mut stored = bytes.to_vec();
                stored.extend(&frame);
                overwrite_file_bytes(file.clone(), &io, &stored);
                let mut reader = StreamingLogicalLogReader::new(file, None);
                reader.read_header(&io).unwrap();
                let native = io.block(|| reader.parse_next_transaction()).unwrap();
                let accepted = version != LOG_VERSION_V2;
                assert_eq!(matches!(native, ParseResult::Frame(_)), accepted);
                let mut output = Vec::new();
                assert_eq!(
                    validate_frame_into(
                        &header,
                        LOG_HDR_SIZE as u64,
                        &frame,
                        header.initial_crc(),
                        None,
                        &mut output,
                    )
                    .is_ok(),
                    accepted,
                    "version={version}, flags={flags}"
                );
            }
        }
    }

    #[cfg(feature = "conn_raw_api")]
    #[test]
    fn strict_frame_codec_matches_native_writer() {
        use super::frame_codec::*;
        use crate::{CipherMode, EncryptionContext, EncryptionKey};

        for cipher in [
            CipherMode::Aes128Gcm,
            CipherMode::Aes256Gcm,
            CipherMode::Aegis128L,
            CipherMode::Aegis128X2,
            CipherMode::Aegis128X4,
            CipherMode::Aegis256,
            CipherMode::Aegis256X2,
            CipherMode::Aegis256X4,
        ] {
            let key = if cipher.required_key_size() == 16 {
                EncryptionKey::new_128([42; 16])
            } else {
                EncryptionKey::new_256([42; 32])
            };
            let crypto = EncryptionContext::new(cipher, &key, 4096).expect("crypto");
            for portable in [false, true] {
                let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
                let file = open_test_file(&io, "codec.db-log");
                let mut log = LogicalLog::new(file.clone(), io.clone(), Some(crypto.clone()));
                for size in [0, 100, 32768, 100_000] {
                    let rows = if size == 0 {
                        Vec::new()
                    } else {
                        vec![make_test_row_version(
                            (-2).into(),
                            size,
                            &"x".repeat(size as usize),
                            size as u64,
                        )]
                    };
                    let mut tx =
                        crate::mvcc::database::LogRecord::for_test(size as u64, &rows, None);
                    tx.portable_changes_enabled = portable;
                    io.wait_for_completion(log.log_tx(tx).expect("write"))
                        .expect("complete write");
                }
                let stored = read_file_to_vec(&file);
                let header = validate_log_header(&stored[..LOG_HDR_SIZE]).expect("header");
                let mut source_crc = header.initial_crc();
                let mut wire_crc = source_crc;
                let mut offset = LOG_HDR_SIZE;
                let mut normalized = header.bytes().to_vec();
                let mut output = Vec::new();
                while offset < stored.len() {
                    let layout = inspect_frame_prefix(&stored[offset..], Some(&crypto))
                        .expect("layout")
                        .expect("complete prefix");
                    let end = offset + layout.stored_size();
                    let frame = validate_frame_into(
                        &header,
                        offset as u64,
                        &stored[offset..end],
                        source_crc,
                        Some(&crypto),
                        &mut output,
                    )
                    .expect("frame");
                    assert_eq!(frame.source_end(), end as u64);
                    assert_eq!(frame.wire_size(), layout.wire_size());
                    let keyless = inspect_frame_prefix_with_overhead(
                        &stored[offset..],
                        Some((cipher.tag_size(), cipher.nonce_size())),
                    )
                    .expect("keyless layout")
                    .expect("complete header");
                    assert_eq!(keyless.stored_size(), layout.stored_size());
                    assert_eq!(keyless.wire_size(), frame.wire_size());
                    assert_eq!(frame.extension().is_empty(), !portable);
                    let wire = plaintext_wire_parts(&frame, wire_crc);
                    normalized.extend_from_slice(wire.header);
                    normalized.extend_from_slice(wire.body);
                    normalized.extend_from_slice(&wire.trailer);
                    wire_crc = wire.next_crc;
                    source_crc = frame.source_crc();
                    offset = end;
                }
                let plain_file = open_test_file(&io, "normalized.db-log");
                overwrite_file_bytes(plain_file.clone(), &io, &normalized);
                let mut reader = StreamingLogicalLogReader::new(plain_file, None);
                reader.read_header(&io).expect("wire header");
                for expected_ops in [0, 1, 1, 1] {
                    let ParseResult::Frame(frame) = io
                        .block(|| reader.parse_next_transaction())
                        .expect("wire decode")
                    else {
                        panic!("expected complete wire frame");
                    };
                    assert_eq!(frame.ops.len(), expected_ops);
                }
                assert!(matches!(
                    io.block(|| reader.parse_next_transaction())
                        .expect("wire EOF"),
                    ParseResult::Eof
                ));
            }
        }
    }

    #[cfg(feature = "conn_raw_api")]
    #[test]
    fn strict_frame_codec_rejects_corruption_and_truncation() {
        use super::frame_codec::*;
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let file = open_test_file(&io, "codec-corrupt.db-log");
        let crypto = test_enc_ctx();
        let mut tx = crate::mvcc::database::LogRecord::for_test(
            10,
            &[make_test_row_version(
                (-2).into(),
                1,
                &"private".repeat(10_000),
                10,
            )],
            None,
        );
        tx.portable_changes_enabled = true;
        write_first_encrypted_tx(file.clone(), &io, &crypto, tx);
        let stored = read_file_to_vec(&file);
        let header = validate_log_header(&stored[..LOG_HDR_SIZE]).expect("header");
        let frame = &stored[LOG_HDR_SIZE..];
        let mut output = Vec::new();
        for length in [0, 3, 23, 39, 40, 32768, frame.len() - 1] {
            assert!(validate_frame_into(
                &header,
                56,
                &frame[..length],
                header.initial_crc(),
                Some(&crypto),
                &mut output
            )
            .is_err());
        }
        let mut corrupt = frame.to_vec();
        corrupt[TX_EXT_HEADER_SIZE] ^= 1;
        assert!(validate_frame_into(
            &header,
            56,
            &corrupt,
            header.initial_crc(),
            Some(&crypto),
            &mut output
        )
        .is_err());
        let trailer = corrupt.len() - TX_TRAILER_SIZE;
        let crc = crc32c::crc32c_append(header.initial_crc(), &corrupt[..trailer]);
        corrupt[trailer..trailer + 4].copy_from_slice(&crc.to_le_bytes());
        let error = validate_frame_into(
            &header,
            56,
            &corrupt,
            header.initial_crc(),
            Some(&crypto),
            &mut output,
        )
        .expect_err("recomputed CRC must not bypass authentication");
        assert!(error.to_string().contains("authentication"));
        assert!(output.is_empty());
        assert!(validate_frame_into(
            &header,
            56,
            frame,
            header.initial_crc(),
            Some(&wrong_key_enc_ctx()),
            &mut output
        )
        .is_err());
        let mut other_header = stored[..LOG_HDR_SIZE].to_vec();
        other_header[8] ^= 1;
        other_header[52..].fill(0);
        let crc = crc32c::crc32c(&other_header);
        other_header[52..].copy_from_slice(&crc.to_le_bytes());
        let other_header = validate_log_header(&other_header).expect("valid different salt");
        assert!(validate_frame_into(
            &other_header,
            56,
            frame,
            header.initial_crc(),
            Some(&crypto),
            &mut output
        )
        .is_err());
        let mut overflow = frame[..TX_EXT_HEADER_SIZE].to_vec();
        overflow[4..12].copy_from_slice(&u64::MAX.to_le_bytes());
        assert!(inspect_frame_prefix(&overflow, Some(&crypto)).is_err());
        assert!(inspect_frame_prefix(&overflow, None).is_err());
    }

    #[cfg(feature = "conn_raw_api")]
    #[test]
    fn strict_frame_codec_rejects_authenticated_malformed_extensions() {
        use super::frame_codec::*;
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let file = open_test_file(&io, "malformed-extensions.db-log");
        let crypto = test_enc_ctx();
        let mut tx = crate::mvcc::database::LogRecord::for_test(
            10,
            &[make_test_row_version((-2).into(), 1, "portable", 10)],
            None,
        );
        tx.portable_changes_enabled = true;
        write_first_encrypted_tx(file.clone(), &io, &crypto, tx);
        let stored = read_file_to_vec(&file);
        let log_header = validate_log_header(&stored[..LOG_HDR_SIZE]).unwrap();
        let frame = &stored[LOG_HDR_SIZE..];
        let mut plaintext = Vec::new();
        let extension_size = validate_frame_into(
            &log_header,
            LOG_HDR_SIZE as u64,
            frame,
            log_header.initial_crc(),
            Some(&crypto),
            &mut plaintext,
        )
        .unwrap()
        .extension()
        .len();
        assert!(extension_size >= EXTENSION_RECORD_HEADER_SIZE);

        let encode = |header: &[u8], plaintext: &[u8]| {
            let mut frame = header.to_vec();
            let count = plaintext.len().div_ceil(ENCRYPTED_PAYLOAD_CHUNK_SIZE);
            for (index, chunk) in plaintext.chunks(ENCRYPTED_PAYLOAD_CHUNK_SIZE).enumerate() {
                let aad = build_encrypted_chunk_aad(
                    u64::from_le_bytes(stored[8..16].try_into().unwrap()),
                    (index + 1 == count).then_some(plaintext.len() as u64),
                    u32::from_le_bytes(header[12..16].try_into().unwrap()),
                    u64::from_le_bytes(header[16..24].try_into().unwrap()),
                    index as u32,
                );
                let (ciphertext, nonce) = crypto.encrypt_chunk(chunk, &aad).unwrap();
                frame.extend(ciphertext);
                frame.extend(nonce);
            }
            let crc = crc32c::crc32c_append(log_header.initial_crc(), &frame);
            frame.extend(crc.to_le_bytes());
            frame.extend(END_MAGIC.to_le_bytes());
            frame
        };
        for case in [
            "unknown flags",
            "missing flag",
            "zero count",
            "extra record",
            "record flags",
            "record length",
            "trailing bytes",
        ] {
            let mut header = frame[..TX_EXT_HEADER_SIZE].to_vec();
            let mut body = plaintext.clone();
            let expected = match case {
                "unknown flags" => {
                    header[36..40].copy_from_slice(&2u32.to_le_bytes());
                    "extension flags or count"
                }
                "missing flag" => {
                    header[36..40].fill(0);
                    "extension flags or count"
                }
                "zero count" => {
                    header[32..36].fill(0);
                    "extension flags or count"
                }
                "extra record" => {
                    header[32..36].copy_from_slice(&2u32.to_le_bytes());
                    "extension record header is truncated"
                }
                "record flags" => {
                    body[2] = 1;
                    "unsupported extension flags for type"
                }
                "record length" => {
                    body[4..8].copy_from_slice(&(extension_size as u32).to_le_bytes());
                    "extension record payload is truncated"
                }
                "trailing bytes" => {
                    body[4..8].fill(0);
                    "extension block has trailing bytes"
                }
                _ => unreachable!(),
            };
            let malformed = encode(&header, &body);
            let mut output = vec![0xff];
            let error = validate_frame_into(
                &log_header,
                LOG_HDR_SIZE as u64,
                &malformed,
                log_header.initial_crc(),
                Some(&crypto),
                &mut output,
            )
            .unwrap_err();
            assert!(error.to_string().contains(expected), "{case}: {error}");
            assert!(output.is_empty(), "{case} exposed an invalid frame");
        }
    }

    fn test_enc_ctx() -> crate::storage::encryption::EncryptionContext {
        use crate::storage::encryption::{CipherMode, EncryptionKey};
        let key = EncryptionKey::Key128([0x42u8; 16]);
        crate::storage::encryption::EncryptionContext::new(CipherMode::Aes128Gcm, &key, 4096)
            .unwrap()
    }

    fn wrong_key_enc_ctx() -> crate::storage::encryption::EncryptionContext {
        use crate::storage::encryption::{CipherMode, EncryptionKey};
        let key = EncryptionKey::Key128([0xFFu8; 16]);
        crate::storage::encryption::EncryptionContext::new(CipherMode::Aes128Gcm, &key, 4096)
            .unwrap()
    }

    fn make_test_row_version(
        table_id: MVTableId,
        rowid: i64,
        value: &str,
        commit_ts: u64,
    ) -> (RowID, crate::mvcc::database::RowVersion) {
        let row = generate_simple_string_row(table_id, rowid, value);
        (
            row.id,
            crate::mvcc::database::RowVersion {
                id: rowid as u64,
                begin: crate::mvcc::database::PackedTs::pack(Some(
                    crate::mvcc::database::TxTimestampOrID::Timestamp(commit_ts),
                )),
                end: crate::mvcc::database::PackedTs::pack(None),
                data: row.data,
                btree_resident: false,
                materialized_at: crate::mvcc::database::WalPos::ORIGIN,
            },
        )
    }

    fn make_test_index_row_version(
        table_id: MVTableId,
        rowid: i64,
        value: &str,
        commit_ts: u64,
    ) -> (RowID, crate::mvcc::database::RowVersion) {
        let key_record = ImmutableRecord::from_values(
            &[
                Value::Text(Text::new(value.to_string())),
                Value::from_i64(rowid),
            ],
            2,
        )
        .unwrap();
        let sortable_key = SortableIndexKey::new_from_payload_in(
            &key_record,
            test_index_info(),
            crate::alloc::TursoAllocator,
        )
        .unwrap();
        let row_id = RowID::new(table_id, RowKey::Record(Arc::new(sortable_key)));
        let row = Row::new_index_row(row_id);
        (
            row.id,
            crate::mvcc::database::RowVersion {
                id: rowid as u64,
                begin: crate::mvcc::database::PackedTs::pack(Some(
                    crate::mvcc::database::TxTimestampOrID::Timestamp(commit_ts),
                )),
                end: crate::mvcc::database::PackedTs::pack(None),
                data: row.data,
                btree_resident: false,
                materialized_at: crate::mvcc::database::WalPos::ORIGIN,
            },
        )
    }

    fn test_index_info() -> Arc<IndexInfo> {
        Arc::new(
            IndexInfo::new(
                [
                    crate::types::KeyInfo {
                        sort_order: crate::ast::SortOrder::Asc,
                        collation: crate::translate::collate::CollationSeq::BINARY,
                        nulls_order: None,
                    },
                    crate::types::KeyInfo {
                        sort_order: crate::ast::SortOrder::Asc,
                        collation: crate::translate::collate::CollationSeq::BINARY,
                        nulls_order: None,
                    },
                ],
                true,
                2,
                false,
            )
            .unwrap(),
        )
    }

    fn make_test_raw_table_row_version(
        table_id: MVTableId,
        rowid: i64,
        record_bytes: Vec<u8>,
        commit_ts: u64,
        is_delete: bool,
    ) -> (RowID, crate::mvcc::database::RowVersion) {
        let row =
            Row::new_table_row(RowID::new(table_id, RowKey::Int(rowid)), &record_bytes).unwrap();
        (
            row.id,
            crate::mvcc::database::RowVersion {
                id: rowid as u64,
                begin: crate::mvcc::database::PackedTs::pack(if is_delete {
                    None
                } else {
                    Some(crate::mvcc::database::TxTimestampOrID::Timestamp(commit_ts))
                }),
                end: crate::mvcc::database::PackedTs::pack(if is_delete {
                    Some(crate::mvcc::database::TxTimestampOrID::Timestamp(commit_ts))
                } else {
                    None
                }),
                data: row.data,
                btree_resident: false,
                materialized_at: crate::mvcc::database::WalPos::ORIGIN,
            },
        )
    }

    fn single_upsert_table_op_size_for_text_len(rowid: i64, text_len: usize) -> usize {
        let mut encoded = Vec::new();
        let value = "x".repeat(text_len);
        let (row_id, row_version) = make_test_row_version((-2).into(), rowid, &value, 100);
        LogSerializer::new(&mut encoded)
            .serialize_op_entry(&row_id, &row_version, None)
            .unwrap();
        encoded.len()
    }

    fn try_text_len_for_single_upsert_table_op_size(
        rowid: i64,
        target_op_size: usize,
    ) -> Option<usize> {
        (0..=target_op_size).find(|&text_len| {
            single_upsert_table_op_size_for_text_len(rowid, text_len) == target_op_size
        })
    }

    fn text_len_for_single_upsert_table_op_size(target_op_size: usize) -> usize {
        if let Some(text_len) = try_text_len_for_single_upsert_table_op_size(1, target_op_size) {
            return text_len;
        }
        panic!("could not find text length for op size {target_op_size}");
    }

    fn try_record_bytes_len_for_upsert_table_op_size(
        rowid: i64,
        target_op_size: usize,
    ) -> Option<usize> {
        let rowid_len = varint_len(rowid as u64);
        for payload_len_varint_len in 1..=9usize {
            let record_bytes_len =
                target_op_size.checked_sub(6 + payload_len_varint_len + rowid_len)?;
            let payload_len = rowid_len + record_bytes_len;
            if varint_len(payload_len as u64) == payload_len_varint_len {
                return Some(record_bytes_len);
            }
        }
        None
    }

    fn overwrite_file_bytes(file: Arc<dyn crate::File>, io: &Arc<dyn crate::IO>, bytes: &[u8]) {
        let c = file.truncate(0, Completion::new_trunc(|_| {})).unwrap();
        io.wait_for_completion(c).unwrap();
        if bytes.is_empty() {
            return;
        }
        let c = file
            .pwrite(
                0,
                Arc::new(Buffer::new(bytes.to_vec())),
                Completion::new_write(|_| {}),
            )
            .unwrap();
        io.wait_for_completion(c).unwrap();
    }

    fn open_test_file(io: &Arc<dyn crate::IO>, file_name: &str) -> Arc<dyn crate::File> {
        io.open_file(file_name, OpenFlags::Create, false).unwrap()
    }

    fn append_encrypted_tx(
        log: &mut LogicalLog,
        io: &Arc<dyn crate::IO>,
        tx: crate::mvcc::database::LogRecord,
    ) {
        let c = log.log_tx(tx).unwrap();
        io.wait_for_completion(c).unwrap();
    }

    fn write_first_encrypted_tx(
        file: Arc<dyn crate::File>,
        io: &Arc<dyn crate::IO>,
        enc_ctx: &crate::storage::encryption::EncryptionContext,
        tx: crate::mvcc::database::LogRecord,
    ) {
        assert_eq!(
            file.size().unwrap(),
            0,
            "write_first_encrypted_tx only supports writing the first frame to a fresh file"
        );
        let mut log = LogicalLog::new(file, io.clone(), Some(enc_ctx.clone()));
        append_encrypted_tx(&mut log, io, tx);
    }

    fn write_first_encrypted_tx_with_chunk_size_for_test(
        file: Arc<dyn crate::File>,
        io: &Arc<dyn crate::IO>,
        enc_ctx: &crate::storage::encryption::EncryptionContext,
        encrypted_payload_chunk_size: usize,
        tx: crate::mvcc::database::LogRecord,
    ) {
        assert_eq!(
            file.size().unwrap(),
            0,
            "write_first_encrypted_tx_with_chunk_size_for_test only supports writing the first frame to a fresh file"
        );
        let mut log = LogicalLog::new_with_payload_chunk_size(
            file,
            io.clone(),
            Some(enc_ctx.clone()),
            encrypted_payload_chunk_size,
        );
        append_encrypted_tx(&mut log, io, tx);
    }

    fn write_single_encrypted_tx(
        io: &Arc<dyn crate::IO>,
        file_name: &str,
        enc_ctx: &crate::storage::encryption::EncryptionContext,
        tx: crate::mvcc::database::LogRecord,
    ) -> Arc<dyn crate::File> {
        let file = open_test_file(io, file_name);
        write_first_encrypted_tx(file.clone(), io, enc_ctx, tx);
        file
    }

    fn write_single_encrypted_tx_with_chunk_size_for_test(
        io: &Arc<dyn crate::IO>,
        file_name: &str,
        enc_ctx: &crate::storage::encryption::EncryptionContext,
        encrypted_payload_chunk_size: usize,
        tx: crate::mvcc::database::LogRecord,
    ) -> Arc<dyn crate::File> {
        let file = open_test_file(io, file_name);
        write_first_encrypted_tx_with_chunk_size_for_test(
            file.clone(),
            io,
            enc_ctx,
            encrypted_payload_chunk_size,
            tx,
        );
        file
    }

    fn write_encrypted_txs_with_chunk_size_for_test(
        io: &Arc<dyn crate::IO>,
        file_name: &str,
        enc_ctx: &crate::storage::encryption::EncryptionContext,
        encrypted_payload_chunk_size: usize,
        txs: Vec<crate::mvcc::database::LogRecord>,
    ) -> Arc<dyn crate::File> {
        let file = open_test_file(io, file_name);
        let mut log = LogicalLog::new_with_payload_chunk_size(
            file.clone(),
            io.clone(),
            Some(enc_ctx.clone()),
            encrypted_payload_chunk_size,
        );
        for tx in txs {
            append_encrypted_tx(&mut log, io, tx);
        }
        file
    }

    fn parse_only_encrypted_tx_ops(
        file: Arc<dyn crate::File>,
        io: &Arc<dyn crate::IO>,
        enc_ctx: &crate::storage::encryption::EncryptionContext,
    ) -> Vec<ParsedOp> {
        let mut reader = StreamingLogicalLogReader::new(file, Some(enc_ctx.clone()));
        reader.read_header(io).unwrap();
        let ops = match io.block(|| reader.parse_next_transaction()).unwrap() {
            ParseResult::Frame(frame) => frame.ops,
            other => panic!("expected Ops, got {other:?}"),
        };
        assert!(matches!(
            io.block(|| reader.parse_next_transaction()).unwrap(),
            ParseResult::Eof
        ));
        ops
    }

    fn parse_only_encrypted_tx_ops_with_chunk_size_for_test(
        file: Arc<dyn crate::File>,
        io: &Arc<dyn crate::IO>,
        enc_ctx: &crate::storage::encryption::EncryptionContext,
        encrypted_payload_chunk_size: usize,
    ) -> Vec<ParsedOp> {
        let mut reader = StreamingLogicalLogReader::new_with_payload_chunk_size(
            file,
            Some(enc_ctx.clone()),
            encrypted_payload_chunk_size,
        );
        reader.read_header(io).unwrap();
        let ops = match io.block(|| reader.parse_next_transaction()).unwrap() {
            ParseResult::Frame(frame) => frame.ops,
            other => panic!("expected Ops, got {other:?}"),
        };
        assert!(matches!(
            io.block(|| reader.parse_next_transaction()).unwrap(),
            ParseResult::Eof
        ));
        ops
    }

    fn parse_all_encrypted_tx_ops_with_chunk_size_for_test(
        file: Arc<dyn crate::File>,
        io: &Arc<dyn crate::IO>,
        enc_ctx: &crate::storage::encryption::EncryptionContext,
        encrypted_payload_chunk_size: usize,
    ) -> std::result::Result<Vec<Vec<ParsedOp>>, String> {
        let mut reader = StreamingLogicalLogReader::new_with_payload_chunk_size(
            file,
            Some(enc_ctx.clone()),
            encrypted_payload_chunk_size,
        );
        reader
            .read_header(io)
            .map_err(|e| format!("failed to read fuzz log header: {e}"))?;
        let mut frames = Vec::new();
        let mut tx_index = 0usize;
        loop {
            match io
                .block(|| reader.parse_next_transaction())
                .map_err(|e| format!("failed to parse fuzz frame {tx_index}: {e}"))?
            {
                ParseResult::Frame(frame) => frames.push(frame.ops),
                ParseResult::Eof => break,
                ParseResult::InvalidFrame => {
                    return Err(format!("invalid fuzz frame at tx_index={tx_index}"));
                }
            }
            tx_index += 1;
        }
        Ok(frames)
    }

    fn assert_upsert_table_op(
        op: &ParsedOp,
        expected_table_id: MVTableId,
        expected_rowid: i64,
        expected_record_bytes: &[u8],
        expected_commit_ts: u64,
    ) {
        match op {
            ParsedOp::UpsertTable {
                table_id,
                rowid,
                record_bytes,
                commit_ts,
                btree_resident,
            } => {
                assert_eq!(*table_id, expected_table_id);
                assert_eq!(rowid.row_id, RowKey::Int(expected_rowid));
                assert_eq!(record_bytes, expected_record_bytes);
                assert_eq!(*commit_ts, expected_commit_ts);
                assert!(!btree_resident);
            }
            other => panic!("expected UpsertTable, got {other:?}"),
        }
    }

    fn assert_upsert_index_op(
        op: &ParsedOp,
        expected_table_id: MVTableId,
        expected_payload: &[u8],
        expected_commit_ts: u64,
    ) {
        match op {
            ParsedOp::UpsertIndex {
                table_id,
                payload,
                commit_ts,
                btree_resident,
            } => {
                assert_eq!(*table_id, expected_table_id);
                assert_eq!(payload, expected_payload);
                assert_eq!(*commit_ts, expected_commit_ts);
                assert!(!btree_resident);
            }
            other => panic!("expected UpsertIndex, got {other:?}"),
        }
    }

    fn assert_update_header_op(
        op: &ParsedOp,
        expected_header: &DatabaseHeader,
        expected_commit_ts: u64,
    ) {
        match op {
            ParsedOp::UpdateHeader { header, commit_ts } => {
                assert_eq!(*commit_ts, expected_commit_ts);
                assert_eq!(
                    bytemuck::bytes_of(header),
                    bytemuck::bytes_of(expected_header)
                );
            }
            other => panic!("expected UpdateHeader, got {other:?}"),
        }
    }

    // Generate one record-bytes length from buckets that bias heavily toward
    // chunk boundaries, while still mixing in smaller values.
    fn encrypted_carry_fuzz_record_bytes_len(
        rng: &mut ChaCha8Rng,
        rowid: i64,
        chunk_size: usize,
    ) -> usize {
        // Sometimes force the whole serialized upsert op to land exactly on a chunk multiple.
        if rng.random_range(0..4) == 0 {
            let exact_op_size = rng.random_range(1..=3) * chunk_size;
            if let Some(record_bytes_len) =
                try_record_bytes_len_for_upsert_table_op_size(rowid, exact_op_size)
            {
                return record_bytes_len;
            }
        }

        let jitter = rng.random_range(0..=16) as isize - 8;
        let base = match rng.random_range(0..15) {
            0 => 1usize,
            1 => 16usize,
            2 => chunk_size,
            3 => chunk_size + 1,
            4 => chunk_size - 1,
            5 => 2 * chunk_size,
            6 => 2 * chunk_size + 1,
            7 => 2 * chunk_size - 1,
            8 => 3 * chunk_size,
            9 => 3 * chunk_size + 1,
            10 => chunk_size / 2,
            11 => chunk_size + chunk_size / 2,
            12 => 2 * chunk_size + chunk_size / 2,
            13 => random_range(1..=16usize) + random_range(0..=chunk_size),
            14 => random_range(1..=chunk_size),
            _ => rng.random_range(1..=3) * chunk_size,
        } as isize;
        (base + jitter).max(1) as usize
    }

    fn expected_upsert_table_fuzz_op(
        (row_id, row_version): &(RowID, crate::mvcc::database::RowVersion),
        rowid: i64,
        commit_ts: u64,
    ) -> ParsedOp {
        ParsedOp::UpsertTable {
            table_id: (-2).into(),
            rowid: RowID::new((-2).into(), RowKey::Int(rowid)),
            record_bytes: crate::types::value_blob_from_slice(row_version.payload(row_id))
                .expect(crate::alloc::ALLOC_ERR_MSG),
            commit_ts,
            btree_resident: false,
        }
    }

    /// Longest op prefix that holds the op's total length: a 6-byte prelude
    /// (tag, flags, table id) and a varint of at most 9 bytes.
    const MAX_SERIALIZED_OP_PREFIX_LEN: usize = 15;

    fn assert_forced_upsert_carry_prefix_layout(
        short_filler: &(RowID, crate::mvcc::database::RowVersion),
        short_upsert: &(RowID, crate::mvcc::database::RowVersion),
        long_upsert: &(RowID, crate::mvcc::database::RowVersion),
        chunk_size: usize,
    ) {
        let mut filler_buf = Vec::new();
        LogSerializer::new(&mut filler_buf)
            .serialize_op_entry(&short_filler.0, &short_filler.1, None)
            .unwrap();
        let mut short_upsert_buf = Vec::new();
        LogSerializer::new(&mut short_upsert_buf)
            .serialize_op_entry(&short_upsert.0, &short_upsert.1, None)
            .unwrap();
        let mut long_upsert_buf = Vec::new();
        LogSerializer::new(&mut long_upsert_buf)
            .serialize_op_entry(&long_upsert.0, &long_upsert.1, None)
            .unwrap();

        turso_assert_less_than!(
            filler_buf.len(),
            chunk_size,
            "forced short-carry filler upsert must fit before the first chunk boundary"
        );
        let short_split_offset = chunk_size - filler_buf.len();
        turso_assert!(
            short_split_offset > 0 && short_split_offset < short_upsert_buf.len(),
            "forced short carry must end the first chunk inside the short upsert"
        );
        turso_assert_less_than!(
            short_upsert_buf.len(),
            MAX_SERIALIZED_OP_PREFIX_LEN,
            "forced short carry upsert must remain below MAX_SERIALIZED_OP_PREFIX_LEN"
        );

        let long_start_offset = (filler_buf.len() + short_upsert_buf.len()) % chunk_size;
        turso_assert!(
            long_start_offset > 0,
            "forced long carry upsert must begin inside a chunk, not on a chunk boundary"
        );
        turso_assert!(
            long_upsert_buf.len() > 2 * chunk_size,
            "forced long carry upsert must span more than two chunk widths"
        );
    }

    fn append_forced_upsert_carry_prefix(
        rng: &mut ChaCha8Rng,
        chunk_size: usize,
        commit_ts: u64,
        row_versions: &mut Vec<(RowID, crate::mvcc::database::RowVersion)>,
        expected_ops: &mut Vec<ParsedOp>,
    ) {
        // Every forced case starts with:
        // 1. an upsert filler that lands the chunk boundary inside the next upsert
        // 2. a short carried upsert whose total size is below MAX_SERIALIZED_OP_PREFIX_LEN
        // 3. a long carried upsert that spans more than two later chunks
        let short_rowid = 0i64;
        let short_record_bytes = vec![0x11];
        let short_upsert = make_test_raw_table_row_version(
            (-2).into(),
            short_rowid,
            short_record_bytes,
            commit_ts,
            false,
        );
        let mut short_upsert_buf = Vec::new();
        LogSerializer::new(&mut short_upsert_buf)
            .serialize_op_entry(&short_upsert.0, &short_upsert.1, None)
            .unwrap();
        turso_assert_less_than!(
            short_upsert_buf.len(),
            MAX_SERIALIZED_OP_PREFIX_LEN,
            "forced short carry upsert must remain below MAX_SERIALIZED_OP_PREFIX_LEN"
        );

        let split_offset = rng.random_range(1..short_upsert_buf.len());
        let filler_op_size = chunk_size - split_offset;
        let filler_record_bytes_len =
            try_record_bytes_len_for_upsert_table_op_size(1, filler_op_size)
                .expect("forced filler upsert size must map to a valid record_bytes length");
        let short_filler = make_test_raw_table_row_version(
            (-2).into(),
            1,
            vec![0x22; filler_record_bytes_len],
            commit_ts,
            false,
        );
        let long_upsert = make_test_raw_table_row_version(
            (-2).into(),
            2,
            vec![0x5A; 2 * chunk_size + rng.random_range(64..=256)],
            commit_ts,
            false,
        );
        assert_forced_upsert_carry_prefix_layout(
            &short_filler,
            &short_upsert,
            &long_upsert,
            chunk_size,
        );

        expected_ops.push(expected_upsert_table_fuzz_op(&short_filler, 1, commit_ts));
        row_versions.push(short_filler);

        expected_ops.push(expected_upsert_table_fuzz_op(
            &short_upsert,
            short_rowid,
            commit_ts,
        ));
        row_versions.push(short_upsert);

        expected_ops.push(expected_upsert_table_fuzz_op(&long_upsert, 2, commit_ts));
        row_versions.push(long_upsert);
    }

    fn generate_random_encrypted_carry_fuzz_upsert(
        rng: &mut ChaCha8Rng,
        rowid: i64,
        chunk_size: usize,
        commit_ts: u64,
    ) -> ((RowID, crate::mvcc::database::RowVersion), ParsedOp) {
        // first generate a random payload size
        let record_bytes_len = encrypted_carry_fuzz_record_bytes_len(rng, rowid, chunk_size);
        let row_version = make_test_raw_table_row_version(
            (-2).into(),
            rowid,
            vec![(rowid as u8).wrapping_add(1); record_bytes_len],
            commit_ts,
            false,
        );
        let expected = expected_upsert_table_fuzz_op(&row_version, rowid, commit_ts);
        (row_version, expected)
    }

    /// given a seed, generate fuzz plan with all kinds of random payload sizes.
    fn generate_encrypted_carry_fuzz_case(
        case_seed: u64,
        chunk_size: usize,
        include_forced_prefix: bool,
    ) -> (Vec<crate::mvcc::database::LogRecord>, Vec<Vec<ParsedOp>>) {
        let mut rng = ChaCha8Rng::seed_from_u64(case_seed);
        let tx_count = rng.random_range(1..=3);
        let mut txs = Vec::with_capacity(tx_count);
        let mut expected_frames = Vec::with_capacity(tx_count);

        for tx_index in 0..tx_count {
            let commit_ts = 1_000 + (rng.next_u64() % 1_000_000) + tx_index as u64;
            let op_count = rng.random_range(1..=20);

            let mut row_versions = Vec::with_capacity(op_count);
            let mut expected_ops = Vec::with_capacity(op_count);
            // When requested, the first tx begins with two deliberate upsert carry scenarios:
            // - a short carried upsert that ends the first chunk inside a sub-15-byte op
            // - a long carried upsert that starts mid-chunk and spans more than two later chunks
            if tx_index == 0 && include_forced_prefix {
                append_forced_upsert_carry_prefix(
                    &mut rng,
                    chunk_size,
                    commit_ts,
                    &mut row_versions,
                    &mut expected_ops,
                );
            }

            while row_versions.len() < op_count {
                let rowid = (row_versions.len() + 1) as i64;
                let (row_version, expected_op) = generate_random_encrypted_carry_fuzz_upsert(
                    &mut rng, rowid, chunk_size, commit_ts,
                );
                row_versions.push(row_version);
                expected_ops.push(expected_op);
            }

            txs.push(crate::mvcc::database::LogRecord::for_test(
                commit_ts,
                &row_versions,
                None,
            ));
            expected_frames.push(expected_ops);
        }

        (txs, expected_frames)
    }

    // Returns the byte ranges of each encrypted chunk within a frame's payload blob,
    // where every chunk occupies plaintext_len + tag_size + nonce_size bytes on disk.
    fn encrypted_chunk_ranges(
        payload_size: usize,
        tag_size: usize,
        nonce_size: usize,
    ) -> Vec<std::ops::Range<usize>> {
        let mut ranges = Vec::new();
        let mut offset = 0usize;
        for chunk_index in
            0..encrypted_payload_chunk_count(payload_size, ENCRYPTED_PAYLOAD_CHUNK_SIZE)
        {
            let plaintext_len = encrypted_chunk_plaintext_len(
                payload_size,
                chunk_index,
                ENCRYPTED_PAYLOAD_CHUNK_SIZE,
            )
            .unwrap();
            let chunk_len = encrypted_chunk_blob_size(plaintext_len, tag_size, nonce_size).unwrap();
            ranges.push(offset..offset + chunk_len);
            offset += chunk_len;
        }
        ranges
    }

    fn assert_single_frame_invalid(
        file: Arc<dyn crate::File>,
        io: &Arc<dyn crate::IO>,
        enc_ctx: crate::storage::encryption::EncryptionContext,
    ) {
        let mut reader = StreamingLogicalLogReader::new(file, Some(enc_ctx));
        reader.read_header(io).unwrap();
        match io.block(|| reader.parse_next_transaction()).unwrap() {
            ParseResult::InvalidFrame => {}
            other => panic!("expected InvalidFrame, got {other:?}"),
        }
    }

    /// Write an encrypted frame, verify the on-disk layout invariant
    /// (`plaintext + per-chunk tag/nonce metadata`), then read back and
    /// verify roundtrip correctness with multiple ops.
    #[test]
    fn test_encrypted_log_roundtrip_and_layout() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let file = open_test_file(&io, "enc-roundtrip.db-log");
        let table_id: MVTableId = (-2).into();
        let enc_ctx = test_enc_ctx();
        let tag_size = enc_ctx.tag_size();
        let nonce_size = enc_ctx.nonce_size();
        let expected_hello_record_bytes = generate_simple_string_row(table_id, 1, "hello")
            .payload()
            .to_vec();
        let expected_world_record_bytes = generate_simple_string_row(table_id, 2, "world")
            .payload()
            .to_vec();

        // Write one encrypted frame with 2 ops.
        let tx = crate::mvcc::database::LogRecord::for_test(
            100,
            &[
                make_test_row_version(table_id, 1, "hello", 100),
                make_test_row_version(table_id, 2, "world", 100),
            ],
            None,
        );
        write_first_encrypted_tx(file.clone(), &io, &enc_ctx, tx);

        // ── Layout invariant check ──
        // Read the raw TX header to extract payload_size.
        let frame_hdr_buf = Arc::new(Buffer::new_temporary(TX_HEADER_SIZE));
        let frame_hdr_out = Arc::new(crate::sync::RwLock::new(Vec::new()));
        let out = frame_hdr_out.clone();
        let c = Completion::new_read(
            frame_hdr_buf,
            Box::new(
                move |res: std::result::Result<(Arc<Buffer>, i32), crate::CompletionError>| {
                    let Ok((buf, n)) = res else { return None };
                    out.write().extend_from_slice(&buf.as_slice()[..n as usize]);
                    None
                },
            ),
        );
        let c = file.pread(LOG_HDR_SIZE as u64, c).unwrap();
        io.wait_for_completion(c).unwrap();

        let frame_hdr = frame_hdr_out.read();
        assert_eq!(frame_hdr.len(), TX_HEADER_SIZE);
        let payload_size = u64::from_le_bytes(frame_hdr[4..12].try_into().unwrap()) as usize;

        let file_size = file.size().unwrap() as usize;
        let encrypted_blob_size = file_size - LOG_HDR_SIZE - TX_HEADER_SIZE - TX_TRAILER_SIZE;
        let expected_blob_size = encrypted_payload_blob_size(
            payload_size,
            ENCRYPTED_PAYLOAD_CHUNK_SIZE,
            tag_size,
            nonce_size,
        )
        .unwrap();
        assert_eq!(
            encrypted_blob_size, expected_blob_size,
            "on-disk blob size ({encrypted_blob_size}) != expected chunked encrypted size({expected_blob_size})"
        );

        // ── Roundtrip read ──
        let mut reader = StreamingLogicalLogReader::new(file, Some(enc_ctx));
        reader.read_header(&io).unwrap();

        let ops = match io.block(|| reader.parse_next_transaction()).unwrap() {
            ParseResult::Frame(frame) => frame.ops,
            other => panic!("expected Ops, got {other:?}"),
        };
        assert_eq!(ops.len(), 2);
        assert_upsert_table_op(&ops[0], table_id, 1, &expected_hello_record_bytes, 100);
        assert_upsert_table_op(&ops[1], table_id, 2, &expected_world_record_bytes, 100);

        assert!(matches!(
            io.block(|| reader.parse_next_transaction()).unwrap(),
            ParseResult::Eof
        ));
    }

    /// What this test checks: Test-only chunk-size overrides affect both encrypted writing and
    /// streaming recovery, so fuzz tests can exercise smaller chunk boundaries without changing
    /// the production format constant.
    #[test]
    fn test_encrypted_log_roundtrip_with_test_chunk_size_override() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let enc_ctx = test_enc_ctx();
        const TEST_CHUNK_SIZE: usize = 2 * 1024;

        let target_op_size = TEST_CHUNK_SIZE + 257;
        let text_len = text_len_for_single_upsert_table_op_size(target_op_size);
        let value = "t".repeat(text_len);
        let row_version = make_test_row_version((-2).into(), 1, &value, 100);
        let expected_record_bytes = row_version.1.payload(&row_version.0).to_vec();
        let tx = crate::mvcc::database::LogRecord::for_test(100, &[row_version], None);

        let file = write_single_encrypted_tx_with_chunk_size_for_test(
            &io,
            "enc-roundtrip-test-chunk-size.db-log",
            &enc_ctx,
            TEST_CHUNK_SIZE,
            tx,
        );

        assert_eq!(
            encrypted_payload_chunk_count(target_op_size, TEST_CHUNK_SIZE),
            2,
            "test payload should span exactly two test-sized chunks"
        );
        let expected_blob_size = encrypted_payload_blob_size(
            target_op_size,
            TEST_CHUNK_SIZE,
            enc_ctx.tag_size(),
            enc_ctx.nonce_size(),
        )
        .unwrap();
        assert_eq!(
            file.size().unwrap() as usize,
            LOG_HDR_SIZE + TX_HEADER_SIZE + expected_blob_size + TX_TRAILER_SIZE
        );

        let ops = parse_only_encrypted_tx_ops_with_chunk_size_for_test(
            file,
            &io,
            &enc_ctx,
            TEST_CHUNK_SIZE,
        );
        assert_eq!(ops.len(), 1);
        assert_upsert_table_op(&ops[0], (-2).into(), 1, &expected_record_bytes, 100);
    }

    /// Random fuzzer to test encrypted chunking logic, especially carry.
    /// We create a plan from a seed, then generate ops, write to encrypted log file and read it back
    #[test]
    fn test_encrypted_log_carry_fuzz() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let enc_ctx = test_enc_ctx();
        const TEST_CHUNK_SIZE: usize = 2 * 1024;

        let seed = std::env::var("TURSO_ENCRYPTED_CARRY_FUZZ_SEED")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or_else(|| rng().random::<u64>());
        let mut rng = ChaCha8Rng::seed_from_u64(seed);
        let case_count = rng.random_range(1..=8);
        let forced_case_index = rng.random_range(0..case_count);
        eprintln!(
            "encrypted carry fuzz root_seed={seed} case_count={case_count} forced_case_index={forced_case_index} test_chunk_size={TEST_CHUNK_SIZE}"
        );

        for case_index in 0..case_count {
            let case_seed = rng.next_u64();
            let include_forced_prefix = case_index == forced_case_index;
            let (txs, expected_frames) = generate_encrypted_carry_fuzz_case(
                case_seed,
                TEST_CHUNK_SIZE,
                include_forced_prefix,
            );

            let file = write_encrypted_txs_with_chunk_size_for_test(
                &io,
                &format!("enc-carry-fuzz-{seed}-{case_index}.db-log"),
                &enc_ctx,
                TEST_CHUNK_SIZE,
                txs,
            );
            let actual_frames = parse_all_encrypted_tx_ops_with_chunk_size_for_test(
                file,
                &io,
                &enc_ctx,
                TEST_CHUNK_SIZE,
            )
            .unwrap_or_else(|err| {
                panic!(
                    "encrypted carry fuzz failed while parsing frames: root_seed={seed} case_index={case_index} forced_case_index={forced_case_index} include_forced_prefix={include_forced_prefix} case_seed={case_seed} err={err}"
                )
            });

            assert_eq!(
                actual_frames, expected_frames,
                "encrypted carry fuzz failed: root_seed={seed} case_index={case_index} forced_case_index={forced_case_index} include_forced_prefix={include_forced_prefix} case_seed={case_seed}"
            );
        }
    }

    #[test]
    fn test_encrypted_log_format_assumptions_are_pinned() {
        assert_eq!(LOG_VERSION_V2, 2);
        assert_eq!(LOG_VERSION, 3);
        assert_eq!(LOG_HDR_SIZE, 56);
        assert_eq!(ENCRYPTED_PAYLOAD_CHUNK_SIZE, 32 * 1024);
        assert_eq!(ENCRYPTED_CHUNK_AAD_SIZE, 32);
        assert_eq!(FRAME_MAGIC, 0x5854_564D);
        assert_eq!(EXT_FRAME_MAGIC, 0x5845_564D);
        assert_eq!(END_MAGIC, 0x4554_564D);
        assert_eq!(TX_HEADER_SIZE_V2, 24);
        assert_eq!(TX_HEADER_SIZE, 24);
        assert_eq!(TX_EXT_HEADER_SIZE, 40);
        assert_eq!(TX_TRAILER_SIZE, 8);
    }

    #[test]
    fn test_non_portable_first_write_uses_lml3_header() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let file = io
            .open_file("non-portable-first-write.db-log", OpenFlags::Create, false)
            .unwrap();
        let mut log = LogicalLog::new(file.clone(), io.clone(), None);

        let tx = crate::mvcc::database::LogRecord::for_test(
            10,
            &[make_test_row_version((-2).into(), 1, "visible", 10)],
            None,
        );
        let c = log.log_tx(tx).unwrap();
        io.wait_for_completion(c).unwrap();

        let frame = read_file_to_vec(&file);
        let header = LogHeader::decode(&frame[..LOG_HDR_SIZE]).unwrap();
        assert_eq!(header.version, LOG_VERSION);
        assert_eq!(
            u32::from_le_bytes(frame[LOG_HDR_SIZE..LOG_HDR_SIZE + 4].try_into().unwrap()),
            FRAME_MAGIC
        );
    }

    #[test]
    fn test_non_portable_appends_keep_lml3_header() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let file = io
            .open_file("non-portable-appends.db-log", OpenFlags::Create, false)
            .unwrap();
        let mut log = LogicalLog::new(file.clone(), io.clone(), None);

        for (commit_ts, rowid) in [(10, 1), (20, 2)] {
            let tx = crate::mvcc::database::LogRecord::for_test(
                commit_ts,
                &[make_test_row_version(
                    (-2).into(),
                    rowid,
                    "visible",
                    commit_ts,
                )],
                None,
            );
            let c = log.log_tx(tx).unwrap();
            io.wait_for_completion(c).unwrap();
        }

        let frame = read_file_to_vec(&file);
        let header = LogHeader::decode(&frame[..LOG_HDR_SIZE]).unwrap();
        assert_eq!(header.version, LOG_VERSION);
        assert_eq!(
            u32::from_le_bytes(frame[LOG_HDR_SIZE..LOG_HDR_SIZE + 4].try_into().unwrap()),
            FRAME_MAGIC
        );

        let first_payload_size = u64::from_le_bytes(
            frame[LOG_HDR_SIZE + 4..LOG_HDR_SIZE + 12]
                .try_into()
                .unwrap(),
        ) as usize;
        let second_frame_start =
            LOG_HDR_SIZE + TX_HEADER_SIZE + first_payload_size + TX_TRAILER_SIZE;
        assert_eq!(
            u32::from_le_bytes(
                frame[second_frame_start..second_frame_start + 4]
                    .try_into()
                    .unwrap()
            ),
            FRAME_MAGIC
        );
    }

    /// An empty log whose in-memory header is version 2 (LML2).
    fn lml2_logical_log(file: Arc<dyn crate::File>, io: &Arc<dyn crate::IO>) -> LogicalLog {
        let mut log = LogicalLog::new(file, io.clone(), None);
        let header = LogHeader::new_with_version(io, LOG_VERSION_V2);
        log.running_crc = derive_initial_crc(header.salt);
        log.header = Some(header);
        log
    }

    /// A log that holds `tx` under a version 2 (LML2) header, as logs created
    /// by older versions do. The header keeps the salt that chains the frame.
    fn non_empty_lml2_logical_log(
        file: Arc<dyn crate::File>,
        io: &Arc<dyn crate::IO>,
        tx: crate::mvcc::database::LogRecord,
    ) -> LogicalLog {
        let mut log = LogicalLog::new(file, io.clone(), None);
        let c = log.log_tx(tx).unwrap();
        io.wait_for_completion(c).unwrap();
        let mut header = log.header.clone().unwrap();
        header.version = LOG_VERSION_V2;
        let (header, c) = log.write_header(header, None).unwrap();
        io.wait_for_completion(c).unwrap();
        log.header = Some(header);
        log
    }

    fn file_header_version(file: Arc<dyn crate::File>) -> u8 {
        let bytes = read_file_to_vec(&file);
        LogHeader::decode(&bytes[..LOG_HDR_SIZE]).unwrap().version
    }

    fn test_tx(ts: u64, rowid: i64) -> crate::mvcc::database::LogRecord {
        crate::mvcc::database::LogRecord::for_test(
            ts,
            &[make_test_row_version((-2).into(), rowid, "visible", ts)],
            None,
        )
    }

    /// What this test checks: the first frame of an empty log with an LML2
    /// in-memory header is written under an LML3 header, even when it is not
    /// portable.
    #[test]
    fn test_first_non_portable_write_upgrades_empty_lml2_log() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let file = open_test_file(&io, "empty-lml2-first-write.db-log");
        let mut log = lml2_logical_log(file.clone(), &io);
        let c = log.log_tx(test_tx(10, 1)).unwrap();
        io.wait_for_completion(c).unwrap();
        assert_eq!(file_header_version(file), LOG_VERSION);
        assert_eq!(log.header.as_ref().unwrap().version, LOG_VERSION);
    }

    /// What this test checks: a non-portable append to a non-empty LML2 log
    /// keeps the LML2 header.
    #[test]
    fn test_non_portable_append_keeps_non_empty_lml2_header() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let file = open_test_file(&io, "non-empty-lml2-append.db-log");
        let mut log = non_empty_lml2_logical_log(file.clone(), &io, test_tx(10, 1));
        assert_eq!(file_header_version(file.clone()), LOG_VERSION_V2);
        let c = log.log_tx(test_tx(20, 2)).unwrap();
        io.wait_for_completion(c).unwrap();
        assert_eq!(file_header_version(file), LOG_VERSION_V2);
        assert_eq!(log.header.as_ref().unwrap().version, LOG_VERSION_V2);
    }

    /// What this test checks: after a truncate empties an LML2 log, the next
    /// frame is written under an LML3 header, so a later portable frame
    /// appends without a header rewrite.
    #[cfg(feature = "conn_raw_api")]
    #[test]
    fn test_truncated_lml2_log_restarts_as_lml3() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let file = open_test_file(&io, "truncated-lml2.db-log");
        let mut log = non_empty_lml2_logical_log(file.clone(), &io, test_tx(10, 1));
        let (c, _) = log.truncate(u64::MAX).unwrap();
        io.wait_for_completion(c).unwrap();

        let c = log.log_tx(test_tx(20, 2)).unwrap();
        io.wait_for_completion(c).unwrap();
        assert_eq!(file_header_version(file.clone()), LOG_VERSION);

        let mut portable_tx = test_tx(30, 3);
        portable_tx.portable_changes_enabled = true;
        portable_tx.portable_changes = crate::alloc::vec![0x1a, 0x00];
        assert!(log
            .upgrade_header_for_log_tx(&portable_tx)
            .unwrap()
            .is_none());
        let c = log.log_tx(portable_tx).unwrap();
        io.wait_for_completion(c).unwrap();
        assert_eq!(file_header_version(file), LOG_VERSION);
    }

    /// What this test checks: a fresh-header reset of an LML2 log leaves a
    /// header-only file with an LML3 header.
    #[test]
    fn test_fresh_header_reset_of_lml2_log_writes_lml3_header() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let file = open_test_file(&io, "reset-lml2.db-log");
        let mut log = non_empty_lml2_logical_log(file.clone(), &io, test_tx(10, 1));
        let c = log.reset_to_fresh_header().unwrap();
        io.wait_for_completion(c).unwrap();
        assert_eq!(file.size().unwrap(), LOG_HDR_SIZE as u64);
        assert_eq!(file_header_version(file), LOG_VERSION);
        assert_eq!(log.header.as_ref().unwrap().version, LOG_VERSION);
    }

    #[cfg(feature = "conn_raw_api")]
    #[test]
    fn test_portable_changes_upgrade_non_empty_lml2_log_to_lml3() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let file = io
            .open_file(
                "portable-after-lml2-upgrade.db-log",
                OpenFlags::Create,
                false,
            )
            .unwrap();
        let tx = crate::mvcc::database::LogRecord::for_test(
            10,
            &[make_test_row_version((-2).into(), 1, "visible", 10)],
            None,
        );
        let mut log = non_empty_lml2_logical_log(file.clone(), &io, tx);

        let mut portable_tx = crate::mvcc::database::LogRecord::for_test(
            20,
            &[make_test_row_version((-2).into(), 2, "visible", 20)],
            None,
        );
        portable_tx.portable_changes_enabled = true;
        portable_tx.portable_changes = crate::alloc::vec![0x1a, 0x00];

        let c = log
            .upgrade_header_for_log_tx(&portable_tx)
            .unwrap()
            .unwrap();
        io.wait_for_completion(c).unwrap();
        assert!(log
            .upgrade_header_for_log_tx(&portable_tx)
            .unwrap()
            .is_none());
        let c = log.log_tx(portable_tx).unwrap();
        io.wait_for_completion(c).unwrap();

        let frame = read_file_to_vec(&file);
        let header = LogHeader::decode(&frame[..LOG_HDR_SIZE]).unwrap();
        assert_eq!(header.version, LOG_VERSION);

        let first_payload_size = u64::from_le_bytes(
            frame[LOG_HDR_SIZE + 4..LOG_HDR_SIZE + 12]
                .try_into()
                .unwrap(),
        ) as usize;
        let second_frame_start =
            LOG_HDR_SIZE + TX_HEADER_SIZE + first_payload_size + TX_TRAILER_SIZE;
        assert_eq!(
            u32::from_le_bytes(
                frame[second_frame_start..second_frame_start + 4]
                    .try_into()
                    .unwrap()
            ),
            EXT_FRAME_MAGIC
        );
    }

    #[cfg(feature = "conn_raw_api")]
    #[test]
    fn test_failed_lml3_header_upgrade_keeps_lml2_header_and_retries() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let inner = io
            .open_file("failed-lml3-upgrade.db-log", OpenFlags::Create, false)
            .unwrap();
        let file = Arc::new(HeaderWriteFailingFile {
            inner: inner.clone(),
            fail_header_write: std::sync::atomic::AtomicBool::new(false),
        });
        let tx = crate::mvcc::database::LogRecord::for_test(
            10,
            &[make_test_row_version((-2).into(), 1, "visible", 10)],
            None,
        );
        let mut log = non_empty_lml2_logical_log(file.clone(), &io, tx);

        let mut portable_tx = crate::mvcc::database::LogRecord::for_test(
            20,
            &[make_test_row_version((-2).into(), 2, "visible", 20)],
            None,
        );
        portable_tx.portable_changes_enabled = true;
        portable_tx.portable_changes = crate::alloc::vec![0x1a, 0x00];

        file.fail_header_write
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let c = log
            .upgrade_header_for_log_tx(&portable_tx)
            .unwrap()
            .unwrap();
        assert!(io.wait_for_completion(c).is_err());
        assert_eq!(log.header.as_ref().unwrap().version, LOG_VERSION_V2);

        file.fail_header_write
            .store(false, std::sync::atomic::Ordering::SeqCst);
        let c = log
            .upgrade_header_for_log_tx(&portable_tx)
            .unwrap()
            .unwrap();
        io.wait_for_completion(c).unwrap();
        assert!(log
            .upgrade_header_for_log_tx(&portable_tx)
            .unwrap()
            .is_none());
        assert_eq!(log.header.as_ref().unwrap().version, LOG_VERSION);

        let bytes = read_file_to_vec(&inner);
        let header = LogHeader::decode(&bytes[..LOG_HDR_SIZE]).unwrap();
        assert_eq!(header.version, LOG_VERSION);
    }

    /// What this test checks: a header write that fails leaves the log without
    /// an in-memory header, and the retry publishes the header the file holds.
    #[test]
    fn test_failed_header_write_keeps_header_unpublished_until_retry_succeeds() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let inner = io
            .open_file("failed-header-update.db-log", OpenFlags::Create, false)
            .unwrap();
        let file = Arc::new(HeaderWriteFailingFile {
            inner: inner.clone(),
            fail_header_write: std::sync::atomic::AtomicBool::new(true),
        });
        let mut log = LogicalLog::new(file.clone(), io.clone(), None);

        let c = log.update_header().unwrap();
        assert!(io.wait_for_completion(c).is_err());
        assert!(
            log.header.as_ref().is_none(),
            "a header whose write failed must not be published"
        );
        assert_eq!(inner.size().unwrap(), 0);

        file.fail_header_write
            .store(false, std::sync::atomic::Ordering::SeqCst);
        let c = log.update_header().unwrap();
        io.wait_for_completion(c).unwrap();
        let published = log.header.as_ref().unwrap().clone();
        let bytes = read_file_to_vec(&inner);
        let on_disk = LogHeader::decode(&bytes[..LOG_HDR_SIZE]).unwrap();
        assert_eq!(published.version, on_disk.version);
        assert_eq!(published.salt, on_disk.salt);
        assert_eq!(log.running_crc, derive_initial_crc(on_disk.salt));
    }

    /// What this test checks: a fresh-header reset whose header write fails
    /// keeps the header and CRC seed the file still holds, and a later reset
    /// publishes the new salt only once it is on disk.
    #[test]
    fn test_failed_fresh_header_reset_keeps_current_header_and_crc_seed() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let inner = io
            .open_file("failed-fresh-header-reset.db-log", OpenFlags::Create, false)
            .unwrap();
        let file = Arc::new(HeaderWriteFailingFile {
            inner: inner.clone(),
            fail_header_write: std::sync::atomic::AtomicBool::new(false),
        });
        let mut log = LogicalLog::new(file.clone(), io.clone(), None);

        let tx = crate::mvcc::database::LogRecord::for_test(
            10,
            &[make_test_row_version((-2).into(), 1, "visible", 10)],
            None,
        );
        let c = log.log_tx(tx).unwrap();
        io.wait_for_completion(c).unwrap();
        let before = log.header.as_ref().unwrap().clone();

        file.fail_header_write
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let c = log.reset_to_fresh_header().unwrap();
        assert!(io.wait_for_completion(c).is_err());
        assert_eq!(log.header.as_ref().unwrap().salt, before.salt);
        assert_eq!(log.offset, 0);
        assert_eq!(log.running_crc, derive_initial_crc(before.salt));
        let bytes = read_file_to_vec(&inner);
        assert_eq!(bytes.len(), LOG_HDR_SIZE);
        assert_eq!(LogHeader::decode(&bytes).unwrap().salt, before.salt);

        file.fail_header_write
            .store(false, std::sync::atomic::Ordering::SeqCst);
        let c = log.reset_to_fresh_header().unwrap();
        io.wait_for_completion(c).unwrap();
        let after = log.header.as_ref().unwrap().clone();
        assert_ne!(after.salt, before.salt);
        assert_eq!(log.running_crc, derive_initial_crc(after.salt));
        let bytes = read_file_to_vec(&inner);
        assert_eq!(
            LogHeader::decode(&bytes[..LOG_HDR_SIZE]).unwrap().salt,
            after.salt
        );
    }

    fn commit_timestamps(file: Arc<dyn crate::File>, io: &Arc<dyn crate::IO>) -> Vec<u64> {
        read_table_ops(file, io)
            .into_iter()
            .map(|op| match op {
                ExpectedTableOp::Upsert { commit_ts, .. }
                | ExpectedTableOp::Delete { commit_ts, .. } => commit_ts,
            })
            .collect()
    }

    /// What this test checks: a checkpoint truncate leaves the log offset, the
    /// shadow offset, the running CRC and the header as they were until the
    /// truncate succeeded, and a commit waits for it before writing its frame.
    #[test]
    fn test_truncate_keeps_log_state_until_truncate_succeeds() {
        use crate::mvcc::persistent_storage::{DurableStorage, LogicalLogTruncateOutcome, Storage};
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let inner = io
            .open_file("held-truncate.db-log", OpenFlags::Create, false)
            .unwrap();
        let file = Arc::new(HeldTruncateFile::new(inner.clone()));
        let storage = Storage::new(file.clone(), io.clone(), None);
        let commit = |commit_ts: u64| {
            let tx = crate::mvcc::database::LogRecord::for_test(
                commit_ts,
                &[table_row_version(
                    (-2).into(),
                    commit_ts as i64,
                    commit_ts,
                    "row",
                )],
                None,
            );
            assert!(storage.upgrade_header_for_log_tx(&tx).unwrap().is_none());
            let (c, bytes) = storage.log_tx(tx, None).unwrap();
            io.wait_for_completion(c).unwrap();
            storage
                .advance_logical_log_offset_after_success(bytes)
                .unwrap();
        };
        let log_state = || {
            let log = storage.logical_log.read();
            (
                log.offset,
                log.running_crc,
                log.header.as_ref().unwrap().salt,
            )
        };

        commit(10);
        let before = log_state();

        let (truncate_c, outcome) = storage.truncate(u64::MAX).unwrap();
        assert_eq!(outcome, LogicalLogTruncateOutcome::Truncated);
        assert!(!truncate_c.finished());
        assert_eq!(log_state(), before);
        assert_eq!(storage.logical_log_offset(), before.0);
        let next_tx = crate::mvcc::database::LogRecord::for_test(
            20,
            &[table_row_version((-2).into(), 20, 20, "row")],
            None,
        );
        let wait_c = storage.upgrade_header_for_log_tx(&next_tx).unwrap();
        assert!(
            wait_c.is_some_and(|c| !c.finished()),
            "a commit must wait for a truncate in flight"
        );

        file.finish_truncate(true);
        commit(20);
        let (offset, running_crc, salt) = log_state();
        assert_ne!(salt, before.2, "salt must change on truncation");
        assert_eq!(storage.logical_log_offset(), offset);
        assert_eq!(offset, inner.size().unwrap());
        assert_ne!(running_crc, before.1);
        assert_eq!(commit_timestamps(inner, &io), vec![20]);
    }

    /// What this test checks: a truncate whose completion fails leaves the log
    /// state as it was, so the next frame is chained after the frames the file
    /// still holds and recovery reads all of them.
    #[test]
    fn test_failed_truncate_keeps_log_state_and_frames() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let inner = io
            .open_file("failed-truncate.db-log", OpenFlags::Create, false)
            .unwrap();
        let file = Arc::new(HeldTruncateFile::new(inner.clone()));
        let mut log = LogicalLog::new(file.clone(), io.clone(), None);

        append_single_table_op_tx(&mut log, &io, (-2).into(), 1, 10, false, false, "a");
        let before = (
            log.offset,
            log.running_crc,
            log.header.as_ref().unwrap().salt,
        );

        let (c, _) = log.truncate(u64::MAX).unwrap();
        file.finish_truncate(false);
        assert!(io.wait_for_completion(c).is_err());
        append_single_table_op_tx(&mut log, &io, (-2).into(), 2, 20, false, false, "b");

        assert_eq!(log.header.as_ref().unwrap().salt, before.2);
        assert!(log.offset > before.0);
        assert_eq!(log.offset, inner.size().unwrap());
        assert_eq!(commit_timestamps(inner.clone(), &io), vec![10, 20]);
        // The frames are still checkpointed through 20, so the next truncate
        // goes ahead.
        let (c, outcome) = log.truncate(20).unwrap();
        assert_eq!(
            outcome,
            crate::mvcc::persistent_storage::LogicalLogTruncateOutcome::Truncated
        );
        file.finish_truncate(true);
        io.wait_for_completion(c).unwrap();
        append_single_table_op_tx(&mut log, &io, (-2).into(), 3, 30, false, false, "c");
        assert_eq!(log.offset, inner.size().unwrap());
        assert_eq!(commit_timestamps(inner, &io), vec![30]);
    }

    /// What this test checks: a truncate that the file rejects when it is
    /// issued leaves the log state as it was, so the next frame is chained
    /// after the frames the file still holds and recovery reads all of them.
    #[test]
    fn test_rejected_truncate_keeps_log_state_and_frames() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let inner = io
            .open_file("rejected-truncate.db-log", OpenFlags::Create, false)
            .unwrap();
        let file = Arc::new(HeldTruncateFile::new(inner.clone()));
        let mut log = LogicalLog::new(file.clone(), io.clone(), None);

        append_single_table_op_tx(&mut log, &io, (-2).into(), 1, 10, false, false, "a");
        let before = (
            log.offset,
            log.running_crc,
            log.header.as_ref().unwrap().salt,
        );

        file.fail_on_issue
            .store(true, std::sync::atomic::Ordering::SeqCst);
        assert!(log.truncate(u64::MAX).is_err());
        assert_eq!(
            (
                log.offset,
                log.running_crc,
                log.header.as_ref().unwrap().salt
            ),
            before
        );

        append_single_table_op_tx(&mut log, &io, (-2).into(), 2, 20, false, false, "b");
        assert_eq!(log.offset, inner.size().unwrap());
        assert_eq!(commit_timestamps(inner, &io), vec![10, 20]);
    }

    #[cfg(feature = "conn_raw_api")]
    #[test]
    fn test_portable_extension_block_precedes_recovery_payload() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let file = io
            .open_file(
                "portable-extension-before-payload.db-log",
                OpenFlags::Create,
                false,
            )
            .unwrap();
        let mut log = LogicalLog::new(file.clone(), io.clone(), None);

        let portable_metadata = crate::alloc::vec![0x1a, 0x00];
        let mut tx = crate::mvcc::database::LogRecord::for_test(
            20,
            &[make_test_row_version((-2).into(), 2, "visible", 20)],
            None,
        );
        tx.portable_changes = portable_metadata.clone();
        let c = log.log_tx(tx).unwrap();
        io.wait_for_completion(c).unwrap();

        let frame = read_file_to_vec(&file);
        let tx_header_start = LOG_HDR_SIZE;
        let body_start = LOG_HDR_SIZE + TX_EXT_HEADER_SIZE;
        assert_eq!(
            u32::from_le_bytes(
                frame[tx_header_start..tx_header_start + 4]
                    .try_into()
                    .unwrap()
            ),
            EXT_FRAME_MAGIC
        );
        let extension_size = u64::from_le_bytes(
            frame[tx_header_start + 24..tx_header_start + 32]
                .try_into()
                .unwrap(),
        ) as usize;
        assert!(extension_size >= EXTENSION_RECORD_HEADER_SIZE);

        let extension_type =
            u16::from_le_bytes(frame[body_start..body_start + 2].try_into().unwrap());
        assert_eq!(extension_type, EXTENSION_TYPE_PORTABLE_CHANGES);
        let extension_payload_len = u32::from_le_bytes(
            frame[body_start + 4..body_start + EXTENSION_RECORD_HEADER_SIZE]
                .try_into()
                .unwrap(),
        ) as usize;
        let extension_payload = &frame[body_start + EXTENSION_RECORD_HEADER_SIZE
            ..body_start + EXTENSION_RECORD_HEADER_SIZE + extension_payload_len];
        assert!(extension_payload.ends_with(&portable_metadata));

        let recovery_start = body_start + extension_size;
        assert_eq!(frame[recovery_start], OP_UPSERT_TABLE);
    }

    #[test]
    fn test_encrypted_chunk_aad_layout_is_pinned() {
        let non_last_aad = build_encrypted_chunk_aad(
            0x0102_0304_0506_0708,
            None,
            0x2122_2324,
            0x3132_3334_3536_3738,
            0x4142_4344,
        );
        assert_eq!(
            non_last_aad,
            [
                0x08, 0x07, 0x06, 0x05, 0x04, 0x03, 0x02, 0x01, // salt
                0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
                0x00, // payload_size omitted for non-final chunk
                0x24, 0x23, 0x22, 0x21, // op_count
                0x38, 0x37, 0x36, 0x35, 0x34, 0x33, 0x32, 0x31, // commit_ts
                0x44, 0x43, 0x42, 0x41, // chunk_index
            ]
        );

        let last_aad = build_encrypted_chunk_aad(
            0x0102_0304_0506_0708,
            Some(0x1112_1314_1516_1718),
            0x2122_2324,
            0x3132_3334_3536_3738,
            0x4142_4344,
        );

        assert_eq!(
            last_aad,
            [
                0x08, 0x07, 0x06, 0x05, 0x04, 0x03, 0x02, 0x01, // salt
                0x18, 0x17, 0x16, 0x15, 0x14, 0x13, 0x12,
                0x11, // payload_size (final chunk only)
                0x24, 0x23, 0x22, 0x21, // op_count
                0x38, 0x37, 0x36, 0x35, 0x34, 0x33, 0x32, 0x31, // commit_ts
                0x44, 0x43, 0x42, 0x41, // chunk_index
            ]
        );
    }

    #[test]
    fn test_encrypted_log_aes128_chunk_layout_assumptions_are_pinned() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let enc_ctx = test_enc_ctx();

        assert_eq!(
            enc_ctx.cipher_mode(),
            crate::storage::encryption::CipherMode::Aes128Gcm
        );
        assert_eq!(enc_ctx.tag_size(), 16);
        assert_eq!(enc_ctx.nonce_size(), 12);

        for (payload_size, expected_chunk_ranges, expected_file_size) in [
            (
                32_767usize,
                std::iter::once(0..32_795).collect::<Vec<_>>(),
                32_883usize,
            ),
            (
                32_768usize,
                std::iter::once(0..32_796).collect::<Vec<_>>(),
                32_884usize,
            ),
            (32_769usize, vec![0..32_796, 32_796..32_825], 32_913usize),
            (65_536usize, vec![0..32_796, 32_796..65_592], 65_680usize),
            (
                65_537usize,
                vec![0..32_796, 32_796..65_592, 65_592..65_621],
                65_709usize,
            ),
        ] {
            let text_len = text_len_for_single_upsert_table_op_size(payload_size);
            let value = "p".repeat(text_len);
            let tx = crate::mvcc::database::LogRecord::for_test(
                100,
                &[make_test_row_version((-2).into(), 1, &value, 100)],
                None,
            );
            let file = write_single_encrypted_tx(
                &io,
                &format!("enc-layout-pinned-{payload_size}.db-log"),
                &enc_ctx,
                tx,
            );

            let frame_bytes = read_file_to_vec(&file);
            let actual_payload_size = u64::from_le_bytes(
                frame_bytes[LOG_HDR_SIZE + 4..LOG_HDR_SIZE + 12]
                    .try_into()
                    .unwrap(),
            ) as usize;
            assert_eq!(actual_payload_size, payload_size);
            assert_eq!(file.size().unwrap() as usize, expected_file_size);
            assert_eq!(
                encrypted_chunk_ranges(payload_size, 16, 12),
                expected_chunk_ranges
            );
        }
    }

    // Verifies the final chunk authenticates payload_size: tampering the TX header's
    // payload_size field must still reject the encrypted frame.
    #[test]
    fn test_encrypted_log_payload_size_tamper_rejected() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let file = io
            .open_file("enc-payload-size-tamper.db-log", OpenFlags::Create, false)
            .unwrap();
        let enc_ctx = test_enc_ctx();
        let table_id: MVTableId = (-2).into();
        let text_len =
            text_len_for_single_upsert_table_op_size(2 * ENCRYPTED_PAYLOAD_CHUNK_SIZE + 257);
        let value = "s".repeat(text_len);

        let mut log = LogicalLog::new(file.clone(), io.clone(), Some(enc_ctx.clone()));
        let tx = crate::mvcc::database::LogRecord::for_test(
            444,
            &[make_test_row_version(table_id, 1, &value, 444)],
            None,
        );
        append_encrypted_tx(&mut log, &io, tx);

        let frame_bytes = read_file_to_vec(&file);
        let payload_size = u64::from_le_bytes(
            frame_bytes[LOG_HDR_SIZE + 4..LOG_HDR_SIZE + 12]
                .try_into()
                .unwrap(),
        );
        let bad_payload_size = Arc::new(Buffer::new((payload_size + 1).to_le_bytes().to_vec()));
        let c = Completion::new_write(|_| {});
        io.wait_for_completion(
            file.pwrite((LOG_HDR_SIZE + 4) as u64, bad_payload_size, c)
                .unwrap(),
        )
        .unwrap();

        let mut reader = StreamingLogicalLogReader::new(file, Some(enc_ctx));
        reader.read_header(&io).unwrap();
        // An overstated size can look incomplete when checksum validation runs first.
        assert!(matches!(
            io.block(|| reader.parse_next_transaction()).unwrap(),
            ParseResult::InvalidFrame | ParseResult::Eof
        ));
    }

    #[test]
    fn test_encrypted_log_chunk_layout_boundaries() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let enc_ctx = test_enc_ctx();
        let tag_size = enc_ctx.tag_size();
        let nonce_size = enc_ctx.nonce_size();

        for target_op_size in [
            ENCRYPTED_PAYLOAD_CHUNK_SIZE - 1,
            ENCRYPTED_PAYLOAD_CHUNK_SIZE,
            ENCRYPTED_PAYLOAD_CHUNK_SIZE + 1,
            2 * ENCRYPTED_PAYLOAD_CHUNK_SIZE,
            2 * ENCRYPTED_PAYLOAD_CHUNK_SIZE + 1,
        ] {
            let text_len = text_len_for_single_upsert_table_op_size(target_op_size);
            let value = "x".repeat(text_len);
            let row_version = make_test_row_version((-2).into(), 1, &value, 100);
            let expected_record_bytes = row_version.1.payload(&row_version.0).to_vec();
            let tx = crate::mvcc::database::LogRecord::for_test(100, &[row_version], None);
            let file = write_single_encrypted_tx(
                &io,
                &format!("enc-layout-{target_op_size}.db-log"),
                &enc_ctx,
                tx,
            );

            let frame_hdr = read_file_to_vec(&file);
            let payload_size = u64::from_le_bytes(
                frame_hdr[LOG_HDR_SIZE + 4..LOG_HDR_SIZE + 12]
                    .try_into()
                    .unwrap(),
            ) as usize;
            assert_eq!(payload_size, target_op_size);

            let file_size = file.size().unwrap() as usize;
            let encrypted_blob_size = file_size - LOG_HDR_SIZE - TX_HEADER_SIZE - TX_TRAILER_SIZE;
            let expected_blob_size = encrypted_payload_blob_size(
                payload_size,
                ENCRYPTED_PAYLOAD_CHUNK_SIZE,
                tag_size,
                nonce_size,
            )
            .unwrap();
            assert_eq!(encrypted_blob_size, expected_blob_size);

            let ops = parse_only_encrypted_tx_ops(file, &io, &enc_ctx);
            assert_eq!(ops.len(), 1);
            assert_upsert_table_op(&ops[0], (-2).into(), 1, &expected_record_bytes, 100);
        }
    }

    #[test]
    fn test_encrypted_log_single_op_crosses_chunk_boundary() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let enc_ctx = test_enc_ctx();
        let target_op_size = ENCRYPTED_PAYLOAD_CHUNK_SIZE + 257;
        let text_len = text_len_for_single_upsert_table_op_size(target_op_size);
        let value = "x".repeat(text_len);
        let row_version = make_test_row_version((-2).into(), 1, &value, 100);
        let expected_record_bytes = row_version.1.payload(&row_version.0).to_vec();

        let tx = crate::mvcc::database::LogRecord::for_test(100, &[row_version], None);
        let file = write_single_encrypted_tx(&io, "enc-cross-boundary.db-log", &enc_ctx, tx);
        let ops = parse_only_encrypted_tx_ops(file, &io, &enc_ctx);
        assert_eq!(ops.len(), 1);
        assert_upsert_table_op(&ops[0], (-2).into(), 1, &expected_record_bytes, 100);
    }

    // Verifies the reader can reconstruct a payload_len varint that is split across
    // two encrypted chunks, without changing either row payload.
    #[test]
    fn test_encrypted_log_varint_crosses_chunk_boundary() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let file = io
            .open_file("enc-varint-boundary.db-log", OpenFlags::Create, false)
            .unwrap();
        let enc_ctx = test_enc_ctx();
        // Keep the first op 7 bytes short of a full chunk so the second op begins with:
        // 6-byte op prelude (tag + flags + table_id) and then 1 byte of payload_len varint.
        // That places the chunk boundary immediately after the first varint byte.
        let filler_len = text_len_for_single_upsert_table_op_size(ENCRYPTED_PAYLOAD_CHUNK_SIZE - 7);
        let filler_value = "a".repeat(filler_len);
        let second_value = "b".repeat(200);
        let filler = make_test_row_version((-2).into(), 1, &filler_value, 100);
        let second = make_test_row_version((-2).into(), 2, &second_value, 100);
        let expected_filler_record_bytes = filler.1.payload(&filler.0).to_vec();
        let expected_second_record_bytes = second.1.payload(&second.0).to_vec();

        let mut filler_buf = Vec::new();
        LogSerializer::new(&mut filler_buf)
            .serialize_op_entry(&filler.0, &filler.1, None)
            .unwrap();
        assert_eq!(filler_buf.len(), ENCRYPTED_PAYLOAD_CHUNK_SIZE - 7);

        let mut second_buf = Vec::new();
        LogSerializer::new(&mut second_buf)
            .serialize_op_entry(&second.0, &second.1, None)
            .unwrap();
        // Table ops begin with a fixed 6-byte prelude:
        // 1 byte op tag + 1 byte flags + 4 bytes table_id.
        // The payload_len varint begins immediately after that prefix.
        let (_, varint_bytes) = read_varint_partial(&second_buf[6..]).unwrap().unwrap();
        assert!(
            varint_bytes >= 2,
            "second op payload_len must use a multi-byte varint so the chunk boundary can split it"
        );
        // filler_buf.len() consumes the prefix of the chunk, then the second op contributes:
        // 6 bytes of fixed prelude + exactly 1 byte of payload_len varint before the boundary.
        // That forces the remaining varint bytes into the next encrypted chunk.
        assert_eq!(
            filler_buf.len() + 6 + 1,
            ENCRYPTED_PAYLOAD_CHUNK_SIZE,
            "chunk boundary should fall after the first payload_len varint byte"
        );

        let tx = crate::mvcc::database::LogRecord::for_test(100, &[filler, second], None);
        write_first_encrypted_tx(file.clone(), &io, &enc_ctx, tx);
        let ops = parse_only_encrypted_tx_ops(file, &io, &enc_ctx);
        assert_eq!(ops.len(), 2);
        assert_upsert_table_op(&ops[0], (-2).into(), 1, &expected_filler_record_bytes, 100);
        assert_upsert_table_op(&ops[1], (-2).into(), 2, &expected_second_record_bytes, 100);
    }

    // Verifies a transaction header update still round-trips when the OP_UPDATE_HEADER
    // entry itself is split across an encrypted chunk boundary.
    #[test]
    fn test_encrypted_log_header_op_crosses_chunk_boundary() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let file = io
            .open_file("enc-header-boundary.db-log", OpenFlags::Create, false)
            .unwrap();
        let enc_ctx = test_enc_ctx();
        let mut header_buf = Vec::new();
        let mut header = DatabaseHeader::default();
        header.database_size = 123.into();
        header.schema_cookie = 456.into();
        LogSerializer::new(&mut header_buf)
            .serialize_header_entry(&header)
            .unwrap();

        let filler_payload_size = ENCRYPTED_PAYLOAD_CHUNK_SIZE - (header_buf.len() - 1);
        let filler_len = text_len_for_single_upsert_table_op_size(filler_payload_size);
        let filler_value = "h".repeat(filler_len);
        let filler = make_test_row_version((-2).into(), 1, &filler_value, 100);
        let expected_filler_record_bytes = filler.1.payload(&filler.0).to_vec();

        let mut filler_buf = Vec::new();
        LogSerializer::new(&mut filler_buf)
            .serialize_op_entry(&filler.0, &filler.1, None)
            .unwrap();
        assert_eq!(filler_buf.len(), filler_payload_size);
        assert_eq!(
            filler_buf.len() + header_buf.len() - 1,
            ENCRYPTED_PAYLOAD_CHUNK_SIZE,
            "chunk boundary should split the header op after its first byte"
        );

        let tx = crate::mvcc::database::LogRecord::for_test(100, &[filler], Some(header));
        write_first_encrypted_tx(file.clone(), &io, &enc_ctx, tx);
        let ops = parse_only_encrypted_tx_ops(file, &io, &enc_ctx);
        assert_eq!(ops.len(), 2);
        assert_upsert_table_op(&ops[0], (-2).into(), 1, &expected_filler_record_bytes, 100);
        assert_update_header_op(&ops[1], &header, 100);
    }

    // Verifies the chunked reader can walk a long sequence of table upserts whose
    // boundaries land both between ops and in the middle of serialized row payloads.
    #[test]
    fn test_encrypted_log_many_ops_cross_chunk_boundaries() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let file = io
            .open_file("enc-many-ops.db-log", OpenFlags::Create, false)
            .unwrap();
        let enc_ctx = test_enc_ctx();
        let table_id: MVTableId = (-2).into();

        let row_versions = (0..96)
            .map(|rowid| {
                let value = format!("row-{rowid}-{}", "x".repeat(900));
                make_test_row_version(table_id, rowid + 1, &value, 200)
            })
            .collect::<Vec<_>>();
        let expected_record_bytes = row_versions
            .iter()
            .map(|(row_id, row_version)| row_version.payload(row_id).to_vec())
            .collect::<Vec<_>>();
        let tx = crate::mvcc::database::LogRecord::for_test(200, &row_versions, None);
        write_first_encrypted_tx(file.clone(), &io, &enc_ctx, tx);
        let ops = parse_only_encrypted_tx_ops(file, &io, &enc_ctx);
        assert_eq!(ops.len(), 96);
        for (idx, op) in ops.iter().enumerate() {
            assert_upsert_table_op(
                op,
                table_id,
                (idx + 1) as i64,
                &expected_record_bytes[idx],
                200,
            );
        }
    }

    // Verifies a large index-key payload is chunked, decrypted, and parsed back as an
    // UpsertIndex op without changing the serialized key bytes.
    #[test]
    fn test_encrypted_log_upsert_index_crosses_chunk_boundary() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let enc_ctx = test_enc_ctx();
        let index_id: MVTableId = (-3).into();
        let value = "i".repeat(ENCRYPTED_PAYLOAD_CHUNK_SIZE * 2);
        let row_version = make_test_index_row_version(index_id, 42, &value, 250);
        let expected_payload = row_version.1.payload(&row_version.0).to_vec();

        let tx = crate::mvcc::database::LogRecord::for_test(250, &[row_version], None);
        let file = write_single_encrypted_tx(&io, "enc-index-boundary.db-log", &enc_ctx, tx);

        let frame_bytes = read_file_to_vec(&file);
        let payload_size = u64::from_le_bytes(
            frame_bytes[LOG_HDR_SIZE + 4..LOG_HDR_SIZE + 12]
                .try_into()
                .unwrap(),
        ) as usize;
        assert!(
            payload_size > ENCRYPTED_PAYLOAD_CHUNK_SIZE,
            "index payload should span multiple encrypted chunks"
        );

        let ops = parse_only_encrypted_tx_ops(file, &io, &enc_ctx);
        assert_eq!(ops.len(), 1);
        assert_upsert_index_op(&ops[0], index_id, &expected_payload, 250);
    }

    // Verifies CRC chaining across multiple encrypted frames while still preserving the
    // exact row payload bytes in every successfully parsed frame.
    #[test]
    fn test_encrypted_log_multiple_frames_crc_chain() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let file = io
            .open_file("enc-multi.db-log", OpenFlags::Create, false)
            .unwrap();
        let table_id: MVTableId = (-2).into();
        let enc_ctx = test_enc_ctx();
        let expected_record_bytes = (0..5u64)
            .map(|i| generate_simple_string_row(table_id, i as i64, &format!("val_{i}")))
            .map(|row| row.payload().to_vec())
            .collect::<Vec<_>>();

        let mut log = LogicalLog::new(file.clone(), io.clone(), Some(enc_ctx.clone()));
        for i in 0..5u64 {
            let tx = crate::mvcc::database::LogRecord::for_test(
                100 + i,
                &[make_test_row_version(
                    table_id,
                    i as i64,
                    &format!("val_{i}"),
                    100 + i,
                )],
                None,
            );
            append_encrypted_tx(&mut log, &io, tx);
        }

        let mut reader = StreamingLogicalLogReader::new(file, Some(enc_ctx));
        reader.read_header(&io).unwrap();

        for i in 0..5u64 {
            let ops = match io.block(|| reader.parse_next_transaction()).unwrap() {
                ParseResult::Frame(frame) => frame.ops,
                other => panic!("frame {i}: expected Ops, got {other:?}"),
            };
            assert_eq!(ops.len(), 1, "frame {i}");
            assert_upsert_table_op(
                &ops[0],
                table_id,
                i as i64,
                &expected_record_bytes[i as usize],
                100 + i,
            );
        }

        assert!(matches!(
            io.block(|| reader.parse_next_transaction()).unwrap(),
            ParseResult::Eof
        ));
    }

    /// AEAD integrity: wrong key and tampered ciphertext must both be rejected.
    #[test]
    fn test_encrypted_log_integrity_rejection() {
        init_tracing();
        let table_id: MVTableId = (-2).into();
        let enc_ctx = test_enc_ctx();

        // ── Wrong key ──
        {
            let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
            let file = io
                .open_file("enc-wrongkey.db-log", OpenFlags::Create, false)
                .unwrap();

            let mut log = LogicalLog::new(file.clone(), io.clone(), Some(enc_ctx.clone()));
            let tx = crate::mvcc::database::LogRecord::for_test(
                100,
                &[make_test_row_version(table_id, 1, "secret", 100)],
                None,
            );
            append_encrypted_tx(&mut log, &io, tx);

            let mut reader = StreamingLogicalLogReader::new(file, Some(wrong_key_enc_ctx()));
            reader.read_header(&io).unwrap();

            let error = io.block(|| reader.parse_next_transaction()).unwrap_err();
            assert!(error.to_string().contains("decryption failed"), "{error}");
        }

        // ── Tampered TX header (commit_ts) ──
        // commit_ts is part of the AAD, so flipping a byte in it causes AEAD
        // decryption to fail even though the ciphertext itself is untouched.
        {
            let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
            let file = io
                .open_file("enc-hdr-tamper.db-log", OpenFlags::Create, false)
                .unwrap();

            let mut log = LogicalLog::new(file.clone(), io.clone(), Some(enc_ctx.clone()));
            let tx = crate::mvcc::database::LogRecord::for_test(
                100,
                &[make_test_row_version(table_id, 1, "hdr_tamper", 100)],
                None,
            );
            append_encrypted_tx(&mut log, &io, tx);

            // Flip a byte in the commit_ts field (TX header offset 16..24, file offset = LOG_HDR + 16).
            let corrupt_offset = (LOG_HDR_SIZE + 16) as u64;
            let byte_buf = Arc::new(Buffer::new(vec![0xFF]));
            let c = Completion::new_write(move |_| {});
            io.wait_for_completion(file.pwrite(corrupt_offset, byte_buf, c).unwrap())
                .unwrap();

            let mut reader = StreamingLogicalLogReader::new(file, Some(enc_ctx.clone()));
            reader.read_header(&io).unwrap();

            match io.block(|| reader.parse_next_transaction()).unwrap() {
                ParseResult::InvalidFrame => {}
                other => panic!("expected InvalidFrame after TX header tamper, got {other:?}"),
            }
        }

        // ── Tampered ciphertext ──
        {
            let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
            let file = io
                .open_file("enc-tamper.db-log", OpenFlags::Create, false)
                .unwrap();

            let mut log = LogicalLog::new(file.clone(), io.clone(), Some(enc_ctx.clone()));
            let tx = crate::mvcc::database::LogRecord::for_test(
                100,
                &[make_test_row_version(table_id, 1, "tamper_me", 100)],
                None,
            );
            append_encrypted_tx(&mut log, &io, tx);

            // Tamper a 16-byte window in the ciphertext (after log header
            // + TX header). A single-byte overwrite with 0xFF can be a no-op
            // when the cipher output at that offset already equals 0xFF
            // (~1/256 per run); tampering a 16-byte run with a fixed
            // alternating pattern makes the no-op probability 1/256^16,
            // which is effectively never.
            let corrupt_offset = (LOG_HDR_SIZE + TX_HEADER_SIZE + 1) as u64;
            let pattern: Vec<u8> = (0..16)
                .map(|i| if i & 1 == 0 { 0x00 } else { 0xFF })
                .collect();
            let byte_buf = Arc::new(Buffer::new(pattern));
            let c = Completion::new_write(move |_| {});
            io.wait_for_completion(file.pwrite(corrupt_offset, byte_buf, c).unwrap())
                .unwrap();

            let mut reader = StreamingLogicalLogReader::new(file, Some(enc_ctx));
            reader.read_header(&io).unwrap();

            match io.block(|| reader.parse_next_transaction()).unwrap() {
                ParseResult::InvalidFrame => {}
                other => panic!("expected InvalidFrame after ciphertext tamper, got {other:?}"),
            }
        }
    }

    // Verifies a torn final frame is ignored while the last fully written prefix frame
    // still decrypts to the exact bytes that were committed before the tear.
    #[test]
    fn test_encrypted_log_torn_tail_rejected() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let file = open_test_file(&io, "enc-torn.db-log");
        let table_id: MVTableId = (-2).into();
        let enc_ctx = test_enc_ctx();
        let first_row_version = make_test_row_version(table_id, 0, "data", 100);
        let expected_first_record_bytes =
            first_row_version.1.payload(&first_row_version.0).to_vec();

        // Write 2 frames.
        let mut log = LogicalLog::new(file.clone(), io.clone(), Some(enc_ctx.clone()));
        let first_tx = crate::mvcc::database::LogRecord::for_test(100, &[first_row_version], None);
        append_encrypted_tx(&mut log, &io, first_tx);
        let second_tx = crate::mvcc::database::LogRecord::for_test(
            101,
            &[make_test_row_version(table_id, 1, "data", 101)],
            None,
        );
        append_encrypted_tx(&mut log, &io, second_tx);

        // Truncate mid-way through the second frame.
        let file_size = file.size().unwrap();
        let truncate_at = file_size - 5; // remove last 5 bytes
        let c = Completion::new_trunc(|_| {});
        io.wait_for_completion(file.truncate(truncate_at, c).unwrap())
            .unwrap();

        let mut reader = StreamingLogicalLogReader::new(file, Some(enc_ctx));
        reader.read_header(&io).unwrap();

        // First frame should parse fine.
        match io.block(|| reader.parse_next_transaction()).unwrap() {
            ParseResult::Frame(frame) => {
                let ops = frame.ops;
                assert_eq!(ops.len(), 1);
                assert_upsert_table_op(&ops[0], (-2).into(), 0, &expected_first_record_bytes, 100);
            }
            other => panic!("expected Ops for frame 1, got {other:?}"),
        }

        // Second frame is torn — should be EOF.
        match io.block(|| reader.parse_next_transaction()).unwrap() {
            ParseResult::Eof => {}
            other => panic!("expected Eof for torn frame 2, got {other:?}"),
        }
    }

    // Verifies chunk-level tampering is rejected: any corruption, reorder, drop, or
    // duplicate in the encrypted chunk stream must fail closed instead of replaying data.
    #[test]
    fn test_encrypted_log_chunk_integrity_rejection() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let enc_ctx = test_enc_ctx();
        let text_len =
            text_len_for_single_upsert_table_op_size(2 * ENCRYPTED_PAYLOAD_CHUNK_SIZE + 257);
        let value = "z".repeat(text_len);

        let base_file = open_test_file(&io, "enc-chunk-integrity-base.db-log");
        let row_version = make_test_row_version((-2).into(), 1, &value, 333);
        let expected_record_bytes = row_version.1.payload(&row_version.0).to_vec();
        let tx = crate::mvcc::database::LogRecord::for_test(333, &[row_version], None);
        write_first_encrypted_tx(base_file.clone(), &io, &enc_ctx, tx);
        let base_ops = parse_only_encrypted_tx_ops(base_file.clone(), &io, &enc_ctx);
        assert_eq!(base_ops.len(), 1);
        assert_upsert_table_op(&base_ops[0], (-2).into(), 1, &expected_record_bytes, 333);

        let base_bytes = read_file_to_vec(&base_file);
        let payload_size = u64::from_le_bytes(
            base_bytes[LOG_HDR_SIZE + 4..LOG_HDR_SIZE + 12]
                .try_into()
                .unwrap(),
        ) as usize;
        let chunk_ranges =
            encrypted_chunk_ranges(payload_size, enc_ctx.tag_size(), enc_ctx.nonce_size());
        assert!(
            chunk_ranges.len() >= 3,
            "expected at least 3 encrypted chunks for corruption coverage"
        );
        let frame_payload_start = LOG_HDR_SIZE + TX_HEADER_SIZE;
        let full_chunk_plaintext_len =
            encrypted_chunk_plaintext_len(payload_size, 1, ENCRYPTED_PAYLOAD_CHUNK_SIZE).unwrap();

        let mut cases: Vec<(&str, Vec<u8>, bool)> = Vec::new();

        // Corrupt ciphertext in chunk 2.
        {
            let mut bytes = base_bytes.clone();
            let offset = frame_payload_start + chunk_ranges[1].start + 1;
            bytes[offset] ^= 0xFF;
            cases.push(("ciphertext", bytes, false));
        }

        // Corrupt tag in chunk 2.
        {
            let mut bytes = base_bytes.clone();
            let offset = frame_payload_start + chunk_ranges[1].start + full_chunk_plaintext_len + 1;
            bytes[offset] ^= 0xFF;
            cases.push(("tag", bytes, false));
        }

        // Corrupt nonce in chunk 2.
        {
            let mut bytes = base_bytes.clone();
            let offset = frame_payload_start
                + chunk_ranges[1].start
                + full_chunk_plaintext_len
                + enc_ctx.tag_size();
            bytes[offset] ^= 0xFF;
            cases.push(("nonce", bytes, false));
        }

        // Reorder the first two full-size chunks.
        {
            let mut bytes = base_bytes.clone();
            let first = chunk_ranges[0].clone();
            let second = chunk_ranges[1].clone();
            let first_bytes =
                bytes[frame_payload_start + first.start..frame_payload_start + first.end].to_vec();
            let second_bytes = bytes
                [frame_payload_start + second.start..frame_payload_start + second.end]
                .to_vec();
            bytes[frame_payload_start + first.start..frame_payload_start + first.end]
                .copy_from_slice(&second_bytes);
            bytes[frame_payload_start + second.start..frame_payload_start + second.end]
                .copy_from_slice(&first_bytes);
            cases.push(("reorder", bytes, false));
        }

        // Drop the middle chunk entirely.
        {
            let mut bytes = base_bytes.clone();
            let second = chunk_ranges[1].clone();
            bytes.drain(frame_payload_start + second.start..frame_payload_start + second.end);
            cases.push(("drop", bytes, true));
        }

        // Duplicate chunk 1 over chunk 2.
        {
            let mut bytes = base_bytes;
            let first = chunk_ranges[0].clone();
            let second = chunk_ranges[1].clone();
            let first_bytes =
                bytes[frame_payload_start + first.start..frame_payload_start + first.end].to_vec();
            bytes[frame_payload_start + second.start..frame_payload_start + second.end]
                .copy_from_slice(&first_bytes);
            cases.push(("duplicate", bytes, false));
        }

        for (label, bytes, allow_eof) in cases {
            let file = io
                .open_file(
                    &format!("enc-chunk-integrity-{label}.db-log"),
                    OpenFlags::Create,
                    false,
                )
                .unwrap();
            overwrite_file_bytes(file.clone(), &io, &bytes);
            if allow_eof {
                let mut reader = StreamingLogicalLogReader::new(file, Some(enc_ctx.clone()));
                reader.read_header(&io).unwrap();
                match io.block(|| reader.parse_next_transaction()).unwrap() {
                    ParseResult::InvalidFrame | ParseResult::Eof => {}
                    other => panic!("expected rejection for {label}, got {other:?}"),
                }
            } else {
                assert_single_frame_invalid(file, &io, enc_ctx.clone());
            }
        }
    }

    // Verifies a torn multi-chunk tail is ignored without losing the last fully written
    // prefix frame that appears before the truncation point.
    #[test]
    fn test_encrypted_log_chunk_torn_tail_rejected() {
        init_tracing();
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let file = io
            .open_file("enc-chunk-torn-tail.db-log", OpenFlags::Create, false)
            .unwrap();
        let enc_ctx = test_enc_ctx();
        let table_id: MVTableId = (-2).into();
        let text_len =
            text_len_for_single_upsert_table_op_size(2 * ENCRYPTED_PAYLOAD_CHUNK_SIZE + 257);
        let value = "q".repeat(text_len);

        let mut log = LogicalLog::new(file.clone(), io.clone(), Some(enc_ctx.clone()));
        let first_row_version = make_test_row_version(table_id, 1, "prefix", 500);
        let expected_prefix_record_bytes =
            first_row_version.1.payload(&first_row_version.0).to_vec();
        let first_tx = crate::mvcc::database::LogRecord::for_test(500, &[first_row_version], None);
        let c = log.log_tx(first_tx).unwrap();
        io.wait_for_completion(c).unwrap();
        let second_frame_start = log.offset as usize;

        let second_tx = crate::mvcc::database::LogRecord::for_test(
            600,
            &[make_test_row_version(table_id, 2, &value, 600)],
            None,
        );
        let c = log.log_tx(second_tx).unwrap();
        io.wait_for_completion(c).unwrap();

        let base_bytes = read_file_to_vec(&file);
        let second_payload_size = u64::from_le_bytes(
            base_bytes[second_frame_start + 4..second_frame_start + 12]
                .try_into()
                .unwrap(),
        ) as usize;
        let chunk_ranges = encrypted_chunk_ranges(
            second_payload_size,
            enc_ctx.tag_size(),
            enc_ctx.nonce_size(),
        );
        assert!(chunk_ranges.len() >= 3);
        let second_payload_start = second_frame_start + TX_HEADER_SIZE;
        let second_chunk_plaintext_len =
            encrypted_chunk_plaintext_len(second_payload_size, 1, ENCRYPTED_PAYLOAD_CHUNK_SIZE)
                .unwrap();
        let second_chunk = chunk_ranges[1].clone();
        let last_chunk = chunk_ranges.last().unwrap().clone();
        let second_frame_end = base_bytes.len();

        let cuts = [
            second_payload_start + second_chunk.start + 17,
            second_payload_start
                + second_chunk.start
                + second_chunk_plaintext_len
                + enc_ctx.tag_size(),
            second_payload_start + second_chunk.end,
            second_frame_end - TX_TRAILER_SIZE + 3,
        ];

        for (idx, cut) in cuts.into_iter().enumerate() {
            let file = io
                .open_file(
                    &format!("enc-chunk-torn-tail-{idx}.db-log"),
                    OpenFlags::Create,
                    false,
                )
                .unwrap();
            overwrite_file_bytes(file.clone(), &io, &base_bytes[..cut]);

            let mut reader = StreamingLogicalLogReader::new(file, Some(enc_ctx.clone()));
            reader.read_header(&io).unwrap();
            match io.block(|| reader.parse_next_transaction()).unwrap() {
                ParseResult::Frame(frame) => {
                    let ops = frame.ops;
                    assert_eq!(ops.len(), 1);
                    assert_upsert_table_op(
                        &ops[0],
                        (-2).into(),
                        1,
                        &expected_prefix_record_bytes,
                        500,
                    );
                }
                other => panic!("expected prefix frame to survive, got {other:?}"),
            }
            match io.block(|| reader.parse_next_transaction()).unwrap() {
                ParseResult::Eof => {}
                other => panic!("expected Eof for torn multi-chunk frame, got {other:?}"),
            }
        }

        // Keep the last chunk variable used so the compiler notices if the range math changes.
        assert!(last_chunk.end > last_chunk.start);
    }

    /// A log file whose size cannot be read.
    struct NoSizeFile;

    impl crate::File for NoSizeFile {
        fn lock_file(&self, _exclusive: bool) -> crate::Result<()> {
            Ok(())
        }
        fn unlock_file(&self) -> crate::Result<()> {
            Ok(())
        }
        fn pread(&self, _pos: u64, _c: Completion) -> crate::Result<Completion> {
            unimplemented!("NoSizeFile has no bytes")
        }
        fn pwrite(
            &self,
            _pos: u64,
            _buffer: Arc<Buffer>,
            _c: Completion,
        ) -> crate::Result<Completion> {
            unimplemented!("NoSizeFile is read-only")
        }
        fn sync(
            &self,
            _c: Completion,
            _sync_type: crate::io::FileSyncType,
        ) -> crate::Result<Completion> {
            unimplemented!("NoSizeFile is read-only")
        }
        fn size(&self) -> crate::Result<u64> {
            Err(crate::LimboError::InternalError("no file size".to_string()))
        }
        fn truncate(&self, _len: u64, _c: Completion) -> crate::Result<Completion> {
            unimplemented!("NoSizeFile is read-only")
        }
    }

    #[test]
    fn reader_returns_the_error_of_the_file_size() {
        let io: Arc<dyn crate::IO> = Arc::new(MemoryIO::new());
        let mut reader = StreamingLogicalLogReader::new(Arc::new(NoSizeFile), None);
        assert!(reader.try_read_header(&io).is_err());
    }
}
