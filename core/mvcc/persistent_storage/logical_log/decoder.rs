//! The decoder of the logical log. It does no IO.
//!
//! [`LogDecoder`] has all the rules of the read path: the log header, the
//! frame layout, the chained CRC, decryption and the torn-tail rules. It does
//! not know about files or completions. Its caller reads the log and gives
//! the bytes to the decoder:
//!
//! 1. Call `header_request` with the size of the log. Read the bytes that it
//!    asks for and give them to `read_log_header`.
//! 2. Call `next_frame`. When it returns [`Decode::NeedData`], read the bytes
//!    of the request, give them to `feed`, and call `next_frame` again.
//!
//! Thus a test can decode a log from memory in any split of the bytes, and
//! the same decoder can run on any IO backend.

use crate::storage::encryption::EncryptionContext;
use crate::storage::sqlite3_ondisk::{read_varint, DatabaseHeader};
use crate::turso_assert;
use crate::{
    mvcc::database::{MVTableId, RowID, RowKey},
    LimboError, Result,
};
use turso_macros::spec;

use super::{
    build_encrypted_chunk_aad, decode_delete_portable_extension, derive_initial_crc,
    encrypted_chunk_blob_size, encrypted_chunk_plaintext_len, encrypted_payload_chunk_count,
    find_extension_payload, parse_ops_from_plaintext, valid_extension_header, HeaderReadResult,
    LogHeader, ParseResult, ParsedFrame, ParsedOp, END_MAGIC, EXTENSION_TYPE_PORTABLE_CHANGES,
    EXT_FRAME_MAGIC, FRAME_MAGIC, LOG_HDR_SIZE, LOG_VERSION_V2, OP_ALLOWED_FLAGS, OP_DELETE_INDEX,
    OP_DELETE_TABLE, OP_FLAG_BTREE_RESIDENT, OP_FLAG_PORTABLE_EXTENSION, OP_UPDATE_HEADER,
    OP_UPSERT_INDEX, OP_UPSERT_TABLE, TX_EXT_HEADER_SIZE, TX_HEADER_SIZE, TX_MIN_FRAME_SIZE,
    TX_TRAILER_SIZE,
};

/// A range of the log that the decoder needs. The caller reads the range and
/// gives the bytes to [`LogDecoder::feed`]. A read can return fewer bytes
/// than `len`; the decoder then asks for the remaining bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ReadRequest {
    /// Offset of the first byte in the log.
    pub(super) offset: u64,
    /// Number of bytes. It is not zero and the range ends at or before the
    /// end of the log.
    pub(super) len: usize,
}

/// The result of one call into the decoder.
#[derive(Debug)]
pub(super) enum Decode<T> {
    /// The call is complete.
    Done(T),
    /// The decoder cannot continue without more bytes of the log. Answer the
    /// request with [`LogDecoder::feed`] and make the same call again.
    NeedData(ReadRequest),
}

/// Errors are boxed, as in [`crate::types::IOResultOr`], to keep the result
/// of each consume call small.
pub(super) type DecodeResult<T> = std::result::Result<Decode<T>, Box<LimboError>>;

/// Gives the value of a decoder call that is complete. Returns the request
/// from the current function when the call needs data.
macro_rules! return_if_need_data {
    ($expr:expr) => {
        match $expr {
            Ok(Decode::Done(v)) => v,
            Ok(Decode::NeedData(request)) => return Ok(Decode::NeedData(request)),
            Err(err) => return Err(err),
        }
    };
}

/// Phase of the in-progress transaction frame parse. Each phase corresponds to a
/// re-entrant unit: the header (atomic), an optional unencrypted extension block,
/// the payload, and the trailer. See [`FrameInProgress`].
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum FramePhase {
    Header,
    ExtensionBlock,
    Payload,
    Trailer,
}

/// Progress carried across requests for data while parsing one transaction frame.
///
/// The decoder stops mid-frame (any `try_consume_*` can need more data). Instead
/// of re-parsing the whole frame from its start on every re-entry (the previous
/// model), we checkpoint at unit boundaries: when a unit (header / extension
/// block / one op / trailer) is fully consumed *and* its bytes are folded into
/// `running_crc`, we record progress here and advance `frame_anchor` to the
/// consume cursor. Re-entry then rewinds only to the latest checkpoint and
/// re-parses just the in-flight unit, so the buffer compacts as units are
/// consumed (memory bounded by the largest single op, not the whole frame) and
/// no unit is parsed more than its own requests for data require.
///
/// `running_crc` is the chained CRC *up to and excluding* the in-flight unit; the
/// in-flight unit folds onto a local copy that is committed back here only at its
/// checkpoint. `frame_start` is captured once at frame open and is the value used
/// for `last_valid_offset` when the frame turns out to be invalid — it must never
/// be recomputed from the (mid-frame) consume cursor.
struct FrameInProgress {
    frame_start: usize,
    phase: FramePhase,
    // Header fields (filled once the Header phase completes):
    payload_size: usize,
    op_count: u32,
    commit_ts: u64,
    extension_size: usize,
    extension_record_count: u32,
    frame_flags: u32,
    // Accumulators carried across op/unit requests for data:
    running_crc: u32,
    parsed_ops: Vec<ParsedOp>,
    portable_changes: Vec<u8>,
    payload_bytes_read: u64,
    op_index: u32,
}

impl FrameInProgress {
    fn new(frame_start: usize) -> Self {
        Self {
            frame_start,
            phase: FramePhase::Header,
            payload_size: 0,
            op_count: 0,
            commit_ts: 0,
            extension_size: 0,
            extension_record_count: 0,
            frame_flags: 0,
            running_crc: 0,
            parsed_ops: Vec::new(),
            portable_changes: Vec::new(),
            payload_bytes_read: 0,
            op_index: 0,
        }
    }
}

/// Parsed transaction-header fields returned by `parse_frame_header`.
struct FrameHeader {
    payload_size: usize,
    op_count: u32,
    commit_ts: u64,
    extension_size: usize,
    extension_record_count: u32,
    frame_flags: u32,
    /// Chained CRC seeded from `self.running_crc` and folded over the header bytes.
    running_crc: u32,
}

/// Outcome of parsing the transaction header (a re-entrant atomic unit).
enum HeaderParseOutcome {
    Ok(FrameHeader),
    Eof,
    Invalid,
}

/// The header bytes of a transaction frame in a stack buffer: the
/// TX_HEADER_SIZE bytes of the base header and, for an extension frame, the
/// extension header that follows them.
struct FrameHeaderBytes {
    buf: [u8; TX_EXT_HEADER_SIZE],
    len: usize,
}

impl FrameHeaderBytes {
    /// The header bytes that were read.
    fn bytes(&self) -> &[u8] {
        &self.buf[..self.len]
    }

    /// Whether the frame has an extension header.
    fn has_extension_header(&self) -> bool {
        self.len == TX_EXT_HEADER_SIZE
    }
}

/// Outcome of reading the header bytes of a transaction frame.
enum FrameHeaderRead {
    Header(FrameHeaderBytes),
    /// The log ends before the end of the header.
    Eof,
    /// The frame magic is not FRAME_MAGIC, or EXT_FRAME_MAGIC where an
    /// extension frame is permitted.
    BadMagic,
}

/// Outcome of parsing a payload phase. Corruption is signalled via
/// `Err(LimboError::Corrupt(..))` and translated to `Invalid` by the caller,
/// mirroring the previous control flow.
enum PayloadOutcome {
    Ok,
    Eof,
}

/// Plaintext + crc32 result to appease clippy for type complexity
type ReadEncryptedResult = Option<(Vec<u8>, u32)>;

/// Metadata shared by every encrypted chunk in the current frame.
struct EncryptedPayloadReadContext {
    payload_size: usize,
    op_count: u32,
    commit_ts: u64,
    salt: u64,
    nonce_size: usize,
    tag_size: usize,
}

/// Result of reading and decrypting one encrypted chunk into `decrypt_scratch`.
/// Authentication failures propagate as errors; malformed lengths return
/// `Err(LimboError::Corrupt(...))`.
enum EncryptedChunkReadResult {
    Ok { running_crc: u32 },
    Eof,
}

/// Decodes the header and the transaction frames of a logical log from bytes
/// that its caller feeds to it. See the module documentation.
pub(super) struct LogDecoder {
    /// Offset in the log of the next byte that `feed` gets.
    pub(super) offset: usize,
    /// Log Header
    pub(super) header: Option<LogHeader>,
    /// Bytes of the log that were fed and are not yet compacted away.
    pub(super) buffer: Vec<u8>,
    /// Position to read from loaded buffer
    buffer_offset: usize,
    /// Buffer index of the latest checkpoint of the transaction frame that is
    /// being parsed. A call that returns `NeedData` stops in the middle of a
    /// unit, and the next call starts again from the top. Thus each parse
    /// entry rewinds `buffer_offset` to this anchor and parses the in-flight
    /// unit again, and the buffer is compacted only up to this anchor.
    frame_anchor: usize,
    /// Size of the log in bytes.
    log_size: usize,
    /// Byte offset of the end of the last fully validated transaction frame. Used during
    /// recovery to set the writer offset so that torn-tail bytes are overwritten on next append.
    last_valid_offset: usize,
    /// Running CRC state for chained checksum validation. Seeded from the header salt;
    /// updated after each successfully validated frame.
    running_crc: u32,
    encryption_ctx: Option<EncryptionContext>,
    /// Plaintext bytes per encrypted payload chunk. Production uses the fixed format constant;
    /// tests may override it.
    encrypted_payload_chunk_size: usize,
    // Reused scratch buffer for decrypted chunk plaintext. Kept on the decoder so encrypted
    // recovery can reuse the allocation across chunks and transaction frames.
    decrypt_scratch: Vec<u8>,
    /// Progress of the transaction frame currently being parsed by
    /// `parse_next_transaction`, carried across requests for data. `None`
    /// between frames. See [`FrameInProgress`].
    frame_in_progress: Option<FrameInProgress>,
    /// True when the last `feed` had no bytes. The log is then shorter than
    /// `log_size`, and the next `read_more_data` reports it.
    fed_no_bytes: bool,
}

impl LogDecoder {
    pub(super) fn new(
        log_size: usize,
        encryption_ctx: Option<EncryptionContext>,
        encrypted_payload_chunk_size: usize,
    ) -> Self {
        let decrypt_scratch = encryption_ctx
            .as_ref()
            .map(|enc_ctx| Vec::with_capacity(encrypted_payload_chunk_size + enc_ctx.tag_size()))
            .unwrap_or_default();
        Self {
            offset: 0,
            header: None,
            buffer: Vec::with_capacity(4096),
            buffer_offset: 0,
            frame_anchor: 0,
            log_size,
            last_valid_offset: 0,
            running_crc: 0,
            encryption_ctx,
            encrypted_payload_chunk_size,
            decrypt_scratch,
            frame_in_progress: None,
            fed_no_bytes: false,
        }
    }

    /// Returns the byte offset just past the last fully validated transaction frame.
    /// After recovery, the log writer should resume from this offset so any torn-tail
    /// bytes beyond it are overwritten by the next append.
    pub(super) fn last_valid_offset(&self) -> usize {
        self.last_valid_offset
    }

    /// Returns the running CRC state after all validated frames. Used during recovery
    /// to hand off the chain state to the writer so it can continue appending.
    pub(super) fn running_crc(&self) -> u32 {
        self.running_crc
    }

    /// Sets the size of the log and returns the range of the log header. The
    /// caller reads all of the range and gives it to `read_log_header`.
    /// Returns None when the log is too short to have a header: no log
    /// exists (first run, or truncated to zero).
    pub(super) fn header_request(&mut self, log_size: usize) -> Option<ReadRequest> {
        self.log_size = log_size;
        (log_size >= LOG_HDR_SIZE).then_some(ReadRequest {
            offset: 0,
            len: LOG_HDR_SIZE,
        })
    }

    /// Validates the log header and, when it is valid, puts the decoder at
    /// the first transaction frame.
    #[spec(requires: header_bytes.len() == LOG_HDR_SIZE)]
    pub(super) fn read_log_header(&mut self, header_bytes: &[u8]) -> Result<HeaderReadResult> {
        // All-zero header means no durable log header yet (pre-fsync crash), not corruption.
        if header_bytes.iter().all(|&b| b == 0) {
            return Ok(HeaderReadResult::NoLog);
        }
        let hdr_len = u16::from_le_bytes([header_bytes[6], header_bytes[7]]) as usize;
        if hdr_len != LOG_HDR_SIZE {
            self.set_invalid_header_state();
            return Ok(HeaderReadResult::Invalid);
        }

        match LogHeader::decode(header_bytes) {
            Ok(header) => {
                self.running_crc = derive_initial_crc(header.salt);
                self.header = Some(header.clone());
                self.offset = hdr_len;
                self.buffer.clear();
                self.buffer_offset = 0;
                self.frame_anchor = 0;
                self.frame_in_progress = None;
                self.last_valid_offset = hdr_len;
                Ok(HeaderReadResult::Valid(header))
            }
            Err(LimboError::Corrupt(_)) => {
                self.set_invalid_header_state();
                Ok(HeaderReadResult::Invalid)
            }
            Err(err) => Err(err),
        }
    }

    fn set_invalid_header_state(&mut self) {
        self.header = None;
        self.offset = LOG_HDR_SIZE;
        self.buffer.clear();
        self.buffer_offset = 0;
        self.frame_anchor = 0;
        self.frame_in_progress = None;
        self.last_valid_offset = LOG_HDR_SIZE;
    }

    /// Gives the decoder the bytes that a read of the last [`ReadRequest`]
    /// returned. `bytes` starts at the offset of the request and is not
    /// longer than the request. It can be shorter. An empty `bytes` means
    /// that the log ends before its size, and the next call reports it.
    #[spec(requires: bytes.len() <= self.log_size.saturating_sub(self.offset))]
    pub(super) fn feed(&mut self, bytes: &[u8]) {
        self.fed_no_bytes = bytes.is_empty();
        self.buffer.extend_from_slice(bytes);
        self.offset += bytes.len();
    }

    /// Reads the next complete transaction frame.
    ///
    /// Recovery needs the whole frame so it can decide which schema snapshot should decode each
    /// index op. Empty parsed frames are skipped, so callers that receive Some(frame) can
    /// rely on `frame` being non-empty.
    #[spec(
        maintains: self.last_valid_offset <= self.log_size.max(LOG_HDR_SIZE),
        ensures: |out| match out {
            Ok(Decode::Done(Some(ops))) => ops
                .first()
                .is_some_and(|first| ops.iter().all(|op| op.commit_ts() == first.commit_ts())),
            _ => true,
        },
    )]
    pub(super) fn next_frame(&mut self) -> DecodeResult<Option<Vec<ParsedOp>>> {
        loop {
            // EOF fast-path, only meaningful when starting a fresh frame.
            // When a frame is in progress we must resume it regardless of
            // how few bytes remain from the latest checkpoint (e.g. only
            // the 8-byte trailer is left), so gate the guard on
            // `frame_in_progress.is_none()`. Rewind to the frame anchor
            // first so a mid-frame `buffer_offset` does not undercount
            // `remaining_bytes()`. `parse_next_transaction` rewinds again
            // (idempotent).
            if self.frame_in_progress.is_none() {
                self.buffer_offset = self.frame_anchor;
                if self.remaining_bytes() < TX_MIN_FRAME_SIZE {
                    return Ok(Decode::Done(None));
                }
            }

            let ops = match return_if_need_data!(self.parse_next_transaction()) {
                ParseResult::Frame(frame) => frame.ops,
                ParseResult::Eof | ParseResult::InvalidFrame => {
                    return Ok(Decode::Done(None));
                }
            };

            if ops.is_empty() {
                continue;
            }
            return Ok(Decode::Done(Some(ops)));
        }
    }

    /// Parse the next transaction frame as a re-entrant phase machine.
    ///
    /// Progress is carried in `self.frame_in_progress` across requests for data. Each
    /// phase (header, optional unencrypted extension block, payload, trailer) is
    /// a re-entrant unit: once fully consumed and folded into the chained CRC it
    /// checkpoints (`advance_checkpoint`), advancing `frame_anchor` to the
    /// consume cursor so `read_more_data` can compact everything before it and a
    /// later request rewinds only to the latest checkpoint. Re-entry rewinds
    /// `buffer_offset` to `frame_anchor` and re-runs just the in-flight unit from
    /// local state. `frame_start` is captured once at frame open (never
    /// recomputed) so an invalid frame reports the correct `last_valid_offset`.
    pub(super) fn parse_next_transaction(&mut self) -> DecodeResult<ParseResult> {
        loop {
            if self.frame_in_progress.is_none() {
                // Start a fresh frame at the current consume cursor.
                self.buffer_offset = self.frame_anchor;
                if self.remaining_bytes() < TX_MIN_FRAME_SIZE {
                    return Ok(Decode::Done(ParseResult::Eof));
                }
                let frame_start = self.offset.saturating_sub(self.bytes_can_read());
                self.frame_in_progress = Some(FrameInProgress::new(frame_start));
            } else {
                // Resume the in-flight frame: rewind the consume cursor to the
                // latest checkpoint and re-run the current phase from there.
                self.buffer_offset = self.frame_anchor;
            }

            let phase = self
                .frame_in_progress
                .as_ref()
                .expect("frame in progress")
                .phase;
            match phase {
                FramePhase::Header => {
                    let header = match return_if_need_data!(self.parse_frame_header()) {
                        HeaderParseOutcome::Ok(header) => header,
                        HeaderParseOutcome::Eof => return self.abort_frame_eof(),
                        HeaderParseOutcome::Invalid => return self.invalidate_frame(),
                    };
                    // Unencrypted frames with an extension block consume it as a
                    // separate phase; encrypted frames carry the extension inside
                    // the encrypted plaintext (handled in the payload phase).
                    let next_phase = if self.encryption_ctx.is_none() && header.extension_size > 0 {
                        FramePhase::ExtensionBlock
                    } else {
                        FramePhase::Payload
                    };
                    {
                        let fip = self.frame_in_progress.as_mut().expect("frame in progress");
                        fip.payload_size = header.payload_size;
                        fip.op_count = header.op_count;
                        fip.commit_ts = header.commit_ts;
                        fip.extension_size = header.extension_size;
                        fip.extension_record_count = header.extension_record_count;
                        fip.frame_flags = header.frame_flags;
                        fip.running_crc = header.running_crc;
                        fip.phase = next_phase;
                    }
                    self.advance_checkpoint();
                }
                FramePhase::ExtensionBlock => {
                    let (extension_size, extension_record_count, running_crc) = {
                        let fip = self.frame_in_progress.as_ref().expect("frame in progress");
                        (
                            fip.extension_size,
                            fip.extension_record_count,
                            fip.running_crc,
                        )
                    };
                    let bytes = match return_if_need_data!(self.try_consume_bytes(extension_size)) {
                        Some(bytes) => bytes,
                        None => return self.abort_frame_eof(),
                    };
                    let running_crc = crc32c::crc32c_append(running_crc, &bytes);
                    let portable_changes = match find_extension_payload(
                        &bytes,
                        extension_record_count,
                        Some(EXTENSION_TYPE_PORTABLE_CHANGES),
                    ) {
                        Ok(payload) => payload,
                        Err(LimboError::Corrupt(msg)) => {
                            tracing::warn!("corrupt extension block: {msg}");
                            return self.invalidate_frame();
                        }
                        Err(e) => return Err(e.into()),
                    };
                    {
                        let fip = self.frame_in_progress.as_mut().expect("frame in progress");
                        fip.portable_changes = portable_changes;
                        fip.running_crc = running_crc;
                        fip.phase = FramePhase::Payload;
                    }
                    self.advance_checkpoint();
                }
                FramePhase::Payload => match self.parse_payload_phase() {
                    Ok(Decode::Done(PayloadOutcome::Ok)) => {
                        self.frame_in_progress
                            .as_mut()
                            .expect("frame in progress")
                            .phase = FramePhase::Trailer;
                        self.advance_checkpoint();
                    }
                    Ok(Decode::Done(PayloadOutcome::Eof)) => return self.abort_frame_eof(),
                    Ok(Decode::NeedData(request)) => return Ok(Decode::NeedData(request)),
                    Err(err) if matches!(*err, LimboError::Corrupt(_)) => {
                        tracing::warn!("corrupt payload: {err}");
                        return self.invalidate_frame();
                    }
                    Err(e) => return Err(e),
                },
                FramePhase::Trailer => {
                    // TX TRAILER layout (8 bytes): crc32c(4, le u32) | END_MAGIC(4)
                    let trailer_bytes =
                        match return_if_need_data!(self.try_consume_fixed::<TX_TRAILER_SIZE>()) {
                            Some(bytes) => bytes,
                            None => return self.abort_frame_eof(),
                        };
                    let crc32c_expected = u32::from_le_bytes([
                        trailer_bytes[0],
                        trailer_bytes[1],
                        trailer_bytes[2],
                        trailer_bytes[3],
                    ]);
                    let end_magic = u32::from_le_bytes([
                        trailer_bytes[4],
                        trailer_bytes[5],
                        trailer_bytes[6],
                        trailer_bytes[7],
                    ]);
                    let running_crc = self
                        .frame_in_progress
                        .as_ref()
                        .expect("frame in progress")
                        .running_crc;
                    if crc32c_expected != running_crc {
                        return self.invalidate_frame();
                    }
                    if end_magic != END_MAGIC {
                        return self.invalidate_frame();
                    }
                    return self.commit_frame();
                }
            }
        }
    }

    /// Parse and validate the transaction header (a re-entrant atomic unit).
    /// Reads from the current consume cursor and mutates only local state plus
    /// the consume cursor, so it is safe to re-run from the frame anchor on
    /// re-entry. The chained CRC is seeded from `self.running_crc` and folded
    /// over the header bytes. Field/structural problems return `Invalid`; the
    /// caller sets `last_valid_offset` from the captured `frame_start`.
    fn parse_frame_header(&mut self) -> DecodeResult<HeaderParseOutcome> {
        // TX HEADER v2 layout (24 bytes):
        // FRAME_MAGIC(4) | payload_size(8) | op_count(4) | commit_ts(8)
        //
        // TX HEADER v3 extension frames append:
        // extension_size(8) | extension_record_count(4) | frame_flags(4)
        // A v2 log has no extension frames.
        let is_v2 = self
            .header
            .as_ref()
            .is_some_and(|header| header.version == LOG_VERSION_V2);
        let header = match return_if_need_data!(self.try_consume_frame_header(!is_v2)) {
            FrameHeaderRead::Header(header) => header,
            FrameHeaderRead::Eof => return Ok(Decode::Done(HeaderParseOutcome::Eof)),
            FrameHeaderRead::BadMagic => return Ok(Decode::Done(HeaderParseOutcome::Invalid)),
        };
        let has_extension_header = header.has_extension_header();
        let header_bytes = header.bytes();
        let payload_size_u64 = u64::from_le_bytes([
            header_bytes[4],
            header_bytes[5],
            header_bytes[6],
            header_bytes[7],
            header_bytes[8],
            header_bytes[9],
            header_bytes[10],
            header_bytes[11],
        ]);
        let op_count = u32::from_le_bytes([
            header_bytes[12],
            header_bytes[13],
            header_bytes[14],
            header_bytes[15],
        ]);
        let commit_ts = u64::from_le_bytes([
            header_bytes[16],
            header_bytes[17],
            header_bytes[18],
            header_bytes[19],
            header_bytes[20],
            header_bytes[21],
            header_bytes[22],
            header_bytes[23],
        ]);
        let (extension_size, extension_record_count, frame_flags) = if has_extension_header {
            let extension_size_u64 = u64::from_le_bytes([
                header_bytes[24],
                header_bytes[25],
                header_bytes[26],
                header_bytes[27],
                header_bytes[28],
                header_bytes[29],
                header_bytes[30],
                header_bytes[31],
            ]);
            let extension_size = match usize::try_from(extension_size_u64) {
                Ok(v) => v,
                Err(e) => {
                    tracing::warn!("extension_size overflows usize: {e}");
                    return Ok(Decode::Done(HeaderParseOutcome::Invalid));
                }
            };
            let extension_record_count = u32::from_le_bytes([
                header_bytes[32],
                header_bytes[33],
                header_bytes[34],
                header_bytes[35],
            ]);
            let frame_flags = u32::from_le_bytes([
                header_bytes[36],
                header_bytes[37],
                header_bytes[38],
                header_bytes[39],
            ]);
            if !valid_extension_header(extension_size as u64, extension_record_count, frame_flags) {
                return Ok(Decode::Done(HeaderParseOutcome::Invalid));
            }
            (extension_size, extension_record_count, frame_flags)
        } else {
            (0, 0, 0)
        };

        let payload_size = match usize::try_from(payload_size_u64) {
            Ok(v) => v,
            Err(e) => {
                tracing::warn!("payload_size overflows usize: {e}");
                return Ok(Decode::Done(HeaderParseOutcome::Invalid));
            }
        };

        // Chained CRC: seed from running_crc (derived from salt, or previous frame's CRC).
        let running_crc = crc32c::crc32c_append(self.running_crc, header_bytes);

        Ok(Decode::Done(HeaderParseOutcome::Ok(FrameHeader {
            payload_size,
            op_count,
            commit_ts,
            extension_size,
            extension_record_count,
            frame_flags,
            running_crc,
        })))
    }

    /// Parse the payload phase, dispatching on encryption. The unencrypted path
    /// is the resumable per-op machine (`parse_streaming_payload`) that
    /// checkpoints into `frame_in_progress`. The encrypted path decrypts the
    /// whole frame body (`extension_block || recovery_payload`, encrypted as one
    /// body) from the payload start (rewind-and-rebuild from `frame_anchor`) and
    /// stores the result into `frame_in_progress` once complete. Corruption
    /// propagates as `Err(LimboError::Corrupt(..))` for the caller to map to an
    /// invalid frame.
    fn parse_payload_phase(&mut self) -> DecodeResult<PayloadOutcome> {
        if self.encryption_ctx.is_some()
            && matches!(
                return_if_need_data!(self.validate_encrypted_frame_checksum()),
                PayloadOutcome::Eof
            )
        {
            return Ok(Decode::Done(PayloadOutcome::Eof));
        }
        let (payload_size, op_count, commit_ts, extension_size, extension_record_count, header_crc) = {
            let fip = self.frame_in_progress.as_ref().expect("frame in progress");
            (
                fip.payload_size,
                fip.op_count,
                fip.commit_ts,
                fip.extension_size,
                fip.extension_record_count,
                fip.running_crc,
            )
        };
        if self.encryption_ctx.is_some() {
            let plaintext_size = payload_size.checked_add(extension_size).ok_or_else(|| {
                LimboError::Corrupt("encrypted plaintext size overflows usize".into())
            })?;
            let Some((plaintext, running_crc)) = return_if_need_data!(
                self.read_encrypted_plaintext(plaintext_size, op_count, commit_ts, header_crc,)
            ) else {
                return Ok(Decode::Done(PayloadOutcome::Eof));
            };
            let (extension_block, recovery_payload) = plaintext.split_at(extension_size);
            let portable_changes = find_extension_payload(
                extension_block,
                extension_record_count,
                Some(EXTENSION_TYPE_PORTABLE_CHANGES),
            )?;
            let parsed_ops =
                parse_ops_from_plaintext(recovery_payload, payload_size, op_count, commit_ts)?;
            let fip = self.frame_in_progress.as_mut().expect("frame in progress");
            fip.parsed_ops = parsed_ops;
            fip.portable_changes = portable_changes;
            fip.running_crc = running_crc;
            return Ok(Decode::Done(PayloadOutcome::Ok));
        }

        // Unencrypted: resumable per-op machine that checkpoints into
        // `frame_in_progress` (parsed ops + CRC + byte count) as it goes.
        self.parse_streaming_payload()
    }

    fn validate_encrypted_frame_checksum(&mut self) -> DecodeResult<PayloadOutcome> {
        let frame = self.frame_in_progress.as_ref().expect("frame in progress");
        let plaintext_size = frame
            .payload_size
            .checked_add(frame.extension_size)
            .ok_or_else(|| {
                LimboError::Corrupt("encrypted plaintext size overflows usize".into())
            })?;
        if plaintext_size > self.remaining_bytes() {
            return Ok(Decode::Done(PayloadOutcome::Eof));
        }
        let header_crc = frame.running_crc;
        let payload_size = self.encrypted_payload_on_disk_size(plaintext_size)?;
        // Get the body and the trailer into the buffer before any work on
        // them. A request for data runs this phase again from its start, so
        // a request after this point would compute the checksum of the bytes
        // before it, and decrypt them, a second time.
        let body_and_trailer = payload_size.checked_add(TX_TRAILER_SIZE).ok_or_else(|| {
            LimboError::Corrupt("encrypted payload size overflows usize".to_string())
        })?;
        if return_if_need_data!(self.try_consume_buffered(body_and_trailer)).is_none() {
            return Ok(Decode::Done(PayloadOutcome::Eof));
        }
        self.buffer_offset = self.frame_anchor;
        let Some(crc) = return_if_need_data!(self.consume_and_crc_bytes(payload_size, header_crc))
        else {
            return Ok(Decode::Done(PayloadOutcome::Eof));
        };
        let Some(trailer) = return_if_need_data!(self.try_consume_fixed::<TX_TRAILER_SIZE>())
        else {
            return Ok(Decode::Done(PayloadOutcome::Eof));
        };
        // Keep the payload buffered for decryption after its on-disk checksum verifies.
        self.buffer_offset = self.frame_anchor;
        if trailer[..4] != crc.to_le_bytes() || trailer[4..] != END_MAGIC.to_le_bytes() {
            return Err(LimboError::Corrupt(
                "invalid encrypted frame checksum or end marker".into(),
            )
            .into());
        }
        Ok(Decode::Done(PayloadOutcome::Ok))
    }

    fn read_encrypted_plaintext(
        &mut self,
        plaintext_size: usize,
        op_count: u32,
        commit_ts: u64,
        running_crc: u32,
    ) -> DecodeResult<ReadEncryptedResult> {
        let (nonce_size, tag_size) = {
            let enc = self
                .encryption_ctx
                .as_ref()
                .expect("encryption_ctx must be set for encrypted payload");
            (enc.nonce_size(), enc.tag_size())
        };
        let salt = self
            .header
            .as_ref()
            .expect("log header must be read before parsing")
            .salt;
        let payload_ctx = EncryptedPayloadReadContext {
            payload_size: plaintext_size,
            op_count,
            commit_ts,
            salt,
            nonce_size,
            tag_size,
        };
        let chunk_count =
            encrypted_payload_chunk_count(plaintext_size, self.encrypted_payload_chunk_size);
        let mut running_crc = running_crc;
        let mut plaintext = Vec::with_capacity(plaintext_size);
        for chunk_index in 0..chunk_count {
            running_crc = match return_if_need_data!(self.read_and_decrypt_encrypted_chunk(
                &payload_ctx,
                chunk_index,
                running_crc,
            )) {
                EncryptedChunkReadResult::Ok { running_crc } => running_crc,
                EncryptedChunkReadResult::Eof => return Ok(Decode::Done(None)),
            };
            plaintext.extend_from_slice(&self.decrypt_scratch);
        }
        if plaintext.len() != plaintext_size {
            return Err(LimboError::Corrupt(format!(
                "encrypted plaintext size mismatch: expected {plaintext_size}, got {}",
                plaintext.len()
            ))
            .into());
        }
        Ok(Decode::Done(Some((plaintext, running_crc))))
    }

    /// given the chunk index, read the chunk off the disk and decrypt it
    fn read_and_decrypt_encrypted_chunk(
        &mut self,
        payload_ctx: &EncryptedPayloadReadContext,
        chunk_index: usize,
        running_crc: u32,
    ) -> DecodeResult<EncryptedChunkReadResult> {
        // first we gotta figure out, how many bytes to read off the disk, its either
        // `self.encrypted_payload_chunk_size` or the remainder in the last chunk
        let plaintext_len = encrypted_chunk_plaintext_len(
            payload_ctx.payload_size,
            chunk_index,
            self.encrypted_payload_chunk_size,
        )?;
        let on_disk_size =
            encrypted_chunk_blob_size(plaintext_len, payload_ctx.tag_size, payload_ctx.nonce_size)?;
        let chunk_count = encrypted_payload_chunk_count(
            payload_ctx.payload_size,
            self.encrypted_payload_chunk_size,
        );
        let is_last_chunk = chunk_index + 1 == chunk_count;

        let aad = build_encrypted_chunk_aad(
            payload_ctx.salt,
            is_last_chunk.then_some(payload_ctx.payload_size as u64),
            payload_ctx.op_count,
            payload_ctx.commit_ts,
            u32::try_from(chunk_index).map_err(|_| {
                LimboError::Corrupt("encrypted payload chunk index exceeds u32".to_string())
            })?,
        );

        if self.remaining_bytes() < on_disk_size {
            return Ok(Decode::Done(EncryptedChunkReadResult::Eof));
        }
        return_if_need_data!(self.read_more_data(on_disk_size));
        let start = self.buffer_offset;
        let end = start + on_disk_size;

        let (next_crc, decrypted_plaintext_len) = {
            let encryption_ctx = self
                .encryption_ctx
                .as_ref()
                .expect("encryption_ctx must be set for encrypted payload");
            let decrypt_scratch = &mut self.decrypt_scratch;
            let buffer = &self.buffer;
            let blob = &buffer[start..end];
            let next_crc = crc32c::crc32c_append(running_crc, blob);
            let ciphertext = &blob[..plaintext_len + payload_ctx.tag_size];
            let nonce = &blob[plaintext_len + payload_ctx.tag_size..];
            encryption_ctx.decrypt_chunk_into(ciphertext, nonce, &aad, decrypt_scratch)?;
            (next_crc, decrypt_scratch.len())
        };

        self.buffer_offset = end;
        if decrypted_plaintext_len != plaintext_len {
            return Err(LimboError::Corrupt(format!(
                "decrypted chunk length mismatch: expected {plaintext_len}, got {decrypted_plaintext_len}"
            )).into());
        }

        Ok(Decode::Done(EncryptedChunkReadResult::Ok {
            running_crc: next_crc,
        }))
    }

    /// Parse an unencrypted payload field by field from the fed bytes.
    ///
    /// Resumable: progress lives in `self.frame_in_progress` (op index, parsed
    /// ops, chained CRC, payload byte count). Each fully consumed op is committed
    /// there and the consume cursor is checkpointed (`advance_checkpoint`), so a
    /// mid-op request for data re-parses only the in-flight op on re-entry and the buffer
    /// compacts as ops are consumed. Corruption is reported as
    /// `Err(LimboError::Corrupt(..))`; the caller maps it to an invalid frame.
    fn parse_streaming_payload(&mut self) -> DecodeResult<PayloadOutcome> {
        loop {
            let (op_index, op_count, commit_ts) = {
                let fip = self
                    .frame_in_progress
                    .as_ref()
                    .expect("frame in progress while parsing streaming payload");
                (fip.op_index, fip.op_count, fip.commit_ts)
            };

            if op_index >= op_count {
                let (payload_size, payload_bytes_read) = {
                    let fip = self
                        .frame_in_progress
                        .as_ref()
                        .expect("frame in progress while parsing streaming payload");
                    (fip.payload_size, fip.payload_bytes_read)
                };
                if payload_size as u64 != payload_bytes_read {
                    return Err(LimboError::Corrupt(format!(
                        "payload_size ({payload_size}) != payload_bytes_read ({payload_bytes_read})"
                    ))
                    .into());
                }
                return Ok(Decode::Done(PayloadOutcome::Ok));
            }

            // Seed this op's accumulators from the last committed op; they fold
            // this op's bytes and are written back only once it is fully parsed.
            let mut running_crc = self
                .frame_in_progress
                .as_ref()
                .expect("frame in progress while parsing streaming payload")
                .running_crc;
            let mut payload_bytes_read = self
                .frame_in_progress
                .as_ref()
                .expect("frame in progress while parsing streaming payload")
                .payload_bytes_read;

            // Op header (6 bytes): tag(1) | flags(1) | table_id(4, little-endian i32)
            let op_bytes = match return_if_need_data!(self.try_consume_fixed::<6>()) {
                Some(bytes) => bytes,
                None => return Ok(Decode::Done(PayloadOutcome::Eof)),
            };
            running_crc = crc32c::crc32c_append(running_crc, &op_bytes);
            let tag = op_bytes[0];
            let flags = op_bytes[1];
            let table_id_i32 =
                i32::from_le_bytes([op_bytes[2], op_bytes[3], op_bytes[4], op_bytes[5]]);
            let table_id = match tag {
                OP_UPSERT_TABLE | OP_DELETE_TABLE | OP_UPSERT_INDEX | OP_DELETE_INDEX => {
                    if flags & !OP_ALLOWED_FLAGS != 0 || table_id_i32 >= 0 {
                        return Err(LimboError::Corrupt(format!(
                            "invalid op flags={flags:#x} or table_id={table_id_i32} for tag={tag}"
                        ))
                        .into());
                    }
                    Some(MVTableId::from(table_id_i32 as i64))
                }
                OP_UPDATE_HEADER => {
                    if flags != 0 || table_id_i32 != 0 {
                        return Err(LimboError::Corrupt(format!(
                            "OP_UPDATE_HEADER has non-zero flags={flags:#x} or table_id={table_id_i32}"
                        )).into());
                    }
                    None
                }
                _ => {
                    return Err(LimboError::Corrupt(format!("unknown op tag {tag}")).into());
                }
            };
            let btree_resident = (flags & OP_FLAG_BTREE_RESIDENT) != 0;
            let has_portable_extension = (flags & OP_FLAG_PORTABLE_EXTENSION) != 0;

            let (payload_len, payload_len_bytes, payload_len_bytes_len) =
                match return_if_need_data!(self.consume_varint_bytes()) {
                    Some((value, bytes, len)) => (value, bytes, len),
                    None => return Ok(Decode::Done(PayloadOutcome::Eof)),
                };
            running_crc =
                crc32c::crc32c_append(running_crc, &payload_len_bytes[..payload_len_bytes_len]);
            let payload_len = usize::try_from(payload_len)
                .map_err(|e| LimboError::Corrupt(format!("payload_len overflows usize: {e}")))?;

            let Some(payload_start) = return_if_need_data!(self.try_consume_buffered(payload_len))
            else {
                return Ok(Decode::Done(PayloadOutcome::Eof));
            };
            // The payload of a table op starts with the varint of its rowid.
            // Only the record after the varint is copied out of the buffer, so
            // the record is not moved again to remove the rowid. An error of
            // the varint is reported with the op below.
            let (payload, table_rowid) = {
                let buffer = &self.buffer;
                let bytes = &buffer[payload_start..payload_start + payload_len];
                running_crc = crc32c::crc32c_append(running_crc, bytes);
                if matches!(tag, OP_UPSERT_TABLE | OP_DELETE_TABLE) {
                    let rowid = read_varint(bytes);
                    let record_start = rowid
                        .as_ref()
                        .map_or(bytes.len(), |&(_, len)| len.min(bytes.len()));
                    (
                        crate::types::value_blob_from_slice(&bytes[record_start..])?,
                        Some(rowid),
                    )
                } else {
                    (crate::types::value_blob_from_slice(bytes)?, None)
                }
            };

            let (portable_extension, extension_total_bytes) = if has_portable_extension {
                let (extension_len, extension_len_bytes, extension_len_bytes_len) =
                    match return_if_need_data!(self.consume_varint_bytes()) {
                        Some((value, bytes, len)) => (value, bytes, len),
                        None => return Ok(Decode::Done(PayloadOutcome::Eof)),
                    };
                running_crc = crc32c::crc32c_append(
                    running_crc,
                    &extension_len_bytes[..extension_len_bytes_len],
                );
                let extension_len = usize::try_from(extension_len).map_err(|e| {
                    LimboError::Corrupt(format!("op extension length overflows usize: {e}"))
                })?;
                let extension = match return_if_need_data!(self.try_consume_bytes(extension_len)) {
                    Some(bytes) => bytes,
                    None => return Ok(Decode::Done(PayloadOutcome::Eof)),
                };
                running_crc = crc32c::crc32c_append(running_crc, &extension);
                (extension, extension_len_bytes_len + extension_len)
            } else {
                (crate::alloc::vec![], 0)
            };

            let op_total_bytes = 6 + payload_len_bytes_len + payload_len + extension_total_bytes;
            payload_bytes_read = u64::try_from(op_total_bytes)
                .ok()
                .and_then(|op_size| payload_bytes_read.checked_add(op_size))
                .ok_or_else(|| LimboError::Corrupt("payload_bytes_read overflow".to_string()))?;

            let parsed_op = match tag {
                OP_UPSERT_TABLE => {
                    let table_id = table_id.expect("table op must carry table id");
                    let (rowid_u64, rowid_len) = table_rowid
                        .expect("the varint of the rowid of a table op is read")
                        .map_err(|e| {
                            LimboError::Corrupt(format!(
                                "failed to read rowid varint in upsert op: {e}"
                            ))
                        })?;
                    let rowid_i64 = rowid_u64 as i64;
                    if rowid_len > payload_len {
                        return Err(LimboError::Corrupt(
                            "upsert op rowid varint extends beyond payload".to_string(),
                        )
                        .into());
                    }
                    // The payload holds the record without the rowid.
                    let record_bytes = payload;
                    let rowid = RowID::new(table_id, RowKey::Int(rowid_i64));
                    ParsedOp::UpsertTable {
                        table_id,
                        rowid,
                        record_bytes,
                        commit_ts,
                        btree_resident,
                    }
                }
                OP_DELETE_TABLE => {
                    let table_id = table_id.expect("table op must carry table id");
                    let (rowid_u64, rowid_len) = table_rowid
                        .expect("the varint of the rowid of a table op is read")
                        .map_err(|e| {
                            LimboError::Corrupt(format!(
                                "failed to read rowid varint in delete op: {e}"
                            ))
                        })?;
                    if rowid_len > payload_len {
                        return Err(LimboError::Corrupt(format!(
                            "delete op rowid varint len {rowid_len} > payload len {payload_len}"
                        ))
                        .into());
                    }
                    let rowid_i64 = rowid_u64 as i64;
                    // See OP_UPSERT_TABLE: the payload holds the record without the rowid.
                    let mut record_bytes = payload;
                    let mut pk_record_bytes = crate::alloc::vec![];
                    if !portable_extension.is_empty() {
                        let decoded = decode_delete_portable_extension(&portable_extension)?;
                        if record_bytes.is_empty() {
                            record_bytes = decoded.identity_record;
                        }
                        pk_record_bytes = decoded.pk_record;
                    }
                    let rowid = RowID::new(table_id, RowKey::Int(rowid_i64));
                    ParsedOp::DeleteTable {
                        rowid,
                        record_bytes,
                        pk_record_bytes,
                        commit_ts,
                        btree_resident,
                    }
                }
                OP_UPSERT_INDEX => {
                    let table_id = table_id.expect("index op must carry table id");
                    ParsedOp::UpsertIndex {
                        table_id,
                        payload,
                        commit_ts,
                        btree_resident,
                    }
                }
                OP_DELETE_INDEX => {
                    let table_id = table_id.expect("index op must carry table id");
                    ParsedOp::DeleteIndex {
                        table_id,
                        payload,
                        commit_ts,
                        btree_resident,
                    }
                }
                OP_UPDATE_HEADER => {
                    if payload.len() != DatabaseHeader::SIZE {
                        return Err(LimboError::Corrupt(format!(
                            "OP_UPDATE_HEADER payload len {} != DatabaseHeader::SIZE {}",
                            payload.len(),
                            DatabaseHeader::SIZE
                        ))
                        .into());
                    }
                    let mut bytes = [0u8; DatabaseHeader::SIZE];
                    bytes.copy_from_slice(&payload);
                    let header = *bytemuck::from_bytes::<DatabaseHeader>(&bytes);
                    if header.magic != *b"SQLite format 3\0" {
                        return Err(LimboError::Corrupt(
                            "OP_UPDATE_HEADER has invalid SQLite magic".to_string(),
                        )
                        .into());
                    }
                    ParsedOp::UpdateHeader { header, commit_ts }
                }
                _ => {
                    return Err(
                        LimboError::Corrupt(format!("unknown op tag {tag} in payload")).into(),
                    );
                }
            };

            // Op fully parsed and folded: commit it and checkpoint the cursor so
            // re-entry resumes at the next op and the buffer can compact this one.
            {
                let fip = self
                    .frame_in_progress
                    .as_mut()
                    .expect("frame in progress while parsing streaming payload");
                fip.parsed_ops.push(parsed_op);
                fip.running_crc = running_crc;
                fip.payload_bytes_read = payload_bytes_read;
                fip.op_index += 1;
            }
            self.advance_checkpoint();
        }
    }

    /// Commit the consume cursor as the new rewind point. Called once a unit
    /// (header / extension block / op / payload) is fully consumed and folded
    /// into the in-progress chained CRC, so `read_more_data` may compact every
    /// byte before it and re-entry resumes here rather than at the frame start.
    fn advance_checkpoint(&mut self) {
        self.frame_anchor = self.buffer_offset;
    }

    /// Torn tail: not enough bytes remain to finish the in-progress frame. Drop
    /// it without advancing the chain — `last_valid_offset`/`running_crc` stay at
    /// the last fully committed frame. EOF is terminal for a recovery pass
    /// (`log_size` is fixed once recovery starts).
    #[spec(
        captures: self.last_valid_offset as old_offset,
        ensures: self.last_valid_offset == old_offset,
    )]
    fn abort_frame_eof(&mut self) -> DecodeResult<ParseResult> {
        self.frame_in_progress = None;
        Ok(Decode::Done(ParseResult::Eof))
    }

    /// The in-progress frame is structurally invalid (bad magic/flags/CRC/op).
    /// Set `last_valid_offset` to the captured frame start so the writer
    /// overwrites the torn frame on the next append, and drop the frame without
    /// advancing the chain.
    #[spec(
        requires: self.frame_starts_at_last_valid_offset(),
        captures: self.last_valid_offset as old_offset,
        ensures: self.last_valid_offset == old_offset,
    )]
    fn invalidate_frame(&mut self) -> DecodeResult<ParseResult> {
        let frame_start = self
            .frame_in_progress
            .as_ref()
            .expect("frame in progress")
            .frame_start;
        self.last_valid_offset = frame_start;
        self.frame_in_progress = None;
        Ok(Decode::Done(ParseResult::InvalidFrame))
    }

    /// Commit a fully validated frame: advance `last_valid_offset` to the byte
    /// past the trailer, carry this frame's CRC as the seed for the next frame,
    /// and move the frame anchor past the trailer.
    #[spec(
        requires: self.frame_starts_at_last_valid_offset(),
        captures: self.last_valid_offset as old_offset,
        ensures: |out| {
            self.last_valid_offset > old_offset
                && self.last_valid_offset <= self.log_size
                && match out {
                    Ok(Decode::Done(ParseResult::Frame(frame))) => {
                        frame.end_offset == self.last_valid_offset
                            && frame.ops.iter().all(|op| op.commit_ts() == frame.commit_ts)
                    }
                    _ => false,
                }
        },
    )]
    fn commit_frame(&mut self) -> DecodeResult<ParseResult> {
        let fip = self.frame_in_progress.take().expect("frame in progress");
        self.last_valid_offset = self.offset.saturating_sub(self.bytes_can_read());
        self.running_crc = fip.running_crc;
        self.frame_anchor = self.buffer_offset;
        Ok(Decode::Done(ParseResult::Frame(ParsedFrame {
            ops: fip.parsed_ops,
            portable_changes: fip.portable_changes,
            extension_record_count: fip.extension_record_count,
            frame_flags: fip.frame_flags,
            commit_ts: fip.commit_ts,
            end_offset: self.last_valid_offset,
        })))
    }

    /// Spec helper: true when the frame in progress starts at the end of the
    /// last valid frame. Frames follow each other with no gap, so a torn or
    /// invalid frame is cut at the end of the last valid frame.
    #[cfg(anodized_panic)]
    fn frame_starts_at_last_valid_offset(&self) -> bool {
        self.frame_in_progress
            .as_ref()
            .is_some_and(|frame| frame.frame_start == self.last_valid_offset)
    }

    fn consume_and_crc_bytes(
        &mut self,
        mut amount: usize,
        mut running_crc: u32,
    ) -> DecodeResult<Option<u32>> {
        const CHUNK_SIZE: usize = 64 * 1024;
        while amount > 0 {
            let chunk_len = amount.min(CHUNK_SIZE);
            let Some(bytes) = return_if_need_data!(self.try_consume_bytes(chunk_len)) else {
                return Ok(Decode::Done(None));
            };
            running_crc = crc32c::crc32c_append(running_crc, &bytes);
            amount -= chunk_len;
        }
        Ok(Decode::Done(Some(running_crc)))
    }

    fn encrypted_payload_on_disk_size(&self, payload_size: usize) -> Result<usize> {
        let Some(encryption_ctx) = self.encryption_ctx.as_ref() else {
            return Ok(payload_size);
        };
        let mut on_disk_size = 0usize;
        for chunk_index in
            0..encrypted_payload_chunk_count(payload_size, self.encrypted_payload_chunk_size)
        {
            let plaintext_len = encrypted_chunk_plaintext_len(
                payload_size,
                chunk_index,
                self.encrypted_payload_chunk_size,
            )?;
            on_disk_size = on_disk_size
                .checked_add(encrypted_chunk_blob_size(
                    plaintext_len,
                    encryption_ctx.tag_size(),
                    encryption_ctx.nonce_size(),
                )?)
                .ok_or_else(|| {
                    LimboError::Corrupt("encrypted payload size overflows usize".to_string())
                })?;
        }
        Ok(on_disk_size)
    }

    /// Reads the header of a transaction frame into a stack buffer, without
    /// an allocation for each frame: the base header, then, when its magic is
    /// EXT_FRAME_MAGIC and `allow_extension` is true, the extension header
    /// that follows. Any other magic than FRAME_MAGIC gives BadMagic. Always
    /// inlined, so that the buffer is not copied into the result for each
    /// frame.
    #[inline(always)]
    fn try_consume_frame_header(&mut self, allow_extension: bool) -> DecodeResult<FrameHeaderRead> {
        let Some(base_header) = return_if_need_data!(self.try_consume_fixed::<TX_HEADER_SIZE>())
        else {
            return Ok(Decode::Done(FrameHeaderRead::Eof));
        };
        let mut header = FrameHeaderBytes {
            buf: [0u8; TX_EXT_HEADER_SIZE],
            len: TX_HEADER_SIZE,
        };
        header.buf[..TX_HEADER_SIZE].copy_from_slice(&base_header);
        let frame_magic = u32::from_le_bytes([
            base_header[0],
            base_header[1],
            base_header[2],
            base_header[3],
        ]);
        let has_extension_header = allow_extension && frame_magic == EXT_FRAME_MAGIC;
        if frame_magic != FRAME_MAGIC && !has_extension_header {
            return Ok(Decode::Done(FrameHeaderRead::BadMagic));
        }
        if has_extension_header {
            let Some(extension_header) = return_if_need_data!(
                self.try_consume_fixed::<{ TX_EXT_HEADER_SIZE - TX_HEADER_SIZE }>()
            ) else {
                return Ok(Decode::Done(FrameHeaderRead::Eof));
            };
            header.buf[TX_HEADER_SIZE..].copy_from_slice(&extension_header);
            header.len = TX_EXT_HEADER_SIZE;
        }
        Ok(Decode::Done(FrameHeaderRead::Header(header)))
    }

    fn try_consume_bytes(&mut self, amount: usize) -> DecodeResult<Option<crate::ValueBlob>> {
        let Some(start) = return_if_need_data!(self.try_consume_buffered(amount)) else {
            return Ok(Decode::Done(None));
        };
        let buffer = &self.buffer;
        let bytes = crate::types::value_blob_from_slice(&buffer[start..start + amount])?;
        Ok(Decode::Done(Some(bytes)))
    }

    /// Consumes the next `amount` bytes without a copy, and returns the
    /// position of the first one in `buffer`. The position is valid until the
    /// next request for data, which can compact the buffer. Returns None
    /// when fewer than `amount` bytes remain.
    #[inline]
    fn try_consume_buffered(&mut self, amount: usize) -> DecodeResult<Option<usize>> {
        if self.remaining_bytes() < amount {
            return Ok(Decode::Done(None));
        }
        return_if_need_data!(self.read_more_data(amount));
        let start = self.buffer_offset;
        self.buffer_offset = start + amount;
        Ok(Decode::Done(Some(start)))
    }

    fn try_consume_fixed<const N: usize>(&mut self) -> DecodeResult<Option<[u8; N]>> {
        if self.remaining_bytes() < N {
            return Ok(Decode::Done(None));
        }
        return_if_need_data!(self.read_more_data(N));
        let buffer = &self.buffer;
        let start = self.buffer_offset;
        let end = start + N;
        let mut out = [0u8; N];
        out.copy_from_slice(&buffer[start..end]);
        self.buffer_offset = end;
        Ok(Decode::Done(Some(out)))
    }

    /// Reads a SQLite-format varint one byte at a time from the buffer.
    /// Returns `(decoded_value, raw_bytes, byte_count)`. The raw bytes are returned
    /// so callers can feed them into the CRC computation without re-encoding.
    /// Unlike `read_varint` from sqlite3_ondisk (which requires a contiguous buffer),
    /// this reads byte-by-byte via `try_consume_u8` to handle streaming I/O where
    /// the varint may span a buffer boundary. Returns `None` on EOF (short read).
    #[allow(clippy::type_complexity)]
    pub(super) fn consume_varint_bytes(&mut self) -> DecodeResult<Option<(u64, [u8; 9], usize)>> {
        let mut v: u64 = 0;
        let mut bytes = [0u8; 9];
        let mut len = 0usize;
        for _ in 0..8 {
            let Some(c) = return_if_need_data!(self.try_consume_u8()) else {
                return Ok(Decode::Done(None));
            };
            bytes[len] = c;
            len += 1;
            v = (v << 7) + (c & 0x7f) as u64;
            if (c & 0x80) == 0 {
                return Ok(Decode::Done(Some((v, bytes, len))));
            }
        }
        let Some(c) = return_if_need_data!(self.try_consume_u8()) else {
            return Ok(Decode::Done(None));
        };
        bytes[len] = c;
        len += 1;
        if (v >> 48) == 0 {
            return Err(LimboError::Corrupt("Invalid varint".to_string()).into());
        }
        v = (v << 8) + c as u64;
        Ok(Decode::Done(Some((v, bytes, len))))
    }

    fn try_consume_u8(&mut self) -> DecodeResult<Option<u8>> {
        if self.remaining_bytes() == 0 {
            return Ok(Decode::Done(None));
        }
        return_if_need_data!(self.read_more_data(1));
        let r = self.buffer[self.buffer_offset];
        self.buffer_offset += 1;
        Ok(Decode::Done(Some(r)))
    }

    fn remaining_bytes(&self) -> usize {
        let bytes_in_buffer = self.bytes_can_read();
        let bytes_in_file = self.log_size.saturating_sub(self.offset);
        bytes_in_buffer + bytes_in_file
    }

    /// Makes sure that at least `need` bytes are in the buffer after the
    /// consume cursor. When they are not, returns a request for more bytes
    /// of the log. The caller of the decoder answers the request with `feed`
    /// and calls the decoder again, which runs the in-flight unit again from
    /// `frame_anchor`. If a read returned 0 bytes, that indicates corruption.
    #[spec(ensures: |out| match out {
        Ok(Decode::NeedData(request)) => {
            request.offset == self.offset as u64
                && request.len > 0
                && request.len <= self.log_size.saturating_sub(self.offset)
        }
        _ => true,
    })]
    fn read_more_data(&mut self, need: usize) -> DecodeResult<()> {
        if std::mem::take(&mut self.fed_no_bytes) {
            return Err(LimboError::Corrupt(format!(
                "Expected to read more bytes but read 0 bytes at offset {}",
                self.offset
            ))
            .into());
        }

        let buffer_size = self.buffer.len();
        turso_assert!(
            buffer_size >= self.buffer_offset,
            "buffer_size < buffer_offset",
            { "buffer_size": buffer_size, "buffer_offset": self.buffer_offset }
        );
        let bytes_available_in_buffer = buffer_size - self.buffer_offset;
        let still_need = need.saturating_sub(bytes_available_in_buffer);

        if still_need == 0 {
            // Data is already buffered — return without touching the buffer.
            // Compaction happens only on the request path below: draining
            // here would memmove the buffer tail on every consume (i.e. once
            // per frame for tiny frames), which is a large recovery
            // regression with no benefit, since the buffer only grows when
            // the caller feeds it.
            return Ok(Decode::Done(()));
        }

        // We must ask for bytes of the log. Compact the consumed bytes *before* the
        // latest checkpoint (`frame_anchor`) first, so the buffer doesn't
        // grow without bound. `frame_anchor` advances at every parse
        // checkpoint (each header / extension block / op), so for the
        // streaming path this drains fully-consumed ops and bounds the buffer
        // to roughly the in-flight unit rather than the whole frame. Bytes at
        // `frame_anchor..` must stay buffered because the next call rewinds
        // `buffer_offset` back to `frame_anchor` and parses that unit again.
        // Draining up to `buffer_offset` (the consume cursor) instead would
        // discard the in-flight unit's bytes and corrupt its re-parse.
        let drain_to = self.frame_anchor.min(self.buffer.len());
        if drain_to > 0 {
            let _ = self.buffer.drain(0..drain_to);
            self.buffer_offset -= drain_to;
            self.frame_anchor -= drain_to;
        }

        turso_assert!(
            self.log_size >= self.offset,
            "log_size < offset",
            { "log_size": self.log_size, "offset": self.offset }
        );
        let to_read = 4096.max(still_need).min(self.log_size - self.offset);

        if to_read == 0 {
            // No more data available in the log even though we need more -> corrupt
            return Err(LimboError::Corrupt(format!(
                "Expected to read {still_need} bytes more but reached end of file at offset {}",
                self.offset
            ))
            .into());
        }

        Ok(Decode::NeedData(ReadRequest {
            offset: self.offset as u64,
            len: to_read,
        }))
    }

    fn bytes_can_read(&self) -> usize {
        self.buffer.len().saturating_sub(self.buffer_offset)
    }
}
