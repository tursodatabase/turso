//! Physical replication of a checkpoint and its subsequent native MVCC log.
//!
//! A cursor belongs to one trusted source and the exact checkpoint image copied
//! at that source. Store the image digest and cursor together. The native CRC
//! detects accidental divergence; authenticate the transport and snapshot manifest
//! separately. Never resume against a writable clone of the source. A custom
//! VFS must implement durable file sync. The source process must own the files
//! exclusively. Finish capture before using raw WAL injection, external restore
//! or another operation that can rewrite them outside the MVCC transaction gate.
//!
//! A transaction that returns an I/O error during COMMIT can still appear in
//! this stream after a later successful device flush. Its client outcome is
//! indeterminate. Resolve it using an application receipt before retrying.
//! The receiver contract in `core/mvcc/replication/README.md` describes cold installation and catch-up.

use super::persistent_storage::logical_log::{
    frame_codec::{
        frame_trailer, inspect_frame_prefix_with_chunk_size, validate_log_header,
        verify_frame_checksum, ValidatedLogHeader,
    },
    LOG_HDR_SIZE, TX_EXT_HEADER_SIZE,
};
use super::persistent_storage::{DurableStorage, Storage};
use crate::error::CompletionError;
use crate::io::FileSyncType;
use crate::security::permission::{Action, Object, PermissionDenied};
use crate::sync::Arc;
use crate::{Buffer, Completion, Connection, File, LimboError, MvStore, Result, SyncMode, IO};

/// A complete native frame boundary, including its generation and checksum chain.
/// Persist the result of `to_bytes` with the matching authenticated checkpoint.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MvccLogCursor {
    /// Persistent MVCC timestamp included in the checkpoint database. Startup can
    /// finish an interrupted checkpoint while preserving an old log header.
    pub(super) checkpoint_txid: u64,
    pub header: [u8; LOG_HDR_SIZE],
    pub offset: u64,
    pub(super) crc32c: u32,
}

impl MvccLogCursor {
    /// Versioned, little-endian wire encoding. The raw native log header is
    /// included verbatim so the consumer can recreate the checkpoint's log.
    pub fn to_bytes(&self) -> [u8; 4 + 8 + LOG_HDR_SIZE + 8 + 4] {
        let mut bytes = [0; 4 + 8 + LOG_HDR_SIZE + 8 + 4];
        bytes[..4].copy_from_slice(b"MVC1");
        bytes[4..12].copy_from_slice(&self.checkpoint_txid.to_le_bytes());
        let tail = 12 + LOG_HDR_SIZE;
        bytes[12..tail].copy_from_slice(&self.header);
        bytes[tail..tail + 8].copy_from_slice(&self.offset.to_le_bytes());
        bytes[tail + 8..].copy_from_slice(&self.crc32c.to_le_bytes());
        bytes
    }

    /// Decode a persisted cursor. Authenticating its association with the
    /// source database and checkpoint remains the receiver's responsibility.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        let bad = || LimboError::InvalidArgument("invalid MVCC cursor encoding".into());
        let tail = 12 + LOG_HDR_SIZE;
        if bytes.len() != tail + 12 || &bytes[..4] != b"MVC1" {
            return Err(bad());
        }
        let checkpoint_txid = u64::from_le_bytes(bytes[4..12].try_into().unwrap());
        let header: [u8; LOG_HDR_SIZE] = bytes[12..tail].try_into().unwrap();
        let native = validate_log_header(&header)?;
        let offset = u64::from_le_bytes(bytes[tail..tail + 8].try_into().unwrap());
        let crc32c = u32::from_le_bytes(bytes[tail + 8..].try_into().unwrap());
        if checkpoint_txid == 0
            || offset < LOG_HDR_SIZE as u64
            || (offset == LOG_HDR_SIZE as u64 && crc32c != native.initial_crc())
        {
            return Err(bad());
        }
        Ok(Self {
            checkpoint_txid,
            header,
            offset,
            crc32c,
        })
    }
}

#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MvccLogRead {
    /// Concatenate these native bytes at the supplied cursor's offset. An empty
    /// batch means the cursor was already at the durable tip.
    Batch { end: MvccLogCursor, bytes: Vec<u8> },
    /// The confirmed prefix has been drained, but the engine owns additional
    /// log bytes. No unflushed bytes are returned. Poll again after the writer
    /// completes FULL sync or explicitly call `sync_mvcc_commit_log`.
    Unsynced { tail_bytes: u64 },
    /// The source has rotated its log, or no longer has this predecessor.
    SnapshotRequired,
    /// Increase the byte budget to fit the first indivisible transaction.
    LimitExceeded { required_bytes: u64 },
}

struct ReplicationGate<'a>(&'a MvStore);

impl<'a> ReplicationGate<'a> {
    fn exclusive(store: &'a MvStore) -> Result<Self> {
        store.try_begin_vacuum_gate()?;
        Ok(Self(store))
    }

    fn shared(store: &'a MvStore) -> Result<Self> {
        store.try_begin_replication_read()?;
        Ok(Self(store))
    }
}

impl Drop for ReplicationGate<'_> {
    fn drop(&mut self) {
        self.0.release_vacuum_gate();
    }
}

impl Connection {
    pub(super) fn require_mvcc_replication_role(&self, action: Action) -> Result<()> {
        if !self.current_role_is_superuser() {
            return Err(LimboError::PermissionDenied(Box::new(
                PermissionDenied::privilege(action, Object::Database("main".into())),
            )));
        }
        Ok(())
    }

    fn mvcc_replication_store(&self) -> Result<Arc<MvStore>> {
        self.require_mvcc_replication_role(Action::Read)?;
        if !self.db.opts.enable_mvcc_replication {
            return Err(LimboError::InvalidArgument(
                "open the database with MVCC replication enabled to capture or read its native log"
                    .into(),
            ));
        }
        if self.is_closed()
            || self.is_readonly(crate::MAIN_DB_ID)
            || self.is_query_only()
            || self.db.is_in_memory_db()
            || self.experimental_mvcc_passive_checkpoint_enabled()
            || self.experimental_multiprocess_wal_enabled()
            || self.get_sync_mode() != SyncMode::Full
        {
            return Err(LimboError::InvalidArgument(
                "MVCC replication requires a writable file-backed database, FULL synchronous mode, and exclusive-process blocking checkpoints".into(),
            ));
        }
        self.mv_store().as_ref().cloned().ok_or_else(|| {
            LimboError::InvalidArgument("MVCC replication requires MVCC journaling".into())
        })
    }

    /// Copy the current checkpoint while new transactions and checkpoints are excluded.
    ///
    /// First complete a blocking TRUNCATE checkpoint. Busy means a transaction
    /// raced the capture or a checkpoint is still necessary. The callback must
    /// copy/clone the main file before returning, retain `cursor.header` as the
    /// exact initial log, and publish both atomically on the receiver. Keep it
    /// short and do not reenter SQL. Callback errors release the gate.
    /// A full byte copy holds off writers for the entire copy. Where supported,
    /// create an independent filesystem clone under the gate and hash, copy or
    /// upload that clone after return. An open descriptor or hard link alone
    /// does not preserve a snapshot of the mutable main file.
    pub fn with_mvcc_replication_snapshot<T>(
        &self,
        capture: impl FnOnce(&MvccLogCursor) -> Result<T>,
    ) -> Result<T> {
        let store = self.mvcc_replication_store()?;
        let _gate = ReplicationGate::exclusive(&store)?;
        let storage = store.replication_storage()?;
        let checkpoint_txid = store.replication_checkpoint_txid();
        let pager = self.get_pager();
        let file = store.get_logical_log_file();
        let physical = file.size()?;
        let owned = store.logical_log_offset();
        // A connection-local WAL position can be stale on a separate capture connection.
        let wal = pager.wal.as_ref().ok_or_else(|| {
            LimboError::InvalidArgument("MVCC replication requires WAL backing".into())
        })?;
        if wal.get_max_frame_in_wal() != 0
            || owned > LOG_HDR_SIZE as u64
            || physical > LOG_HDR_SIZE as u64
        {
            return Err(LimboError::Busy);
        }
        // Native recovery requires the checkpoint metadata row whenever a log
        // header exists, even if the log contains no transaction frames.
        if checkpoint_txid == 0 || pager.db_file.size()? == 0 {
            return Err(LimboError::InvalidArgument(
                "checkpoint an initialized MVCC database before capturing it".into(),
            ));
        }
        pager.io.wait_for_completion(
            pager
                .db_file
                .sync(Completion::new_sync(|_| {}), FileSyncType::FullFsync)?,
        )?;
        if physical == 0 && owned == 0 {
            // TRUNCATE left an empty file. A single header write installs the
            // writer's generation without a second, independently fallible I/O.
            pager.io.wait_for_completion(storage.update_header()?)?;
        } else if physical != LOG_HDR_SIZE as u64 {
            return Err(LimboError::Corrupt(
                "incomplete MVCC checkpoint log header".into(),
            ));
        }
        let tip = flush_replication_log(storage, &pager.io, checkpoint_txid)?.ok_or_else(|| {
            LimboError::Corrupt("MVCC log sync did not confirm its header".into())
        })?;
        let header = read_header(&pager.io, file.as_ref())?;
        if tip.header != header.bytes()
            || tip.checkpoint_txid != checkpoint_txid
            || tip.offset != LOG_HDR_SIZE as u64
            || tip.crc32c != header.initial_crc()
        {
            return Err(LimboError::Corrupt(
                "checkpoint log header differs from the synced writer generation".into(),
            ));
        }
        capture(&tip)
    }

    pub fn sync_mvcc_commit_log(&self) -> Result<()> {
        let store = self.mvcc_replication_store()?;
        let _gate = ReplicationGate::shared(&store)?;
        flush_replication_log(
            store.replication_storage()?,
            &self.db.io,
            store.replication_checkpoint_txid(),
        )?;
        Ok(())
    }

    /// Read the longest prefix of complete, checksum-verified transactions that
    /// fits the budget. With native encryption the payloads remain ciphertext.
    /// Uses the engine-owned, synced append boundary, excluding any unowned suffix.
    /// On Apple, configure every writer with `PRAGMA fullfsync=1`. Ordinary
    /// fsync does not advance a previously confirmed stream frontier there.
    pub fn read_mvcc_replication_log(
        &self,
        after: &MvccLogCursor,
        max_bytes: usize,
    ) -> Result<MvccLogRead> {
        let store = self.mvcc_replication_store()?;
        let pager = self.get_pager();
        let storage = store.replication_storage()?;
        let file = store.get_logical_log_file();
        {
            // SQL transactions also hold this gate in shared mode. A blocking
            // checkpoint cannot repurpose bytes while we read a confirmed prefix.
            let _gate = ReplicationGate::shared(&store)?;
            if after.checkpoint_txid != store.replication_checkpoint_txid() {
                return Ok(MvccLogRead::SnapshotRequired);
            }
            if let Some(tip) = storage.confirmed_replication_cursor(after.checkpoint_txid)? {
                if tip.header != after.header {
                    return Ok(MvccLogRead::SnapshotRequired);
                }
                return read_prefix(storage, &pager.io, file.as_ref(), after, max_bytes, &tip);
            }
        }
        // On reopen the recovered native offset is a visibility boundary. It
        // becomes an exportable boundary only after a successful independent
        // fsync while no transaction can stage or overwrite another frame.
        let _gate = ReplicationGate::exclusive(&store)?;
        if after.checkpoint_txid != store.replication_checkpoint_txid() {
            return Ok(MvccLogRead::SnapshotRequired);
        }
        let Some(tip) = flush_replication_log(storage, &pager.io, after.checkpoint_txid)? else {
            return Ok(MvccLogRead::SnapshotRequired);
        };
        if tip.header != after.header {
            return Ok(MvccLogRead::SnapshotRequired);
        }
        read_prefix(storage, &pager.io, file.as_ref(), after, max_bytes, &tip)
    }
}

fn flush_replication_log(
    storage: &Storage,
    io: &Arc<dyn IO>,
    checkpoint_txid: u64,
) -> Result<Option<MvccLogCursor>> {
    // Register before the flush so its completion owns this generation's slot.
    storage.confirmed_replication_cursor(checkpoint_txid)?;
    io.wait_for_completion(storage.sync(FileSyncType::FullFsync)?)?;
    storage.confirmed_replication_cursor(checkpoint_txid)
}

fn read_prefix(
    storage: &Storage,
    io: &Arc<dyn IO>,
    file: &dyn File,
    after: &MvccLogCursor,
    max_bytes: usize,
    tip: &MvccLogCursor,
) -> Result<MvccLogRead> {
    let owned = tip.offset;
    let physical = file.size()?;
    if physical == 0 || after.offset < LOG_HDR_SIZE as u64 || after.offset > owned {
        return Ok(MvccLogRead::SnapshotRequired);
    }
    if physical < owned {
        return Err(LimboError::Corrupt(
            "MVCC log shorter than the published append boundary".into(),
        ));
    }
    let header = read_header(io, file)?;
    if after.header != header.bytes() {
        return Ok(MvccLogRead::SnapshotRequired);
    }
    if after.offset == LOG_HDR_SIZE as u64 {
        if after.crc32c != header.initial_crc() {
            return Ok(MvccLogRead::SnapshotRequired);
        }
    } else {
        let trailer = frame_trailer(after.crc32c);
        if read_range(io, file, after.offset - trailer.len() as u64, trailer.len())? != trailer {
            return Ok(MvccLogRead::SnapshotRequired);
        }
    }
    let available = owned - after.offset;
    let read_len = available.min(max_bytes.saturating_add(TX_EXT_HEADER_SIZE) as u64) as usize;
    let mut bytes = read_range(io, file, after.offset, read_len)?;
    let (overhead, chunk_size) = storage.encrypted_frame_format();
    let mut end = after.clone();
    let mut accepted = 0;
    while end.offset < owned {
        let layout =
            inspect_frame_prefix_with_chunk_size(&bytes[accepted..], overhead, chunk_size)?
                .ok_or_else(|| {
                    LimboError::Corrupt("incomplete MVCC replication frame header".into())
                })?;
        header.check_frame_layout(&layout)?;
        let size = layout.stored_size();
        if size as u64 > owned - end.offset {
            return Err(LimboError::Corrupt(
                "torn frame within the published MVCC log".into(),
            ));
        }
        if size > max_bytes - accepted {
            if accepted == 0 {
                return Ok(MvccLogRead::LimitExceeded {
                    required_bytes: size as u64,
                });
            }
            break;
        }
        let frame = &bytes[accepted..accepted + size];
        let crc = verify_frame_checksum(frame, end.crc32c)?;
        end.offset += size as u64;
        end.crc32c = crc;
        accepted += size;
    }
    bytes.truncate(accepted);
    if end.offset == tip.offset && end.crc32c != tip.crc32c {
        return Err(LimboError::Corrupt(
            "MVCC log does not match its synced checksum".into(),
        ));
    }
    // Portable logging may upgrade a header in place concurrently with
    // appends. Never return a mixed generation to the receiver.
    if read_header(io, file)?.bytes() != header.bytes() {
        return Ok(MvccLogRead::SnapshotRequired);
    }
    if bytes.is_empty() && &end == tip {
        let tail_bytes = storage.logical_log_offset().saturating_sub(end.offset);
        if tail_bytes > 0 {
            return Ok(MvccLogRead::Unsynced { tail_bytes });
        }
    }
    Ok(MvccLogRead::Batch { end, bytes })
}

fn read_header(io: &Arc<dyn IO>, file: &dyn File) -> Result<ValidatedLogHeader> {
    validate_log_header(&read_range(io, file, 0, LOG_HDR_SIZE)?)
}

fn read_range(io: &Arc<dyn IO>, file: &dyn File, mut offset: u64, len: usize) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    bytes.try_reserve_exact(len).map_err(|_| {
        LimboError::InvalidArgument("replication read budget exceeds available memory".into())
    })?;
    while bytes.len() < len {
        let chunk = (len - bytes.len()).min(1024 * 1024);
        let buffer = Arc::new(Buffer::new_temporary(chunk));
        use crate::sync::atomic::{AtomicUsize, Ordering};
        let count = Arc::new(AtomicUsize::new(0));
        let read = count.clone();
        let completion = Completion::new_read(buffer.clone(), move |result| match result {
            Ok((_, 0)) => Some(CompletionError::IOError(
                std::io::ErrorKind::UnexpectedEof,
                "MVCC replication read",
            )),
            Ok((_, actual)) if actual > 0 && (actual as usize) <= chunk => {
                read.store(actual as usize, Ordering::Release);
                None
            }
            Ok(_) => Some(CompletionError::IOError(
                std::io::ErrorKind::InvalidData,
                "invalid MVCC replication read size",
            )),
            Err(_) => None,
        });
        io.wait_for_completion(file.pread(offset, completion)?)?;
        let count = count.load(Ordering::Acquire);
        bytes.extend_from_slice(&buffer.as_slice()[..count]);
        offset = offset
            .checked_add(count as u64)
            .ok_or_else(|| LimboError::Corrupt("MVCC replication file offset overflow".into()))?;
    }
    Ok(bytes)
}
