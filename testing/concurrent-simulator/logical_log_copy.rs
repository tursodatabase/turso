//! Checks the copies of the MVCC logical log that
//! `Connection::read_mvcc_logical_log` returns.
//!
//! The simulator reads a copy at random points between the steps of other
//! fibers: for example while a commit has written a frame but not yet moved
//! the log offset, or while a checkpoint is stopped at a yield point. The read
//! waits for its I/O in one step, so no other fiber runs during a read, and
//! these checks do not find races inside the read. The tests in
//! `tests/integration/mvcc/logical_log_copy.rs` change the log from inside the
//! read, and the shuttle test in `testing/stress` runs the read on a thread
//! next to writes and checkpoints.
//!
//! Each copy must be a log that recovery accepts, must hold the bytes that the
//! log file holds at the time of the read, and the copies of one log must only
//! grow.

use anyhow::{Context, ensure};
use turso_core::mvcc::persistent_storage::LogicalLogCopy;
use turso_core::mvcc::persistent_storage::logical_log::LOG_HDR_SIZE;
use turso_core::mvcc::persistent_storage::logical_log::frame_codec::{
    inspect_frame_prefix, validate_frame_into, validate_log_header,
};

/// Keeps the last copy that the check accepted, to compare the next copy with
/// it.
#[derive(Default)]
pub struct LogicalLogCopyChecker {
    /// The last accepted copy since the database was opened.
    last: Option<LogicalLogCopy>,
    /// The number of accepted copies.
    pub copies: usize,
    /// The number of accepted copies that hold at least one frame.
    pub copies_with_frames: usize,
    /// The number of accepted copies whose salt is different from the salt of
    /// the copy before them, that is, copies of a new log.
    pub new_logs: usize,
    /// The number of reads that returned `Busy`.
    pub busy: usize,
}

impl LogicalLogCopyChecker {
    /// Forgets the last copy. Call this when the database is opened again,
    /// because recovery can checkpoint the log and start a new one.
    pub(crate) fn reset(&mut self) {
        self.last = None;
    }

    /// Checks `copy`, and compares it with `log_file`, the bytes of the log
    /// file at the time of the read, and with the last accepted copy.
    pub(crate) fn check(&mut self, copy: LogicalLogCopy, log_file: &[u8]) -> anyhow::Result<()> {
        check_copy(&copy)?;
        check_copy_against_file(&copy, log_file)?;
        if let Some(last) = &self.last {
            if copy.salt.is_some() && copy.salt == last.salt {
                ensure!(
                    copy.frames.starts_with(&last.frames),
                    "a copy of the logical log with salt {:?} is not an extension of the \
                     copy before it: the earlier copy has {} bytes of frames, the new copy \
                     has {} bytes",
                    copy.salt,
                    last.frames.len(),
                    copy.frames.len()
                );
            } else if copy.salt != last.salt {
                self.new_logs += 1;
            }
        }
        self.copies += 1;
        if !copy.frames.is_empty() {
            self.copies_with_frames += 1;
        }
        self.last = Some(copy);
        Ok(())
    }
}

/// Checks that `copy` is a log that recovery accepts: a valid header, and
/// whole frames whose chained CRCs start from the salt of that header.
fn check_copy(copy: &LogicalLogCopy) -> anyhow::Result<()> {
    let Some(header_bytes) = &copy.header else {
        ensure!(
            copy.salt.is_none() && copy.frames.is_empty() && copy.end_offset == 0,
            "a copy with no header must have no salt, no frames and end offset 0: {}",
            describe(copy)
        );
        return Ok(());
    };
    let header = validate_log_header(header_bytes).context("the copy has an invalid header")?;
    ensure!(
        copy.salt.is_some(),
        "a copy with a header must have a salt: {}",
        describe(copy)
    );
    if copy.frames.is_empty() {
        ensure!(
            copy.end_offset == 0 || copy.end_offset == LOG_HDR_SIZE as u64,
            "a copy with no frames must end at 0 or at the end of the header: {}",
            describe(copy)
        );
        return Ok(());
    }
    ensure!(
        copy.end_offset == (LOG_HDR_SIZE + copy.frames.len()) as u64,
        "the end offset of the copy is not the header size plus the frame bytes: {}",
        describe(copy)
    );

    let mut crc = header.initial_crc();
    let mut start = 0;
    let mut plaintext = Vec::new();
    while start < copy.frames.len() {
        let rest = &copy.frames[start..];
        let layout = inspect_frame_prefix(rest, None)
            .with_context(|| format!("invalid frame header at frame byte {start}"))?
            .with_context(|| {
                format!(
                    "the copy ends inside the header of the frame at frame byte {start}: {}",
                    describe(copy)
                )
            })?;
        ensure!(
            layout.stored_size() <= rest.len(),
            "the copy ends inside the frame at frame byte {start}, which has {} bytes: {}",
            layout.stored_size(),
            describe(copy)
        );
        let frame = validate_frame_into(
            &header,
            (LOG_HDR_SIZE + start) as u64,
            &rest[..layout.stored_size()],
            crc,
            None,
            &mut plaintext,
        )
        .with_context(|| format!("invalid frame at frame byte {start}: {}", describe(copy)))?;
        crc = frame.source_crc();
        start += layout.stored_size();
    }
    Ok(())
}

/// Checks that `copy` holds the bytes of the log file. No other fiber runs
/// during the read, so the file cannot change between the read and this check.
fn check_copy_against_file(copy: &LogicalLogCopy, log_file: &[u8]) -> anyhow::Result<()> {
    ensure!(
        copy.header_in_file == (log_file.len() >= LOG_HDR_SIZE),
        "the copy says header_in_file {}, but the log file has {} bytes: {}",
        copy.header_in_file,
        log_file.len(),
        describe(copy)
    );
    if copy.header_in_file {
        ensure!(
            copy.header.as_ref().map(|header| &header[..]) == Some(&log_file[..LOG_HDR_SIZE]),
            "the header of the copy is not the header in the log file: {}",
            describe(copy)
        );
    }
    if !copy.frames.is_empty() {
        ensure!(
            log_file.get(LOG_HDR_SIZE..LOG_HDR_SIZE + copy.frames.len()) == Some(&copy.frames[..]),
            "the frames of the copy are not the bytes of the log file, which has {} bytes: {}",
            log_file.len(),
            describe(copy)
        );
    }
    Ok(())
}

/// Describes a copy in the error of a failed check.
fn describe(copy: &LogicalLogCopy) -> String {
    format!(
        "header {}, salt {:?}, header_in_file {}, {} bytes of frames, end_offset {}",
        if copy.header.is_some() {
            "present"
        } else {
            "absent"
        },
        copy.salt,
        copy.header_in_file,
        copy.frames.len(),
        copy.end_offset
    )
}
