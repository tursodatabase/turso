//! Core of the WAL recovery that runs when a database opens.
//!
//! Recovery reads the WAL header, then reads the frames in chunks. For each
//! frame the shell decodes the frame header and checks the salts and the
//! checksum. It gives the result to `RecoveryCore::frame` as a `FrameVerdict`,
//! and the core decides what to do with the frame. Only the frames up to the
//! last valid commit frame become part of the log.
//!
//! `next_action` tells the shell what to read next. The shell gives the result
//! of each read to `header_read` or `chunk_read`. When an outcome is
//! `Then::Finalize`, the shell calls `finalize` and publishes the result.

/// The size of the WAL header in bytes.
pub const WAL_HEADER_SIZE: u64 = 32;

/// The size of a WAL frame header in bytes.
pub const WAL_FRAME_HEADER_SIZE: u64 = 24;

/// The approximate size of one chunk read. A chunk holds a whole number of
/// frames.
pub const CHUNK_BYTES: u64 = 16 * 1024 * 1024;

/// What the shell found out about one frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameVerdict {
    /// The salts of the frame match the header and its checksum is correct.
    pub checksum_ok: bool,
    /// The page number in the frame header.
    pub page: u32,
    /// The database size in the frame header. It is not 0 for a commit frame.
    pub db_size: u32,
}

/// What the shell does with one frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameAction {
    /// The frame is valid and has this frame number. Keep it as pending until
    /// a commit frame ends its transaction.
    Pending(u64),
    /// The frame is a valid commit frame and has this frame number. Keep it,
    /// then publish all pending frames. This frame is the new max frame.
    Commit(u64),
    /// The frame is not valid. Stop the scan: the log ends at the last commit
    /// frame.
    Stop,
}

/// The frame number state of a scan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameScan {
    /// The number of the next frame. Frame numbers start at 1.
    pub next_frame: u64,
    /// The number of the last valid commit frame, or 0.
    pub last_commit: u64,
}

impl FrameScan {
    pub fn new() -> Self {
        Self {
            next_frame: 1,
            last_commit: 0,
        }
    }

    /// Decide what to do with the next frame.
    pub fn frame(&mut self, v: FrameVerdict) -> FrameAction {
        // A page number of 0 does not occur in a valid frame.
        if v.page == 0 || !v.checksum_ok {
            return FrameAction::Stop;
        }
        let frame = self.next_frame;
        self.next_frame += 1;
        if v.db_size > 0 {
            self.last_commit = frame;
            FrameAction::Commit(frame)
        } else {
            FrameAction::Pending(frame)
        }
    }
}

impl Default for FrameScan {
    fn default() -> Self {
        Self::new()
    }
}

/// The max frame that recovery finds in a WAL whose frames have the verdicts
/// `frames`: the last valid commit frame before the first frame that is not
/// valid. The frames after it are dropped.
///
/// The loop is a `while` loop over an index, because Aeneas cannot translate
/// iterators.
pub fn scan(frames: &[FrameVerdict]) -> u64 {
    let mut s = FrameScan::new();
    let mut i: usize = 0;
    while i < frames.len() {
        if let FrameAction::Stop = s.frame(frames[i]) {
            break;
        }
        i += 1;
    }
    s.last_commit
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    /// The shell must read the WAL header.
    Header,
    /// The shell reads the frames in chunks.
    Frames,
    /// Recovery is complete.
    Done,
}

/// What the shell does next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecoveryAction {
    /// Read the WAL header at offset 0.
    ReadHeader,
    /// Read `len` bytes at `offset` and give them to `chunk_read`.
    ReadChunk { offset: u64, len: u64 },
    /// Call `finalize`.
    Finalize,
    /// Recovery is complete.
    Done,
}

/// What the shell does after a read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Then {
    /// Ask `next_action`.
    Continue,
    /// Call `finalize`.
    Finalize,
}

/// The result of recovery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Recovered {
    /// The last valid commit frame, or 0. The frames after it are not part of
    /// the log.
    pub max_frame: u64,
    /// The WAL header is valid.
    pub header_valid: bool,
    /// The number of valid frames that the scan read, commit frames or not.
    pub frames_read: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecoveryCore {
    pub phase: Phase,
    pub file_size: u64,
    /// The page size from the WAL header, or 0 before the header is read.
    pub page_size: u64,
    /// The file offset of the next chunk.
    pub offset: u64,
    pub header_valid: bool,
    pub scan: FrameScan,
}

impl RecoveryCore {
    /// A WAL that is smaller than its header has no frames: recovery is done
    /// at once.
    pub fn new(file_size: u64) -> Self {
        let phase = if file_size < WAL_HEADER_SIZE {
            Phase::Done
        } else {
            Phase::Header
        };
        Self {
            phase,
            file_size,
            page_size: 0,
            offset: 0,
            header_valid: false,
            scan: FrameScan::new(),
        }
    }

    pub fn is_done(&self) -> bool {
        matches!(self.phase, Phase::Done)
    }

    pub fn next_action(&self) -> RecoveryAction {
        match self.phase {
            Phase::Header => RecoveryAction::ReadHeader,
            Phase::Done => RecoveryAction::Done,
            Phase::Frames => {
                if self.offset >= self.file_size {
                    return RecoveryAction::Finalize;
                }
                let frame_size = WAL_FRAME_HEADER_SIZE + self.page_size;
                let aligned = (CHUNK_BYTES / frame_size) * frame_size;
                let len = if aligned > frame_size {
                    aligned
                } else {
                    frame_size
                };
                let left = self.file_size - self.offset;
                let len = if len < left { len } else { left };
                RecoveryAction::ReadChunk {
                    offset: self.offset,
                    len,
                }
            }
        }
    }

    /// The header was read. `valid` is true when its page size and its
    /// checksum are valid.
    pub fn header_read(&mut self, valid: bool, page_size: u32) -> Then {
        assert!(matches!(self.phase, Phase::Header));
        if !valid {
            return Then::Finalize;
        }
        self.header_valid = true;
        self.page_size = page_size as u64;
        self.offset = WAL_HEADER_SIZE;
        self.phase = Phase::Frames;
        Then::Continue
    }

    /// Decide what to do with the next frame of the chunk.
    pub fn frame(&mut self, v: FrameVerdict) -> FrameAction {
        assert!(matches!(self.phase, Phase::Frames));
        self.scan.frame(v)
    }

    /// The shell has processed the first `consumed` bytes of a chunk of `len`
    /// bytes. When it processed less than the whole chunk, a frame was not
    /// valid or the chunk ends with a partial frame, so the log ends here.
    pub fn chunk_read(&mut self, consumed: u64, len: u64) -> Then {
        assert!(matches!(self.phase, Phase::Frames));
        assert!(consumed <= len);
        self.offset += consumed;
        if consumed < len || self.offset >= self.file_size {
            Then::Finalize
        } else {
            Then::Continue
        }
    }

    /// The chunk read that started at `start` is complete. When the offset
    /// did not move forward, the log ends here.
    pub fn after_chunk(&self, start: u64) -> Then {
        if matches!(self.phase, Phase::Frames) && self.offset <= start {
            Then::Finalize
        } else {
            Then::Continue
        }
    }

    /// End recovery. The frames after the last commit frame are dropped.
    pub fn finalize(&mut self) -> Recovered {
        self.phase = Phase::Done;
        Recovered {
            max_frame: self.scan.last_commit,
            header_valid: self.header_valid,
            frames_read: self.scan.next_frame - 1,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn data(page: u32) -> FrameVerdict {
        FrameVerdict {
            checksum_ok: true,
            page,
            db_size: 0,
        }
    }

    fn commit(page: u32) -> FrameVerdict {
        FrameVerdict {
            checksum_ok: true,
            page,
            db_size: 10,
        }
    }

    fn bad(page: u32) -> FrameVerdict {
        FrameVerdict {
            checksum_ok: false,
            page,
            db_size: 10,
        }
    }

    #[test]
    fn scan_empty_wal() {
        assert_eq!(scan(&[]), 0);
    }

    #[test]
    fn scan_ends_at_last_commit_frame() {
        assert_eq!(scan(&[data(1), commit(2), data(3), commit(4)]), 4);
        assert_eq!(scan(&[data(1), commit(2), data(3), data(4)]), 2);
        assert_eq!(scan(&[data(1), data(2)]), 0);
    }

    #[test]
    fn scan_stops_at_first_invalid_frame() {
        assert_eq!(scan(&[commit(1), bad(2), commit(3)]), 1);
        assert_eq!(scan(&[commit(1), data(0), commit(3)]), 1);
        assert_eq!(scan(&[bad(1), commit(2)]), 0);
    }

    #[test]
    fn frame_numbers_count_valid_frames() {
        let mut s = FrameScan::new();
        assert_eq!(s.frame(data(5)), FrameAction::Pending(1));
        assert_eq!(s.frame(commit(6)), FrameAction::Commit(2));
        assert_eq!(s.frame(bad(7)), FrameAction::Stop);
        assert_eq!(s.next_frame, 3);
        assert_eq!(s.last_commit, 2);
    }

    #[test]
    fn small_wal_is_done_at_once() {
        let mut c = RecoveryCore::new(WAL_HEADER_SIZE - 1);
        assert_eq!(c.next_action(), RecoveryAction::Done);
        assert_eq!(
            c.finalize(),
            Recovered {
                max_frame: 0,
                header_valid: false,
                frames_read: 0
            }
        );
    }

    #[test]
    fn invalid_header_finalizes() {
        let mut c = RecoveryCore::new(4096);
        assert_eq!(c.next_action(), RecoveryAction::ReadHeader);
        assert_eq!(c.header_read(false, 4096), Then::Finalize);
        let r = c.finalize();
        assert!(!r.header_valid);
        assert_eq!(r.max_frame, 0);
        assert_eq!(c.next_action(), RecoveryAction::Done);
    }

    #[test]
    fn chunks_cover_the_file_then_finalize() {
        let frame = WAL_FRAME_HEADER_SIZE + 512;
        let size = WAL_HEADER_SIZE + 3 * frame;
        let mut c = RecoveryCore::new(size);
        assert_eq!(c.header_read(true, 512), Then::Continue);
        assert_eq!(
            c.next_action(),
            RecoveryAction::ReadChunk {
                offset: WAL_HEADER_SIZE,
                len: 3 * frame
            }
        );
        assert_eq!(c.frame(data(1)), FrameAction::Pending(1));
        assert_eq!(c.frame(commit(2)), FrameAction::Commit(2));
        assert_eq!(c.frame(data(3)), FrameAction::Pending(3));
        assert_eq!(c.chunk_read(3 * frame, 3 * frame), Then::Finalize);
        let r = c.finalize();
        assert_eq!(r.max_frame, 2);
        assert_eq!(r.frames_read, 3);
        assert!(r.header_valid);
        assert_eq!(c.after_chunk(WAL_HEADER_SIZE), Then::Continue);
        assert_eq!(c.next_action(), RecoveryAction::Done);
    }

    #[test]
    fn partial_chunk_finalizes() {
        let frame = WAL_FRAME_HEADER_SIZE + 512;
        let mut c = RecoveryCore::new(WAL_HEADER_SIZE + 2 * frame + 7);
        c.header_read(true, 512);
        assert_eq!(c.frame(commit(1)), FrameAction::Commit(1));
        assert_eq!(c.frame(bad(2)), FrameAction::Stop);
        assert_eq!(c.chunk_read(frame, 2 * frame + 7), Then::Finalize);
        assert_eq!(c.finalize().max_frame, 1);
    }

    #[test]
    fn chunk_len_is_a_whole_number_of_frames() {
        let page = 4096;
        let frame = WAL_FRAME_HEADER_SIZE + page;
        let mut c = RecoveryCore::new(1 << 40);
        c.header_read(true, page as u32);
        let RecoveryAction::ReadChunk { offset, len } = c.next_action() else {
            panic!("expected a chunk read");
        };
        assert_eq!(offset, WAL_HEADER_SIZE);
        assert_eq!(len % frame, 0);
        assert!(len <= CHUNK_BYTES);
        assert_eq!(c.chunk_read(len, len), Then::Continue);
        assert_eq!(c.after_chunk(offset), Then::Continue);
        assert_eq!(c.after_chunk(offset + len), Then::Finalize);
    }
}
