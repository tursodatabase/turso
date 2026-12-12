//! The decoder of the WAL scan that recovery does when a database opens.
//! It does no IO.
//!
//! A WAL file is a header and then frames of one size. [`WalScanDecoder`]
//! has the rules of the scan: when the header is valid, which frame ends
//! the valid frames, and which frames are committed. It does not know about
//! files or completions. Its caller reads the WAL and gives the bytes to the
//! decoder:
//!
//! Call `scan`. When the call returns [`Decode::NeedData`], read the bytes
//! of the request, give them to `feed`, and make the same call again.

use rustc_hash::FxHashMap;
use turso_macros::spec;

use super::sqlite3_ondisk::{
    checksum_wal, read_u32, PageSize, WalHeader, WAL_FRAME_HEADER_SIZE, WAL_HEADER_SIZE,
};
use crate::io::{Decode, ReadRequest};
use crate::{turso_assert, CompletionError, Result};

/// What a scan of a WAL file found.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct WalScan {
    /// The header of the WAL. `None` when the file has no valid header.
    pub(super) header: Option<WalHeader>,
    /// The number of the last valid commit frame. Frame numbers start at 1.
    /// It is 0 when the WAL has no valid commit frame.
    pub(super) max_frame: u64,
    /// The checksum after frame `max_frame`. When `max_frame` is 0, it is
    /// the checksum of the header, or zeros when there is no valid header.
    pub(super) last_checksum: (u32, u32),
    /// For each page, the numbers of its frames up to `max_frame`, in
    /// ascending order.
    pub(super) frame_cache: FxHashMap<u64, Vec<u64>>,
}

pub(super) struct WalScanDecoder {
    /// Size of the WAL file, in bytes.
    file_size: u64,
    /// The largest number of bytes that the decoder asks for in one
    /// request, when one frame is not larger.
    max_read_size: usize,
    /// Number of bytes of the file that the decoder got through `feed`.
    bytes_fed: u64,
    /// The bytes of a header or of a frame that is not complete.
    partial: Vec<u8>,
    state: ScanState,
    scan: WalScan,
    /// The page number and the frame number of each valid frame after
    /// frame `scan.max_frame`. The frames are valid only when a commit
    /// frame follows them.
    uncommitted: Vec<(u64, u64)>,
}

enum ScanState {
    /// The header is not parsed.
    Header,
    /// The header is valid and the next bytes are a frame.
    Frames(FrameRules),
    /// No more frames are valid.
    End,
    /// `scan` returned the result.
    Taken,
}

/// The data that decides if the next frame is valid.
struct FrameRules {
    header: WalHeader,
    /// The checksums of this WAL use the byte order of the machine.
    use_native_endian: bool,
    /// The checksum after the last valid frame.
    checksum: (u32, u32),
    /// The number of the next frame.
    frame_no: u64,
}

impl WalScanDecoder {
    pub(super) fn new(file_size: u64, max_read_size: usize) -> Self {
        Self {
            file_size,
            max_read_size,
            bytes_fed: 0,
            partial: Vec::new(),
            state: ScanState::Header,
            scan: WalScan::default(),
            uncommitted: Vec::new(),
        }
    }

    /// Scans the WAL. Returns the result one time. Do not call it again
    /// after that.
    pub(super) fn scan(&mut self) -> Result<Decode<WalScan>> {
        turso_assert!(
            !matches!(self.state, ScanState::Taken),
            "the WAL scan already returned its result"
        );
        if let Some(request) = self.read_request() {
            return Ok(Decode::NeedData(request));
        }
        self.state = ScanState::Taken;
        Ok(Decode::Done(std::mem::take(&mut self.scan)))
    }

    /// Gives the decoder the bytes that a read of the current
    /// [`ReadRequest`] returned. `bytes` starts at the offset of the request
    /// and is not longer than the request. It can be shorter.
    ///
    /// An empty `bytes` is an error: the file is shorter than its size.
    #[spec(requires: bytes.len() <= self.read_request().map_or(0, |request| request.len))]
    pub(super) fn feed(&mut self, bytes: &[u8]) -> Result<()> {
        if bytes.is_empty() {
            return Err(CompletionError::ShortReadWalFrame {
                offset: self.bytes_fed,
                expected: self.read_request().map_or(0, |request| request.len),
                actual: 0,
            }
            .into());
        }
        self.bytes_fed += bytes.len() as u64;

        // In the usual case no header or frame is incomplete, and the frames
        // are parsed from `bytes` without a copy.
        let mut partial = std::mem::take(&mut self.partial);
        let joined = !partial.is_empty();
        if joined {
            partial.try_reserve(bytes.len())?;
            partial.extend_from_slice(bytes);
        }
        let input = if joined { partial.as_slice() } else { bytes };
        let parsed = self.parse(input);
        if matches!(self.state, ScanState::End) {
            // The scan needs no more bytes, so it keeps none.
            partial.clear();
        } else if joined {
            partial.drain(..parsed);
        } else {
            partial.try_reserve(bytes.len() - parsed)?;
            partial.extend_from_slice(&bytes[parsed..]);
        }
        self.partial = partial;
        Ok(())
    }

    /// The bytes that complete the header, or the next frames. Returns
    /// `None` when the scan is at its end: a frame was not valid, or the
    /// file does not have one more complete header or frame.
    #[spec(ensures: |out| out.is_none_or(|request| {
        request.offset == self.bytes_fed
            && request.len > 0
            && request.len as u64 <= self.file_size - self.bytes_fed
    }))]
    pub(super) fn read_request(&self) -> Option<ReadRequest> {
        let (unit_size, max_units) = match &self.state {
            ScanState::Header => (WAL_HEADER_SIZE, 1),
            ScanState::Frames(rules) => {
                let frame_size = WAL_FRAME_HEADER_SIZE + rules.header.page_size as usize;
                (frame_size, (self.max_read_size / frame_size).max(1))
            }
            ScanState::End | ScanState::Taken => return None,
        };
        let unread = self.file_size - self.bytes_fed;
        let units = (self.partial.len() as u64 + unread) / unit_size as u64;
        if units == 0 {
            return None;
        }
        let units = units.min(max_units as u64) as usize;
        Some(ReadRequest {
            offset: self.bytes_fed,
            len: units * unit_size - self.partial.len(),
        })
    }

    /// Parses the complete header and each complete frame at the start of
    /// `input`. Returns the number of bytes that it parsed.
    fn parse(&mut self, input: &[u8]) -> usize {
        let mut parsed = 0;
        loop {
            let unparsed = &input[parsed..];
            match &mut self.state {
                ScanState::Header => {
                    if unparsed.len() < WAL_HEADER_SIZE {
                        return parsed;
                    }
                    self.state = self.parse_header(&unparsed[..WAL_HEADER_SIZE]);
                    parsed += WAL_HEADER_SIZE;
                }
                ScanState::Frames(rules) => {
                    let frame_size = WAL_FRAME_HEADER_SIZE + rules.header.page_size as usize;
                    if unparsed.len() < frame_size {
                        return parsed;
                    }
                    let Some(frame) = rules.parse_frame(&unparsed[..frame_size]) else {
                        self.state = ScanState::End;
                        return parsed;
                    };
                    self.uncommitted.push((frame.page_no, frame.frame_no));
                    if frame.is_commit {
                        self.scan.max_frame = frame.frame_no;
                        self.scan.last_checksum = frame.checksum;
                        for (page_no, frame_no) in self.uncommitted.drain(..) {
                            self.scan
                                .frame_cache
                                .entry(page_no)
                                .or_default()
                                .push(frame_no);
                        }
                    }
                    parsed += frame_size;
                }
                ScanState::End | ScanState::Taken => return parsed,
            }
        }
    }

    /// Returns the state after the header: `Frames` when the header is
    /// valid, and `End` when it is not.
    fn parse_header(&mut self, bytes: &[u8]) -> ScanState {
        let header = WalHeader {
            magic: read_u32(bytes, 0),
            file_format: read_u32(bytes, 4),
            page_size: read_u32(bytes, 8),
            checkpoint_seq: read_u32(bytes, 12),
            salt_1: read_u32(bytes, 16),
            salt_2: read_u32(bytes, 20),
            checksum_1: read_u32(bytes, 24),
            checksum_2: read_u32(bytes, 28),
        };
        let use_native_endian = cfg!(target_endian = "big") == ((header.magic & 1) != 0);
        let checksum = checksum_wal(&bytes[..24], &header, (0, 0), use_native_endian);
        let valid = PageSize::new(header.page_size).is_some()
            && checksum == (header.checksum_1, header.checksum_2);
        tracing::debug!(?header, use_native_endian, valid, "WAL_SCAN header");
        if !valid {
            return ScanState::End;
        }
        self.scan.header = Some(header);
        self.scan.last_checksum = checksum;
        ScanState::Frames(FrameRules {
            header,
            use_native_endian,
            checksum,
            frame_no: 1,
        })
    }
}

/// A valid frame.
struct ValidFrame {
    page_no: u64,
    frame_no: u64,
    /// The frame is the last frame of a transaction.
    is_commit: bool,
    /// The checksum after this frame.
    checksum: (u32, u32),
}

impl FrameRules {
    /// Returns `None` when `frame` is not valid: its page number is 0, its
    /// salts are not the salts of the header, or its checksum is not the
    /// checksum of the header and of each frame up to this one.
    fn parse_frame(&mut self, frame: &[u8]) -> Option<ValidFrame> {
        let (frame_header, page) = frame.split_at(WAL_FRAME_HEADER_SIZE);
        let page_no = read_u32(frame_header, 0);
        let db_size = read_u32(frame_header, 4);
        let salts = (read_u32(frame_header, 8), read_u32(frame_header, 12));
        let frame_checksum = (read_u32(frame_header, 16), read_u32(frame_header, 20));
        let frame_no = self.frame_no;

        if page_no == 0 {
            tracing::debug!(frame_no, "WAL_SCAN stop: page number 0");
            return None;
        }
        if salts != (self.header.salt_1, self.header.salt_2) {
            tracing::debug!(frame_no, ?salts, "WAL_SCAN stop: salt mismatch");
            return None;
        }
        let checksum = checksum_wal(
            &frame_header[..8],
            &self.header,
            self.checksum,
            self.use_native_endian,
        );
        let checksum = checksum_wal(page, &self.header, checksum, self.use_native_endian);
        if checksum != frame_checksum {
            tracing::debug!(frame_no, "WAL_SCAN stop: checksum mismatch");
            return None;
        }

        self.checksum = checksum;
        self.frame_no += 1;
        // A commit frame has the size of the database after the transaction.
        let is_commit = db_size > 0;
        if is_commit {
            tracing::debug!(frame_no, page_no, db_size, "WAL_SCAN commit");
        }
        Some(ValidFrame {
            page_no: page_no as u64,
            frame_no,
            is_commit,
            checksum,
        })
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::storage::sqlite3_ondisk::{WAL_MAGIC_BE, WAL_MAGIC_LE};
    use crate::LimboError;
    use quickcheck::{Arbitrary, Gen};
    use quickcheck_macros::quickcheck;
    // The test data uses the global allocator, as quickcheck does.
    use std::vec;
    use std::vec::Vec;

    const SALTS: (u32, u32) = (0x1234_5678, 0x9abc_def0);

    /// A frame of a test WAL: the page number, and if it is a commit frame.
    pub(in crate::storage) type TestFrame = (u8, bool);

    /// A generated WAL file.
    #[derive(Debug, Clone)]
    pub(in crate::storage) struct TestWal {
        pub(in crate::storage) page_size: usize,
        pub(in crate::storage) frames: Vec<TestFrame>,
        /// The file.
        pub(in crate::storage) bytes: Vec<u8>,
        /// The checksum after the header and after each frame.
        pub(in crate::storage) checksums: Vec<(u32, u32)>,
    }

    impl Arbitrary for TestWal {
        fn arbitrary(g: &mut Gen) -> Self {
            let magic = *g.choose(&[WAL_MAGIC_LE, WAL_MAGIC_BE]).unwrap();
            let page_size = *g.choose(&[512, 1024, 4096]).unwrap();
            let frames = Vec::<TestFrame>::arbitrary(g);
            write_wal(magic, page_size, SALTS, &frames)
        }
    }

    impl TestWal {
        fn frame_size(&self) -> usize {
            WAL_FRAME_HEADER_SIZE + self.page_size
        }

        /// The scan of this WAL when only the first `valid_frames` frames
        /// are valid.
        pub(in crate::storage) fn expected_scan(&self, valid_frames: usize) -> WalScan {
            let max_frame = self.frames[..valid_frames]
                .iter()
                .rposition(|frame| frame.1)
                .map_or(0, |i| i + 1);
            let mut frame_cache: FxHashMap<u64, Vec<u64>> = FxHashMap::default();
            for (i, frame) in self.frames[..max_frame].iter().enumerate() {
                frame_cache
                    .entry(page_no(frame) as u64)
                    .or_default()
                    .push(i as u64 + 1);
            }
            WalScan {
                header: Some(read_header(&self.bytes)),
                max_frame: max_frame as u64,
                last_checksum: self.checksums[max_frame],
                frame_cache,
            }
        }
    }

    fn page_no(frame: &TestFrame) -> u32 {
        frame.0 as u32 + 1
    }

    fn use_native_endian(magic: u32) -> bool {
        cfg!(target_endian = "big") == ((magic & 1) != 0)
    }

    fn read_header(wal: &[u8]) -> WalHeader {
        WalHeader {
            magic: read_u32(wal, 0),
            file_format: read_u32(wal, 4),
            page_size: read_u32(wal, 8),
            checkpoint_seq: read_u32(wal, 12),
            salt_1: read_u32(wal, 16),
            salt_2: read_u32(wal, 20),
            checksum_1: read_u32(wal, 24),
            checksum_2: read_u32(wal, 28),
        }
    }

    fn write_wal(magic: u32, page_size: usize, salts: (u32, u32), frames: &[TestFrame]) -> TestWal {
        let native = use_native_endian(magic);
        // `checksum_wal` does not read its header argument.
        let header = WalHeader::default();
        let mut wal = Vec::new();
        for field in [magic, 3007000, page_size as u32, 7, salts.0, salts.1] {
            wal.extend_from_slice(&field.to_be_bytes());
        }
        let mut checksum = checksum_wal(&wal, &header, (0, 0), native);
        wal.extend_from_slice(&checksum.0.to_be_bytes());
        wal.extend_from_slice(&checksum.1.to_be_bytes());
        let mut checksums = vec![checksum];

        for (i, frame) in frames.iter().enumerate() {
            let mut frame_header = Vec::new();
            let db_size = if frame.1 { 100 } else { 0 };
            for field in [page_no(frame), db_size, salts.0, salts.1] {
                frame_header.extend_from_slice(&field.to_be_bytes());
            }
            let page = vec![i as u8; page_size];
            checksum = checksum_wal(&frame_header[..8], &header, checksum, native);
            checksum = checksum_wal(&page, &header, checksum, native);
            frame_header.extend_from_slice(&checksum.0.to_be_bytes());
            frame_header.extend_from_slice(&checksum.1.to_be_bytes());
            wal.extend_from_slice(&frame_header);
            wal.extend_from_slice(&page);
            checksums.push(checksum);
        }
        TestWal {
            page_size,
            frames: frames.to_vec(),
            bytes: wal,
            checksums,
        }
    }

    fn small_wal(frames: &[TestFrame]) -> TestWal {
        write_wal(WAL_MAGIC_LE, 512, SALTS, frames)
    }

    /// Scans `wal`. Answers each request with at most `feed_size()` bytes.
    /// Checks that each request continues the file, stays in it and is not
    /// larger than the limit, and that the decoder keeps less than one
    /// frame in memory.
    fn scan(
        wal: &[u8],
        max_read_size: usize,
        mut feed_size: impl FnMut() -> usize,
    ) -> Result<WalScan> {
        let mut decoder = WalScanDecoder::new(wal.len() as u64, max_read_size);
        let mut fed = 0;
        loop {
            match decoder.scan()? {
                Decode::Done(scan) => return Ok(scan),
                Decode::NeedData(request) => {
                    let unit_size = match &decoder.state {
                        ScanState::Frames(rules) => {
                            WAL_FRAME_HEADER_SIZE + rules.header.page_size as usize
                        }
                        _ => WAL_HEADER_SIZE,
                    };
                    assert_eq!(request.offset, fed as u64);
                    assert!(request.len > 0, "request for no bytes");
                    assert!(fed + request.len <= wal.len(), "request past the file end");
                    assert!(
                        request.len <= max_read_size.max(unit_size),
                        "request larger than the limit"
                    );
                    assert_eq!(
                        (decoder.partial.len() + request.len) % unit_size,
                        0,
                        "request does not end at the end of a frame"
                    );
                    let len = feed_size().min(request.len);
                    decoder.feed(&wal[fed..fed + len])?;
                    fed += len;
                    assert!(
                        decoder.partial.len() < unit_size,
                        "a complete frame in memory"
                    );
                }
            }
        }
    }

    pub(in crate::storage) fn scan_whole(wal: &[u8]) -> WalScan {
        scan(wal, usize::MAX, || usize::MAX).unwrap()
    }

    /// Gives the feed sizes of a scan from generated numbers. A scan that
    /// needs more sizes than `sizes` has uses them again.
    fn feed_sizes(sizes: Vec<u16>) -> impl FnMut() -> usize {
        let mut sizes = sizes.into_iter().cycle();
        move || sizes.next().map_or(1, |size| size as usize + 1)
    }

    #[quickcheck]
    fn prop_scan_does_not_depend_on_read_sizes(
        wal: TestWal,
        max_read_size: u16,
        feeds: Vec<u16>,
    ) -> bool {
        let expected = wal.expected_scan(wal.frames.len());
        let split = scan(&wal.bytes, max_read_size as usize, feed_sizes(feeds)).unwrap();
        scan_whole(&wal.bytes) == expected && split == expected
    }

    #[quickcheck]
    fn prop_damaged_frame_ends_the_scan(
        wal: TestWal,
        damage_offset: usize,
        damage: u8,
        feeds: Vec<u16>,
    ) -> bool {
        if wal.frames.is_empty() {
            return true;
        }
        let mut bytes = wal.bytes.clone();
        let damage_offset = damage_offset % (bytes.len() - WAL_HEADER_SIZE);
        bytes[WAL_HEADER_SIZE + damage_offset] ^= damage | 1;
        // The frames before the damaged frame stay valid. The damaged frame
        // and each frame after it are not valid.
        let expected = wal.expected_scan(damage_offset / wal.frame_size());
        scan(&bytes, 4 * wal.frame_size(), feed_sizes(feeds)).unwrap() == expected
    }

    #[quickcheck]
    fn prop_cut_file_keeps_the_complete_frames(wal: TestWal, cut: usize, feeds: Vec<u16>) -> bool {
        let cut = cut % (wal.bytes.len() + 1);
        let found = scan(&wal.bytes[..cut], 4 * wal.frame_size(), feed_sizes(feeds)).unwrap();
        if cut < WAL_HEADER_SIZE {
            return found == WalScan::default();
        }
        found == wal.expected_scan((cut - WAL_HEADER_SIZE) / wal.frame_size())
    }

    #[quickcheck]
    fn prop_damaged_header_gives_an_empty_scan(
        wal: TestWal,
        damage_offset: usize,
        damage: u8,
    ) -> bool {
        let mut bytes = wal.bytes;
        bytes[damage_offset % WAL_HEADER_SIZE] ^= damage | 1;
        scan_whole(&bytes) == WalScan::default()
    }

    /// After a checkpoint, a writer starts the WAL again from its start
    /// with new salts. The frames of the WAL before stay in the file after
    /// the new frames.
    #[quickcheck]
    fn prop_frames_of_the_wal_before_a_restart_are_not_in_the_scan(
        old_frames: Vec<TestFrame>,
        new_frames: Vec<TestFrame>,
        feeds: Vec<u16>,
    ) -> bool {
        let old = write_wal(WAL_MAGIC_LE, 512, (SALTS.0 - 1, 99), &old_frames);
        let new = write_wal(WAL_MAGIC_LE, 512, SALTS, &new_frames);
        let mut bytes = old.bytes;
        if bytes.len() < new.bytes.len() {
            bytes.resize(new.bytes.len(), 0);
        }
        bytes[..new.bytes.len()].copy_from_slice(&new.bytes);
        let expected = new.expected_scan(new.frames.len());
        scan(&bytes, 4 * new.frame_size(), feed_sizes(feeds)).unwrap() == expected
    }

    /// The oracle is the recovery of SQLite: `PRAGMA wal_checkpoint` gives
    /// the number of the last valid commit frame of the WAL.
    #[quickcheck]
    fn prop_scan_finds_the_last_commit_frame_that_sqlite_finds(
        cut: usize,
        damage: Option<(usize, u8)>,
    ) -> bool {
        static SOURCE: std::sync::OnceLock<(Vec<u8>, Vec<u8>)> = std::sync::OnceLock::new();
        let (db, wal) = SOURCE.get_or_init(|| {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("source.db");
            let conn = rusqlite::Connection::open(&path).unwrap();
            conn.execute_batch(
                "PRAGMA page_size=512;
                 PRAGMA journal_mode=WAL;
                 CREATE TABLE t(x);
                 PRAGMA wal_checkpoint(TRUNCATE);
                 INSERT INTO t VALUES (1);
                 INSERT INTO t VALUES (zeroblob(3000));
                 BEGIN; INSERT INTO t VALUES (2); INSERT INTO t VALUES (zeroblob(5000)); COMMIT;
                 INSERT INTO t VALUES (3);",
            )
            .unwrap();
            let files = (
                std::fs::read(&path).unwrap(),
                std::fs::read(dir.path().join("source.db-wal")).unwrap(),
            );
            assert!(files.1.len() > WAL_HEADER_SIZE + 20 * (WAL_FRAME_HEADER_SIZE + 512));
            files
        });

        let mut wal = wal[..wal.len() - cut % wal.len()].to_vec();
        if let Some((offset, damage)) = damage {
            let offset = offset % wal.len();
            wal[offset] ^= damage | 1;
        }

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("copy.db");
        std::fs::write(&path, db).unwrap();
        std::fs::write(dir.path().join("copy.db-wal"), &wal).unwrap();
        let conn = rusqlite::Connection::open(&path).unwrap();
        let sqlite_max_frame: i64 = conn
            .query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |row| row.get(1))
            .unwrap();

        scan_whole(&wal).max_frame as i64 == sqlite_max_frame
    }

    #[test]
    fn frames_after_the_last_commit_frame_are_not_in_the_scan() {
        let wal = small_wal(&[(1, false), (2, true), (1, false), (3, false)]);
        let found = scan_whole(&wal.bytes);
        assert_eq!(found.max_frame, 2);
        assert_eq!(found.last_checksum, wal.checksums[2]);
        assert_eq!(found.frame_cache.get(&2), Some(&vec![1]));
        assert_eq!(found.frame_cache.get(&3), Some(&vec![2]));
        assert_eq!(found.frame_cache.len(), 2);
    }

    #[test]
    fn page_keeps_its_frames_in_ascending_order() {
        let wal = small_wal(&[(5, true), (5, false), (9, false), (5, true)]);
        let found = scan_whole(&wal.bytes);
        assert_eq!(found.frame_cache.get(&6), Some(&vec![1, 2, 4]));
        assert_eq!(found.frame_cache.get(&10), Some(&vec![3]));
    }

    /// The checksum of a frame does not include its salts, so only the salt
    /// rule refuses this frame.
    #[test]
    fn frame_with_other_salts_ends_the_scan() {
        let wal = small_wal(&[(1, true), (2, true), (3, true)]);
        let mut bytes = wal.bytes.clone();
        let salt_offset = WAL_HEADER_SIZE + wal.frame_size() + 8;
        bytes[salt_offset..salt_offset + 4].copy_from_slice(&(SALTS.0 - 1).to_be_bytes());
        assert_eq!(scan_whole(&bytes), wal.expected_scan(1));
    }

    #[test]
    fn frame_of_page_0_ends_the_scan() {
        let frames = [(1, true), (2, true)];
        let mut wal = small_wal(&frames);
        // Write the second frame again as a valid frame of page 0.
        let frame_offset = WAL_HEADER_SIZE + wal.frame_size();
        let native = use_native_endian(WAL_MAGIC_LE);
        let header = WalHeader::default();
        wal.bytes[frame_offset..frame_offset + 4].fill(0);
        let frame = &wal.bytes[frame_offset..];
        let checksum = checksum_wal(&frame[..8], &header, wal.checksums[1], native);
        let checksum = checksum_wal(&frame[WAL_FRAME_HEADER_SIZE..], &header, checksum, native);
        wal.bytes[frame_offset + 16..frame_offset + 20].copy_from_slice(&checksum.0.to_be_bytes());
        wal.bytes[frame_offset + 20..frame_offset + 24].copy_from_slice(&checksum.1.to_be_bytes());
        assert_eq!(scan_whole(&wal.bytes), wal.expected_scan(1));
    }

    #[test]
    fn largest_page_size_is_valid() {
        let wal = write_wal(
            WAL_MAGIC_BE,
            65536,
            SALTS,
            &[(1, true), (2, false), (3, true)],
        );
        assert_eq!(scan_whole(&wal.bytes), wal.expected_scan(3));
    }

    #[test]
    fn header_with_no_frames_is_valid() {
        let wal = small_wal(&[]);
        let found = scan_whole(&wal.bytes);
        assert!(found.header.is_some());
        assert_eq!(found.max_frame, 0);
        assert_eq!(found.last_checksum, wal.checksums[0]);
        assert!(found.frame_cache.is_empty());
    }

    #[test]
    fn header_with_a_page_size_that_is_not_valid_gives_an_empty_scan() {
        // The checksum of the header is correct for the page size.
        let wal = write_wal(WAL_MAGIC_LE, 513, SALTS, &[]);
        assert_eq!(scan_whole(&wal.bytes), WalScan::default());
    }

    #[test]
    fn read_of_no_bytes_is_an_error() {
        let wal = small_wal(&[(1, true)]);
        let mut decoder = WalScanDecoder::new(wal.bytes.len() as u64, usize::MAX);
        assert!(matches!(decoder.scan(), Ok(Decode::NeedData(_))));
        decoder.feed(&wal.bytes[..WAL_HEADER_SIZE]).unwrap();
        assert!(matches!(decoder.scan(), Ok(Decode::NeedData(_))));
        let expected = wal.frame_size();
        assert!(matches!(
            decoder.feed(&[]),
            Err(LimboError::CompletionError(
                CompletionError::ShortReadWalFrame {
                    offset: 32,
                    expected: e,
                    actual: 0
                }
            )) if e == expected
        ));
    }

    #[test]
    fn requests_have_whole_frames_up_to_the_limit() {
        let wal = small_wal(&[(1, true); 5]);
        let frame_size = wal.frame_size();
        let mut decoder = WalScanDecoder::new(wal.bytes.len() as u64, 2 * frame_size + 100);
        let mut requests = Vec::new();
        let mut fed = 0;
        while let Decode::NeedData(request) = decoder.scan().unwrap() {
            decoder.feed(&wal.bytes[fed..fed + request.len]).unwrap();
            fed += request.len;
            requests.push(request.len);
        }
        assert_eq!(
            requests,
            vec![WAL_HEADER_SIZE, 2 * frame_size, 2 * frame_size, frame_size]
        );
    }
}
