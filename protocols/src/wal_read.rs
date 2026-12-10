//! Core of the WAL read start.
//!
//! A reader pins its WAL snapshot with one of the read-mark slots. Slot 0 means
//! that the reader reads only the database file. Slots 1 to 4 hold a frame
//! number: a checkpoint does not copy frames past the smallest mark that a
//! reader holds, and it does not restart the WAL while a reader holds a slot.
//!
//! `claim_read_slot` chooses and locks a slot for one attempt. When it fails,
//! the shell retries the whole read start and asks `retry_action` how long to
//! wait first.

/// The number of read-mark slots.
pub const READ_SLOTS: usize = 5;

/// The mark of a slot that no reader uses.
pub const READMARK_NOT_USED: u32 = 0xffff_ffff;

/// The slot that a read transaction holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadSlot {
    /// Slot 0: the reader reads only the database file.
    DbFile,
    /// Slot 1 to 4, which holds a mark at or below the snapshot max frame.
    Mark(usize),
}

/// The read-mark slots and the shared WAL snapshot. Each method is one atomic
/// operation. The methods take `&mut self`, so that the core has no interior
/// mutability.
pub trait ReadSlotsShared {
    /// Try to take the slot in shared mode.
    fn try_read_slot(&mut self, idx: usize) -> bool;
    /// Try to take the slot in exclusive mode.
    fn try_write_slot(&mut self, idx: usize) -> bool;
    fn unlock_slot(&mut self, idx: usize);
    fn slot_mark(&mut self, idx: usize) -> u32;
    /// Set the mark of a slot that the caller holds in exclusive mode.
    fn set_slot_mark(&mut self, idx: usize, mark: u32);
    /// The shared WAL snapshot is still the snapshot that the reader loaded.
    fn snapshot_unchanged(&mut self) -> bool;
    /// Register the reader of the held slot `idx` where other processes can
    /// see it. When this returns false, it has released the slot.
    fn register_reader(&mut self, idx: usize) -> bool;
}

/// Choose and lock a read slot for the snapshot `max_frame`, `nbackfills`.
/// Returns None when the caller must load the snapshot again and retry.
///
/// The loops are `while` loops over an index, because Aeneas cannot translate
/// iterator adapters.
pub fn claim_read_slot<S: ReadSlotsShared>(
    sh: &mut S,
    max_frame: u64,
    nbackfills: u64,
) -> Option<ReadSlot> {
    assert!(
        max_frame <= u32::MAX as u64,
        "max_frame exceeds u32 read mark range"
    );
    let max_mark = max_frame as u32;
    // A fully backfilled WAL can be ignored: read straight from the database
    // file under slot 0. A checkpoint holds slot 0 exclusively for as long as
    // it runs. Like SQLite, a reader that cannot get it does not wait for the
    // checkpoint: it pins its snapshot with one of the other slots, which the
    // checkpoint does not touch.
    if max_frame == nbackfills && sh.try_read_slot(0) {
        if !sh.snapshot_unchanged() {
            sh.unlock_slot(0);
            return None;
        }
        if !sh.register_reader(0) {
            return None;
        }
        return Some(ReadSlot::DbFile);
    }

    // The slot with the largest mark at or below the snapshot. `found` and not
    // `mark > best_mark` alone: a mark at frame 0 is a valid candidate (the
    // empty snapshot after a RESTART or TRUNCATE checkpoint), and readers must
    // share it rather than use up the slots.
    let mut found = false;
    let mut best_idx: usize = 0;
    let mut best_mark: u32 = 0;
    let mut idx: usize = 1;
    while idx < READ_SLOTS {
        let mark = sh.slot_mark(idx);
        if mark != READMARK_NOT_USED && mark <= max_mark && (!found || mark > best_mark) {
            found = true;
            best_mark = mark;
            best_idx = idx;
        }
        idx += 1;
    }

    // No slot pins this snapshot exactly: set a free slot to it.
    if !found || best_mark < max_mark {
        let mut idx: usize = 1;
        while idx < READ_SLOTS {
            if sh.try_write_slot(idx) {
                sh.set_slot_mark(idx, max_mark);
                found = true;
                best_idx = idx;
                best_mark = max_mark;
                sh.unlock_slot(idx);
                break;
            }
            idx += 1;
        }
    }

    if !found || !sh.try_read_slot(best_idx) {
        return None;
    }
    // A writer of the slot or a checkpoint can have changed the mark or the
    // snapshot between the scan and the shared lock.
    if sh.slot_mark(best_idx) != best_mark || !sh.snapshot_unchanged() {
        sh.unlock_slot(best_idx);
        return None;
    }
    if !sh.register_reader(best_idx) {
        return None;
    }
    Some(ReadSlot::Mark(best_idx))
}

/// What the shell does before the next attempt of a read start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryAction {
    /// Retry at once.
    Now,
    /// Yield to the scheduler, then retry.
    Yield,
    /// Sleep this many microseconds, then retry.
    Sleep(u64),
    /// Give up with Busy.
    Busy,
}

/// The maximum number of retries of a read start.
pub const MAX_READ_RETRIES: u32 = 100;

/// The action before retry number `retry` (the first retry is 1). Like SQLite:
/// retries 1 to 5 are immediate, 6 to 9 yield, and from 10 the delay is
/// `(retry - 9)^2 * 39` microseconds, about 10 seconds in total.
pub fn retry_action(retry: u32) -> RetryAction {
    if retry > MAX_READ_RETRIES {
        RetryAction::Busy
    } else if retry <= 5 {
        RetryAction::Now
    } else if retry < 10 {
        RetryAction::Yield
    } else {
        let n = (retry - 9) as u64;
        RetryAction::Sleep(n * n * 39)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One process: a slot lock is a counter of shared holders, or exclusive.
    #[derive(Debug)]
    struct FakeSlots {
        marks: [u32; READ_SLOTS],
        readers: [u32; READ_SLOTS],
        exclusive: [bool; READ_SLOTS],
        changed: bool,
        register_ok: bool,
    }

    impl FakeSlots {
        fn new() -> Self {
            Self {
                marks: [
                    0,
                    READMARK_NOT_USED,
                    READMARK_NOT_USED,
                    READMARK_NOT_USED,
                    READMARK_NOT_USED,
                ],
                readers: [0; READ_SLOTS],
                exclusive: [false; READ_SLOTS],
                changed: false,
                register_ok: true,
            }
        }
        fn held(&self) -> u32 {
            self.readers.iter().sum::<u32>() + self.exclusive.iter().filter(|x| **x).count() as u32
        }
    }

    impl ReadSlotsShared for FakeSlots {
        fn try_read_slot(&mut self, idx: usize) -> bool {
            if self.exclusive[idx] {
                return false;
            }
            self.readers[idx] += 1;
            true
        }
        fn try_write_slot(&mut self, idx: usize) -> bool {
            if self.exclusive[idx] || self.readers[idx] > 0 {
                return false;
            }
            self.exclusive[idx] = true;
            true
        }
        fn unlock_slot(&mut self, idx: usize) {
            if self.exclusive[idx] {
                self.exclusive[idx] = false;
            } else {
                assert!(self.readers[idx] > 0);
                self.readers[idx] -= 1;
            }
        }
        fn slot_mark(&mut self, idx: usize) -> u32 {
            self.marks[idx]
        }
        fn set_slot_mark(&mut self, idx: usize, mark: u32) {
            assert!(self.exclusive[idx]);
            self.marks[idx] = mark;
        }
        fn snapshot_unchanged(&mut self) -> bool {
            !self.changed
        }
        fn register_reader(&mut self, idx: usize) -> bool {
            if !self.register_ok {
                self.unlock_slot(idx);
            }
            self.register_ok
        }
    }

    #[test]
    fn backfilled_wal_reads_db_file() {
        let mut sh = FakeSlots::new();
        assert_eq!(claim_read_slot(&mut sh, 7, 7), Some(ReadSlot::DbFile));
        assert_eq!(sh.readers[0], 1);
    }

    #[test]
    fn checkpoint_on_slot_zero_falls_through_to_a_mark() {
        let mut sh = FakeSlots::new();
        sh.exclusive[0] = true;
        assert_eq!(claim_read_slot(&mut sh, 7, 7), Some(ReadSlot::Mark(1)));
        assert_eq!(sh.marks[1], 7);
    }

    #[test]
    fn reader_shares_an_exact_mark() {
        let mut sh = FakeSlots::new();
        sh.marks[2] = 3;
        sh.marks[3] = 5;
        assert_eq!(claim_read_slot(&mut sh, 5, 0), Some(ReadSlot::Mark(3)));
        assert_eq!(sh.marks, [0, READMARK_NOT_USED, 3, 5, READMARK_NOT_USED]);
    }

    #[test]
    fn readers_share_a_mark_at_frame_zero() {
        let mut sh = FakeSlots::new();
        sh.exclusive[0] = true;
        sh.marks[1] = 0;
        sh.readers[1] = 1;
        sh.exclusive[2] = true;
        sh.exclusive[3] = true;
        sh.exclusive[4] = true;
        assert_eq!(claim_read_slot(&mut sh, 0, 0), Some(ReadSlot::Mark(1)));
        assert_eq!(sh.readers[1], 2);
    }

    #[test]
    fn reader_moves_a_free_slot_up_to_its_snapshot() {
        let mut sh = FakeSlots::new();
        sh.marks[1] = 3;
        sh.readers[1] = 1;
        assert_eq!(claim_read_slot(&mut sh, 9, 0), Some(ReadSlot::Mark(2)));
        assert_eq!(sh.marks[2], 9);
    }

    #[test]
    fn reader_uses_a_lower_mark_when_no_slot_is_free() {
        let mut sh = FakeSlots::new();
        sh.marks = [0, 3, 4, 2, 1];
        sh.readers = [0, 1, 1, 1, 1];
        assert_eq!(claim_read_slot(&mut sh, 9, 0), Some(ReadSlot::Mark(2)));
        assert_eq!(sh.marks, [0, 3, 4, 2, 1]);
    }

    #[test]
    fn no_slot_retries() {
        let mut sh = FakeSlots::new();
        sh.exclusive = [true; READ_SLOTS];
        assert_eq!(claim_read_slot(&mut sh, 9, 0), None);
        assert_eq!(sh.marks[1], READMARK_NOT_USED);
    }

    #[test]
    fn changed_snapshot_releases_the_slot() {
        for (max_frame, nbackfills) in [(4, 4), (4, 0)] {
            let mut sh = FakeSlots::new();
            sh.changed = true;
            assert_eq!(claim_read_slot(&mut sh, max_frame, nbackfills), None);
            assert_eq!(sh.held(), 0);
        }
    }

    #[test]
    fn failed_registration_releases_the_slot() {
        for (max_frame, nbackfills) in [(4, 4), (4, 0)] {
            let mut sh = FakeSlots::new();
            sh.register_ok = false;
            assert_eq!(claim_read_slot(&mut sh, max_frame, nbackfills), None);
            assert_eq!(sh.held(), 0);
        }
    }

    #[test]
    fn retry_schedule_matches_sqlite() {
        assert_eq!(retry_action(1), RetryAction::Now);
        assert_eq!(retry_action(5), RetryAction::Now);
        assert_eq!(retry_action(6), RetryAction::Yield);
        assert_eq!(retry_action(9), RetryAction::Yield);
        assert_eq!(retry_action(10), RetryAction::Sleep(39));
        assert_eq!(retry_action(100), RetryAction::Sleep(91 * 91 * 39));
        assert_eq!(retry_action(101), RetryAction::Busy);
    }
}
