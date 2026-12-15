//! Core of the WAL checkpoint.
//!
//! A checkpoint has two parts. `WalCkptCore` runs in the WAL: it takes the
//! checkpoint guard, chooses the frames that it can copy, syncs the WAL, lets
//! the shell copy the frames into the database file, and, for RESTART and
//! TRUNCATE, locks the read-mark slots for the restart. `PagerCkptCore` runs in
//! the pager after it: it syncs the database file, publishes the new backfill
//! position, starts the new WAL generation and truncates the files.
//!
//! The order of the durability steps is the reason for the cores:
//! - The WAL is synced before a frame is copied into the database file.
//! - The database file is synced before the backfill position is published and
//!   before the WAL restarts.
//! - The WAL is truncated only after the database file is synced.

use crate::wal_read::{ReadSlotsShared, READMARK_NOT_USED, READ_SLOTS};

/// The checkpoint mode. `upper` is the largest frame that the checkpoint may
/// copy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CkptMode {
    Passive { upper: Option<u64> },
    Full,
    Restart,
    Truncate { upper: Option<u64> },
}

/// The mode starts a new WAL generation after the copy.
pub fn restarts_log(mode: CkptMode) -> bool {
    match mode {
        CkptMode::Restart => true,
        CkptMode::Truncate { .. } => true,
        CkptMode::Passive { .. } => false,
        CkptMode::Full => false,
    }
}

/// The mode must copy all frames of the WAL, and it blocks new writers while
/// it runs.
pub fn requires_all(mode: CkptMode) -> bool {
    match mode {
        CkptMode::Passive { .. } => false,
        CkptMode::Full => true,
        CkptMode::Restart => true,
        CkptMode::Truncate { .. } => true,
    }
}

fn is_truncate(mode: CkptMode) -> bool {
    match mode {
        CkptMode::Truncate { .. } => true,
        CkptMode::Passive { .. } => false,
        CkptMode::Full => false,
        CkptMode::Restart => false,
    }
}

/// Why a checkpoint failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CkptError {
    /// A lock or a reader blocks the checkpoint.
    Busy,
    /// An effect failed. The shell keeps the real error.
    Io,
}

/// The result of the WAL part of a checkpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CkptResult {
    /// The max frame of the WAL when the copy ended.
    pub wal_max: u64,
    /// All frames up to this frame are in the database file.
    pub total: u64,
    /// The number of frames that this checkpoint copied.
    pub backfilled: u64,
    /// The checkpoint holds the read-mark slots for the restart. Only the
    /// pager part takes them, after the database file is durable.
    pub restart_held: bool,
    /// The checkpoint still holds the checkpoint guard.
    pub guard_held: bool,
}

/// The read-mark slots, with what the checkpoint must know about readers in
/// other processes.
pub trait CkptSlotsShared: ReadSlotsShared {
    /// Lower `max_safe` to the frames that readers outside the slots need.
    fn extra_reader_limit(&mut self, max_safe: u64) -> u64;
    /// A reader in another process reads from the WAL.
    fn cross_process_wal_readers(&mut self) -> bool;
    /// The restart lock sets the marks of slots 1 to 4 to `READMARK_NOT_USED`.
    fn restart_clears_marks(&mut self) -> bool;
}

/// The largest frame that the checkpoint can copy without a change to a page
/// that a reader reads from the database file. A slot that no reader holds
/// moves up to the safe frame (slot 1) or becomes free (slots 2 to 4).
pub fn max_safe_frame<S: CkptSlotsShared>(sh: &mut S, max_frame: u64) -> u64 {
    assert!(
        max_frame <= u32::MAX as u64,
        "max_frame exceeds u32 read mark range"
    );
    let mut max_safe = max_frame;
    let mut idx: usize = 1;
    while idx < READ_SLOTS {
        let mark = sh.slot_mark(idx);
        if (mark as u64) < max_safe {
            if sh.try_write_slot(idx) {
                if idx == 1 {
                    sh.set_slot_mark(idx, max_safe as u32);
                } else {
                    sh.set_slot_mark(idx, READMARK_NOT_USED);
                }
                sh.unlock_slot(idx);
            } else {
                max_safe = mark as u64;
            }
        }
        idx += 1;
    }
    sh.extra_reader_limit(max_safe)
}

/// Lock the slots 1 to 4 in exclusive mode for a restart of the WAL. Returns
/// false, with no slot held, when a reader uses the WAL.
pub fn lock_restart<S: CkptSlotsShared>(sh: &mut S) -> bool {
    let clears = sh.restart_clears_marks();
    let mut idx: usize = 1;
    while idx < READ_SLOTS {
        if !sh.try_write_slot(idx) {
            let mut held: usize = 1;
            while held < idx {
                sh.unlock_slot(held);
                held += 1;
            }
            return false;
        }
        if clears {
            sh.set_slot_mark(idx, READMARK_NOT_USED);
        }
        idx += 1;
    }
    // Readers in other processes do not hold the slots. The restart must not
    // reset the WAL under them.
    if sh.cross_process_wal_readers() {
        let mut held: usize = 1;
        while held < READ_SLOTS {
            sh.unlock_slot(held);
            held += 1;
        }
        return false;
    }
    true
}

/// The shared state of the WAL part. Each method is one atomic operation.
pub trait WalCkptShared: CkptSlotsShared {
    fn max_frame(&mut self) -> u64;
    fn nbackfills(&mut self) -> u64;
    /// Take the checkpoint guard. `writer` also blocks writers. Returns false
    /// when the guard is busy.
    fn acquire_guard(&mut self, writer: bool) -> bool;
    fn release_guard(&mut self);
    /// The largest frame that a checkpoint may copy, if a cap is set.
    fn frame_cap(&mut self) -> Option<u64>;
    /// Make the frame cache entries of earlier checkpoints stale.
    fn bump_epoch(&mut self);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalCkptCfg {
    pub mode: CkptMode,
    pub sync_off: bool,
    /// The caller already holds the checkpoint lock (VACUUM).
    pub held_lock: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalCkptPhase {
    Start,
    AwaitPages,
    AwaitSyncWal,
    AwaitBackfill,
    DetermineResult,
    Finalize,
    Done,
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalCkptEffect {
    /// Collect the latest frame of each page in `min_frame..=max_frame`.
    /// The result is `Pages(count)`.
    PrepareBackfill { min_frame: u64, max_frame: u64 },
    /// Sync the WAL file.
    SyncWal,
    /// Copy the collected frames into the database file.
    Backfill,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalCkptEffectResult {
    Ok,
    Pages(u64),
    Err,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalCkptStep {
    Emit(WalCkptEffect),
    Done(CkptResult),
    Failed(CkptError),
}

#[derive(Debug)]
pub struct WalCkptCore {
    pub phase: WalCkptPhase,
    cfg: WalCkptCfg,
    min_frame: u64,
    max_frame: u64,
    wal_max: u64,
    guard_held: bool,
    result: Option<WalCkptEffectResult>,
}

impl WalCkptCore {
    pub fn new(cfg: WalCkptCfg) -> Self {
        Self {
            phase: WalCkptPhase::Start,
            cfg,
            min_frame: 0,
            max_frame: 0,
            wal_max: 0,
            guard_held: false,
            result: None,
        }
    }

    pub fn step<S: WalCkptShared>(&mut self, sh: &mut S) -> WalCkptStep {
        loop {
            if let Some(s) = self.step_once(sh) {
                return s;
            }
        }
    }

    pub fn complete(&mut self, r: WalCkptEffectResult) {
        assert!(self.result.is_none(), "effect result already set");
        self.result = Some(r);
    }

    fn step_once<S: WalCkptShared>(&mut self, sh: &mut S) -> Option<WalCkptStep> {
        match self.phase {
            WalCkptPhase::Start => self.start(sh),
            WalCkptPhase::AwaitPages => match self.take_result() {
                WalCkptEffectResult::Pages(n) => {
                    // Commits under synchronous=NORMAL do not sync the WAL, so
                    // the checkpoint syncs it before the copy.
                    if n > 0 && !self.cfg.sync_off {
                        self.emit(WalCkptPhase::AwaitSyncWal, WalCkptEffect::SyncWal)
                    } else {
                        self.emit(WalCkptPhase::AwaitBackfill, WalCkptEffect::Backfill)
                    }
                }
                WalCkptEffectResult::Err => self.fail_with(sh, CkptError::Io),
                WalCkptEffectResult::Ok => panic!("unexpected effect result"),
            },
            WalCkptPhase::AwaitSyncWal => match self.take_result() {
                WalCkptEffectResult::Ok => {
                    self.emit(WalCkptPhase::AwaitBackfill, WalCkptEffect::Backfill)
                }
                WalCkptEffectResult::Err => self.fail_with(sh, CkptError::Io),
                WalCkptEffectResult::Pages(_) => panic!("unexpected effect result"),
            },
            WalCkptPhase::AwaitBackfill => match self.take_result() {
                WalCkptEffectResult::Ok => {
                    self.phase = WalCkptPhase::DetermineResult;
                    None
                }
                WalCkptEffectResult::Err => self.fail_with(sh, CkptError::Io),
                WalCkptEffectResult::Pages(_) => panic!("unexpected effect result"),
            },
            WalCkptPhase::DetermineResult => self.determine_result(sh),
            WalCkptPhase::Finalize => self.finalize(sh),
            WalCkptPhase::Done => panic!("step after done"),
            WalCkptPhase::Failed => panic!("step after failure"),
        }
    }

    fn start<S: WalCkptShared>(&mut self, sh: &mut S) -> Option<WalCkptStep> {
        let max_frame = sh.max_frame();
        let nbackfills = sh.nbackfills();
        if self.cfg.held_lock {
            assert!(
                max_frame > nbackfills,
                "held checkpoint-lock path requires WAL frames to backfill"
            );
        }
        if max_frame <= nbackfills && !restarts_log(self.cfg.mode) {
            // No frame to copy and no restart: nothing to do.
            return self.finish(CkptResult {
                wal_max: max_frame,
                total: nbackfills,
                backfilled: 0,
                restart_held: false,
                guard_held: false,
            });
        }
        if !sh.acquire_guard(requires_all(self.cfg.mode)) {
            return self.fail_with(sh, CkptError::Busy);
        }
        self.guard_held = true;
        let snapshot_max = sh.max_frame();
        let mut max = max_safe_frame(sh, snapshot_max);
        let nbackfills = sh.nbackfills();
        match self.cfg.mode {
            CkptMode::Truncate { upper: Some(upper) } => {
                if max > upper {
                    return self.fail_with(sh, CkptError::Busy);
                }
            }
            CkptMode::Passive { upper: Some(upper) } => {
                if max > upper {
                    max = upper;
                }
            }
            _ => {}
        }
        // With a cap, FULL, RESTART and TRUNCATE copy the frames up to the cap
        // and then return Busy, as they do when a reader holds an older
        // snapshot. The cap never moves the backfill position back.
        if let Some(cap) = sh.frame_cap() {
            if max > cap {
                max = cap;
            }
            if max < nbackfills {
                max = nbackfills;
            }
        }
        self.min_frame = nbackfills + 1;
        self.max_frame = max;
        self.emit(
            WalCkptPhase::AwaitPages,
            WalCkptEffect::PrepareBackfill {
                min_frame: self.min_frame,
                max_frame: self.max_frame,
            },
        )
    }

    fn determine_result<S: WalCkptShared>(&mut self, sh: &mut S) -> Option<WalCkptStep> {
        self.wal_max = sh.max_frame();
        if requires_all(self.cfg.mode) && self.wal_max != self.max_frame {
            return self.fail_with(sh, CkptError::Busy);
        }
        self.phase = WalCkptPhase::Finalize;
        None
    }

    fn finalize<S: WalCkptShared>(&mut self, sh: &mut S) -> Option<WalCkptStep> {
        sh.bump_epoch();
        let total = self.max_frame;
        let before = self.min_frame - 1;
        let mut backfilled = 0;
        if total > before {
            backfilled = total - before;
        }
        // The copied frames are durable only after the pager syncs the database
        // file and publishes the backfill position. Keep the guard until then,
        // so that no other connection restarts the WAL under a pending publish.
        if self.wal_max != total && backfilled == 0 {
            sh.release_guard();
            self.guard_held = false;
        }
        self.finish(CkptResult {
            wal_max: self.wal_max,
            total,
            backfilled,
            restart_held: false,
            guard_held: self.guard_held,
        })
    }

    fn finish(&mut self, r: CkptResult) -> Option<WalCkptStep> {
        self.phase = WalCkptPhase::Done;
        Some(WalCkptStep::Done(r))
    }

    fn fail_with<S: WalCkptShared>(&mut self, sh: &mut S, e: CkptError) -> Option<WalCkptStep> {
        if self.guard_held {
            sh.release_guard();
            self.guard_held = false;
        }
        self.phase = WalCkptPhase::Failed;
        Some(WalCkptStep::Failed(e))
    }

    fn emit(&mut self, next: WalCkptPhase, effect: WalCkptEffect) -> Option<WalCkptStep> {
        self.phase = next;
        Some(WalCkptStep::Emit(effect))
    }

    fn take_result(&mut self) -> WalCkptEffectResult {
        self.result.take().expect("effect result missing")
    }
}

/// The steps that start the new WAL generation.
pub trait RestartShared {
    /// Reset the WAL header and the read marks for the new generation.
    fn apply_restart(&mut self);
    fn bump_epoch(&mut self);
    /// Release the slots that `lock_restart` took.
    fn end_restart(&mut self);
}

/// Start the new WAL generation. The caller holds the restart slots, and the
/// database file is synced.
pub fn finish_restart<S: RestartShared>(sh: &mut S) {
    sh.apply_restart();
    sh.bump_epoch();
    sh.end_restart();
}

/// The shared state of the pager part.
pub trait PagerCkptShared {
    /// Run `lock_restart`.
    fn lock_restart(&mut self) -> bool;
    /// Run `finish_restart`.
    fn finish_restart(&mut self);
    /// Release the restart slots without a restart.
    fn end_restart(&mut self);
    /// Publish that all frames up to `max_frame` are in the database file.
    fn publish_backfill(&mut self, max_frame: u64);
    fn release_guard(&mut self);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PagerCkptCfg {
    pub mode: CkptMode,
    pub sync_off: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PagerCkptPhase {
    Start,
    AwaitTruncateDb,
    AwaitSyncDb,
    AwaitProof,
    LockRestart,
    TruncateWal,
    AwaitTruncateWal,
    Finalize,
    Done,
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PagerCkptEffect {
    /// Truncate the database file to the size in its header.
    TruncateDb,
    /// Sync the database file.
    SyncDb,
    /// Make the backfill up to `max_frame` durable as a proof in the WAL
    /// index.
    PublishProof { max_frame: u64 },
    /// Truncate and sync the WAL file.
    TruncateWal,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PagerCkptEffectResult {
    Ok,
    Err,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PagerCkptStep {
    Emit(PagerCkptEffect),
    Done,
    Failed(CkptError),
}

#[derive(Debug)]
pub struct PagerCkptCore {
    pub phase: PagerCkptPhase,
    cfg: PagerCkptCfg,
    wal: CkptResult,
    result: Option<PagerCkptEffectResult>,
}

impl PagerCkptCore {
    pub fn new(cfg: PagerCkptCfg, wal: CkptResult) -> Self {
        Self {
            phase: PagerCkptPhase::Start,
            cfg,
            wal,
            result: None,
        }
    }

    pub fn step<S: PagerCkptShared>(&mut self, sh: &mut S) -> PagerCkptStep {
        loop {
            if let Some(s) = self.step_once(sh) {
                return s;
            }
        }
    }

    pub fn complete(&mut self, r: PagerCkptEffectResult) {
        assert!(self.result.is_none(), "effect result already set");
        self.result = Some(r);
    }

    fn step_once<S: PagerCkptShared>(&mut self, sh: &mut S) -> Option<PagerCkptStep> {
        match self.phase {
            PagerCkptPhase::Start => {
                if is_truncate(self.cfg.mode) && self.wal.wal_max == self.wal.total {
                    self.emit(PagerCkptPhase::AwaitTruncateDb, PagerCkptEffect::TruncateDb)
                } else if self.wal.backfilled == 0 || self.cfg.sync_off {
                    self.phase = self.after_publish();
                    None
                } else {
                    self.emit(PagerCkptPhase::AwaitSyncDb, PagerCkptEffect::SyncDb)
                }
            }
            PagerCkptPhase::AwaitTruncateDb => match self.take_result() {
                PagerCkptEffectResult::Ok => {
                    if self.cfg.sync_off {
                        self.phase = self.after_publish();
                        None
                    } else {
                        self.emit(PagerCkptPhase::AwaitSyncDb, PagerCkptEffect::SyncDb)
                    }
                }
                PagerCkptEffectResult::Err => self.fail_with(sh, CkptError::Io),
            },
            PagerCkptPhase::AwaitSyncDb => match self.take_result() {
                PagerCkptEffectResult::Ok => {
                    if self.wal.backfilled > 0 && !restarts_log(self.cfg.mode) {
                        self.emit(
                            PagerCkptPhase::AwaitProof,
                            PagerCkptEffect::PublishProof {
                                max_frame: self.wal.total,
                            },
                        )
                    } else {
                        self.phase = self.after_publish();
                        None
                    }
                }
                PagerCkptEffectResult::Err => self.fail_with(sh, CkptError::Io),
            },
            PagerCkptPhase::AwaitProof => match self.take_result() {
                PagerCkptEffectResult::Ok => {
                    assert!(
                        self.wal.total <= self.wal.wal_max,
                        "checkpoint result cannot backfill beyond WAL max frame"
                    );
                    sh.publish_backfill(self.wal.total);
                    self.phase = self.after_publish();
                    None
                }
                PagerCkptEffectResult::Err => self.fail_with(sh, CkptError::Io),
            },
            PagerCkptPhase::LockRestart => {
                // SQLite takes the slots only after the database file is
                // synced and releases them right after the restart. A reader
                // that starts during the sync is not blocked.
                if !sh.lock_restart() {
                    return self.fail_with(sh, CkptError::Busy);
                }
                self.wal.restart_held = true;
                self.phase = if is_truncate(self.cfg.mode) {
                    PagerCkptPhase::TruncateWal
                } else {
                    PagerCkptPhase::Finalize
                };
                None
            }
            PagerCkptPhase::TruncateWal => {
                // The database file is synced (or synchronous=OFF): the new
                // WAL generation can start before the WAL file is truncated.
                self.finish_restart(sh);
                self.emit(
                    PagerCkptPhase::AwaitTruncateWal,
                    PagerCkptEffect::TruncateWal,
                )
            }
            PagerCkptPhase::AwaitTruncateWal => match self.take_result() {
                PagerCkptEffectResult::Ok => {
                    self.phase = PagerCkptPhase::Finalize;
                    None
                }
                PagerCkptEffectResult::Err => self.fail_with(sh, CkptError::Io),
            },
            PagerCkptPhase::Finalize => {
                self.finish_restart(sh);
                if self.wal.guard_held {
                    sh.release_guard();
                    self.wal.guard_held = false;
                }
                self.phase = PagerCkptPhase::Done;
                Some(PagerCkptStep::Done)
            }
            PagerCkptPhase::Done => panic!("step after done"),
            PagerCkptPhase::Failed => panic!("step after failure"),
        }
    }

    fn after_publish(&self) -> PagerCkptPhase {
        if restarts_log(self.cfg.mode) {
            PagerCkptPhase::LockRestart
        } else {
            PagerCkptPhase::Finalize
        }
    }

    fn finish_restart<S: PagerCkptShared>(&mut self, sh: &mut S) {
        if self.wal.restart_held {
            sh.finish_restart();
            self.wal.restart_held = false;
        }
    }

    fn fail_with<S: PagerCkptShared>(&mut self, sh: &mut S, e: CkptError) -> Option<PagerCkptStep> {
        if self.wal.restart_held {
            sh.end_restart();
            self.wal.restart_held = false;
        }
        if self.wal.guard_held {
            sh.release_guard();
            self.wal.guard_held = false;
        }
        self.phase = PagerCkptPhase::Failed;
        Some(PagerCkptStep::Failed(e))
    }

    fn emit(&mut self, next: PagerCkptPhase, effect: PagerCkptEffect) -> Option<PagerCkptStep> {
        self.phase = next;
        Some(PagerCkptStep::Emit(effect))
    }

    fn take_result(&mut self) -> PagerCkptEffectResult {
        self.result.take().expect("effect result missing")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct Fake {
        marks: [u32; READ_SLOTS],
        readers: [u32; READ_SLOTS],
        exclusive: [bool; READ_SLOTS],
        max_frame: u64,
        nbackfills: u64,
        guard_ok: bool,
        guard: Option<bool>,
        cap: Option<u64>,
        extra_limit: Option<u64>,
        cross: bool,
        clears: bool,
        /// The max frame that a writer appends during the backfill.
        max_after_backfill: Option<u64>,
        ops: Vec<&'static str>,
    }

    impl Fake {
        fn new(max_frame: u64, nbackfills: u64) -> Self {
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
                max_frame,
                nbackfills,
                guard_ok: true,
                guard: None,
                cap: None,
                extra_limit: None,
                cross: false,
                clears: true,
                max_after_backfill: None,
                ops: Vec::new(),
            }
        }
        fn held_exclusive(&self) -> usize {
            self.exclusive.iter().filter(|x| **x).count()
        }
    }

    impl ReadSlotsShared for Fake {
        fn try_read_slot(&mut self, _idx: usize) -> bool {
            unreachable!()
        }
        fn try_write_slot(&mut self, idx: usize) -> bool {
            if self.exclusive[idx] || self.readers[idx] > 0 {
                return false;
            }
            self.exclusive[idx] = true;
            true
        }
        fn unlock_slot(&mut self, idx: usize) {
            assert!(self.exclusive[idx]);
            self.exclusive[idx] = false;
        }
        fn slot_mark(&mut self, idx: usize) -> u32 {
            self.marks[idx]
        }
        fn set_slot_mark(&mut self, idx: usize, mark: u32) {
            assert!(self.exclusive[idx]);
            self.marks[idx] = mark;
        }
        fn snapshot_unchanged(&mut self) -> bool {
            unreachable!()
        }
        fn register_reader(&mut self, _idx: usize) -> bool {
            unreachable!()
        }
    }

    impl CkptSlotsShared for Fake {
        fn extra_reader_limit(&mut self, max_safe: u64) -> u64 {
            match self.extra_limit {
                Some(l) if l < max_safe => l,
                _ => max_safe,
            }
        }
        fn cross_process_wal_readers(&mut self) -> bool {
            self.cross
        }
        fn restart_clears_marks(&mut self) -> bool {
            self.clears
        }
    }

    impl WalCkptShared for Fake {
        fn max_frame(&mut self) -> u64 {
            self.max_frame
        }
        fn nbackfills(&mut self) -> u64 {
            self.nbackfills
        }
        fn acquire_guard(&mut self, writer: bool) -> bool {
            assert!(self.guard.is_none());
            if self.guard_ok {
                self.guard = Some(writer);
                self.ops.push(if writer {
                    "guard_writer"
                } else {
                    "guard_read0"
                });
            }
            self.guard_ok
        }
        fn release_guard(&mut self) {
            assert!(self.guard.take().is_some());
            self.ops.push("release_guard");
        }
        fn frame_cap(&mut self) -> Option<u64> {
            self.cap
        }
        fn bump_epoch(&mut self) {
            self.ops.push("bump_epoch");
        }
    }

    fn wal_effect_name(e: WalCkptEffect) -> &'static str {
        match e {
            WalCkptEffect::PrepareBackfill { .. } => "prepare",
            WalCkptEffect::SyncWal => "sync_wal",
            WalCkptEffect::Backfill => "backfill",
        }
    }

    /// Run the WAL core. Each effect succeeds; `fail` names an effect that
    /// fails.
    fn run_wal(
        cfg: WalCkptCfg,
        sh: &mut Fake,
        fail: Option<&'static str>,
    ) -> (Vec<WalCkptEffect>, WalCkptStep) {
        let mut core = WalCkptCore::new(cfg);
        let mut effects = Vec::new();
        loop {
            match core.step(sh) {
                WalCkptStep::Emit(e) => {
                    effects.push(e);
                    let name = wal_effect_name(e);
                    sh.ops.push(name);
                    if fail == Some(name) {
                        core.complete(WalCkptEffectResult::Err);
                        continue;
                    }
                    let r = match e {
                        WalCkptEffect::PrepareBackfill {
                            min_frame,
                            max_frame,
                        } => WalCkptEffectResult::Pages(if max_frame < min_frame {
                            0
                        } else {
                            max_frame - min_frame + 1
                        }),
                        WalCkptEffect::Backfill => {
                            if let Some(m) = sh.max_after_backfill {
                                sh.max_frame = m;
                            }
                            WalCkptEffectResult::Ok
                        }
                        WalCkptEffect::SyncWal => WalCkptEffectResult::Ok,
                    };
                    core.complete(r);
                }
                s => return (effects, s),
            }
        }
    }

    fn cfg(mode: CkptMode) -> WalCkptCfg {
        WalCkptCfg {
            mode,
            sync_off: false,
            held_lock: false,
        }
    }

    const PASSIVE: CkptMode = CkptMode::Passive { upper: None };
    const TRUNCATE: CkptMode = CkptMode::Truncate { upper: None };

    #[test]
    fn passive_with_no_frames_does_nothing() {
        let mut sh = Fake::new(5, 5);
        let (effects, step) = run_wal(cfg(PASSIVE), &mut sh, None);
        assert!(effects.is_empty());
        assert_eq!(
            step,
            WalCkptStep::Done(CkptResult {
                wal_max: 5,
                total: 5,
                backfilled: 0,
                restart_held: false,
                guard_held: false,
            })
        );
        assert!(sh.ops.is_empty());
    }

    #[test]
    fn passive_syncs_wal_before_backfill_and_keeps_guard() {
        let mut sh = Fake::new(10, 2);
        sh.marks[1] = 3;
        let (effects, step) = run_wal(cfg(PASSIVE), &mut sh, None);
        assert_eq!(
            effects[0],
            WalCkptEffect::PrepareBackfill {
                min_frame: 3,
                max_frame: 10
            }
        );
        assert_eq!(
            sh.ops,
            [
                "guard_read0",
                "prepare",
                "sync_wal",
                "backfill",
                "bump_epoch"
            ]
        );
        assert_eq!(
            step,
            WalCkptStep::Done(CkptResult {
                wal_max: 10,
                total: 10,
                backfilled: 8,
                restart_held: false,
                guard_held: true,
            })
        );
        // Slot 1 moves up to the safe frame, which pins it for readers.
        assert_eq!(sh.marks[1], 10);
    }

    #[test]
    fn sync_off_skips_wal_sync() {
        let mut sh = Fake::new(10, 2);
        let mut c = cfg(CkptMode::Full);
        c.sync_off = true;
        let (_, step) = run_wal(c, &mut sh, None);
        assert_eq!(
            sh.ops,
            ["guard_writer", "prepare", "backfill", "bump_epoch"]
        );
        assert!(matches!(step, WalCkptStep::Done(_)));
    }

    #[test]
    fn busy_guard_fails_with_nothing_held() {
        let mut sh = Fake::new(10, 2);
        sh.guard_ok = false;
        let (effects, step) = run_wal(cfg(CkptMode::Full), &mut sh, None);
        assert!(effects.is_empty());
        assert_eq!(step, WalCkptStep::Failed(CkptError::Busy));
        assert!(sh.ops.is_empty());
    }

    #[test]
    fn truncate_above_upper_bound_is_busy() {
        let mut sh = Fake::new(10, 2);
        let (effects, step) = run_wal(cfg(CkptMode::Truncate { upper: Some(9) }), &mut sh, None);
        assert!(effects.is_empty());
        assert_eq!(step, WalCkptStep::Failed(CkptError::Busy));
        assert_eq!(sh.ops, ["guard_writer", "release_guard"]);
    }

    #[test]
    fn passive_upper_bound_limits_the_copy() {
        let mut sh = Fake::new(10, 2);
        let (effects, step) = run_wal(cfg(CkptMode::Passive { upper: Some(6) }), &mut sh, None);
        assert_eq!(
            effects[0],
            WalCkptEffect::PrepareBackfill {
                min_frame: 3,
                max_frame: 6
            }
        );
        let WalCkptStep::Done(r) = step else { panic!() };
        assert_eq!((r.wal_max, r.total, r.backfilled), (10, 6, 4));
        assert!(r.guard_held);
    }

    #[test]
    fn cap_never_moves_backfill_back() {
        let mut sh = Fake::new(10, 4);
        sh.cap = Some(2);
        let (effects, step) = run_wal(cfg(PASSIVE), &mut sh, None);
        assert_eq!(
            effects[0],
            WalCkptEffect::PrepareBackfill {
                min_frame: 5,
                max_frame: 4
            }
        );
        // No frame to sync, nothing copied, the WAL is not done: release the
        // guard at once.
        assert_eq!(
            sh.ops,
            [
                "guard_read0",
                "prepare",
                "backfill",
                "bump_epoch",
                "release_guard"
            ]
        );
        let WalCkptStep::Done(r) = step else { panic!() };
        assert_eq!((r.total, r.backfilled, r.guard_held), (4, 0, false));
    }

    #[test]
    fn reader_mark_limits_the_copy_and_full_is_busy() {
        let mut sh = Fake::new(10, 2);
        sh.marks[2] = 6;
        sh.readers[2] = 1;
        sh.marks[3] = 3;
        let (effects, step) = run_wal(cfg(CkptMode::Full), &mut sh, None);
        assert_eq!(
            effects[0],
            WalCkptEffect::PrepareBackfill {
                min_frame: 3,
                max_frame: 6
            }
        );
        assert_eq!(step, WalCkptStep::Failed(CkptError::Busy));
        assert_eq!(*sh.ops.last().unwrap(), "release_guard");
        // A free slot with a low mark becomes free.
        assert_eq!(sh.marks[3], READMARK_NOT_USED);
    }

    #[test]
    fn extra_reader_limit_applies() {
        let mut sh = Fake::new(10, 2);
        sh.extra_limit = Some(5);
        let (effects, _) = run_wal(cfg(PASSIVE), &mut sh, None);
        assert_eq!(
            effects[0],
            WalCkptEffect::PrepareBackfill {
                min_frame: 3,
                max_frame: 5
            }
        );
    }

    #[test]
    fn writer_during_backfill_makes_full_busy() {
        let mut sh = Fake::new(10, 2);
        sh.max_after_backfill = Some(12);
        let (_, step) = run_wal(cfg(CkptMode::Full), &mut sh, None);
        assert_eq!(step, WalCkptStep::Failed(CkptError::Busy));
        assert_eq!(*sh.ops.last().unwrap(), "release_guard");
    }

    /// The WAL core does not take the restart slots: the pager core takes
    /// them after the database file is synced.
    #[test]
    fn truncate_keeps_guard_and_takes_no_restart_slots() {
        let mut sh = Fake::new(10, 2);
        let (_, step) = run_wal(cfg(TRUNCATE), &mut sh, None);
        let WalCkptStep::Done(r) = step else { panic!() };
        assert!(!r.restart_held && r.guard_held);
        assert_eq!(sh.held_exclusive(), 0);
    }

    #[test]
    fn restart_with_empty_wal_still_restarts() {
        let mut sh = Fake::new(4, 4);
        let (_, step) = run_wal(cfg(CkptMode::Restart), &mut sh, None);
        let WalCkptStep::Done(r) = step else { panic!() };
        assert_eq!((r.wal_max, r.total, r.backfilled), (4, 4, 0));
        assert!(!r.restart_held && r.guard_held);
        assert_eq!(
            sh.ops,
            ["guard_writer", "prepare", "backfill", "bump_epoch"]
        );
    }

    #[test]
    fn reader_on_a_slot_makes_restart_lock_busy() {
        let mut sh = Fake::new(10, 2);
        sh.marks[4] = 10;
        sh.readers[4] = 1;
        let (_, step) = run_wal(cfg(CkptMode::Restart), &mut sh, None);
        assert!(matches!(step, WalCkptStep::Done(_)));
        assert!(!lock_restart(&mut sh));
        assert_eq!(sh.held_exclusive(), 0);
    }

    /// A busy restart clears marks only on the slots that it locked before the
    /// busy slot. It must not change the mark of a slot that a reader holds,
    /// because that reader reads the WAL up to this mark.
    #[test]
    fn busy_restart_keeps_the_mark_of_a_held_slot() {
        let mut sh = Fake::new(10, 2);
        sh.marks[2] = 6;
        sh.marks[3] = 7;
        sh.readers[3] = 1;
        assert!(!lock_restart(&mut sh));
        assert_eq!(sh.held_exclusive(), 0);
        assert_eq!(sh.marks[3], 7);
        assert_eq!(sh.marks[4], READMARK_NOT_USED);
    }

    #[test]
    fn cross_process_reader_makes_restart_busy_and_keeps_marks() {
        let mut sh = Fake::new(10, 2);
        sh.cross = true;
        sh.clears = false;
        sh.marks[3] = 10;
        assert!(!lock_restart(&mut sh));
        assert_eq!(sh.held_exclusive(), 0);
        assert_eq!(sh.marks[3], 10);
    }

    #[test]
    fn failed_effect_releases_guard() {
        for name in ["prepare", "sync_wal", "backfill"] {
            let mut sh = Fake::new(10, 2);
            let (_, step) = run_wal(cfg(CkptMode::Full), &mut sh, Some(name));
            assert_eq!(step, WalCkptStep::Failed(CkptError::Io));
            assert_eq!(*sh.ops.last().unwrap(), "release_guard");
            assert!(sh.guard.is_none());
        }
    }

    #[test]
    #[should_panic(expected = "held checkpoint-lock path requires WAL frames to backfill")]
    fn held_lock_requires_frames() {
        let mut sh = Fake::new(4, 4);
        let mut c = cfg(TRUNCATE);
        c.held_lock = true;
        run_wal(c, &mut sh, None);
    }

    #[derive(Debug, Default)]
    struct FakePager {
        ops: Vec<&'static str>,
        /// A reader holds a restart slot.
        busy: bool,
    }

    impl PagerCkptShared for FakePager {
        fn lock_restart(&mut self) -> bool {
            self.ops.push("lock_restart");
            !self.busy
        }
        fn finish_restart(&mut self) {
            finish_restart(self);
        }
        fn end_restart(&mut self) {
            self.ops.push("end_restart");
        }
        fn publish_backfill(&mut self, _max_frame: u64) {
            self.ops.push("publish_backfill");
        }
        fn release_guard(&mut self) {
            self.ops.push("release_guard");
        }
    }

    impl RestartShared for FakePager {
        fn apply_restart(&mut self) {
            self.ops.push("apply_restart");
        }
        fn bump_epoch(&mut self) {
            self.ops.push("bump_epoch");
        }
        fn end_restart(&mut self) {
            self.ops.push("end_restart");
        }
    }

    fn run_pager(
        mode: CkptMode,
        sync_off: bool,
        wal: CkptResult,
        fail: Option<&'static str>,
    ) -> (Vec<&'static str>, PagerCkptStep) {
        run_pager_with(FakePager::default(), mode, sync_off, wal, fail)
    }

    fn run_pager_with(
        mut sh: FakePager,
        mode: CkptMode,
        sync_off: bool,
        wal: CkptResult,
        fail: Option<&'static str>,
    ) -> (Vec<&'static str>, PagerCkptStep) {
        let mut core = PagerCkptCore::new(PagerCkptCfg { mode, sync_off }, wal);
        loop {
            match core.step(&mut sh) {
                PagerCkptStep::Emit(e) => {
                    let name = match e {
                        PagerCkptEffect::TruncateDb => "truncate_db",
                        PagerCkptEffect::SyncDb => "sync_db",
                        PagerCkptEffect::PublishProof { max_frame } => {
                            assert_eq!(max_frame, wal.total);
                            "proof"
                        }
                        PagerCkptEffect::TruncateWal => "truncate_wal",
                    };
                    sh.ops.push(name);
                    core.complete(if fail == Some(name) {
                        PagerCkptEffectResult::Err
                    } else {
                        PagerCkptEffectResult::Ok
                    });
                }
                s => return (sh.ops, s),
            }
        }
    }

    fn wal_result(wal_max: u64, total: u64, backfilled: u64) -> CkptResult {
        CkptResult {
            wal_max,
            total,
            backfilled,
            restart_held: false,
            guard_held: true,
        }
    }

    #[test]
    fn pager_passive_syncs_db_before_publish() {
        let (ops, step) = run_pager(PASSIVE, false, wal_result(10, 8, 6), None);
        assert_eq!(step, PagerCkptStep::Done);
        assert_eq!(
            ops,
            ["sync_db", "proof", "publish_backfill", "release_guard"]
        );
    }

    #[test]
    fn pager_sync_off_publishes_nothing() {
        let (ops, step) = run_pager(PASSIVE, true, wal_result(10, 8, 6), None);
        assert_eq!(step, PagerCkptStep::Done);
        assert_eq!(ops, ["release_guard"]);
    }

    #[test]
    fn pager_restart_syncs_db_before_apply_restart() {
        let (ops, step) = run_pager(CkptMode::Restart, false, wal_result(10, 10, 8), None);
        assert_eq!(step, PagerCkptStep::Done);
        assert_eq!(
            ops,
            [
                "sync_db",
                "lock_restart",
                "apply_restart",
                "bump_epoch",
                "end_restart",
                "release_guard"
            ]
        );
    }

    #[test]
    fn pager_truncate_order() {
        let (ops, step) = run_pager(TRUNCATE, false, wal_result(10, 10, 8), None);
        assert_eq!(step, PagerCkptStep::Done);
        assert_eq!(
            ops,
            [
                "truncate_db",
                "sync_db",
                "lock_restart",
                "apply_restart",
                "bump_epoch",
                "end_restart",
                "truncate_wal",
                "release_guard"
            ]
        );
    }

    #[test]
    fn pager_truncate_with_empty_wal_syncs_db() {
        let (ops, _) = run_pager(TRUNCATE, false, wal_result(0, 0, 0), None);
        assert_eq!(
            ops,
            [
                "truncate_db",
                "sync_db",
                "lock_restart",
                "apply_restart",
                "bump_epoch",
                "end_restart",
                "truncate_wal",
                "release_guard"
            ]
        );
    }

    #[test]
    fn pager_truncate_sync_off_skips_db_sync() {
        let (ops, _) = run_pager(TRUNCATE, true, wal_result(10, 10, 8), None);
        assert_eq!(
            ops,
            [
                "truncate_db",
                "lock_restart",
                "apply_restart",
                "bump_epoch",
                "end_restart",
                "truncate_wal",
                "release_guard"
            ]
        );
    }

    #[test]
    fn pager_failed_sync_takes_no_restart_slots() {
        let (ops, step) = run_pager(TRUNCATE, false, wal_result(10, 10, 8), Some("sync_db"));
        assert_eq!(step, PagerCkptStep::Failed(CkptError::Io));
        assert_eq!(ops, ["truncate_db", "sync_db", "release_guard"]);
    }

    /// A reader that started during the database sync makes the restart
    /// Busy. The WAL keeps its frames.
    #[test]
    fn pager_busy_restart_slot_fails_without_apply() {
        for mode in [CkptMode::Restart, TRUNCATE] {
            let sh = FakePager {
                busy: true,
                ..FakePager::default()
            };
            let (ops, step) = run_pager_with(sh, mode, false, wal_result(10, 10, 8), None);
            assert_eq!(step, PagerCkptStep::Failed(CkptError::Busy));
            assert!(!ops.contains(&"apply_restart") && !ops.contains(&"truncate_wal"));
            assert_eq!(&ops[ops.len() - 2..], ["lock_restart", "release_guard"]);
        }
    }
}
