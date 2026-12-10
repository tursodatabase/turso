//! Core of the WAL commit protocol.
//!
//! `CommitCore::step` runs the commit as a sequence of phases. One arm of the
//! `match` in `step` is one atomic step: it does at most one operation on the
//! shared WAL state, through `WalCommitShared`. When a phase needs I/O, `step`
//! returns `Step::Emit` with an effect. The shell runs the effect, gives its
//! result to `complete`, and calls `step` again. An effect does not change the
//! shared WAL state; the arm that reads its result does.

/// The error of a failed effect. The core only needs to know that an effect
/// failed, so the shell keeps the details of the error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IoError {
    /// The effect failed.
    Effect,
    /// The core did not submit a WAL fsync because an earlier WAL fsync
    /// failed.
    SyncFailed,
}

/// A WAL frame number. Frame numbers start at 1.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameNo(pub u64);

/// The size of the database in pages.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DbSize(pub u32);

/// The frames that one commit appends: `first..=last`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameRange {
    pub first: FrameNo,
    pub last: FrameNo,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// Append the dirty pages as a transaction that ends with a commit frame.
    Commit,
    /// Append pages as frames without a commit frame: a cache spill or a
    /// cacheflush. The frames become part of the next commit.
    Append,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommitCfg {
    pub mode: Mode,
    /// The commit fsyncs the WAL (synchronous=FULL).
    pub sync_full: bool,
    /// When false, a failed WAL fsync panics.
    pub data_sync_retry: bool,
    /// The auto-checkpoint threshold in frames.
    pub ckpt_threshold: u32,
    /// The commit runs an auto-checkpoint when the WAL reaches the threshold.
    pub auto_ckpt: bool,
    /// The commit releases the WAL read and write locks. A caller that
    /// releases the locks itself sets this to false.
    pub release_locks: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Effect {
    /// Write the WAL header and truncate the frames of an earlier WAL epoch.
    WriteHeader,
    /// Fsync the WAL header.
    SyncHeader,
    /// Read the database size from the database header.
    ReadDbSize,
    /// Find the dirty pages and read the pages that the cache evicted.
    LoadDirtyPages,
    /// Encode the dirty pages as frames `range` and write them to the WAL.
    WriteFrames { range: FrameRange, db_size: DbSize },
    /// Fsync the WAL.
    SyncWal,
    /// Mark the committed pages clean and tag them with their frames.
    MarkPagesClean { range: FrameRange },
    /// Tag the appended pages with their frames. A spill also marks them
    /// spilled, so that the cache can evict them while they are dirty.
    MarkPagesSpilled { range: FrameRange },
    /// Run a passive checkpoint.
    Checkpoint,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EffectResult {
    Ok,
    DbSize(DbSize),
    /// The number of dirty pages that `LoadDirtyPages` loaded.
    Pages(u32),
    Err(IoError),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitError {
    Header(IoError),
    HeaderSync(IoError),
    Load(IoError),
    Write(IoError),
    Sync(IoError),
    Aborted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Committed,
    /// The commit is durable and an auto-checkpoint ran after it. The
    /// checkpoint can have failed: that does not fail the commit.
    CommittedNeedsCheckpoint,
    /// The appended frames are written and published. Nothing is durable
    /// until a later commit fsyncs the WAL.
    Appended,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Step {
    Emit(Effect),
    Done(Outcome),
    Failed(CommitError),
}

/// The shared WAL state that a commit reads and changes. Each method is one
/// atomic operation or one group of operations under one held lock. The
/// methods take `&mut self`, so that the core has no interior mutability.
pub trait WalCommitShared {
    fn wal_initialized(&mut self) -> bool;
    fn mark_initialized(&mut self);
    /// The last frame of this connection: the next commit appends after it.
    fn local_max_frame(&mut self) -> FrameNo;
    /// The WAL has frames that no successful fsync covered.
    fn is_dirty(&mut self) -> bool;
    fn clear_dirty(&mut self);
    /// Make the frames of `range` visible in the frame cache and move the
    /// local WAL position to `range.last`.
    fn publish_frames(&mut self, range: FrameRange);
    /// Publish the new max frame, checksum and transaction count.
    fn publish_commit(&mut self);
    fn release_locks(&mut self);
    fn should_checkpoint(&mut self, threshold: u32) -> bool;
    /// A WAL fsync failed in this process.
    fn sync_failed(&mut self) -> bool;
    fn mark_sync_failed(&mut self);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    LoadPages,
    CheckHeader,
    AwaitHeader,
    AwaitHeaderSync,
    GetDbSize,
    AwaitDbSize,
    AwaitPages { db_size: DbSize },
    ReserveRange { db_size: DbSize, pages: u32 },
    AwaitWrites,
    CheckSync,
    AwaitSync,
    PublishFrames,
    PublishCommit,
    AwaitMarkSpilled,
    ReleaseLocks,
    CheckCheckpoint,
    AwaitCheckpoint,
    Done(Outcome),
    Failed(CommitError),
}

#[derive(Debug)]
pub struct CommitCore {
    phase: Phase,
    cfg: CommitCfg,
    /// The frames that this commit appends. None when there are no dirty pages.
    range: Option<FrameRange>,
    /// The number of pages that an append loaded before it wrote the header.
    pages: u32,
    /// The result of the last effect. The next arm reads it.
    result: Option<EffectResult>,
}

impl CommitCore {
    pub fn new(cfg: CommitCfg) -> Self {
        // An append loads the pages first, so that an append without pages
        // does not write the WAL header.
        let phase = match cfg.mode {
            Mode::Commit => Phase::CheckHeader,
            Mode::Append => {
                assert!(
                    !cfg.sync_full && !cfg.auto_ckpt && !cfg.release_locks,
                    "an append does not sync, checkpoint or release the locks"
                );
                Phase::LoadPages
            }
        };
        Self {
            phase,
            cfg,
            range: None,
            pages: 0,
            result: None,
        }
    }

    /// Runs phases until the core emits an effect, or the commit is done or
    /// failed.
    pub fn step<S: WalCommitShared>(&mut self, sh: &mut S) -> Step {
        loop {
            if let Some(s) = self.step_once(sh) {
                return s;
            }
        }
    }

    /// Runs one phase. Returns None when the next phase must run.
    ///
    /// `step` loops over this function, and the arms use `panic!` directly
    /// instead of a diverging helper, because Aeneas cannot translate a
    /// `loop { match }` or a call to a `-> !` function in a match arm. The
    /// panic messages have no format arguments, because each argument adds
    /// formatting code to the translation. The Lean proofs of this core use
    /// the Aeneas translation.
    fn step_once<S: WalCommitShared>(&mut self, sh: &mut S) -> Option<Step> {
        match self.phase {
            Phase::LoadPages => {
                return self.emit(
                    Phase::AwaitPages { db_size: DbSize(0) },
                    Effect::LoadDirtyPages,
                );
            }
            Phase::CheckHeader => {
                if sh.wal_initialized() {
                    self.phase = self.after_header();
                } else {
                    return self.emit(Phase::AwaitHeader, Effect::WriteHeader);
                }
            }
            Phase::AwaitHeader => match self.take_result() {
                // After a failed WAL fsync, a header fsync does not prove
                // that the header is on disk. The shell also refuses the
                // fsync, but the core does not depend on the shell for this.
                EffectResult::Ok if sh.sync_failed() => {
                    self.phase = Phase::Failed(CommitError::HeaderSync(IoError::SyncFailed));
                }
                EffectResult::Ok => {
                    return self.emit(Phase::AwaitHeaderSync, Effect::SyncHeader);
                }
                EffectResult::Err(e) => self.phase = Phase::Failed(CommitError::Header(e)),
                _ => panic!("unexpected effect result"),
            },
            Phase::AwaitHeaderSync => match self.take_result() {
                EffectResult::Ok => {
                    sh.mark_initialized();
                    self.phase = self.after_header();
                }
                EffectResult::Err(e) => {
                    sh.mark_sync_failed();
                    self.phase = Phase::Failed(CommitError::HeaderSync(e));
                }
                _ => panic!("unexpected effect result"),
            },
            Phase::GetDbSize => return self.emit(Phase::AwaitDbSize, Effect::ReadDbSize),
            Phase::AwaitDbSize => match self.take_result() {
                EffectResult::DbSize(db_size) => {
                    return self.emit(Phase::AwaitPages { db_size }, Effect::LoadDirtyPages);
                }
                _ => panic!("unexpected effect result"),
            },
            Phase::AwaitPages { db_size } => match self.take_result() {
                EffectResult::Pages(0) => {
                    self.phase = match self.cfg.mode {
                        // No dirty pages, but frames written through
                        // `write_frame_raw` can still owe an fsync.
                        Mode::Commit => Phase::CheckSync,
                        Mode::Append => Phase::Done(Outcome::Appended),
                    }
                }
                EffectResult::Pages(pages) => {
                    self.phase = match self.cfg.mode {
                        Mode::Commit => Phase::ReserveRange { db_size, pages },
                        Mode::Append => {
                            self.pages = pages;
                            Phase::CheckHeader
                        }
                    }
                }
                EffectResult::Err(e) => self.phase = Phase::Failed(CommitError::Load(e)),
                _ => panic!("unexpected effect result"),
            },
            Phase::ReserveRange { db_size, pages } => {
                let FrameNo(local) = sh.local_max_frame();
                let range = FrameRange {
                    first: FrameNo(local + 1),
                    last: FrameNo(local + u64::from(pages)),
                };
                self.range = Some(range);
                return self.emit(Phase::AwaitWrites, Effect::WriteFrames { range, db_size });
            }
            Phase::AwaitWrites => match self.take_result() {
                EffectResult::Ok => {
                    self.phase = match self.cfg.mode {
                        Mode::Commit => Phase::CheckSync,
                        // An append does not fsync: the next commit does.
                        Mode::Append => Phase::PublishFrames,
                    }
                }
                EffectResult::Err(e) => self.phase = Phase::Failed(CommitError::Write(e)),
                _ => panic!("unexpected effect result"),
            },
            // All writes finished before this phase: an fsync submitted
            // before a partial write is resubmitted does not make the
            // write durable.
            Phase::CheckSync => {
                let owes_sync = self.range.is_some() || sh.is_dirty();
                if self.cfg.sync_full && owes_sync {
                    // A failed fsync can drop the dirty pages and mark
                    // them clean. Then a later fsync succeeds, but it
                    // does not prove that the frames are on disk.
                    if sh.sync_failed() {
                        self.phase = self.sync_error(IoError::SyncFailed);
                        return None;
                    }
                    return self.emit(Phase::AwaitSync, Effect::SyncWal);
                }
                self.phase = self.after_sync();
            }
            Phase::AwaitSync => match self.take_result() {
                EffectResult::Ok => {
                    sh.clear_dirty();
                    self.phase = self.after_sync();
                }
                EffectResult::Err(e) => {
                    sh.mark_sync_failed();
                    self.phase = self.sync_error(e);
                }
                _ => panic!("unexpected effect result"),
            },
            Phase::PublishFrames => {
                let range = self.committed_range();
                sh.publish_frames(range);
                match self.cfg.mode {
                    Mode::Commit => self.phase = Phase::PublishCommit,
                    Mode::Append => {
                        return self
                            .emit(Phase::AwaitMarkSpilled, Effect::MarkPagesSpilled { range });
                    }
                }
            }
            Phase::PublishCommit => {
                sh.publish_commit();
                let range = self.committed_range();
                return self.emit(Phase::ReleaseLocks, Effect::MarkPagesClean { range });
            }
            Phase::AwaitMarkSpilled => match self.take_result() {
                EffectResult::Ok => self.phase = Phase::Done(Outcome::Appended),
                _ => panic!("unexpected effect result"),
            },
            Phase::ReleaseLocks => {
                // A commit without frames comes here from the sync
                // phases, with no effect result.
                match self.result.take() {
                    None | Some(EffectResult::Ok) => {}
                    Some(_) => panic!("unexpected effect result"),
                }
                if self.cfg.release_locks {
                    sh.release_locks();
                }
                self.phase = if self.range.is_some() {
                    Phase::CheckCheckpoint
                } else {
                    Phase::Done(Outcome::Committed)
                };
            }
            Phase::CheckCheckpoint => {
                if self.cfg.auto_ckpt && sh.should_checkpoint(self.cfg.ckpt_threshold) {
                    return self.emit(Phase::AwaitCheckpoint, Effect::Checkpoint);
                }
                self.phase = Phase::Done(Outcome::Committed);
            }
            Phase::AwaitCheckpoint => match self.take_result() {
                // A failed checkpoint does not fail the commit: the commit
                // is already durable.
                EffectResult::Ok | EffectResult::Err(_) => {
                    self.phase = Phase::Done(Outcome::CommittedNeedsCheckpoint);
                }
                _ => panic!("unexpected effect result"),
            },
            Phase::Done(outcome) => return Some(Step::Done(outcome)),
            Phase::Failed(e) => return Some(Step::Failed(e)),
        }
        None
    }

    /// Stores the result of the effect that the last `step` emitted.
    pub fn complete(&mut self, r: EffectResult) {
        assert!(
            self.result.is_none(),
            "the result of the previous effect was not read"
        );
        self.result = Some(r);
    }

    /// Stops a commit that waits for an effect. The next `step` returns
    /// `Failed(Aborted)`.
    pub fn abort(&mut self) {
        if self.awaits_effect() {
            self.result = None;
            self.phase = Phase::Failed(CommitError::Aborted);
        }
    }

    fn emit(&mut self, next: Phase, effect: Effect) -> Option<Step> {
        self.phase = next;
        Some(Step::Emit(effect))
    }

    fn take_result(&mut self) -> EffectResult {
        self.result
            .take()
            .expect("the shell calls complete before it steps an awaiting phase")
    }

    /// The phase after a failed WAL fsync. Without data_sync_retry, a failed
    /// fsync stops the process.
    fn sync_error(&self, e: IoError) -> Phase {
        if !self.cfg.data_sync_retry {
            panic!("fsync error (data_sync_retry=off)");
        }
        Phase::Failed(CommitError::Sync(e))
    }

    fn after_header(&self) -> Phase {
        match self.cfg.mode {
            Mode::Commit => Phase::GetDbSize,
            Mode::Append => Phase::ReserveRange {
                db_size: DbSize(0),
                pages: self.pages,
            },
        }
    }

    fn after_sync(&self) -> Phase {
        if self.range.is_some() {
            Phase::PublishFrames
        } else {
            Phase::ReleaseLocks
        }
    }

    fn committed_range(&self) -> FrameRange {
        self.range
            .expect("only a commit with frames publishes them")
    }

    fn awaits_effect(&self) -> bool {
        matches!(
            self.phase,
            Phase::AwaitHeader
                | Phase::AwaitHeaderSync
                | Phase::AwaitDbSize
                | Phase::AwaitPages { .. }
                | Phase::AwaitWrites
                | Phase::AwaitSync
                | Phase::AwaitMarkSpilled
                | Phase::AwaitCheckpoint
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Default)]
    struct FakeShared {
        initialized: bool,
        max_frame: u64,
        dirty: bool,
        checkpoint: bool,
        sync_failed: bool,
        ops: Vec<&'static str>,
    }

    impl FakeShared {
        fn log(&mut self, op: &'static str) {
            self.ops.push(op);
        }
    }

    impl WalCommitShared for FakeShared {
        fn wal_initialized(&mut self) -> bool {
            self.initialized
        }
        fn mark_initialized(&mut self) {
            self.log("mark_initialized");
            self.initialized = true;
        }
        fn local_max_frame(&mut self) -> FrameNo {
            FrameNo(self.max_frame)
        }
        fn is_dirty(&mut self) -> bool {
            self.dirty
        }
        fn clear_dirty(&mut self) {
            self.log("clear_dirty");
            self.dirty = false;
        }
        fn publish_frames(&mut self, range: FrameRange) {
            self.log("publish_frames");
            self.max_frame = range.last.0;
        }
        fn publish_commit(&mut self) {
            self.log("publish_commit");
        }
        fn release_locks(&mut self) {
            self.log("release_locks");
        }
        fn should_checkpoint(&mut self, _threshold: u32) -> bool {
            self.checkpoint
        }
        fn sync_failed(&mut self) -> bool {
            self.sync_failed
        }
        fn mark_sync_failed(&mut self) {
            self.log("mark_sync_failed");
            self.sync_failed = true;
        }
    }

    fn cfg() -> CommitCfg {
        CommitCfg {
            mode: Mode::Commit,
            sync_full: true,
            data_sync_retry: true,
            ckpt_threshold: 1000,
            auto_ckpt: true,
            release_locks: true,
        }
    }

    fn io_err() -> IoError {
        IoError::Effect
    }

    /// Steps the core and gives each emitted effect the result that
    /// `result` returns. Returns the emitted effects and the final step.
    fn run(
        core: &mut CommitCore,
        sh: &mut FakeShared,
        mut result: impl FnMut(Effect) -> EffectResult,
    ) -> (Vec<Effect>, Step) {
        let mut effects = Vec::new();
        loop {
            match core.step(sh) {
                Step::Emit(e) => {
                    effects.push(e);
                    sh.ops.push("effect");
                    core.complete(result(e));
                }
                step => return (effects, step),
            }
        }
    }

    fn happy(e: Effect) -> EffectResult {
        match e {
            Effect::ReadDbSize => EffectResult::DbSize(DbSize(7)),
            Effect::LoadDirtyPages => EffectResult::Pages(3),
            _ => EffectResult::Ok,
        }
    }

    #[test]
    fn happy_path_runs_phases_in_order() {
        let mut sh = FakeShared {
            max_frame: 10,
            ..Default::default()
        };
        let mut core = CommitCore::new(cfg());
        let (effects, step) = run(&mut core, &mut sh, happy);
        let range = FrameRange {
            first: FrameNo(11),
            last: FrameNo(13),
        };
        assert_eq!(
            effects,
            vec![
                Effect::WriteHeader,
                Effect::SyncHeader,
                Effect::ReadDbSize,
                Effect::LoadDirtyPages,
                Effect::WriteFrames {
                    range,
                    db_size: DbSize(7)
                },
                Effect::SyncWal,
                Effect::MarkPagesClean { range },
            ]
        );
        assert_eq!(step, Step::Done(Outcome::Committed));
        assert_eq!(
            sh.ops,
            vec![
                "effect",
                "effect",
                "mark_initialized",
                "effect",
                "effect",
                "effect",
                "effect",
                "clear_dirty",
                "publish_frames",
                "publish_commit",
                "effect",
                "release_locks",
            ]
        );
        assert_eq!(sh.max_frame, 13);
    }

    #[test]
    fn write_error_fails_without_publishing() {
        let mut sh = FakeShared {
            initialized: true,
            ..Default::default()
        };
        let mut core = CommitCore::new(cfg());
        let (effects, step) = run(&mut core, &mut sh, |e| match e {
            Effect::WriteFrames { .. } => EffectResult::Err(io_err()),
            e => happy(e),
        });
        assert!(matches!(effects.last(), Some(Effect::WriteFrames { .. })));
        assert_eq!(step, Step::Failed(CommitError::Write(io_err())));
        assert_eq!(sh.ops, vec!["effect"; 3]);
    }

    #[test]
    fn sync_error_fails_and_keeps_wal_dirty() {
        let mut sh = FakeShared {
            initialized: true,
            dirty: true,
            ..Default::default()
        };
        let mut core = CommitCore::new(cfg());
        let (effects, step) = run(&mut core, &mut sh, |e| match e {
            Effect::SyncWal => EffectResult::Err(io_err()),
            e => happy(e),
        });
        assert_eq!(effects.last(), Some(&Effect::SyncWal));
        assert_eq!(step, Step::Failed(CommitError::Sync(io_err())));
        assert!(sh.dirty);
        assert!(!sh.ops.contains(&"publish_frames"));
        assert!(!sh.ops.contains(&"release_locks"));
    }

    #[test]
    #[should_panic(expected = "fsync error (data_sync_retry=off)")]
    fn sync_error_panics_without_data_sync_retry() {
        let mut sh = FakeShared {
            initialized: true,
            ..Default::default()
        };
        let mut core = CommitCore::new(CommitCfg {
            data_sync_retry: false,
            ..cfg()
        });
        run(&mut core, &mut sh, |e| match e {
            Effect::SyncWal => EffectResult::Err(io_err()),
            e => happy(e),
        });
    }

    #[test]
    fn sync_error_fails_later_commits_without_sync() {
        let mut sh = FakeShared {
            initialized: true,
            ..Default::default()
        };
        let mut first = CommitCore::new(cfg());
        let (_, step) = run(&mut first, &mut sh, |e| match e {
            Effect::SyncWal => EffectResult::Err(io_err()),
            e => happy(e),
        });
        assert_eq!(step, Step::Failed(CommitError::Sync(io_err())));
        assert!(sh.sync_failed);

        let mut second = CommitCore::new(cfg());
        let (effects, step) = run(&mut second, &mut sh, happy);
        assert!(!effects.contains(&Effect::SyncWal));
        assert_eq!(step, Step::Failed(CommitError::Sync(IoError::SyncFailed)));
        assert!(!sh.ops.contains(&"publish_frames"));
    }

    #[test]
    fn header_sync_error_fails_later_header_writes() {
        let mut sh = FakeShared::default();
        let mut first = CommitCore::new(cfg());
        let (_, step) = run(&mut first, &mut sh, |e| match e {
            Effect::SyncHeader => EffectResult::Err(io_err()),
            e => happy(e),
        });
        assert_eq!(step, Step::Failed(CommitError::HeaderSync(io_err())));
        assert!(sh.sync_failed);

        let mut second = CommitCore::new(cfg());
        let (effects, step) = run(&mut second, &mut sh, happy);
        assert_eq!(effects, vec![Effect::WriteHeader]);
        assert_eq!(
            step,
            Step::Failed(CommitError::HeaderSync(IoError::SyncFailed))
        );
        assert!(!sh.initialized);
    }

    #[test]
    fn no_dirty_pages_with_dirty_wal_syncs_then_done() {
        let mut sh = FakeShared {
            initialized: true,
            dirty: true,
            checkpoint: true,
            ..Default::default()
        };
        let mut core = CommitCore::new(cfg());
        let (effects, step) = run(&mut core, &mut sh, |e| match e {
            Effect::LoadDirtyPages => EffectResult::Pages(0),
            e => happy(e),
        });
        assert_eq!(
            effects,
            vec![Effect::ReadDbSize, Effect::LoadDirtyPages, Effect::SyncWal]
        );
        assert_eq!(step, Step::Done(Outcome::Committed));
        assert!(!sh.dirty);
        assert_eq!(
            sh.ops,
            vec!["effect", "effect", "effect", "clear_dirty", "release_locks"]
        );
    }

    #[test]
    fn threshold_reached_emits_checkpoint_after_release() {
        let mut sh = FakeShared {
            initialized: true,
            checkpoint: true,
            ..Default::default()
        };
        let mut core = CommitCore::new(cfg());
        let (effects, step) = run(&mut core, &mut sh, |e| match e {
            // A failed checkpoint does not fail the commit.
            Effect::Checkpoint => EffectResult::Err(io_err()),
            e => happy(e),
        });
        assert_eq!(effects.last(), Some(&Effect::Checkpoint));
        assert_eq!(step, Step::Done(Outcome::CommittedNeedsCheckpoint));
        let ops = &sh.ops;
        assert_eq!(&ops[ops.len() - 2..], &["release_locks", "effect"]);
    }

    fn append_cfg() -> CommitCfg {
        CommitCfg {
            mode: Mode::Append,
            sync_full: false,
            data_sync_retry: true,
            ckpt_threshold: 1000,
            auto_ckpt: false,
            release_locks: false,
        }
    }

    #[test]
    fn append_happy_path_runs_phases_in_order() {
        let mut sh = FakeShared {
            max_frame: 10,
            ..Default::default()
        };
        let mut core = CommitCore::new(append_cfg());
        let (effects, step) = run(&mut core, &mut sh, happy);
        let range = FrameRange {
            first: FrameNo(11),
            last: FrameNo(13),
        };
        assert_eq!(
            effects,
            vec![
                Effect::LoadDirtyPages,
                Effect::WriteHeader,
                Effect::SyncHeader,
                Effect::WriteFrames {
                    range,
                    db_size: DbSize(0)
                },
                Effect::MarkPagesSpilled { range },
            ]
        );
        assert_eq!(step, Step::Done(Outcome::Appended));
        assert_eq!(
            sh.ops,
            vec![
                "effect",
                "effect",
                "effect",
                "mark_initialized",
                "effect",
                "publish_frames",
                "effect",
            ]
        );
        assert_eq!(sh.max_frame, 13);
    }

    #[test]
    fn append_without_pages_emits_nothing_after_load() {
        let mut sh = FakeShared::default();
        let mut core = CommitCore::new(append_cfg());
        let (effects, step) = run(&mut core, &mut sh, |e| match e {
            Effect::LoadDirtyPages => EffectResult::Pages(0),
            e => happy(e),
        });
        assert_eq!(effects, vec![Effect::LoadDirtyPages]);
        assert_eq!(step, Step::Done(Outcome::Appended));
        assert_eq!(sh.ops, vec!["effect"]);
        assert!(!sh.initialized);
    }

    #[test]
    fn append_write_error_publishes_nothing() {
        let mut sh = FakeShared {
            initialized: true,
            max_frame: 4,
            ..Default::default()
        };
        let mut core = CommitCore::new(append_cfg());
        let (effects, step) = run(&mut core, &mut sh, |e| match e {
            Effect::WriteFrames { .. } => EffectResult::Err(io_err()),
            e => happy(e),
        });
        assert!(matches!(effects.last(), Some(Effect::WriteFrames { .. })));
        assert_eq!(step, Step::Failed(CommitError::Write(io_err())));
        assert_eq!(sh.ops, vec!["effect"; 2]);
        assert_eq!(sh.max_frame, 4);
    }

    #[test]
    fn append_never_syncs_reads_size_or_checkpoints() {
        let mut sh = FakeShared {
            dirty: true,
            checkpoint: true,
            ..Default::default()
        };
        let mut core = CommitCore::new(append_cfg());
        let (effects, step) = run(&mut core, &mut sh, happy);
        assert_eq!(step, Step::Done(Outcome::Appended));
        for e in &effects {
            assert!(
                !matches!(
                    e,
                    Effect::SyncWal
                        | Effect::ReadDbSize
                        | Effect::Checkpoint
                        | Effect::MarkPagesClean { .. }
                ),
                "an append emitted {e:?}"
            );
        }
        let ops = &sh.ops;
        assert!(!ops.contains(&"clear_dirty"));
        assert!(!ops.contains(&"publish_commit"));
        assert!(!ops.contains(&"release_locks"));
        assert!(sh.dirty);
    }

    #[test]
    #[should_panic(expected = "an append does not sync")]
    fn append_with_sync_full_panics() {
        CommitCore::new(CommitCfg {
            sync_full: true,
            ..append_cfg()
        });
    }
}
