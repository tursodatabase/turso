//! Core of the MVCC commit protocol.
//!
//! `MvccCommitCore::step` runs the commit of one MVCC transaction as a
//! sequence of phases. One arm of the `match` in `step_once` is one atomic
//! step: it does at most one operation on the shared MVCC state, through
//! `MvccCommitShared`. The conflict scan, the logical-log write, the rewrite of
//! the live versions, the dependency wait and the checkpoint are effects: the
//! shell runs them, gives their result to `complete`, and calls `step` again.
//!
//! A read-only transaction (no writes and no header change) does not validate,
//! write the log, rewrite versions, publish, notify dependents, checkpoint or
//! collect garbage.

use crate::mvcc_txn::WaitOutcome;

/// The result of the prepare step: the conflict that the shell found when it
/// took the commit timestamp.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Conflict {
    None,
    /// An exclusive transaction committed after this transaction began.
    Exclusive,
    /// The schema changed after this transaction began.
    Schema,
}

/// True when the prepare step stores the Preparing state. A transaction with a
/// conflict does not become Preparing, except a read-only transaction: it
/// cannot conflict, so it commits.
pub fn prepare_stores(conflict: Conflict, read_only: bool) -> bool {
    matches!(conflict, Conflict::None) || read_only
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Effect {
    /// Check the write set for write-write conflicts.
    CheckConflicts,
    /// Yield to the scheduler and wait for the dependencies again.
    Yield,
    /// Build, write and sync the logical-log record of the transaction.
    WriteLog,
    /// Rewrite the timestamps of the versions that the transaction wrote.
    RewriteVersions,
    /// Run a checkpoint of the logical log.
    Checkpoint,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EffectResult {
    Ok,
    /// `CheckConflicts` found a write-write conflict.
    Conflict,
    Err,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitError {
    WriteWriteConflict,
    SchemaConflict,
    /// A transaction that this transaction depends on aborted.
    DependencyAborted,
    Validate,
    Log,
    Rewrite,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Step {
    Emit(Effect),
    Done,
    Failed(CommitError),
}

/// The shared MVCC state that a commit reads and changes. Each method is one
/// atomic operation or one group of operations under one held lock.
pub trait MvccCommitShared {
    /// The transaction has no writes and does not change the header.
    fn read_only(&mut self) -> bool;
    /// Under the clock lock: take the commit timestamp, find the conflicts,
    /// and store Preparing when `prepare_stores` is true.
    fn prepare(&mut self, read_only: bool) -> Conflict;
    fn wait_dependencies(&mut self) -> WaitOutcome;
    fn store_committed(&mut self);
    fn notify_dependents(&mut self);
    fn unlock_commit_lock_if_held(&mut self);
    /// Publish the committed transaction and its schema timestamp.
    fn publish_committed(&mut self);
    fn release_exclusive_if_held(&mut self);
    /// Remove the transaction from the transaction table.
    fn finish(&mut self);
    /// The commit wrote the logical log and the log is large enough for a
    /// checkpoint.
    fn should_checkpoint(&mut self) -> bool;
    fn collect_garbage(&mut self);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    Start,
    Prepare,
    Validate,
    AwaitValidate,
    WaitDeps,
    AwaitYield,
    AwaitLog,
    MarkCommitted,
    AwaitRewrite,
    Notify,
    Unlock,
    Publish,
    Release,
    Finish,
    AfterFinish,
    AwaitCheckpoint,
    Gc,
    Done,
    Failed(CommitError),
}

#[derive(Debug)]
pub struct MvccCommitCore {
    phase: Phase,
    read_only: bool,
    /// The result of the last effect. The next arm reads it.
    result: Option<EffectResult>,
}

impl Default for MvccCommitCore {
    fn default() -> Self {
        Self::new()
    }
}

impl MvccCommitCore {
    pub fn new() -> Self {
        Self {
            phase: Phase::Start,
            read_only: false,
            result: None,
        }
    }

    pub fn phase(&self) -> Phase {
        self.phase
    }

    /// The value that the Start phase read. False before Start runs.
    pub fn is_read_only(&self) -> bool {
        self.read_only
    }

    /// Runs phases until the core emits an effect, or the commit is done or
    /// failed.
    pub fn step<S: MvccCommitShared>(&mut self, sh: &mut S) -> Step {
        loop {
            if let Some(s) = self.step_once(sh) {
                return s;
            }
        }
    }

    /// Runs one phase. Returns None when the next phase must run. The shell
    /// calls it directly when it injects yields between phases.
    ///
    /// The arms use `panic!` without format arguments and no diverging
    /// helper, because Aeneas cannot translate them.
    pub fn step_once<S: MvccCommitShared>(&mut self, sh: &mut S) -> Option<Step> {
        match self.phase {
            Phase::Start => {
                self.read_only = sh.read_only();
                self.phase = Phase::Prepare;
            }
            Phase::Prepare => {
                let conflict = sh.prepare(self.read_only);
                self.phase = if self.read_only {
                    Phase::WaitDeps
                } else {
                    match conflict {
                        Conflict::None => Phase::Validate,
                        Conflict::Exclusive => Phase::Failed(CommitError::WriteWriteConflict),
                        Conflict::Schema => Phase::Failed(CommitError::SchemaConflict),
                    }
                };
            }
            Phase::Validate => return self.emit(Phase::AwaitValidate, Effect::CheckConflicts),
            Phase::AwaitValidate => {
                self.phase = match self.take_result() {
                    EffectResult::Ok => Phase::WaitDeps,
                    EffectResult::Conflict => Phase::Failed(CommitError::WriteWriteConflict),
                    EffectResult::Err => Phase::Failed(CommitError::Validate),
                }
            }
            Phase::WaitDeps => match sh.wait_dependencies() {
                WaitOutcome::Abort => {
                    self.phase = Phase::Failed(CommitError::DependencyAborted);
                }
                WaitOutcome::Yield => return self.emit(Phase::AwaitYield, Effect::Yield),
                WaitOutcome::Proceed => {
                    if self.read_only {
                        self.phase = Phase::MarkCommitted;
                    } else {
                        return self.emit(Phase::AwaitLog, Effect::WriteLog);
                    }
                }
            },
            Phase::AwaitYield => match self.take_result() {
                EffectResult::Ok => self.phase = Phase::WaitDeps,
                _ => panic!("unexpected effect result"),
            },
            Phase::AwaitLog => {
                self.phase = match self.take_result() {
                    EffectResult::Ok => Phase::MarkCommitted,
                    _ => Phase::Failed(CommitError::Log),
                }
            }
            Phase::MarkCommitted => {
                sh.store_committed();
                if self.read_only {
                    self.phase = Phase::Notify;
                } else {
                    return self.emit(Phase::AwaitRewrite, Effect::RewriteVersions);
                }
            }
            Phase::AwaitRewrite => {
                self.phase = match self.take_result() {
                    EffectResult::Ok => Phase::Notify,
                    _ => Phase::Failed(CommitError::Rewrite),
                }
            }
            Phase::Notify => {
                if !self.read_only {
                    sh.notify_dependents();
                }
                self.phase = Phase::Unlock;
            }
            Phase::Unlock => {
                sh.unlock_commit_lock_if_held();
                self.phase = Phase::Publish;
            }
            Phase::Publish => {
                if !self.read_only {
                    sh.publish_committed();
                }
                self.phase = Phase::Release;
            }
            Phase::Release => {
                sh.release_exclusive_if_held();
                self.phase = Phase::Finish;
            }
            Phase::Finish => {
                sh.finish();
                self.phase = Phase::AfterFinish;
            }
            Phase::AfterFinish => {
                if !self.read_only && sh.should_checkpoint() {
                    return self.emit(Phase::AwaitCheckpoint, Effect::Checkpoint);
                }
                self.phase = Phase::Gc;
            }
            // A failed checkpoint does not fail the commit: the commit is
            // durable before the checkpoint starts.
            Phase::AwaitCheckpoint => {
                let _ = self.take_result();
                self.phase = Phase::Done;
            }
            Phase::Gc => {
                if !self.read_only {
                    sh.collect_garbage();
                }
                self.phase = Phase::Done;
            }
            Phase::Done => return Some(Step::Done),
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

    fn emit(&mut self, next: Phase, effect: Effect) -> Option<Step> {
        self.phase = next;
        Some(Step::Emit(effect))
    }

    fn take_result(&mut self) -> EffectResult {
        self.result
            .take()
            .expect("the shell calls complete before it steps an awaiting phase")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Default)]
    struct FakeShared {
        read_only: bool,
        conflict: Option<Conflict>,
        waits: Vec<WaitOutcome>,
        checkpoint: bool,
        ops: Vec<&'static str>,
    }

    impl MvccCommitShared for FakeShared {
        fn read_only(&mut self) -> bool {
            self.read_only
        }
        fn prepare(&mut self, read_only: bool) -> Conflict {
            let c = self.conflict.unwrap_or(Conflict::None);
            if prepare_stores(c, read_only) {
                self.ops.push("preparing");
            }
            c
        }
        fn wait_dependencies(&mut self) -> WaitOutcome {
            if self.waits.is_empty() {
                WaitOutcome::Proceed
            } else {
                self.waits.remove(0)
            }
        }
        fn store_committed(&mut self) {
            self.ops.push("committed");
        }
        fn notify_dependents(&mut self) {
            self.ops.push("notify");
        }
        fn unlock_commit_lock_if_held(&mut self) {
            self.ops.push("unlock");
        }
        fn publish_committed(&mut self) {
            self.ops.push("publish");
        }
        fn release_exclusive_if_held(&mut self) {
            self.ops.push("release");
        }
        fn finish(&mut self) {
            self.ops.push("finish");
        }
        fn should_checkpoint(&mut self) -> bool {
            self.checkpoint
        }
        fn collect_garbage(&mut self) {
            self.ops.push("gc");
        }
    }

    /// Runs the commit and completes each effect with `results(effect)`.
    fn run(sh: &mut FakeShared, results: impl Fn(Effect) -> EffectResult) -> (Step, Vec<Effect>) {
        let mut core = MvccCommitCore::new();
        let mut effects = Vec::new();
        loop {
            match core.step(sh) {
                Step::Emit(e) => {
                    effects.push(e);
                    core.complete(results(e));
                }
                s => return (s, effects),
            }
        }
    }

    #[test]
    fn write_commit_runs_all_phases_in_order() {
        let mut sh = FakeShared::default();
        let (s, effects) = run(&mut sh, |_| EffectResult::Ok);
        assert_eq!(s, Step::Done);
        assert_eq!(
            effects,
            [
                Effect::CheckConflicts,
                Effect::WriteLog,
                Effect::RewriteVersions
            ]
        );
        assert_eq!(
            sh.ops,
            [
                "preparing",
                "committed",
                "notify",
                "unlock",
                "publish",
                "release",
                "finish",
                "gc"
            ]
        );
    }

    #[test]
    fn read_only_commit_skips_log_and_publish() {
        let mut sh = FakeShared {
            read_only: true,
            checkpoint: true,
            ..Default::default()
        };
        let (s, effects) = run(&mut sh, |_| EffectResult::Ok);
        assert_eq!(s, Step::Done);
        assert!(effects.is_empty());
        assert_eq!(
            sh.ops,
            ["preparing", "committed", "unlock", "release", "finish"]
        );
    }

    #[test]
    fn read_only_commit_ignores_conflicts() {
        let mut sh = FakeShared {
            read_only: true,
            conflict: Some(Conflict::Schema),
            ..Default::default()
        };
        let (s, _) = run(&mut sh, |_| EffectResult::Ok);
        assert_eq!(s, Step::Done);
    }

    #[test]
    fn prepare_conflict_fails_without_preparing() {
        for (c, e) in [
            (Conflict::Exclusive, CommitError::WriteWriteConflict),
            (Conflict::Schema, CommitError::SchemaConflict),
        ] {
            let mut sh = FakeShared {
                conflict: Some(c),
                ..Default::default()
            };
            let (s, effects) = run(&mut sh, |_| EffectResult::Ok);
            assert_eq!(s, Step::Failed(e));
            assert!(effects.is_empty());
            assert!(sh.ops.is_empty());
        }
    }

    #[test]
    fn validation_conflict_fails_before_log() {
        let mut sh = FakeShared::default();
        let (s, effects) = run(&mut sh, |e| match e {
            Effect::CheckConflicts => EffectResult::Conflict,
            _ => EffectResult::Ok,
        });
        assert_eq!(s, Step::Failed(CommitError::WriteWriteConflict));
        assert_eq!(effects, [Effect::CheckConflicts]);
    }

    #[test]
    fn dependency_wait_yields_then_aborts() {
        let mut sh = FakeShared {
            waits: vec![WaitOutcome::Yield, WaitOutcome::Abort],
            ..Default::default()
        };
        let (s, effects) = run(&mut sh, |_| EffectResult::Ok);
        assert_eq!(s, Step::Failed(CommitError::DependencyAborted));
        assert_eq!(effects, [Effect::CheckConflicts, Effect::Yield]);
        assert_eq!(sh.ops, ["preparing"]);
    }

    #[test]
    fn log_failure_fails_before_committed() {
        let mut sh = FakeShared::default();
        let (s, _) = run(&mut sh, |e| match e {
            Effect::WriteLog => EffectResult::Err,
            _ => EffectResult::Ok,
        });
        assert_eq!(s, Step::Failed(CommitError::Log));
        assert_eq!(sh.ops, ["preparing"]);
    }

    #[test]
    fn failed_checkpoint_does_not_fail_commit() {
        let mut sh = FakeShared {
            checkpoint: true,
            ..Default::default()
        };
        let (s, effects) = run(&mut sh, |e| match e {
            Effect::Checkpoint => EffectResult::Err,
            _ => EffectResult::Ok,
        });
        assert_eq!(s, Step::Done);
        assert_eq!(effects.last(), Some(&Effect::Checkpoint));
        assert!(!sh.ops.contains(&"gc"));
    }
}
