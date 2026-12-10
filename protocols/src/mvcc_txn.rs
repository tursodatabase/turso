//! Transaction lifecycle of MVCC: commit dependencies (Hekaton sections 2.7
//! and 3.3) and the order of the steps that end a transaction.
//!
//! A transaction T that reads speculatively from a preparing transaction P
//! gets a commit dependency on P: P puts T in its dependent set, and T
//! increments its own dependency counter. T commits only after its counter
//! is 0. When P commits, it decrements the counter of each dependent. When P
//! aborts, it also sets the abort flag of each dependent.
//!
//! The shell in `core/mvcc/database/mod.rs` holds the sets, the atomics and
//! the locks. The cores here decide what to do and in which order. A phase
//! core emits one effect at a time. The shell runs the effect and gives the
//! result to the next `step` call. The cores walk a dependent set by index:
//! the shell keeps the set and maps an index to a transaction.

use crate::mvcc_visibility::TxState;

/// The shared memory of one transaction (core/mvcc/database/mod.rs:1306-1310,
/// 1342-1349, 1374-1375): its state, the abort flag, the counter of commit
/// dependencies, the set of dependents and the lock of that set. `S` is the
/// type of the set. The entry reference keeps the memory alive after the
/// transaction leaves the map. The Lean model holds this memory in this type.
pub struct Cell<S> {
    pub state: TxState,
    pub abort_now: bool,
    pub counter: u64,
    pub dep_set: S,
    pub locked: bool,
}

/// A dependency that the shell must never register. The shell panics.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DepViolation {
    /// A transaction depends on itself.
    SelfDependency,
    /// A transaction depends on an active transaction. A speculative read
    /// sees only a preparing transaction.
    ActiveDependency,
}

/// What the shell does to register a commit dependency.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DepAction {
    /// The dependency is already resolved. The shell does nothing.
    Resolved,
    /// While it holds the lock of the dependent set of the depended-on
    /// transaction, the shell inserts the dependent in the set. If the insert
    /// adds the dependent, the shell increments the counter of the dependent.
    Register,
    /// The depended-on transaction aborted. The shell releases the lock and
    /// sets the abort flag of the dependent.
    CascadeAbort,
    Impossible(DepViolation),
}

/// Decides how `dependent` registers a commit dependency on `depended_on`.
/// `state` is the state of `depended_on`, which the shell loads while it holds
/// the lock of the dependent set of `depended_on`. It is None when
/// `depended_on` is not in the map of live transactions.
pub fn register_dependency(dependent: u64, depended_on: u64, state: Option<TxState>) -> DepAction {
    if dependent == depended_on {
        DepAction::Impossible(DepViolation::SelfDependency)
    } else {
        match state {
            // The transaction committed and left the map: commit end sets
            // Committed and empties the dependent set before it removes the
            // transaction.
            None => DepAction::Resolved,
            Some(s) => match s {
                TxState::Preparing(_) => DepAction::Register,
                TxState::Active => DepAction::Impossible(DepViolation::ActiveDependency),
                TxState::Committed(_) => DepAction::Resolved,
                TxState::Aborted | TxState::Terminated => DepAction::CascadeAbort,
            },
        }
    }
}

/// An atomic load of the wait for commit dependencies.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WaitEffect {
    /// Load the abort flag of the transaction (SeqCst).
    LoadAbortNow,
    /// Load the dependency counter of the transaction (SeqCst).
    LoadCounter,
}

/// The result of a load. `Start` is the input of the first step.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WaitInput {
    Start,
    AbortNow(bool),
    Counter(u64),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WaitOutcome {
    /// A transaction that this transaction depends on aborted.
    Abort,
    /// Some dependencies are not resolved. The shell waits and tries again.
    Yield,
    /// All dependencies committed. The commit continues.
    Proceed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WaitStep {
    Emit(WaitEffect),
    Done(WaitOutcome),
}

/// The load that the wait waits for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WaitPhase {
    Start,
    LoadAbortNow,
    LoadCounter,
    LoadAbortNowAgain,
    Done(WaitOutcome),
}

/// One check of the commit dependencies of a transaction (Hekaton 2.7: "A
/// transaction cannot commit until this counter is zero").
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WaitCore {
    pub phase: WaitPhase,
}

impl WaitCore {
    pub fn new() -> Self {
        Self {
            phase: WaitPhase::Start,
        }
    }

    /// Gives the result of the last effect to the core and returns the next
    /// effect or the outcome.
    pub fn step(&mut self, input: WaitInput) -> WaitStep {
        match self.phase {
            WaitPhase::Start => match input {
                WaitInput::Start => {
                    // Check the abort flag early: a known abort does not wait.
                    self.phase = WaitPhase::LoadAbortNow;
                    WaitStep::Emit(WaitEffect::LoadAbortNow)
                }
                _ => panic!("the first wait step has no load result"),
            },
            WaitPhase::LoadAbortNow => match input {
                WaitInput::AbortNow(abort_now) => {
                    if abort_now {
                        self.finish(WaitOutcome::Abort)
                    } else {
                        self.phase = WaitPhase::LoadCounter;
                        WaitStep::Emit(WaitEffect::LoadCounter)
                    }
                }
                _ => panic!("the wait expects the abort flag"),
            },
            WaitPhase::LoadCounter => match input {
                WaitInput::Counter(counter) => {
                    if counter > 0 {
                        self.finish(WaitOutcome::Yield)
                    } else {
                        // Check abort_now AFTER counter reaches 0. Memory
                        // ordering: rollback_tx does abort_now.store(true,
                        // SeqCst) BEFORE counter.fetch_sub(1, SeqCst). Our
                        // SeqCst load of counter==0 synchronizes-with that
                        // fetch_sub, making the abort_now store visible.
                        // Checking in the opposite order (abort_now first) has
                        // a TOCTOU race: an aborting dep can set abort_now and
                        // decrement between our two reads, letting us see
                        // (false, 0) and commit.
                        self.phase = WaitPhase::LoadAbortNowAgain;
                        WaitStep::Emit(WaitEffect::LoadAbortNow)
                    }
                }
                _ => panic!("the wait expects the dependency counter"),
            },
            WaitPhase::LoadAbortNowAgain => match input {
                WaitInput::AbortNow(abort_now) => {
                    if abort_now {
                        self.finish(WaitOutcome::Abort)
                    } else {
                        self.finish(WaitOutcome::Proceed)
                    }
                }
                _ => panic!("the wait expects the abort flag again"),
            },
            WaitPhase::Done(_) => panic!("the wait is done"),
        }
    }

    fn finish(&mut self, outcome: WaitOutcome) -> WaitStep {
        self.phase = WaitPhase::Done(outcome);
        WaitStep::Done(outcome)
    }
}

impl Default for WaitCore {
    fn default() -> Self {
        Self::new()
    }
}

/// An operation on the dependent set of a transaction that ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DrainEffect {
    /// Lock the dependent set of the transaction.
    LockDepSet,
    /// Take all dependents out of the locked set. The result is their number.
    TakeDependents,
    /// Set the abort flag of the dependent at `index` (SeqCst).
    SetAbortNow { index: usize },
    /// Store the state Aborted of the transaction.
    StoreAborted,
    /// Unlock the dependent set.
    UnlockDepSet,
    /// Release the pager commit lock if the transaction holds it.
    ReleaseCommitLock,
    /// Decrement the dependency counter of the dependent at `index` (SeqCst).
    DecrementCounter { index: usize },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DrainInput {
    Start,
    /// The effect is done.
    Ok,
    /// The number of dependents that `TakeDependents` took.
    Taken(usize),
}

/// A state that the shell must never give to the core. The shell panics.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DrainViolation {
    /// A rollback of a transaction that is not active or preparing.
    RollbackNotActiveOrPreparing,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DrainStep {
    Emit(DrainEffect),
    Done,
    Impossible(DrainViolation),
}

/// The effect that the drain waits for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DrainPhase {
    Start,
    LockDepSet,
    TakeDependents,
    SetAbortNow,
    StoreAborted,
    UnlockDepSet,
    ReleaseCommitLock,
    DecrementCounter,
    Done,
}

/// The notification of the dependents of a transaction that ends (Hekaton
/// 3.3: "The transaction then processes all outgoing commit dependencies
/// listed in its CommitDepSet. If it committed, it decrements the target
/// transaction's CommitDepCounter. If it aborted, it forces the dependent
/// transactions to also abort by setting their AbortNow flags.")
///
/// A commit locks the set, takes the dependents, unlocks the set and
/// decrements the counter of each dependent.
///
/// An abort locks the set, takes the dependents, sets the abort flag of each
/// dependent, stores Aborted, unlocks the set, releases the commit lock and
/// decrements the counter of each dependent. It sets each abort flag before it
/// decrements the counter, so that a dependent that loads the counter 0 also
/// sees its abort flag (see `WaitCore`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DrainCore {
    pub phase: DrainPhase,
    /// True for an abort, false for a commit.
    pub aborted: bool,
    /// The state of the transaction when its rollback starts.
    pub state: TxState,
    /// The number of dependents that the core took.
    pub n: usize,
    /// The index of the next dependent.
    pub i: usize,
}

impl DrainCore {
    /// The drain of a committed transaction.
    pub fn commit() -> Self {
        Self {
            phase: DrainPhase::Start,
            aborted: false,
            state: TxState::Active,
            n: 0,
            i: 0,
        }
    }

    /// The drain of a transaction that rolls back from `state`.
    pub fn abort(state: TxState) -> Self {
        Self {
            phase: DrainPhase::Start,
            aborted: true,
            state,
            n: 0,
            i: 0,
        }
    }

    /// Gives the result of the last effect to the core and returns the next
    /// effect.
    pub fn step(&mut self, input: DrainInput) -> DrainStep {
        match self.phase {
            DrainPhase::Start => match input {
                DrainInput::Start => {
                    if self.aborted {
                        match self.state {
                            TxState::Active | TxState::Preparing(_) => self.emit_lock(),
                            TxState::Aborted | TxState::Terminated | TxState::Committed(_) => {
                                self.phase = DrainPhase::Done;
                                DrainStep::Impossible(DrainViolation::RollbackNotActiveOrPreparing)
                            }
                        }
                    } else {
                        self.emit_lock()
                    }
                }
                _ => panic!("the first drain step has no effect result"),
            },
            DrainPhase::LockDepSet => match input {
                DrainInput::Ok => {
                    self.phase = DrainPhase::TakeDependents;
                    DrainStep::Emit(DrainEffect::TakeDependents)
                }
                _ => panic!("the drain expects the lock of the dependent set"),
            },
            DrainPhase::TakeDependents => match input {
                DrainInput::Taken(n) => {
                    self.n = n;
                    self.i = 0;
                    if self.aborted {
                        self.next_abort_now()
                    } else {
                        self.phase = DrainPhase::UnlockDepSet;
                        DrainStep::Emit(DrainEffect::UnlockDepSet)
                    }
                }
                _ => panic!("the drain expects the number of dependents"),
            },
            DrainPhase::SetAbortNow => match input {
                DrainInput::Ok => {
                    self.i += 1;
                    self.next_abort_now()
                }
                _ => panic!("the drain expects a set abort flag"),
            },
            DrainPhase::StoreAborted => match input {
                DrainInput::Ok => {
                    self.phase = DrainPhase::UnlockDepSet;
                    DrainStep::Emit(DrainEffect::UnlockDepSet)
                }
                _ => panic!("the drain expects the stored state"),
            },
            DrainPhase::UnlockDepSet => match input {
                DrainInput::Ok => {
                    if self.aborted {
                        self.phase = DrainPhase::ReleaseCommitLock;
                        DrainStep::Emit(DrainEffect::ReleaseCommitLock)
                    } else {
                        self.i = 0;
                        self.next_decrement()
                    }
                }
                _ => panic!("the drain expects the unlock of the dependent set"),
            },
            DrainPhase::ReleaseCommitLock => match input {
                DrainInput::Ok => {
                    self.i = 0;
                    self.next_decrement()
                }
                _ => panic!("the drain expects the release of the commit lock"),
            },
            DrainPhase::DecrementCounter => match input {
                DrainInput::Ok => {
                    self.i += 1;
                    self.next_decrement()
                }
                _ => panic!("the drain expects a decremented counter"),
            },
            DrainPhase::Done => panic!("the drain is done"),
        }
    }

    fn emit_lock(&mut self) -> DrainStep {
        self.phase = DrainPhase::LockDepSet;
        DrainStep::Emit(DrainEffect::LockDepSet)
    }

    fn next_abort_now(&mut self) -> DrainStep {
        if self.i < self.n {
            self.phase = DrainPhase::SetAbortNow;
            DrainStep::Emit(DrainEffect::SetAbortNow { index: self.i })
        } else {
            self.phase = DrainPhase::StoreAborted;
            DrainStep::Emit(DrainEffect::StoreAborted)
        }
    }

    fn next_decrement(&mut self) -> DrainStep {
        if self.i < self.n {
            self.phase = DrainPhase::DecrementCounter;
            DrainStep::Emit(DrainEffect::DecrementCounter { index: self.i })
        } else {
            self.phase = DrainPhase::Done;
            DrainStep::Done
        }
    }
}

/// An operation of the removal of a transaction from the map of live
/// transactions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RemoveEffect {
    /// Remove the sequence allocations of the transaction.
    RemoveSequenceAllocations,
    /// Look up the transaction in the map. The result is a flag: found.
    LookupTx,
    /// Load the flag "holds a blocking checkpoint read lock" (Acquire).
    LoadCheckpointRead,
    /// Load the state of the transaction.
    LoadState,
    /// Load the flag "the write set is not empty".
    LoadHasWrites,
    /// Put the state Committed(commit_ts) of the transaction in the cache of
    /// finalized states.
    InsertFinalized { commit_ts: u64 },
    /// Take the dependents out of the dependent set. The result is their
    /// number.
    TakeDepSet,
    /// Remove the transaction from the map.
    RemoveTx,
    /// Unlock the blocking checkpoint lock.
    UnlockCheckpointRead,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RemoveInput {
    Start,
    Ok,
    Flag(bool),
    State(TxState),
    Taken(usize),
}

/// A state that the shell must never give to the core. The shell panics.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RemoveViolation {
    /// The dependent set is not empty. Its dependents would wait forever.
    DepSetNotEmpty,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RemoveStep {
    Emit(RemoveEffect),
    Done,
    Impossible(RemoveViolation),
}

/// The effect that the removal waits for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RemovePhase {
    Start,
    RemoveSequenceAllocations,
    LookupTx,
    LoadCheckpointRead,
    LoadState,
    LoadHasWrites,
    InsertFinalized,
    TakeDepSet,
    RemoveTx,
    UnlockCheckpointRead,
    Done,
}

/// The removal of a transaction from the map of live transactions.
///
/// A committed writer goes into the cache of finalized states BEFORE it leaves
/// the map. Other transactions look up a TxID in a row version in the map
/// first and in the cache second. A writer that is in neither place counts as
/// "no conflict" and "visible", so the other order lets a conflicting commit
/// through. A read-only transaction leaves no TxID in a row version, so it
/// does not go into the cache.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RemoveCore {
    pub phase: RemovePhase,
    /// The transaction is in the map.
    pub found: bool,
    /// The transaction holds a blocking checkpoint read lock.
    pub held_checkpoint_read: bool,
    /// The commit timestamp of a committed transaction.
    pub commit_ts: u64,
}

impl RemoveCore {
    pub fn new() -> Self {
        Self {
            phase: RemovePhase::Start,
            found: false,
            held_checkpoint_read: false,
            commit_ts: 0,
        }
    }

    /// Gives the result of the last effect to the core and returns the next
    /// effect.
    pub fn step(&mut self, input: RemoveInput) -> RemoveStep {
        match self.phase {
            RemovePhase::Start => match input {
                RemoveInput::Start => self.emit(
                    RemovePhase::RemoveSequenceAllocations,
                    RemoveEffect::RemoveSequenceAllocations,
                ),
                _ => panic!("the first removal step has no effect result"),
            },
            RemovePhase::RemoveSequenceAllocations => match input {
                RemoveInput::Ok => self.emit(RemovePhase::LookupTx, RemoveEffect::LookupTx),
                _ => panic!("the removal expects removed sequence allocations"),
            },
            RemovePhase::LookupTx => match input {
                RemoveInput::Flag(found) => {
                    self.found = found;
                    if found {
                        self.emit(
                            RemovePhase::LoadCheckpointRead,
                            RemoveEffect::LoadCheckpointRead,
                        )
                    } else {
                        self.emit(RemovePhase::RemoveTx, RemoveEffect::RemoveTx)
                    }
                }
                _ => panic!("the removal expects the lookup result"),
            },
            RemovePhase::LoadCheckpointRead => match input {
                RemoveInput::Flag(held) => {
                    self.held_checkpoint_read = held;
                    self.emit(RemovePhase::LoadState, RemoveEffect::LoadState)
                }
                _ => panic!("the removal expects the checkpoint read flag"),
            },
            RemovePhase::LoadState => match input {
                RemoveInput::State(state) => match state {
                    TxState::Committed(commit_ts) => {
                        self.commit_ts = commit_ts;
                        self.emit(RemovePhase::LoadHasWrites, RemoveEffect::LoadHasWrites)
                    }
                    TxState::Active
                    | TxState::Preparing(_)
                    | TxState::Aborted
                    | TxState::Terminated => {
                        self.emit(RemovePhase::TakeDepSet, RemoveEffect::TakeDepSet)
                    }
                },
                _ => panic!("the removal expects the transaction state"),
            },
            RemovePhase::LoadHasWrites => match input {
                RemoveInput::Flag(has_writes) => {
                    if has_writes {
                        self.emit(
                            RemovePhase::InsertFinalized,
                            RemoveEffect::InsertFinalized {
                                commit_ts: self.commit_ts,
                            },
                        )
                    } else {
                        self.emit(RemovePhase::TakeDepSet, RemoveEffect::TakeDepSet)
                    }
                }
                _ => panic!("the removal expects the write set flag"),
            },
            RemovePhase::InsertFinalized => match input {
                RemoveInput::Ok => self.emit(RemovePhase::TakeDepSet, RemoveEffect::TakeDepSet),
                _ => panic!("the removal expects the finalized state insert"),
            },
            RemovePhase::TakeDepSet => match input {
                RemoveInput::Taken(n) => {
                    if n == 0 {
                        self.emit(RemovePhase::RemoveTx, RemoveEffect::RemoveTx)
                    } else {
                        self.phase = RemovePhase::Done;
                        RemoveStep::Impossible(RemoveViolation::DepSetNotEmpty)
                    }
                }
                _ => panic!("the removal expects the number of dependents"),
            },
            RemovePhase::RemoveTx => match input {
                RemoveInput::Ok => {
                    if self.found && self.held_checkpoint_read {
                        self.emit(
                            RemovePhase::UnlockCheckpointRead,
                            RemoveEffect::UnlockCheckpointRead,
                        )
                    } else {
                        self.finish()
                    }
                }
                _ => panic!("the removal expects the removed transaction"),
            },
            RemovePhase::UnlockCheckpointRead => match input {
                RemoveInput::Ok => self.finish(),
                _ => panic!("the removal expects the unlocked checkpoint lock"),
            },
            RemovePhase::Done => panic!("the removal is done"),
        }
    }

    fn emit(&mut self, next: RemovePhase, effect: RemoveEffect) -> RemoveStep {
        self.phase = next;
        RemoveStep::Emit(effect)
    }

    fn finish(&mut self) -> RemoveStep {
        self.phase = RemovePhase::Done;
        RemoveStep::Done
    }
}

impl Default for RemoveCore {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn drain(mut core: DrainCore, n: usize) -> Vec<DrainEffect> {
        let mut effects = Vec::new();
        let mut input = DrainInput::Start;
        loop {
            match core.step(input) {
                DrainStep::Emit(e) => {
                    effects.push(e);
                    input = match e {
                        DrainEffect::TakeDependents => DrainInput::Taken(n),
                        _ => DrainInput::Ok,
                    };
                }
                DrainStep::Done => return effects,
                DrainStep::Impossible(v) => panic!("{v:?}"),
            }
        }
    }

    #[test]
    fn abort_sets_flags_before_unlock_and_decrements_after() {
        use DrainEffect::*;
        assert_eq!(
            drain(DrainCore::abort(TxState::Preparing(5)), 2),
            vec![
                LockDepSet,
                TakeDependents,
                SetAbortNow { index: 0 },
                SetAbortNow { index: 1 },
                StoreAborted,
                UnlockDepSet,
                ReleaseCommitLock,
                DecrementCounter { index: 0 },
                DecrementCounter { index: 1 },
            ]
        );
    }

    #[test]
    fn commit_unlocks_before_decrements() {
        use DrainEffect::*;
        assert_eq!(
            drain(DrainCore::commit(), 1),
            vec![
                LockDepSet,
                TakeDependents,
                UnlockDepSet,
                DecrementCounter { index: 0 }
            ]
        );
    }

    #[test]
    fn rollback_of_committed_tx_is_impossible() {
        let mut core = DrainCore::abort(TxState::Committed(3));
        assert_eq!(
            core.step(DrainInput::Start),
            DrainStep::Impossible(DrainViolation::RollbackNotActiveOrPreparing)
        );
    }

    #[test]
    fn wait_loads_abort_now_after_counter() {
        let mut core = WaitCore::new();
        assert_eq!(
            core.step(WaitInput::Start),
            WaitStep::Emit(WaitEffect::LoadAbortNow)
        );
        assert_eq!(
            core.step(WaitInput::AbortNow(false)),
            WaitStep::Emit(WaitEffect::LoadCounter)
        );
        assert_eq!(
            core.step(WaitInput::Counter(0)),
            WaitStep::Emit(WaitEffect::LoadAbortNow)
        );
        assert_eq!(
            core.step(WaitInput::AbortNow(true)),
            WaitStep::Done(WaitOutcome::Abort)
        );
    }

    #[test]
    fn remove_inserts_finalized_before_remove() {
        use RemoveEffect::*;
        let mut core = RemoveCore::new();
        let mut effects = Vec::new();
        let mut input = RemoveInput::Start;
        while let RemoveStep::Emit(e) = core.step(input) {
            effects.push(e);
            input = match e {
                LookupTx | LoadHasWrites | LoadCheckpointRead => RemoveInput::Flag(true),
                LoadState => RemoveInput::State(TxState::Committed(7)),
                TakeDepSet => RemoveInput::Taken(0),
                _ => RemoveInput::Ok,
            };
        }
        assert_eq!(
            effects,
            vec![
                RemoveSequenceAllocations,
                LookupTx,
                LoadCheckpointRead,
                LoadState,
                LoadHasWrites,
                InsertFinalized { commit_ts: 7 },
                TakeDepSet,
                RemoveTx,
                UnlockCheckpointRead,
            ]
        );
    }

    #[test]
    fn dependency_on_self_is_impossible_even_when_missing() {
        assert_eq!(
            register_dependency(4, 4, None),
            DepAction::Impossible(DepViolation::SelfDependency)
        );
        assert_eq!(register_dependency(4, 2, None), DepAction::Resolved);
    }
}
