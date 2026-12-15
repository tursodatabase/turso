import TursoProtocols.Extracted.Funs
import TursoProtocols.Trusted.Dsl
import TursoProtocols.Trusted.MvccModel
import Mathlib.Logic.Relation

/-! # The MVCC commit dependency shell

The cores of `protocols/src/mvcc_txn.rs` decide: `register_dependency`,
`WaitCore`, `DrainCore` and `RemoveCore`. The shell in
`core/mvcc/database/mod.rs` runs their effects on the shared memory of the
transactions. This file models only that memory and how one effect changes it.
Each decision and the order of the effects come from the extracted cores.

The system is a set of transactions with the IDs `ids`. In one `Step`, the
scheduler picks one transaction and runs one effect of the core that it runs,
or starts a core where the shell starts it. The step is atomic.

Each `panic!`, `unreachable!`, failed `expect` and failed assertion of the
shell, and each failure of a core function, is a step to `Pc.panicked`.

## Not modeled

- Memory orderings. The model is sequentially consistent; the shell uses
  `Acquire`, `Release` and `AcqRel`.
- The row versions, the commit lock and the checkpoint lock. The flags that the
  shell reads from them (`holds_blocking_checkpoint_read`, the write set) are
  free choices of the step.
- The read-only commit fast path (protocols/src/mvcc_commit.rs:230-235) and the
  abandoned commit paths (core/mvcc/database/mod.rs:2316-2348,
  core/mvcc/database/mod.rs:7695-7747). Each commit drains its dependents.
- The assertion of `remove_tx` that a committed writer is in the finalized
  cache before it leaves the map (core/mvcc/database/mod.rs:7223-7230). The
  model does not hold the write set.
- The entry reference of `remove_tx` that `LookupTx` takes: the model reads the
  map at each effect instead. Only `remove_tx` of `x` removes `x` from the map.
- The begin timestamp of a transaction is a free choice of each `speculate`
  step.
- Liveness: the properties say what cannot happen. -/

open Aeneas Aeneas.Std Result
open turso_protocols

namespace TursoProtocols.MvccTxn

abbrev TxState := mvcc_visibility.TxState

/-- The shared memory of one transaction. Its set of dependents is a list. -/
abbrev Cell := mvcc_txn.Cell (List U64)

/-- The memory of a new transaction. -/
def Cell.empty : Cell := ⟨.Active, false, 0#u64, [], false⟩

/-- The local memory of `drain_dependents`: before the lock, after the lock
(the first loop), or after the take (the second loop). In `walk t pos held`,
`t` is the list of dependents that the drain took, `pos` is the position of the
walk over `t`, and `held` is true while the drain holds the guard of the set. -/
@[rust "core/mvcc/database/mod.rs:7803-7833 drain_dependents"]
inductive DrainMem where
  | start
  | locked
  | walk (t : List U64) (pos : Nat) (held : Bool)

/-- The result of one effect of the shell: the effect is done, the effect waits
for a lock, or the thread panics. -/
inductive Out (α : Type) where
  | go (a : α)
  | block
  | panic

/-- A call of a core function fails. -/
def Fails {α : Type} (r : Result α) : Prop := ∀ v, r ≠ ok v

/-- Where a transaction is. A core that runs keeps the effect that it emitted
last; the next step of the transaction runs that effect. -/
inductive Pc where
  /-- The transaction did not begin. -/
  | init
  /-- The transaction runs statements, or waits for its next commit attempt. -/
  | idle
  /-- A visibility check or a conflict check decided that the transaction
  depends on `a`; the shell calls `register_commit_dependency` on `a`. -/
  | depOn (a : U64)
  /-- `register_commit_dependency` found the entry of `a` in the map, or not. -/
  | lookup (a : U64) (found : Bool)
  | wait (c : mvcc_txn.WaitCore) (e : mvcc_txn.WaitEffect)
  /-- The wait gave `Proceed`; the commit continues. -/
  | ready
  /-- `m` is the local memory of `drain_dependents`. -/
  | drain (c : mvcc_txn.DrainCore) (m : DrainMem) (e : mvcc_txn.DrainEffect)
  /-- The abort drain ended; the rollback stores `Terminated`. -/
  | terminate
  /-- The drain ended; the shell calls `remove_tx`. -/
  | finishing
  | remove (c : mvcc_txn.RemoveCore) (e : mvcc_txn.RemoveEffect)
  /-- `remove_tx` ended. -/
  | gone
  /-- The thread panicked. -/
  | panicked

/-- The ghost log of events, for the witnesses. -/
inductive Ev where
  | registered (b a : U64)
  | cascaded (b a : U64)
  | waited (b : U64) (o : mvcc_txn.WaitOutcome)

/-- The system. `cell`, `live` (the map `txs`) and `fin` (the cache
`finalized_tx_states`) are the shared memory. `regs`, `everAborted`,
`proceeded` and `log` are ghost history: `regs b a` when `b` registered on `a`
or saw that `a` aborted, `everAborted a` when `a` stored `Aborted`, and
`proceeded b a` when the wait of `b` gave `Proceed` while `regs b a`. -/
@[rust "core/mvcc/database/mod.rs:4888-4891 txs"]
structure Sys where
  cell : U64 → Cell
  live : U64 → Bool
  fin : U64 → Option TxState
  pc : U64 → Pc
  regs : U64 → U64 → Bool
  everAborted : U64 → Bool
  proceeded : U64 → U64 → Bool
  log : List Ev

/-- All memory is empty, and no transaction began. -/
def Sys.init : Sys :=
  ⟨fun _ => Cell.empty, fun _ => false, fun _ => none, fun _ => .init,
    fun _ _ => false, fun _ => false, fun _ _ => false, []⟩

def Sys.setPc (s : Sys) (x : U64) (p : Pc) : Sys := { s with pc := Function.update s.pc x p }

def Sys.modCell (s : Sys) (x : U64) (f : Cell → Cell) : Sys :=
  { s with cell := Function.update s.cell x (f (s.cell x)) }

/-- The two maps of states that the visibility checks read. -/
def Sys.table (s : Sys) : Mvcc.Table :=
  ⟨fun id => if s.live id then some (s.cell id).state else none, s.fin⟩

/-! ## Leaves: how one effect changes the memory -/

/-- `begin_tx` puts a new transaction in the map. -/
leaf beginTx (rust := "core/mvcc/database/mod.rs:7130-7132 insert_new_tx") (s : Sys) (x : U64) : Sys :=
  { s with live := Function.update s.live x true, pc := Function.update s.pc x .idle }

/-- Prepare stores `Preparing ts`. -/
leaf storeState (rust := "core/mvcc/database/mod.rs:4049 Preparing" "core/mvcc/database/mod.rs:4161 Committed"
    "core/mvcc/database/mod.rs:7632 Terminated") (s : Sys) (x : U64) (st : TxState) : Sys :=
  s.modCell x fun c => { c with state := st }

/-- The value that the wait loads. -/
leaf waitInput (rust := "core/mvcc/database/mod.rs:11696-11701 WaitInput")
    (s : Sys) (x : U64) : mvcc_txn.WaitEffect → mvcc_txn.WaitInput
  | .LoadAbortNow => .AbortNow (s.cell x).abort_now
  | .LoadCounter => .Counter (s.cell x).counter

/-- The state that `register_commit_dependency` gives to the core: the state of
`a` when the lookup found `a`. -/
leaf depState (rust := "core/mvcc/database/mod.rs:11715-11720 depended_on")
    (s : Sys) (a : U64) (found : Bool) : Option TxState :=
  if found then some (s.cell a).state else none

/-- The action of `register_commit_dependency`, under the lock of the set of
`a`. `Register` inserts `x` and adds 1 to the counter of `x` only when `x` is
new in the set. `Register` without the entry of `a` and `Impossible` panic. -/
leaf applyDep (rust := "core/mvcc/database/mod.rs:11722-11760 DepAction")
    (s : Sys) (x a : U64) (found : Bool) : mvcc_txn.DepAction → Out Sys
  | .Resolved => .go s
  | .Register =>
    if !found then .panic
    else if x ∈ (s.cell a).dep_set then .go s
    else .go ((s.modCell a fun c => { c with dep_set := c.dep_set ++ [x] }).modCell x
      fun c => { c with counter := UScalar.wrapping_add c.counter 1#u64 })
  | .CascadeAbort => .go (s.modCell x fun c => { c with abort_now := true })
  | .Impossible _ => .panic

/-- The visibility checks and the conflict checks of `x` call
`register_commit_dependency` on `a`: the extracted visibility core gives a
verdict with a dependency on `a` for a begin or end field, or the state of the
deleter `a ≠ x` of a version is `Preparing ets` with `ets` before the snapshot
of `x`. `bt` is the begin timestamp of `x`. -/
leaf specDep (rust := "core/mvcc/database/mod.rs:11790-11804 is_begin_visible" "core/mvcc/database/mod.rs:11806-11820 is_end_visible"
    "core/mvcc/database/mod.rs:11846-11876 run_verdict" "core/mvcc/database/mod.rs:11658-11672 speculatively_invalidated"
    "core/mvcc/database/mod.rs:2576-2579 SkipWithDependency")
    (s : Sys) (x a : U64) : Prop :=
  ∃ bt : U64,
    (∃ f eu, mvcc_visibility.begin_visible ⟨x, bt⟩ (Mvcc.markOf s.table f) eu =
      ok (.VisibleWithDependency a)) ∨
    (∃ f, mvcc_visibility.end_visible ⟨x, bt⟩ (Mvcc.markOf s.table f) =
      ok (.HiddenWithDependency a)) ∨
    (a ≠ x ∧ ∃ ets, Mvcc.stateOf s.table a = some (.Preparing ets) ∧ ets < bt)

/-- The walk over the taken dependents: index 0 starts the walk again, and each
effect takes the next dependent. -/
leaf walk (rust := "core/mvcc/database/mod.rs:7836-7840 index" "core/mvcc/database/mod.rs:7856-7860 index")
    (pos : Nat) (idx : Usize) : Nat :=
  if idx.val = 0 then 0 else pos

/-- One effect of the drain of `x`. It gives the new memory, the input of the
core and the new local memory. `l` is the order in which the shell takes the
set, `n` is its size and `ab` is the `aborted` field of the core. An effect in
the wrong loop panics. -/
leaf drainEffect (rust := "core/mvcc/database/mod.rs:7803-7871 drain_dependents")
    (s : Sys) (x : U64) (ab : Bool) (m : DrainMem) (l : List U64) (n : Usize) :
    mvcc_txn.DrainEffect → Out (Sys × mvcc_txn.DrainInput × DrainMem)
  | .LockDepSet => match m with
    | .walk .. => .panic
    | _ => if (s.cell x).locked then .block
      else .go (s.modCell x fun c => { c with locked := true }, .Ok, .locked)
  | .TakeDependents => match m with
    | .locked =>
      if ab ∧ x ∈ l then .panic
      else .go (s.modCell x fun c => { c with dep_set := [] }, .Taken n, .walk l 0 true)
    | _ => .panic
  | .SetAbortNow idx => match m with
    | .walk t pos h =>
      let p := walk pos idx
      match t[p]? with
      | none => .panic
      | some b =>
        .go (if s.live b then s.modCell b fun c => { c with abort_now := true } else s, .Ok,
          .walk t (p + 1) h)
    | _ => .panic
  | .StoreAborted => match m with
    | .walk .. => .go (storeState s x .Aborted, .Ok, m)
    | _ => .panic
  | .UnlockDepSet => match m with
    | .walk t pos h =>
      .go (if h then s.modCell x fun c => { c with locked := false } else s, .Ok, .walk t pos false)
    | _ => .panic
  | .ReleaseCommitLock => match m with
    | .walk .. => .go (s, .Ok, m)
    | _ => .panic
  | .DecrementCounter idx => match m with
    | .walk t pos h =>
      let p := walk pos idx
      match t[p]? with
      | none => .panic
      | some b =>
        .go (if s.live b then
            s.modCell b fun c => { c with counter := UScalar.wrapping_sub c.counter 1#u64 }
          else s, .Ok, .walk t (p + 1) h)
    | _ => .panic

/-- One effect of `remove_tx`. `b` is the flag that the shell reads from memory
outside the model, and `n` is the size of the set. An effect that reads the
entry of `x` panics when `x` is not in the map. -/
leaf removeEffect (rust := "core/mvcc/database/mod.rs:7171-7266 remove_tx")
    (s : Sys) (x : U64) (b : Bool) (n : Usize) :
    mvcc_txn.RemoveEffect → Out (Sys × mvcc_txn.RemoveInput)
  | .RemoveSequenceAllocations => .go (s, .Ok)
  | .LookupTx => .go (s, .Flag (s.live x))
  | .LoadCheckpointRead => if s.live x then .go (s, .Flag b) else .panic
  | .LoadState => if s.live x then .go (s, .State (s.cell x).state) else .panic
  | .LoadHasWrites => if s.live x then .go (s, .Flag b) else .panic
  | .InsertFinalized ts =>
    .go ({ s with fin := Function.update s.fin x (some (.Committed ts)) }, .Ok)
  | .TakeDepSet =>
    if !s.live x then .panic
    else if (s.cell x).locked then .block
    else .go (s.modCell x fun c => { c with dep_set := [] }, .Taken n)
  | .RemoveTx => .go ({ s with live := Function.update s.live x false }, .Ok)
  | .UnlockCheckpointRead => .go (s, .Ok)

/-! ## Ghost history and the next place -/

/-- Notes a registration or a cascade abort of `x` on `a`. -/
def noteDep (s : Sys) (x a : U64) : mvcc_txn.DepAction → Sys
  | .Register =>
    { s with
      regs := Function.update s.regs x (Function.update (s.regs x) a true)
      log := s.log ++ [.registered x a] }
  | .CascadeAbort =>
    { s with
      regs := Function.update s.regs x (Function.update (s.regs x) a true)
      log := s.log ++ [.cascaded x a] }
  | _ => s

/-- Notes that `x` stored `Aborted`. -/
def noteAbort (s : Sys) (x : U64) : mvcc_txn.DrainEffect → Sys
  | .StoreAborted => { s with everAborted := Function.update s.everAborted x true }
  | _ => s

/-- The state after the wait of `x` gives the step `r`. On `Proceed` the commit
continues; on `Yield` and `Abort` the transaction is idle again, and can wait
again or roll back. -/
@[rust "core/mvcc/database/mod.rs:4144-4151 WaitOutcome"]
def afterWait (s : Sys) (x : U64) (c : mvcc_txn.WaitCore) : mvcc_txn.WaitStep → Sys
  | .Emit e => s.setPc x (.wait c e)
  | .Done .Proceed =>
    { (s.setPc x .ready) with
      proceeded := Function.update s.proceeded x (fun a => s.proceeded x a || s.regs x a)
      log := s.log ++ [.waited x .Proceed] }
  | .Done o => { (s.setPc x .idle) with log := s.log ++ [.waited x o] }

/-- The next place after a drain step. At the end, the rollback stores
`Terminated` and the commit removes the transaction. `Impossible`, and `Done`
before the take, panic. -/
@[rust "core/mvcc/database/mod.rs:7816-7822 RollbackNotActiveOrPreparing" "core/mvcc/database/mod.rs:7866 Done"
  "core/mvcc/database/mod.rs:7632 Terminated" "core/mvcc/database/mod.rs:4197-4198 finish_committed_tx"]
def drainNext (c : mvcc_txn.DrainCore) (m : DrainMem) : mvcc_txn.DrainStep → Pc
  | .Emit e => .drain c m e
  | .Done => match m with
    | .walk .. => if c.aborted then .terminate else .finishing
    | _ => .panicked
  | .Impossible _ => .panicked

/-- The next place after a step of `remove_tx`. `Impossible` panics. -/
@[rust "core/mvcc/database/mod.rs:7253-7263 DepSetNotEmpty"]
def removeNext (c : mvcc_txn.RemoveCore) : mvcc_txn.RemoveStep → Pc
  | .Emit e => .remove c e
  | .Done => .gone
  | .Impossible _ => .panicked

/-! ## Steps -/

/-- One step of the transaction `x`. The cores are the extracted Rust: each
`= ok` premise is a call of a core function, and each `Fails` premise is a call
that fails. -/
@[rust "core/mvcc/database/mod.rs:4150 wait_for_commit_dependencies" "core/mvcc/database/mod.rs:4170 notify_committed_dependents"
  "core/mvcc/database/mod.rs:7382-7385 finish_committed_tx" "core/mvcc/database/mod.rs:7564-7641 rollback_tx_inner"]
inductive Step (ids : List U64) : Sys → Sys → Prop where
  /-- A transaction with an ID of `ids` begins. -/
  | begin (s : Sys) (x : U64) :
      x ∈ ids → s.pc x = .init → Step ids s (beginTx s x)
  /-- Prepare: an active transaction stores `Preparing ts`. -/
  | prepare (s : Sys) (x ts : U64) :
      s.pc x = .idle → (s.cell x).state = .Active →
      Step ids s (storeState s x (.Preparing ts))
  /-- A check of `x` decides that `x` depends on `a`. -/
  | speculate (s : Sys) (x a : U64) :
      s.pc x = .idle → specDep s x a → Step ids s (s.setPc x (.depOn a))
  /-- `register_commit_dependency` looks `a` up in the map. -/
  | lookup (s : Sys) (x a : U64) :
      s.pc x = .depOn a → Step ids s (s.setPc x (.lookup a (s.live a)))
  /-- Under the lock of the set of `a`: read the state of `a`, decide, act and
  unlock. -/
  | register (s s' : Sys) (x a : U64) (found : Bool) (act : mvcc_txn.DepAction) :
      s.pc x = .lookup a found → (found = true → (s.cell a).locked = false) →
      mvcc_txn.register_dependency x a (depState s a found) = ok act →
      applyDep s x a found act = .go s' →
      Step ids s ((noteDep s' x a act).setPc x .idle)
  | registerPanic (s : Sys) (x a : U64) (found : Bool) :
      s.pc x = .lookup a found → (found = true → (s.cell a).locked = false) →
      (Fails (mvcc_txn.register_dependency x a (depState s a found)) ∨
        ∃ act, mvcc_txn.register_dependency x a (depState s a found) = ok act ∧
          applyDep s x a found act = .panic) →
      Step ids s (s.setPc x .panicked)
  /-- The commit of a preparing transaction checks its dependencies. -/
  | waitStart (s : Sys) (x : U64) (c0 c : mvcc_txn.WaitCore) (r : mvcc_txn.WaitStep) :
      s.pc x = .idle → (∃ ts, (s.cell x).state = .Preparing ts) →
      mvcc_txn.WaitCore.new = ok c0 → mvcc_txn.WaitCore.step c0 .Start = ok (r, c) →
      Step ids s (afterWait s x c r)
  | waitStartPanic (s : Sys) (x : U64) :
      s.pc x = .idle → (∃ ts, (s.cell x).state = .Preparing ts) →
      Fails (do let c0 ← mvcc_txn.WaitCore.new; mvcc_txn.WaitCore.step c0 .Start) →
      Step ids s (s.setPc x .panicked)
  | wait (s : Sys) (x : U64) (c c' : mvcc_txn.WaitCore) (e : mvcc_txn.WaitEffect)
      (r : mvcc_txn.WaitStep) :
      s.pc x = .wait c e → mvcc_txn.WaitCore.step c (waitInput s x e) = ok (r, c') →
      Step ids s (afterWait s x c' r)
  | waitPanic (s : Sys) (x : U64) (c : mvcc_txn.WaitCore) (e : mvcc_txn.WaitEffect) :
      s.pc x = .wait c e → Fails (mvcc_txn.WaitCore.step c (waitInput s x e)) →
      Step ids s (s.setPc x .panicked)
  /-- CommitEnd stores `Committed ts` and then drains the dependents. -/
  | commit (s : Sys) (x ts : U64) (c0 c : mvcc_txn.DrainCore) (r : mvcc_txn.DrainStep) :
      s.pc x = .ready → (∃ p, (s.cell x).state = .Preparing p) →
      mvcc_txn.DrainCore.commit = ok c0 → mvcc_txn.DrainCore.step c0 .Start = ok (r, c) →
      Step ids s ((storeState s x (.Committed ts)).setPc x (drainNext c .start r))
  | commitPanic (s : Sys) (x : U64) :
      s.pc x = .ready → (∃ p, (s.cell x).state = .Preparing p) →
      Fails (do let c0 ← mvcc_txn.DrainCore.commit; mvcc_txn.DrainCore.step c0 .Start) →
      Step ids s (s.setPc x .panicked)
  /-- The rollback gives the state of the transaction to the abort drain. -/
  | rollback (s : Sys) (x : U64) (c0 c : mvcc_txn.DrainCore) (r : mvcc_txn.DrainStep) :
      (s.pc x = .idle ∨ s.pc x = .ready) →
      mvcc_txn.DrainCore.abort (s.cell x).state = ok c0 →
      mvcc_txn.DrainCore.step c0 .Start = ok (r, c) →
      Step ids s (s.setPc x (drainNext c .start r))
  | rollbackPanic (s : Sys) (x : U64) :
      (s.pc x = .idle ∨ s.pc x = .ready) →
      Fails (do let c0 ← mvcc_txn.DrainCore.abort (s.cell x).state
                mvcc_txn.DrainCore.step c0 .Start) →
      Step ids s (s.setPc x .panicked)
  | drain (s s1 : Sys) (x : U64) (c c' : mvcc_txn.DrainCore) (m m' : DrainMem) (l : List U64)
      (e : mvcc_txn.DrainEffect) (n : Usize) (inp : mvcc_txn.DrainInput)
      (r : mvcc_txn.DrainStep) :
      s.pc x = .drain c m e → l.Perm (s.cell x).dep_set → n.val = l.length →
      drainEffect s x c.aborted m l n e = .go (s1, inp, m') →
      mvcc_txn.DrainCore.step c inp = ok (r, c') →
      Step ids s ((noteAbort s1 x e).setPc x (drainNext c' m' r))
  | drainPanic (s : Sys) (x : U64) (c : mvcc_txn.DrainCore) (m : DrainMem) (l : List U64)
      (e : mvcc_txn.DrainEffect) (n : Usize) :
      s.pc x = .drain c m e → l.Perm (s.cell x).dep_set → n.val = l.length →
      drainEffect s x c.aborted m l n e = .panic →
      Step ids s (s.setPc x .panicked)
  | drainFail (s s1 : Sys) (x : U64) (c : mvcc_txn.DrainCore) (m m' : DrainMem) (l : List U64)
      (e : mvcc_txn.DrainEffect) (n : Usize) (inp : mvcc_txn.DrainInput) :
      s.pc x = .drain c m e → l.Perm (s.cell x).dep_set → n.val = l.length →
      drainEffect s x c.aborted m l n e = .go (s1, inp, m') →
      Fails (mvcc_txn.DrainCore.step c inp) →
      Step ids s (s1.setPc x .panicked)
  /-- The rollback stores `Terminated` after the drain. -/
  | terminate (s : Sys) (x : U64) :
      s.pc x = .terminate → Step ids s ((storeState s x .Terminated).setPc x .finishing)
  | removeStart (s : Sys) (x : U64) (c0 c : mvcc_txn.RemoveCore) (r : mvcc_txn.RemoveStep) :
      s.pc x = .finishing → mvcc_txn.RemoveCore.new = ok c0 →
      mvcc_txn.RemoveCore.step c0 .Start = ok (r, c) →
      Step ids s (s.setPc x (removeNext c r))
  | removeStartPanic (s : Sys) (x : U64) :
      s.pc x = .finishing →
      Fails (do let c0 ← mvcc_txn.RemoveCore.new; mvcc_txn.RemoveCore.step c0 .Start) →
      Step ids s (s.setPc x .panicked)
  | remove (s s1 : Sys) (x : U64) (c c' : mvcc_txn.RemoveCore) (e : mvcc_txn.RemoveEffect)
      (b : Bool) (n : Usize) (inp : mvcc_txn.RemoveInput) (r : mvcc_txn.RemoveStep) :
      s.pc x = .remove c e → n.val = (s.cell x).dep_set.length →
      removeEffect s x b n e = .go (s1, inp) →
      mvcc_txn.RemoveCore.step c inp = ok (r, c') →
      Step ids s (s1.setPc x (removeNext c' r))
  | removePanic (s : Sys) (x : U64) (c : mvcc_txn.RemoveCore) (e : mvcc_txn.RemoveEffect)
      (b : Bool) (n : Usize) :
      s.pc x = .remove c e → n.val = (s.cell x).dep_set.length →
      removeEffect s x b n e = .panic →
      Step ids s (s.setPc x .panicked)
  | removeFail (s s1 : Sys) (x : U64) (c : mvcc_txn.RemoveCore) (e : mvcc_txn.RemoveEffect)
      (b : Bool) (n : Usize) (inp : mvcc_txn.RemoveInput) :
      s.pc x = .remove c e → n.val = (s.cell x).dep_set.length →
      removeEffect s x b n e = .go (s1, inp) →
      Fails (mvcc_txn.RemoveCore.step c inp) →
      Step ids s (s1.setPc x .panicked)

/-- The states that the transactions `ids` reach from the empty memory. -/
def Reach (ids : List U64) (s : Sys) : Prop := Relation.ReflTransGen (Step ids) Sys.init s

/-! ## Words of the properties -/

/-- The dependents of a drain that the drain did not decrement yet. -/
def pendTaken : Pc → List U64
  | .drain _ (.walk t _ _) (.DecrementCounter idx) => t.drop idx.val
  | .drain _ (.walk t _ _) _ => t
  | _ => []

/-- `b` waits for `a`: `b` is in the set of `a`, or `a` took `b` from the set
and did not decrement the counter of `b` yet. -/
abbrev pending (s : Sys) (a b : U64) : Prop :=
  b ∈ (s.cell a).dep_set ∨ b ∈ pendTaken (s.pc a)

end TursoProtocols.MvccTxn
