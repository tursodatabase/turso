import TursoProtocols.Extracted.Funs
import TursoProtocols.Trusted.Dsl
import TursoProtocols.Trusted.MvccModel

/-! # A small model of the exclusive transaction of MVCC

## Scope

This model looks at one part of MVCC only: how a transaction takes and
releases `exclusive_tx`, and how the commit prepare checks it. The proofs on
this model say nothing about the other parts of MVCC. They do not prove
snapshot isolation, serializability, durability or recovery.

The model leaves out:
- the row versions, and the rows that a transaction reads and writes. A
  transaction has only the flag `has_writes`;
- the logical log, the checkpoint, the recovery and all I/O;
- the schema checks and the commit dependencies (see below).

The model trusts these facts about the Rust code. Each one has a cite below:
- a scan of the map `txs` (a `SkipMap`) reads the IDs in increasing order and
  does not skip an ID that is in the map for all of the scan;
- `get_timestamp` holds the clock lock while its closure runs;
- each event of `step` is atomic: no other transaction runs in the middle of it.

## The model

All transactions run in parallel. Each step is one atomic
event of one transaction. The extracted Rust function `mvcc::step`
gives each step: which events a transaction can do in each phase, its next
phase, the next shared state, and what `acquire_exclusive_tx` returns at the
step where the call returns. This file gives only what is outside of
`step`:
- the scheduler: each transaction can do its next event at each point;
- the map `txs`: the scan of the acquire reads the entries in the order of
  their IDs, and sees the state of each entry, or nothing when the transaction
  is not in the map. `step` keeps the position of the scan in the phase
  `AcquireScan`.

The clock lock is explicit. `get_timestamp` (core/mvcc/clock.rs:108-114) holds
it while its closure runs. A commit checks `exclusive_tx` and stores
`Preparing` in one closure, so `step` splits the commit prepare in two events
and the lock stays held between them.

The closure gets a `ClockLocked` token (core/mvcc/clock.rs:7). Only the clock
makes it, and the closure cannot keep it. The CAS of the acquire
(`ExclusiveTx::acquire`), the read of `exclusive_tx` in the commit prepare
(`ExclusiveTx::commit_conflict`) and the store of `Preparing`
(`Transaction::prepare`) take this token, so the Rust compiler refuses each of
them outside of the clock lock. This is why the model makes the CAS one atomic
step under the clock lock.

`step` leaves out these parts. Each one can only make a step fail with `Busy`
or an error, so the model has more behaviors than the Rust code:
- the early checks of the acquire before the CAS;
- the schema checks of the commit prepare, apart from their result;
- the commit dependencies, apart from an abort after `Preparing`. -/

namespace TursoProtocols.MvccExcl
open Aeneas Aeneas.Std Result turso_protocols TursoProtocols.Mvcc

/-- The event `ev` of the transaction `txId` agrees with the map. The scan sees
the real value of the entry that it reads. The map is a `SkipMap`, so the scan
reads the IDs in increasing order: when the scan is at `next`, it does not skip
an entry of the map with an ID from `next`, and it ends only when the map has no
entry with an ID from `next`. -/
def scanAgreesWithMap (s : Sys) (txId : U64) :
    mvcc.Event → Prop
  | .AcquireScanTx entry seen => seen = s.mapEntry entry ∧
      ∀ next, (s.tx txId).phase = .AcquireScan next →
        ∀ e : U64, next.val ≤ e.val → e.val < entry.val → ¬s.inMap e
  | .AcquireCheckLastCommit => ∀ next, (s.tx txId).phase = .AcquireScan next →
      ∀ e : U64, next.val ≤ e.val → ¬s.inMap e
  | _ => True

/-- One step: the transaction `txId` does the event `ev`, and the state goes from
`s` to `s'`. `reply` is `some r` when the call of `acquire_exclusive_tx`
returns `r` at this step, and `none` at the other steps. -/
@[rust "core/mvcc/database/mod.rs:5030 tx_ids"
  "core/mvcc/database/mod.rs:4789 SkipMap"
  "core/mvcc/database/protocol.rs:322 iter"
  "core/mvcc/clock.rs:108-114 get_timestamp"
  "core/mvcc/clock.rs:7 ClockLocked"
  "core/mvcc/database/mod.rs:6984 begin_ts"
  "core/mvcc/database/mod.rs:8034-8035 acquire"
  "core/mvcc/database/protocol.rs:45-49 excl::acquire"
  "core/mvcc/database/mod.rs:8037-8042 Busy"
  "core/mvcc/database/protocol.rs:319-343 has_committing_tx_other_than"
  "core/mvcc/database/mod.rs:8039-8041 has_committing_tx_other_than"
  "core/mvcc/database/mod.rs:8060-8068 committed_since_begin_of_holder"
  "core/mvcc/database/protocol.rs:230-256 committed_since_begin"
  "core/mvcc/database/mod.rs:8069 Ok"
  "core/mvcc/database/mod.rs:8071-8073 Busy"
  "core/mvcc/database/protocol.rs:162-169 excl::release"
  "core/mvcc/database/mod.rs:6832-6841 undo_exclusive_begin"
  "core/mvcc/database/protocol.rs:365-373 release"
  "core/mvcc/database/mod.rs:3453 read_only"
  "core/mvcc/database/mod.rs:3460 get_commit_timestamp"
  "core/mvcc/database/mod.rs:3468-3470 commit_conflict"
  "core/mvcc/database/protocol.rs:84-85 excl::commit_conflict"
  "core/mvcc/database/mod.rs:3525 prepare"
  "core/mvcc/database/protocol.rs:271-274 excl::prepare_state"
  "core/mvcc/database/mod.rs:3528-3533 WriteWriteConflict"
  "core/mvcc/database/mod.rs:3619 read_only"
  "core/mvcc/database/mod.rs:3642 CommitDependencyAborted"
  "core/mvcc/database/mod.rs:3644-3645 mark_committed"
  "core/mvcc/database/protocol.rs:288-289 Committed"
  "core/mvcc/database/mod.rs:3990 mark_committed"
  "core/mvcc/database/mod.rs:4020 publish_committed_tx"
  "core/mvcc/database/mod.rs:4037 release_exclusive_tx_if_held"
  "core/mvcc/database/mod.rs:8080-8081 release_if_held"
  "core/mvcc/database/protocol.rs:113-118 release"
  "core/mvcc/database/mod.rs:7624 publish"
  "core/mvcc/database/protocol.rs:194-198 excl::publish"
  "core/mvcc/database/mod.rs:7433 mark_aborted"
  "core/mvcc/database/protocol.rs:300-301 Aborted"
  "core/mvcc/database/mod.rs:7445 release_exclusive_tx_if_held"
  "core/mvcc/database/mod.rs:7218-7219 remove_tx"]
inductive Step :
    Sys → U64 → mvcc.Event → Option mvcc.AcquireResult → Sys → Prop where
  /-- `step` accepts the event `ev` of `txId`. -/
  | step (s : Sys) (txId : U64) (ev : mvcc.Event) (newShared : mvcc.Shared)
      (newTx : mvcc.Tx) (reply : Option mvcc.AcquireResult) :
      scanAgreesWithMap s txId ev →
      mvcc.step s.shared txId (s.tx txId) ev = ok (some (newShared, newTx, reply)) →
      Step s txId ev reply (s.after txId newShared newTx)

/-- The states that the steps reach from `init`. -/
inductive Reach : Sys → Prop where
  | init : Reach init
  | step (s : Sys) (txId : U64) (ev : mvcc.Event) (reply : Option mvcc.AcquireResult)
      (s' : Sys) : Reach s → Step s txId ev reply s' → Reach s'

/-- A run of `len` steps from `init`. Step `k` goes from `state k` to
`state (k + 1)`: the transaction `txId k` does the event `event k`, and
`reply k` is what `acquire_exclusive_tx` returns at this step, if it returns. -/
structure Run where
  len : Nat
  state : Nat → Sys
  txId : Nat → U64
  event : Nat → mvcc.Event
  reply : Nat → Option mvcc.AcquireResult
  start : state 0 = init
  step : ∀ k < len, Step (state k) (txId k) (event k) (reply k) (state (k + 1))

namespace Run

/-- At step `step`, the transaction `tx` does the event `ev`. -/
def does (run : Run) (step : Nat) (tx : U64) (ev : mvcc.Event) : Prop :=
  step < run.len ∧ run.txId step = tx ∧ run.event step = ev

/-- `tx` calls `acquire_exclusive_tx` at step `callStep`, and this call returns
`result` at step `replyStep`: the first reply of `tx` from step `callStep`. -/
def acquireReturns (run : Run) (tx : U64) (callStep replyStep : Nat)
    (result : mvcc.AcquireResult) : Prop :=
  run.does callStep tx .CallAcquireExclusiveTx ∧ callStep ≤ replyStep ∧
    replyStep < run.len ∧ run.txId replyStep = tx ∧ run.reply replyStep = some result ∧
    ∀ step, callStep ≤ step → step < replyStep → run.txId step = tx →
      run.reply step = none

/-- At step `step`, `tx` commits with writes, and its commit timestamp is
`commitTs`. -/
def writeCommit (run : Run) (tx : U64) (step : Nat) (commitTs : U64) : Prop :=
  run.does step tx .CommitMarkCommitted ∧
    ((run.state (step + 1)).tx tx).state = .Committed commitTs ∧
    ((run.state (step + 1)).tx tx).has_writes = true

/-- Between the steps `fromStep` and `toStep`, `tx` does not give up or release
`exclusive_tx`. -/
def keepsExclusive (run : Run) (tx : U64) (fromStep toStep : Nat) : Prop :=
  ∀ step, fromStep < step → step < toStep →
    ¬run.does step tx .GiveUpExclusiveTx ∧ ¬run.does step tx .ReleaseExclusiveTx

/-- At step `step`, `tx` releases or gives up `exclusive_tx`. -/
def releasesExclusive (run : Run) (tx : U64) (step : Nat) : Prop :=
  run.does step tx .ReleaseExclusiveTx ∨ run.does step tx .GiveUpExclusiveTx

/-- `laterStep` is the next step of `tx` after `step`: `tx` does no step between
them. -/
def nextStepOf (run : Run) (tx : U64) (step laterStep : Nat) : Prop :=
  step < laterStep ∧
    ∀ between, step < between → between < laterStep → run.txId between ≠ tx

/-- No transaction calls `acquire_exclusive_tx` between the steps `fromStep` and
`toStep`. -/
def noAcquireCallBetween (run : Run) (fromStep toStep : Nat) : Prop :=
  ∀ step, fromStep < step → step < toStep → run.event step ≠ .CallAcquireExclusiveTx

end Run

end TursoProtocols.MvccExcl
