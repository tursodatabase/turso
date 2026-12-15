import TursoProtocols.Extracted.Funs
import TursoProtocols.Trusted.Dsl

/-! # A small model of the exclusive transaction of MVCC

The transactions of the list `txIds` run in parallel. Each step is one atomic
event of one transaction. The extracted Rust function `mvcc_exclusive::step`
gives each step: which events a transaction can do in each phase, its next
phase, and the next shared state. This file gives only what is outside of
`step`:
- the scheduler: each transaction of `txIds` can do its next event at each point;
- the map `txs`: the scan of the acquire reads the state of each entry one
  time, or nothing when the transaction is not in the map;
- the ghost `heldExclusiveAtPrepare`, which the property `exclusive_serial` needs.

The clock lock is explicit. `get_timestamp` (core/mvcc/clock.rs:101-107) holds
it while its closure runs. A commit checks `exclusive_tx` and stores
`Preparing` in one closure, so `step` splits the commit prepare in two events
and the lock stays held between them.

`step` leaves out these parts. Each one can only make a step fail with `Busy`
or an error, so the model has more behaviors than the Rust code:
- the early checks of the acquire before the CAS;
- the schema checks of the commit prepare, apart from their result;
- the commit dependencies, apart from an abort after `Preparing`. -/

namespace TursoProtocols.MvccExcl
open Aeneas Aeneas.Std Result turso_protocols

deriving instance DecidableEq for mvcc_exclusive.Phase

/-- The system: the shared state, the transactions and two ghost fields that
only the model and the properties use. -/
structure Sys where
  /-- The shared state of MVCC, as `mvcc_exclusive::Shared` gives it. -/
  shared : mvcc_exclusive.Shared
  /-- `tx txId` is the state of the transaction `txId`. -/
  tx : U64 → mvcc_exclusive.Tx
  /-- Ghost. `unscanned txId` holds the entries of the transaction map that the
  acquire scan of `txId` did not read yet. -/
  unscanned : U64 → List U64
  /-- Ghost. `heldExclusiveAtPrepare txId` is true when `txId` held
  `exclusive_tx` at the check of its commit prepare. -/
  heldExclusiveAtPrepare : U64 → Bool

/-- The start: no transaction began. -/
def init : Sys :=
  ⟨mvcc_exclusive.INITIAL_SHARED, fun _ => mvcc_exclusive.INITIAL_TX, fun _ => [],
    fun _ => false⟩

/-- The transaction `y` is in the map `txs`. -/
def Sys.inMap (s : Sys) (y : U64) : Prop :=
  (s.tx y).phase ≠ .NotStarted ∧ (s.tx y).phase ≠ .Removed

instance (s : Sys) (y : U64) : Decidable (s.inMap y) := by
  unfold Sys.inMap; infer_instance

/-- What the scan reads in the map for the entry `y`. -/
def Sys.mapEntry (s : Sys) (y : U64) : Option mvcc_exclusive.TransactionState :=
  if s.inMap y then some (s.tx y).state else none

/-- The event `ev` of the transaction `txId` agrees with the map: the scan
reads each entry one time and sees its real value, and it ends only when it
read all the entries. -/
def Sys.scanAgreesWithMap (s : Sys) (txId : U64) : mvcc_exclusive.Event → Prop
  | .ScanEntry entry seen => entry ∈ s.unscanned txId ∧ seen = s.mapEntry entry
  | .ScanDone => s.unscanned txId = []
  | _ => True

/-- `s` after the event `ev` of `txId`, when `step` gives the shared state
`newShared` and the transaction `newTx`. The CAS of the acquire starts a scan of all of `txIds`. -/
def Sys.after (s : Sys) (txIds : List U64) (txId : U64) (ev : mvcc_exclusive.Event)
    (newShared : mvcc_exclusive.Shared) (newTx : mvcc_exclusive.Tx) : Sys where
  shared := newShared
  tx := Function.update s.tx txId newTx
  unscanned := match ev with
    | .Acquire => Function.update s.unscanned txId txIds
    | .ScanEntry entry _ => Function.update s.unscanned txId ((s.unscanned txId).erase entry)
    | _ => s.unscanned
  heldExclusiveAtPrepare := match ev with
    | .Begin => Function.update s.heldExclusiveAtPrepare txId false
    | .PrepareCheck => Function.update s.heldExclusiveAtPrepare txId (decide (s.shared.exclusive_tx = txId))
    | _ => s.heldExclusiveAtPrepare

/-- One step of the transaction `txId`. -/
@[rust "core/mvcc/database/mod.rs:5027 tx_ids"
  "core/mvcc/clock.rs:101-107 get_timestamp"
  "core/mvcc/database/mod.rs:6982 begin_ts"
  "core/mvcc/database/mod.rs:8049-8054 excl::acquire"
  "core/mvcc/database/mod.rs:8056-8061 Busy"
  "core/mvcc/database/mod.rs:7988-7993 has_committing_tx_other_than"
  "core/mvcc/database/mod.rs:8058-8060 has_committing_tx_other_than"
  "core/mvcc/database/mod.rs:8081-8087 committed_since_begin"
  "core/mvcc/database/mod.rs:8097-8104 excl::release"
  "core/mvcc/database/mod.rs:6829-6839 release_exclusive_tx"
  "core/mvcc/database/mod.rs:3442 read_only"
  "core/mvcc/database/mod.rs:3449 get_commit_timestamp"
  "core/mvcc/database/mod.rs:3457 exclusive_commit_conflict"
  "core/mvcc/database/mod.rs:3511-3515 excl::prepare_state"
  "core/mvcc/database/mod.rs:3518-3523 WriteWriteConflict"
  "core/mvcc/database/mod.rs:3609 read_only"
  "core/mvcc/database/mod.rs:3632 CommitDependencyAborted"
  "core/mvcc/database/mod.rs:3634-3636 Committed"
  "core/mvcc/database/mod.rs:3985 Committed"
  "core/mvcc/database/mod.rs:4015 publish_committed_tx"
  "core/mvcc/database/mod.rs:4032-4034 release_exclusive_tx"
  "core/mvcc/database/mod.rs:7618-7623 excl::publish"
  "core/mvcc/database/mod.rs:7431 Aborted"
  "core/mvcc/database/mod.rs:7443-7445 release_exclusive_tx"
  "core/mvcc/database/mod.rs:7216-7217 remove_tx"]
inductive Step (txIds : List U64) : Sys → Sys → Prop where
  /-- `step` accepts the event `ev` of `txId`. -/
  | step (s : Sys) (txId : U64) (ev : mvcc_exclusive.Event) (newShared : mvcc_exclusive.Shared)
      (newTx : mvcc_exclusive.Tx) :
      txId ∈ txIds → s.scanAgreesWithMap txId ev →
      mvcc_exclusive.step s.shared txId (s.tx txId) ev = ok (some (newShared, newTx)) →
      Step txIds s (s.after txIds txId ev newShared newTx)

/-- The states that the steps reach from `init`. -/
inductive Reach (txIds : List U64) : Sys → Prop where
  | init : Reach txIds init
  | step (s s' : Sys) : Reach txIds s → Step txIds s s' →
      Reach txIds s'

end TursoProtocols.MvccExcl
