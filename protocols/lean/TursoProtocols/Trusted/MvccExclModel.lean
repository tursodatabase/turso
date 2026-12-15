import TursoProtocols.Extracted.Funs
import TursoProtocols.Trusted.Dsl

/-! # A small model of the exclusive transaction of MVCC

The transactions of the list `ids` run in parallel. Each step is one atomic
event of one transaction. The extracted Rust function `mvcc_exclusive::step`
gives each step: which events a transaction can do in each phase, its next
phase, and the next shared state. This file gives only what is outside of
`step`:
- the scheduler: each transaction of `ids` can do its next event at each point;
- the map `txs`: the scan of the acquire reads the state of each entry one
  time, or nothing when the transaction is not in the map;
- the ghost `exclPrep`, which the property `exclusive_serial` needs;
- the CAS before the fix, which ignored the clock lock (`casUnderLock` false).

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

/-- The system. `sh` is the shared state and `tx y` is the transaction `y`.
`rest y` is ghost: the entries of the map that the scan of `y` did not read
yet. `exclPrep y` is ghost: it is true when `y` held `exclusive_tx` at the
check of its commit prepare. -/
structure Sys where
  sh : mvcc_exclusive.Shared
  tx : U64 → mvcc_exclusive.Tx
  rest : U64 → List U64
  exclPrep : U64 → Bool

/-- The start: no transaction began. -/
def init : Sys :=
  ⟨mvcc_exclusive.INITIAL_SHARED, fun _ => mvcc_exclusive.INITIAL_TX, fun _ => [],
    fun _ => false⟩

/-- The transaction `y` is in the map `txs`. -/
def Sys.live (s : Sys) (y : U64) : Prop :=
  (s.tx y).phase ≠ .NotStarted ∧ (s.tx y).phase ≠ .Removed

instance (s : Sys) (y : U64) : Decidable (s.live y) := by
  unfold Sys.live; infer_instance

/-- What the scan reads in the map for the entry `y`. -/
def Sys.observe (s : Sys) (y : U64) : Option mvcc_exclusive.TransactionState :=
  if s.live y then some (s.tx y).state else none

/-- The event `ev` of `x` reads the map correctly: the scan reads each entry
one time, and it ends when it read all the entries. -/
def Sys.allows (s : Sys) (x : U64) : mvcc_exclusive.Event → Prop
  | .ScanEntry y o => y ∈ s.rest x ∧ o = s.observe y
  | .ScanDone => s.rest x = []
  | _ => True

/-- `s` after the event `ev` of `x`, which gives the shared state `sh` and the
transaction `t`. The CAS of the acquire starts a scan of all of `ids`. -/
def Sys.after (s : Sys) (ids : List U64) (x : U64) (ev : mvcc_exclusive.Event)
    (sh : mvcc_exclusive.Shared) (t : mvcc_exclusive.Tx) : Sys where
  sh := sh
  tx := Function.update s.tx x t
  rest := match ev with
    | .Acquire => Function.update s.rest x ids
    | .ScanEntry y _ => Function.update s.rest x ((s.rest x).erase y)
    | _ => s.rest
  exclPrep := match ev with
    | .Begin => Function.update s.exclPrep x false
    | .PrepareCheck => Function.update s.exclPrep x (decide (s.sh.exclusive_tx = x))
    | _ => s.exclPrep

/-- One step of the transaction `x`. `casUnderLock` says whether the CAS of the
acquire takes the clock lock. -/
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
inductive Step (ids : List U64) (casUnderLock : Bool) : Sys → Sys → Prop where
  /-- `step` accepts the event `ev` of `x`. -/
  | step (s : Sys) (x : U64) (ev : mvcc_exclusive.Event) (sh : mvcc_exclusive.Shared)
      (t : mvcc_exclusive.Tx) :
      x ∈ ids → s.allows x ev → (ev = .Acquire → casUnderLock = true) →
      mvcc_exclusive.step s.sh x (s.tx x) ev = ok (some (sh, t)) →
      Step ids casUnderLock s (s.after ids x ev sh t)
  /-- The CAS before the fix: it runs when another transaction holds the clock
  lock, and it does not move the clock. Only a CAS that succeeds is a step: a
  CAS that fails changes nothing. -/
  | casNoLock (s : Sys) (x : U64) (sh : mvcc_exclusive.Shared) (t : mvcc_exclusive.Tx) :
      casUnderLock = false → x ∈ ids →
      mvcc_exclusive.step { s.sh with clock_lock := none } x (s.tx x) .Acquire =
        ok (some (sh, t)) →
      t.phase = .AcquireScan →
      Step ids casUnderLock s
        (s.after ids x .Acquire { sh with clock := s.sh.clock, clock_lock := s.sh.clock_lock } t)

/-- The states that the steps reach from `init`. -/
inductive Reach (ids : List U64) (casUnderLock : Bool) : Sys → Prop where
  | init : Reach ids casUnderLock init
  | step (s s' : Sys) : Reach ids casUnderLock s → Step ids casUnderLock s s' →
      Reach ids casUnderLock s'

end TursoProtocols.MvccExcl
