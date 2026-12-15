import TursoProtocols.Extracted.Funs
import TursoProtocols.Trusted.Dsl

/-! # A small model of the exclusive transaction of MVCC

The transactions of the list `ids` run in parallel. Each step is one atomic
action of one transaction. The extracted Rust core `mvcc_exclusive` gives the
values that each step writes to the shared state: `acquire`, `release`,
`prepare_state` and `publish`. It also gives the decisions `commit_conflict`,
`blocks_acquire` and `committed_since_begin`. The model only gives the order of
the steps, which is the shell in `core/mvcc/database/mod.rs`.

The model keeps only what the exclusive lock needs: the clock and its lock,
`exclusive_tx`, `last_committed_tx_ts`, and for each transaction its state, its
begin timestamp and whether it has writes. It has no version store.

The clock lock is explicit. `get_timestamp` (core/mvcc/clock.rs:101-107) holds
it while its closure runs. A commit checks `exclusive_tx` and stores
`Preparing` in one closure, so the model splits the commit prepare in two steps
and the lock stays held between them. With `casUnderLock` true the CAS of the
acquire takes the lock, as the Rust code does. With `casUnderLock` false the
CAS ignores the lock, as the Rust code did before the fix.

The model leaves out these parts. Each one can only make a step fail with
`Busy` or an error, so the model has more behaviors than the Rust code:
- the early checks of the acquire before the CAS;
- the schema checks of the commit prepare, apart from their result;
- the commit dependencies, apart from an abort after `Preparing`. -/

namespace TursoProtocols.MvccExcl
open Aeneas Aeneas.Std Result turso_protocols

/-- Where a transaction is. -/
inductive Pc where
  /-- The transaction did not begin. It is not in the map `txs`. -/
  | notStarted
  /-- The transaction began. It reads and writes without exclusive access. -/
  | active
  /-- The CAS gave `exclusive_tx` to the transaction. The scan of the map did
  not check the entries of `rest` yet. -/
  | acqScan (rest : List U64)
  /-- The acquire is done: the transaction holds `exclusive_tx`. -/
  | holding
  /-- The commit prepare holds the clock lock. The check of `exclusive_tx` gave
  `conflict`, and `ts` is the commit timestamp. -/
  | prepared (conflict : Bool) (ts : U64)
  /-- The state is `Preparing ts`. -/
  | committing (ts : U64)
  /-- The state is `Committed ts`. `last_committed_tx_ts` is not raised yet. -/
  | publishing (ts : U64)
  /-- The transaction committed or aborted. It releases `exclusive_tx` if it
  holds it. -/
  | releasing
  /-- The transaction is done. It is still in the map `txs`. -/
  | finished
  /-- The transaction is not in the map `txs` any more. -/
  | removed
  deriving DecidableEq

/-- One transaction. `exclPrep` is ghost: it is true when the transaction held
`exclusive_tx` at the check of its commit prepare. -/
structure Tx where
  pc : Pc := .notStarted
  st : mvcc_exclusive.TransactionState := .Active
  begin : U64 := 0#u64
  ws : Bool := false
  exclPrep : Bool := false

/-- The system. `clock` is the next timestamp of `MvccClock`. `lock` is the
transaction that holds the clock lock across steps. `excl` is `exclusive_tx`,
and `lastCommitted` is `last_committed_tx_ts`. -/
structure Sys where
  clock : U64
  lock : Option U64
  excl : U64
  lastCommitted : U64
  tx : U64 → Tx

/-- The start: no transaction, the clock at 0, no holder. -/
leaf init (rust := "core/mvcc/database/mod.rs:5032 exclusive_tx"
    "core/mvcc/database/mod.rs:5044 last_committed_tx_ts") : Sys :=
  ⟨0#u64, none, mvcc_exclusive.NO_EXCLUSIVE_TX, 0#u64, fun _ => {}⟩

/-- The transaction is in the map `txs`. -/
def Sys.live (s : Sys) (y : U64) : Prop :=
  (s.tx y).pc ≠ .notStarted ∧ (s.tx y).pc ≠ .removed

instance (s : Sys) (y : U64) : Decidable (s.live y) := by
  unfold Sys.live; infer_instance

/-- `s` where the transaction `x` is `t`. -/
def Sys.set (s : Sys) (x : U64) (t : Tx) : Sys :=
  { s with tx := Function.update s.tx x t }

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
  /-- `begin_tx` takes the begin timestamp under the clock lock and inserts the
  transaction in the map. Transaction IDs start at 1. -/
  | begin (s : Sys) (x next : U64) :
      x ∈ ids → x ≠ mvcc_exclusive.NO_EXCLUSIVE_TX → (s.tx x).pc = .notStarted →
      s.lock = none → s.clock.val + 1 = next.val →
      Step ids casUnderLock s
        ({ s.set x { pc := .active, begin := s.clock } with clock := next })
  /-- The transaction writes a row. -/
  | write (s : Sys) (x : U64) :
      (s.tx x).pc = .active ∨ (s.tx x).pc = .holding →
      Step ids casUnderLock s (s.set x { s.tx x with ws := true })
  /-- `acquire_exclusive_tx`: the CAS of `exclusive_tx` from no holder to `x`
  succeeds. With `casUnderLock` it runs in `get_timestamp`, which takes the lock
  and moves the clock. -/
  | cas (s : Sys) (x next v : U64) :
      (s.tx x).pc = .active → mvcc_exclusive.acquire s.excl x = ok (some v) →
      (casUnderLock = true → s.lock = none ∧ s.clock.val + 1 = next.val) →
      (casUnderLock = false → next = s.clock) →
      Step ids casUnderLock s
        { s.set x { s.tx x with pc := .acqScan ids } with clock := next, excl := v }
  /-- The CAS fails because another transaction holds `exclusive_tx`: the
  acquire gives `Busy`. Under the lock it still moves the clock. -/
  | casFail (s : Sys) (x next : U64) :
      (s.tx x).pc = .active → mvcc_exclusive.acquire s.excl x = ok none →
      casUnderLock = true → s.lock = none → s.clock.val + 1 = next.val →
      Step ids casUnderLock s { s with clock := next }
  /-- One entry `y` of the scan after the CAS. When `y` is in the map and
  `blocks_acquire` says that it stops the acquire, the acquire releases
  `exclusive_tx` and gives `Busy`. -/
  | scan (s : Sys) (x y : U64) (rest : List U64) (b : Bool) (r : Option U64) :
      (s.tx x).pc = .acqScan rest → y ∈ rest →
      mvcc_exclusive.blocks_acquire x (some (s.tx x).begin) y (s.tx y).st = ok b →
      mvcc_exclusive.release s.excl x = ok r →
      Step ids casUnderLock s
        (if s.live y ∧ b = true then
          { s.set x { s.tx x with pc := .active } with excl := r.getD s.excl }
        else s.set x { s.tx x with pc := .acqScan (rest.erase y) })
  /-- The check of `last_committed_tx_ts` after the scan. -/
  | check (s : Sys) (x : U64) (b : Bool) (r : Option U64) :
      (s.tx x).pc = .acqScan [] →
      mvcc_exclusive.committed_since_begin (s.tx x).begin s.lastCommitted = ok b →
      mvcc_exclusive.release s.excl x = ok r →
      Step ids casUnderLock s
        (if b then
          { s.set x { s.tx x with pc := .active } with excl := r.getD s.excl }
        else s.set x { s.tx x with pc := .holding })
  /-- `begin_exclusive_tx` holds `exclusive_tx` and then does not get the pager
  commit lock: it releases `exclusive_tx` and gives `Busy`. -/
  | giveUp (s : Sys) (x : U64) (r : Option U64) :
      (s.tx x).pc = .holding → mvcc_exclusive.release s.excl x = ok r →
      Step ids casUnderLock s
        { s.set x { s.tx x with pc := .active } with excl := r.getD s.excl }
  /-- The commit prepare takes the commit timestamp and the clock lock, and
  checks `commit_conflict`. -/
  | prepCheck (s : Sys) (x next : U64) (c : Bool) :
      (s.tx x).pc = .active ∨ (s.tx x).pc = .holding →
      s.lock = none → s.clock.val + 1 = next.val →
      mvcc_exclusive.commit_conflict s.excl x = ok c →
      Step ids casUnderLock s
        { s.set x { s.tx x with pc := .prepared c s.clock, exclPrep := decide (s.excl = x) }
          with clock := next, lock := some x }
  /-- The end of the closure of the commit prepare stores the state that
  `prepare_state` gives. When it gives no state, the commit fails and the
  transaction aborts. `schema` is the result of the schema checks, which the
  model does not have. The step releases the clock lock. -/
  | prepStore (s : Sys) (x ts : U64) (c schema : Bool)
      (r : Option mvcc_exclusive.TransactionState) :
      (s.tx x).pc = .prepared c ts →
      mvcc_exclusive.prepare_state c schema (!(s.tx x).ws) ts = ok r →
      Step ids casUnderLock s
        (match r with
        | some st => { s.set x { s.tx x with pc := .committing ts, st := st } with lock := none }
        | none => { s.set x { s.tx x with pc := .releasing, st := .Aborted } with lock := none })
  /-- The state goes to `Committed`. A transaction with writes then raises
  `last_committed_tx_ts`; a read-only one can skip it. -/
  | commit (s : Sys) (x ts : U64) (publishes : Bool) :
      (s.tx x).pc = .committing ts → ((s.tx x).ws = true → publishes = true) →
      Step ids casUnderLock s
        (s.set x { s.tx x with
          pc := if publishes then .publishing ts else .releasing, st := .Committed ts })
  /-- A commit dependency aborted after `Preparing`: the transaction aborts. -/
  | abortPrepared (s : Sys) (x ts : U64) :
      (s.tx x).pc = .committing ts →
      Step ids casUnderLock s (s.set x { s.tx x with pc := .releasing, st := .Aborted })
  /-- `publish_committed_tx` raises `last_committed_tx_ts` with `publish`. -/
  | publish (s : Sys) (x ts : U64) (r : Option U64) :
      (s.tx x).pc = .publishing ts → mvcc_exclusive.publish s.lastCommitted ts = ok r →
      Step ids casUnderLock s
        { s.set x { s.tx x with pc := .releasing } with lastCommitted := r.getD s.lastCommitted }
  /-- The end of a commit or of a rollback releases `exclusive_tx` when `x`
  holds it. `release` gives no new value when `x` does not hold it. -/
  | release (s : Sys) (x : U64) (r : Option U64) :
      (s.tx x).pc = .releasing → mvcc_exclusive.release s.excl x = ok r →
      Step ids casUnderLock s
        { s.set x { s.tx x with pc := .finished } with excl := r.getD s.excl }
  /-- `rollback_tx` stores `Aborted`. -/
  | rollback (s : Sys) (x : U64) :
      (s.tx x).pc = .active ∨ (s.tx x).pc = .holding →
      Step ids casUnderLock s (s.set x { s.tx x with pc := .releasing, st := .Aborted })
  /-- `finish_committed_tx` and the end of `rollback_tx` remove the
  transaction from the map. -/
  | remove (s : Sys) (x : U64) :
      (s.tx x).pc = .finished →
      Step ids casUnderLock s (s.set x { s.tx x with pc := .removed })

/-- The states that the steps reach from `init`. -/
inductive Reach (ids : List U64) (casUnderLock : Bool) : Sys → Prop where
  | init : Reach ids casUnderLock init
  | step (s s' : Sys) : Reach ids casUnderLock s → Step ids casUnderLock s s' →
      Reach ids casUnderLock s'

end TursoProtocols.MvccExcl
