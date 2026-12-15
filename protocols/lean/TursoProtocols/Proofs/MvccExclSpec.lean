import TursoProtocols.Extracted.Funs

/-! # The specification of the exclusive transaction

A relation that gives the steps of each transaction by hand. It is not
trusted: `MvccExclRefine.lean` proves that each step of the model in
`Trusted/MvccExclModel.lean`, which runs the extracted Rust `step`, is a step
of this relation. The proofs of the invariant use this relation. -/

namespace TursoProtocols.MvccExclSpec
open Aeneas Aeneas.Std Result turso_protocols

/-- Where a transaction is. -/
inductive Pc where
  /-- The transaction did not begin. It is not in the map `txs`. -/
  | notStarted
  /-- The transaction began. It reads and writes without exclusive access. -/
  | active
  /-- The CAS gave `exclusive_tx` to the transaction. The scan of the map
  reads the IDs in increasing order, and the next ID that it reads is not
  less than `next`. -/
  | acqScan (next : Nat)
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

/-- One transaction. -/
structure Tx where
  pc : Pc := .notStarted
  st : mvcc_exclusive.TransactionState := .Active
  begin : U64 := 0#u64
  ws : Bool := false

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
def init : Sys :=
  ⟨0#u64, none, mvcc_exclusive.NO_EXCLUSIVE_TX, 0#u64, fun _ => {}⟩

/-- The transaction is in the map `txs`. -/
def Sys.inMap (s : Sys) (y : U64) : Prop :=
  (s.tx y).pc ≠ .notStarted ∧ (s.tx y).pc ≠ .removed

instance (s : Sys) (y : U64) : Decidable (s.inMap y) := by
  unfold Sys.inMap; infer_instance

/-- `s` where the transaction `x` is `t`. -/
def Sys.set (s : Sys) (x : U64) (t : Tx) : Sys :=
  { s with tx := Function.update s.tx x t }

/-- One step of the transaction `x`. -/
inductive Step (txIds : List U64) : Sys → Sys → Prop where
  /-- `begin_tx` takes the begin timestamp under the clock lock and inserts the
  transaction in the map. Transaction IDs start at 1. -/
  | begin (s : Sys) (x next : U64) :
      x ∈ txIds → x ≠ mvcc_exclusive.NO_EXCLUSIVE_TX → (s.tx x).pc = .notStarted →
      s.lock = none → s.clock.val + 1 = next.val →
      Step txIds s
        ({ s.set x { pc := .active, begin := s.clock } with clock := next })
  /-- The transaction writes a row. -/
  | write (s : Sys) (x : U64) :
      (s.tx x).pc = .active ∨ (s.tx x).pc = .holding →
      Step txIds s (s.set x { s.tx x with ws := true })
  /-- `acquire_exclusive_tx`: the CAS of `exclusive_tx` from no holder to `x`
  succeeds. It runs in `get_timestamp`, which takes the lock and moves the
  clock. -/
  | cas (s : Sys) (x next v : U64) :
      (s.tx x).pc = .active → mvcc_exclusive.acquire s.excl x = ok (some v) →
      s.lock = none → s.clock.val + 1 = next.val →
      Step txIds s
        { s.set x { s.tx x with pc := .acqScan 0 } with clock := next, excl := v }
  /-- The CAS fails because another transaction holds `exclusive_tx`: the
  acquire gives `Busy`. It still moves the clock. -/
  | casFail (s : Sys) (x next : U64) :
      (s.tx x).pc = .active → mvcc_exclusive.acquire s.excl x = ok none →
      s.lock = none → s.clock.val + 1 = next.val →
      Step txIds s { s with clock := next }
  /-- One entry `y` of the scan after the CAS. The scan does not skip an entry
  of the map. When `y` is in the map and `blocks_acquire` says that it stops
  the acquire, the acquire releases `exclusive_tx` and gives `Busy`. -/
  | scan (s : Sys) (x y : U64) (next : Nat) (b : Bool) (r : Option U64) :
      (s.tx x).pc = .acqScan next → next ≤ y.val →
      (∀ e ∈ txIds, next ≤ e.val → e.val < y.val → ¬s.inMap e) →
      mvcc_exclusive.blocks_acquire x (some (s.tx x).begin) y (s.tx y).st = ok b →
      mvcc_exclusive.release s.excl x = ok r →
      Step txIds s
        (if s.inMap y ∧ b = true then
          { s.set x { s.tx x with pc := .active } with excl := r.getD s.excl }
        else s.set x { s.tx x with pc := .acqScan (y.val + 1) })
  /-- The check of `last_committed_tx_ts` after the scan. The map has no entry
  that the scan did not read. -/
  | check (s : Sys) (x : U64) (next : Nat) (b : Bool) (r : Option U64) :
      (s.tx x).pc = .acqScan next → (∀ e ∈ txIds, next ≤ e.val → ¬s.inMap e) →
      mvcc_exclusive.committed_since_begin (s.tx x).begin s.lastCommitted = ok b →
      mvcc_exclusive.release s.excl x = ok r →
      Step txIds s
        (if b then
          { s.set x { s.tx x with pc := .active } with excl := r.getD s.excl }
        else s.set x { s.tx x with pc := .holding })
  /-- `begin_exclusive_tx` holds `exclusive_tx` and then does not get the pager
  commit lock: it releases `exclusive_tx` and gives `Busy`. -/
  | giveUp (s : Sys) (x : U64) (r : Option U64) :
      (s.tx x).pc = .holding → mvcc_exclusive.release s.excl x = ok r →
      Step txIds s
        { s.set x { s.tx x with pc := .active } with excl := r.getD s.excl }
  /-- The commit prepare takes the commit timestamp and the clock lock, and
  checks `commit_conflict`. -/
  | prepCheck (s : Sys) (x next : U64) (c : Bool) :
      (s.tx x).pc = .active ∨ (s.tx x).pc = .holding →
      s.lock = none → s.clock.val + 1 = next.val →
      mvcc_exclusive.commit_conflict s.excl x = ok c →
      Step txIds s
        { s.set x { s.tx x with pc := .prepared c s.clock }
          with clock := next, lock := some x }
  /-- The end of the closure of the commit prepare stores the state that
  `prepare_state` gives. When it gives no state, the commit fails and the
  transaction aborts. `schema` is the result of the schema checks, which the
  model does not have. The step releases the clock lock. -/
  | prepStore (s : Sys) (x ts : U64) (c schema : Bool)
      (r : Option mvcc_exclusive.TransactionState) :
      (s.tx x).pc = .prepared c ts →
      mvcc_exclusive.prepare_state c schema (!(s.tx x).ws) ts = ok r →
      Step txIds s
        (match r with
        | some st => { s.set x { s.tx x with pc := .committing ts, st := st } with lock := none }
        | none => { s.set x { s.tx x with pc := .releasing, st := .Aborted } with lock := none })
  /-- The state goes to `Committed`. A transaction with writes then raises
  `last_committed_tx_ts`; a read-only one can skip it. -/
  | commit (s : Sys) (x ts : U64) (publishes : Bool) :
      (s.tx x).pc = .committing ts → ((s.tx x).ws = true → publishes = true) →
      Step txIds s
        (s.set x { s.tx x with
          pc := if publishes then .publishing ts else .releasing, st := .Committed ts })
  /-- A commit dependency aborted after `Preparing`: the transaction aborts. -/
  | abortPrepared (s : Sys) (x ts : U64) :
      (s.tx x).pc = .committing ts →
      Step txIds s (s.set x { s.tx x with pc := .releasing, st := .Aborted })
  /-- `publish_committed_tx` raises `last_committed_tx_ts` with `publish`. -/
  | publish (s : Sys) (x ts : U64) (r : Option U64) :
      (s.tx x).pc = .publishing ts → mvcc_exclusive.publish s.lastCommitted ts = ok r →
      Step txIds s
        { s.set x { s.tx x with pc := .releasing } with lastCommitted := r.getD s.lastCommitted }
  /-- The end of a commit or of a rollback releases `exclusive_tx` when `x`
  holds it. `release` gives no new value when `x` does not hold it. -/
  | release (s : Sys) (x : U64) (r : Option U64) :
      (s.tx x).pc = .releasing → mvcc_exclusive.release s.excl x = ok r →
      Step txIds s
        { s.set x { s.tx x with pc := .finished } with excl := r.getD s.excl }
  /-- `rollback_tx` stores `Aborted`. -/
  | rollback (s : Sys) (x : U64) :
      (s.tx x).pc = .active ∨ (s.tx x).pc = .holding →
      Step txIds s (s.set x { s.tx x with pc := .releasing, st := .Aborted })
  /-- `finish_committed_tx` and the end of `rollback_tx` remove the
  transaction from the map. -/
  | remove (s : Sys) (x : U64) :
      (s.tx x).pc = .finished →
      Step txIds s (s.set x { s.tx x with pc := .removed })

/-- The states that the steps reach from `init`. -/
inductive Reach (txIds : List U64) : Sys → Prop where
  | init : Reach txIds init
  | step (s s' : Sys) : Reach txIds s → Step txIds s s' →
      Reach txIds s'

end TursoProtocols.MvccExclSpec
