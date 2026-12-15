import TursoProtocols.Proofs.MvccExclSpec

/-! # The base lemmas and the invariant of the exclusive transaction model -/

namespace TursoProtocols.MvccExclProofs
open Aeneas Aeneas.Std Result turso_protocols TursoProtocols.MvccExclSpec

@[simp] theorem set_tx (s : Sys) (x : U64) (t : Tx) (y : U64) :
    (s.set x t).tx y = if y = x then t else s.tx y := by
  simp [Sys.set, Function.update_apply]

@[simp] theorem set_clock (s : Sys) (x : U64) (t : Tx) : (s.set x t).clock = s.clock := rfl
@[simp] theorem set_lock (s : Sys) (x : U64) (t : Tx) : (s.set x t).lock = s.lock := rfl
@[simp] theorem set_excl (s : Sys) (x : U64) (t : Tx) : (s.set x t).excl = s.excl := rfl
@[simp] theorem set_lastCommitted (s : Sys) (x : U64) (t : Tx) :
    (s.set x t).lastCommitted = s.lastCommitted := rfl

theorem commit_conflict_ok (h x : U64) (c : Bool) :
    mvcc_exclusive.commit_conflict h x = ok c ↔
      (c = true ↔ h ≠ x ∧ h ≠ mvcc_exclusive.NO_EXCLUSIVE_TX) := by
  unfold mvcc_exclusive.commit_conflict
  by_cases h1 : h = x <;> by_cases h2 : h = mvcc_exclusive.NO_EXCLUSIVE_TX <;> cases c <;>
    simp_all

theorem acquire_ok (h x : U64) (r : Option U64) :
    mvcc_exclusive.acquire h x = ok r ↔
      r = if h = mvcc_exclusive.NO_EXCLUSIVE_TX then some x else none := by
  unfold mvcc_exclusive.acquire; split <;> simp_all [eq_comm]

theorem release_ok (h x : U64) (r : Option U64) :
    mvcc_exclusive.release h x = ok r ↔
      r = if h = x then some mvcc_exclusive.NO_EXCLUSIVE_TX else none := by
  unfold mvcc_exclusive.release; split <;> simp_all [eq_comm]

theorem prepare_state_ok (c sc ro : Bool) (ts : U64)
    (r : Option mvcc_exclusive.TransactionState) :
    mvcc_exclusive.prepare_state c sc ro ts = ok r ↔
      r = if (!(c || sc)) || ro then some (.Preparing ts) else none := by
  unfold mvcc_exclusive.prepare_state
  cases c <;> cases sc <;> cases ro <;> simp [eq_comm]

theorem publish_ok (lc ts : U64) (r : Option U64) :
    mvcc_exclusive.publish lc ts = ok r ↔ r = if lc < ts then some ts else none := by
  unfold mvcc_exclusive.publish; split <;> simp_all [eq_comm]

@[simp] theorem committed_since_begin_ok (b lc : U64) (r : Bool) :
    mvcc_exclusive.committed_since_begin b lc = ok r ↔ r = decide (b.val < lc.val) := by
  unfold mvcc_exclusive.committed_since_begin; constructor <;> intro h2 <;> simp_all

/-- When `blocks_acquire` gives false for another transaction, its state is not
`Preparing`, and a `Committed` state is not after `b`. -/
theorem blocks_false {x b y : U64} {st : mvcc_exclusive.TransactionState}
    (h : mvcc_exclusive.blocks_acquire x (some b) y st = ok false) (hy : y ≠ x) :
    (∀ t, st ≠ .Preparing t) ∧ (∀ e, st = .Committed e → e.val ≤ b.val) := by
  unfold mvcc_exclusive.blocks_acquire at h
  cases st <;> simp_all

theorem noex_val : mvcc_exclusive.NO_EXCLUSIVE_TX = 0#u64 := by
  unfold mvcc_exclusive.NO_EXCLUSIVE_TX; rfl

/-- The state holds the commit timestamp `t`. -/
def prepd (st : mvcc_exclusive.TransactionState) (t : U64) : Prop :=
  st = .Preparing t ∨ st = .Committed t

/-- The transaction did not store a commit result yet. -/
def Pc.early : Pc → Bool
  | .notStarted => true
  | .active => true
  | .acqScan _ => true
  | .holding => true
  | .prepared _ _ => true
  | .committing _ => false
  | .publishing _ => false
  | .releasing => false
  | .finished => false
  | .removed => false

/-- The inductive invariant of the model with the CAS under the clock lock. -/
structure Inv (txIds : List U64) (s : Sys) : Prop where
  started : ∀ y, (s.tx y).pc ≠ .notStarted → y ∈ txIds ∧ y ≠ mvcc_exclusive.NO_EXCLUSIVE_TX
  early : ∀ y, Pc.early (s.tx y).pc = true → (s.tx y).st = .Active
  prepdClock : ∀ y t, prepd (s.tx y).st t → t.val < s.clock.val
  beginClock : ∀ y, (s.tx y).pc ≠ .notStarted → (s.tx y).begin.val < s.clock.val
  preparedClock : ∀ y c ts, (s.tx y).pc = .prepared c ts → ts.val < s.clock.val
  preparedLock : ∀ y c ts, (s.tx y).pc = .prepared c ts → s.lock = some y
  preparedFree : ∀ y ts, (s.tx y).pc = .prepared false ts →
    s.excl = mvcc_exclusive.NO_EXCLUSIVE_TX ∨ s.excl = y
  published : ∀ y t, (s.tx y).ws = true → (s.tx y).st = .Committed t →
    (s.tx y).pc = .publishing t ∨ t.val ≤ s.lastCommitted.val
  preparingPc : ∀ y t, (s.tx y).st = .Preparing t → (s.tx y).pc = .committing t
  committingSt : ∀ y t, (s.tx y).pc = .committing t → (s.tx y).st = .Preparing t
  publishingSt : ∀ y t, (s.tx y).pc = .publishing t → (s.tx y).st = .Committed t
  distinct : ∀ y t x, prepd (s.tx y).st t → (s.tx x).pc ≠ .notStarted →
    t.val ≠ (s.tx x).begin.val
  preparedBegin : ∀ y c ts x, (s.tx y).pc = .prepared c ts → (s.tx x).pc ≠ .notStarted →
    (s.tx x).begin.val < ts.val
  holderScan : ∀ z r, (s.tx z).pc = .acqScan r → s.excl = z
  holderHold : ∀ z, (s.tx z).pc = .holding → s.excl = z
  exclPrepHolder : ∀ z c ts, (s.tx z).heldExclusiveAtPrepare = true → (s.tx z).pc = .prepared c ts →
    s.excl = z
  exclPc : ∀ z, s.excl = z → z ≠ mvcc_exclusive.NO_EXCLUSIVE_TX →
    (s.tx z).pc ≠ .notStarted ∧ (s.tx z).pc ≠ .active
  scan : ∀ x rest, (s.tx x).pc = .acqScan rest → ∀ y t, y ≠ x → (s.tx y).ws = true →
    prepd (s.tx y).st t →
    y ∈ rest ∨ t.val < (s.tx x).begin.val ∨ (s.tx x).begin.val < s.lastCommitted.val
  heldHold : ∀ x, (s.tx x).pc = .holding →
    ∀ y t, y ≠ x → (s.tx y).ws = true → prepd (s.tx y).st t → t.val < (s.tx x).begin.val
  heldPrep : ∀ x c ts, (s.tx x).pc = .prepared c ts → (s.tx x).heldExclusiveAtPrepare = true →
    ∀ y t, y ≠ x → (s.tx y).ws = true → prepd (s.tx y).st t → t.val < (s.tx x).begin.val
  preparedAfter : ∀ y c ts x ex, (s.tx y).pc = .prepared c ts → prepd (s.tx x).st ex →
    ex.val < ts.val
  serial : ∀ x y ex t, x ≠ y → (s.tx x).heldExclusiveAtPrepare = true → prepd (s.tx x).st ex →
    (s.tx y).ws = true → prepd (s.tx y).st t →
    t.val < (s.tx x).begin.val ∨ ex.val < t.val

theorem inv_init (txIds : List U64) : Inv txIds init := by
  constructor <;> simp [init, prepd, Pc.early]

end TursoProtocols.MvccExclProofs
