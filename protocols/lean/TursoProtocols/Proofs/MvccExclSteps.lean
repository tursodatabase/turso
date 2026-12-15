import TursoProtocols.Proofs.MvccExclBase

/-! # Each step keeps the invariant `Inv` -/

namespace TursoProtocols.MvccExclProofs
open Aeneas Aeneas.Std Result turso_protocols TursoProtocols.MvccExclSpec

local notation "NX" => mvcc_exclusive.NO_EXCLUSIVE_TX

/-- Splits each field of `Inv` on whether the transactions are the one that
steps, and closes the cases. -/
macro "inv_tac" : tactic =>
  `(tactic| (constructor <;> intros <;>
    simp only [set_tx, set_clock, set_lock, set_excl, set_lastCommitted] at * <;>
    (try split_ifs at *) <;> subst_vars <;> grind -ext [prepd, Pc.early]))

theorem inv_begin {txIds : List U64} {s : Sys} {x next : U64} (h : Inv txIds s)
    (hx : x ∈ txIds) (hx0 : x ≠ NX) (hpc : (s.tx x).pc = .notStarted) (hl : s.lock = none)
    (hn : s.clock.val + 1 = next.val) :
    Inv txIds { s.set x { pc := .active, begin := s.clock } with clock := next } := by
  cases h
  inv_tac

theorem inv_write {txIds : List U64} {s : Sys} {x : U64} (h : Inv txIds s)
    (hpc : (s.tx x).pc = .active ∨ (s.tx x).pc = .holding) :
    Inv txIds (s.set x { s.tx x with ws := true }) := by
  cases h
  inv_tac

theorem inv_cas {txIds : List U64} {s : Sys} {x next : U64} (h : Inv txIds s)
    (hpc : (s.tx x).pc = .active) (he : s.excl = NX) (hl : s.lock = none)
    (hn : s.clock.val + 1 = next.val) :
    Inv txIds { s.set x { s.tx x with pc := .acqScan txIds } with clock := next, excl := x } := by
  cases h
  inv_tac

theorem inv_casFail {txIds : List U64} {s : Sys} {next : U64} (h : Inv txIds s)
    (hn : s.clock.val + 1 = next.val) : Inv txIds { s with clock := next } := by
  cases h
  inv_tac

/-- The scan, the check or `begin_exclusive_tx` gives up `exclusive_tx`. -/
theorem inv_drop {txIds : List U64} {s : Sys} {x : U64} (h : Inv txIds s)
    (hpc : (∃ r, (s.tx x).pc = .acqScan r) ∨ (s.tx x).pc = .holding) :
    Inv txIds { s.set x { s.tx x with pc := .active } with excl := NX } := by
  cases h
  inv_tac

theorem inv_scanKeep {txIds : List U64} {s : Sys} {x y : U64} {rest : List U64} {b : Bool}
    (h : Inv txIds s) (hpc : (s.tx x).pc = .acqScan rest)
    (hb : mvcc_exclusive.blocks_acquire x (some (s.tx x).begin) y (s.tx y).st = ok b)
    (hnb : ¬(s.inMap y ∧ b = true)) :
    Inv txIds (s.set x { s.tx x with pc := .acqScan (rest.erase y) }) := by
  have hy : y ≠ x → s.inMap y →
      (∀ t, (s.tx y).st ≠ .Preparing t) ∧
        (∀ e, (s.tx y).st = .Committed e → e.val ≤ (s.tx x).begin.val) := by
    intro hyx hl
    have : b = false := by cases b <;> simp_all
    subst this
    exact blocks_false hb hyx
  simp only [Sys.inMap] at hy
  cases h
  inv_tac

theorem inv_checkHold {txIds : List U64} {s : Sys} {x : U64} (h : Inv txIds s)
    (hpc : (s.tx x).pc = .acqScan []) (hb : ¬(s.tx x).begin.val < s.lastCommitted.val) :
    Inv txIds (s.set x { s.tx x with pc := .holding }) := by
  cases h
  inv_tac

theorem inv_prepCheck {txIds : List U64} {s : Sys} {x next : U64} {c : Bool} (h : Inv txIds s)
    (hpc : (s.tx x).pc = .active ∨ (s.tx x).pc = .holding) (hl : s.lock = none)
    (hn : s.clock.val + 1 = next.val)
    (hc : c = true ↔ s.excl ≠ x ∧ s.excl ≠ NX) :
    Inv txIds { s.set x { s.tx x with pc := .prepared c s.clock, heldExclusiveAtPrepare := decide (s.excl = x) }
      with clock := next, lock := some x } := by
  cases h
  inv_tac

theorem inv_prepAbort {txIds : List U64} {s : Sys} {x ts : U64} {c : Bool} (h : Inv txIds s)
    (hpc : (s.tx x).pc = .prepared c ts) :
    Inv txIds { s.set x { s.tx x with pc := .releasing, st := .Aborted } with lock := none } := by
  cases h
  inv_tac

theorem inv_prepStore {txIds : List U64} {s : Sys} {x ts : U64} {c : Bool} (h : Inv txIds s)
    (hpc : (s.tx x).pc = .prepared c ts) (hc : ¬(c = true ∧ (s.tx x).ws = true)) :
    Inv txIds { s.set x { s.tx x with pc := .committing ts, st := .Preparing ts }
      with lock := none } := by
  cases h
  inv_tac

set_option maxHeartbeats 1000000 in
theorem inv_commit {txIds : List U64} {s : Sys} {x ts : U64} {publishes : Bool} (h : Inv txIds s)
    (hpc : (s.tx x).pc = .committing ts) (hp : (s.tx x).ws = true → publishes = true) :
    Inv txIds (s.set x { s.tx x with
      pc := if publishes then .publishing ts else .releasing, st := .Committed ts }) := by
  have hp : prepd (s.tx x).st ts := Or.inl (h.committingSt x ts hpc)
  have a1 := h.prepdClock x ts hp
  have a2 := fun z => h.distinct x ts z hp
  have a3 := fun z rest hz hne hw => h.scan z rest hz x ts hne hw hp
  have a4 := fun z hz hne hw => h.heldHold z hz x ts hne hw hp
  have a5 := fun z c t' hz he hne hw => h.heldPrep z c t' hz he x ts hne hw hp
  have a6 := fun y c t' hy => h.preparedAfter y c t' x ts hy hp
  have a7 := fun y t hne he hw hpy => h.serial x y ts t hne he hp hw hpy
  have a8 := fun z ex hne he hpz hw => h.serial z x ex ts hne he hpz hw hp
  cases h
  cases publishes <;> simp only [Bool.false_eq_true, ite_true, ite_false] <;>
  inv_tac

theorem inv_abortPrepared {txIds : List U64} {s : Sys} {x ts : U64} (h : Inv txIds s)
    (hpc : (s.tx x).pc = .committing ts) :
    Inv txIds (s.set x { s.tx x with pc := .releasing, st := .Aborted }) := by
  cases h
  inv_tac

theorem inv_publish {txIds : List U64} {s : Sys} {x ts : U64} (h : Inv txIds s)
    (hpc : (s.tx x).pc = .publishing ts) :
    Inv txIds { s.set x { s.tx x with pc := .releasing } with
      lastCommitted := if s.lastCommitted < ts then ts else s.lastCommitted } := by
  cases h
  inv_tac

theorem inv_release {txIds : List U64} {s : Sys} {x : U64} (h : Inv txIds s)
    (hpc : (s.tx x).pc = .releasing) :
    Inv txIds { s.set x { s.tx x with pc := .finished } with
      excl := if s.excl = x then NX else s.excl } := by
  cases h
  inv_tac

theorem inv_rollback {txIds : List U64} {s : Sys} {x : U64} (h : Inv txIds s)
    (hpc : (s.tx x).pc = .active ∨ (s.tx x).pc = .holding) :
    Inv txIds (s.set x { s.tx x with pc := .releasing, st := .Aborted }) := by
  cases h
  inv_tac

theorem inv_remove {txIds : List U64} {s : Sys} {x : U64} (h : Inv txIds s)
    (hpc : (s.tx x).pc = .finished) :
    Inv txIds (s.set x { s.tx x with pc := .removed }) := by
  cases h
  inv_tac

end TursoProtocols.MvccExclProofs
