import TursoProtocols.Proofs.MvccExclSteps

/-! # The proofs of the properties of the exclusive transaction model -/

namespace TursoProtocols.MvccExclProofs
open Aeneas Aeneas.Std Result turso_protocols TursoProtocols.MvccExclSpec

theorem step_inv {txIds : List U64} {s s' : Sys} (h : Inv txIds s) (hs : Step txIds s s') :
    Inv txIds s' := by
  cases hs with
  | begin x next hx hx0 hpc hl hn => exact inv_begin h hx hx0 hpc hl hn
  | write x hpc => exact inv_write h hpc
  | cas x next v hpc hv hl hn =>
    rw [acquire_ok] at hv
    split at hv
    · cases hv; exact inv_cas h hpc ‹_› hl hn
    · cases hv
  | casFail x next _ _ _ hn => exact inv_casFail h hn
  | scan x y next b r hpc hny hskip hb hr =>
    rw [release_ok, if_pos (h.holderScan x next hpc)] at hr
    subst hr
    split
    · exact inv_drop h (Or.inl ⟨next, hpc⟩)
    · exact inv_scanKeep h hpc hny hskip hb ‹_›
  | check x next b r hpc hall hb hr =>
    rw [committed_since_begin_ok] at hb
    rw [release_ok, if_pos (h.holderScan x next hpc)] at hr
    subst hb hr
    split
    · exact inv_drop h (Or.inl ⟨next, hpc⟩)
    · exact inv_checkHold h hpc hall (fun hlt => by simp_all)
  | giveUp x r hpc hr =>
    rw [release_ok, if_pos (h.holderHold x hpc)] at hr
    subst hr
    exact inv_drop h (Or.inr hpc)
  | prepCheck x next c hpc hl hn hc =>
    exact inv_prepCheck h hpc hl hn ((commit_conflict_ok _ _ _).1 hc)
  | prepStore x ts c sc r hpc hr =>
    rw [prepare_state_ok] at hr
    subst hr
    by_cases hc : ((!(c || sc)) || !(s.tx x).ws) = true
    · rw [if_pos hc]
      exact inv_prepStore h hpc (by cases c <;> cases sc <;> cases hw : (s.tx x).ws <;> simp_all)
    · rw [if_neg hc]
      exact inv_prepAbort h hpc
  | commit x ts p hpc hp => exact inv_commit h hpc hp
  | abortPrepared x ts hpc => exact inv_abortPrepared h hpc
  | publish x ts r hpc hr =>
    rw [publish_ok] at hr
    subst hr
    have e : (if s.lastCommitted < ts then some ts else none).getD s.lastCommitted =
        if s.lastCommitted < ts then ts else s.lastCommitted := by split <;> rfl
    rw [e]
    exact inv_publish h hpc
  | release x r hpc hr =>
    rw [release_ok] at hr
    subst hr
    have e : (if s.excl = x then some mvcc.NO_EXCLUSIVE_TX else none).getD s.excl =
        if s.excl = x then mvcc.NO_EXCLUSIVE_TX else s.excl := by split <;> rfl
    rw [e]
    exact inv_release h hpc
  | rollback x hpc => exact inv_rollback h hpc
  | remove x hpc => exact inv_remove h hpc

theorem reach_inv {txIds : List U64} {s : Sys} (h : Reach txIds s) : Inv txIds s := by
  induction h with
  | init => exact inv_init txIds
  | step _ _ _ hs ih => exact step_inv ih hs

/-- A transaction in `holding` holds `exclusive_tx`. -/
theorem spec_holding {txIds : List U64} {s : Sys} {x : U64} (hr : Reach txIds s)
    (hh : (s.tx x).pc = .holding) :
    s.excl = x ∧ x ≠ mvcc.NO_EXCLUSIVE_TX ∧ ∀ r, (s.tx x).pc ≠ .acqScan r := by
  have hi := reach_inv hr
  exact ⟨hi.holderHold x hh, (hi.started x (by simp [hh])).2, by simp [hh]⟩

/-- `exclusive_alone` on the spec. -/
theorem spec_alone {txIds : List U64} {s : Sys} {x y ey : U64} (hr : Reach txIds s)
    (hxy : x ≠ y) (hx0 : x ≠ mvcc.NO_EXCLUSIVE_TX) (hep : s.excl = x)
    (hscan : ∀ r, (s.tx x).pc ≠ .acqScan r)
    (hy : (s.tx y).st = .Committed ey) (hw : (s.tx y).ws = true) : ey < (s.tx x).begin := by
  have := (reach_inv hr).held x hep hx0 hscan y ey (Ne.symm hxy) hw (Or.inr hy)
  simpa using this

end TursoProtocols.MvccExclProofs
