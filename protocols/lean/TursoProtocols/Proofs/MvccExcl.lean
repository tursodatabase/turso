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

/-- The phases of a transaction from the `Ok` of `acquire_exclusive_tx` until
it gives up or releases `exclusive_tx`. -/
def Pc.held : Pc → Bool
  | .holding => true
  | .prepared _ _ => true
  | .committing _ => true
  | .publishing _ => true
  | .releasing => true
  | _ => false

/-- A step keeps `x` as the holder of `exclusive_tx` and keeps its begin
timestamp, unless `x` gives up or releases `exclusive_tx`. -/
theorem held_step {txIds : List U64} {s s' : Sys} {x : U64} (hs : Step txIds s s')
    (hex : s.excl = x) (hx0 : x ≠ mvcc.NO_EXCLUSIVE_TX) (hp : Pc.held (s.tx x).pc = true) :
    (s'.excl = x ∧ Pc.held (s'.tx x).pc = true ∧ (s'.tx x).begin = (s.tx x).begin) ∨
      ((s.tx x).pc = .holding ∧ (s'.tx x).pc = .active) ∨
      ((s.tx x).pc = .releasing ∧ (s'.tx x).pc = .finished) := by
  cases hs with
  | begin z next _ _ hpc _ _ =>
    by_cases hz : x = z
    · subst hz; simp [hpc, Pc.held] at hp
    · simp [hz, hex, hp]
  | write z _ => by_cases hz : x = z <;> simp_all [Pc.held]
  | cas z next v hpc hv _ _ =>
    rw [acquire_ok, hex, ite_eq_right hx0] at hv; cases hv
  | casFail z next _ _ _ _ => simp [hex, hp]
  | scan z y next b r hpc _ _ _ hr =>
    by_cases hz : x = z
    · subst hz; simp [hpc, Pc.held] at hp
    · rw [release_ok, hex, ite_eq_right hz] at hr; subst hr
      split <;> simp [hz, hex, hp]
  | check z next b r hpc _ _ hr =>
    by_cases hz : x = z
    · subst hz; simp [hpc, Pc.held] at hp
    · rw [release_ok, hex, ite_eq_right hz] at hr; subst hr
      split <;> simp [hz, hex, hp]
  | giveUp z r hpc hr =>
    by_cases hz : x = z
    · subst hz; simp [hpc]
    · rw [release_ok, hex, ite_eq_right hz] at hr; subst hr
      simp [hz, hex, hp]
  | prepCheck z next c hpc _ _ _ =>
    by_cases hz : x = z
    · subst hz; rcases hpc with hpc | hpc <;> simp_all [Pc.held]
    · simp [hz, hex, hp]
  | prepStore z ts c sc r hpc _ =>
    by_cases hz : x = z
    · subst hz; cases r <;> simp_all [Pc.held]
    · cases r <;> simp [hz, hex, hp]
  | commit z ts p hpc _ =>
    by_cases hz : x = z
    · subst hz; cases p <;> simp_all [Pc.held]
    · simp [hz, hex, hp]
  | abortPrepared z ts hpc => by_cases hz : x = z <;> simp_all [Pc.held]
  | publish z ts r hpc _ => by_cases hz : x = z <;> simp_all [Pc.held]
  | release z r hpc hr =>
    by_cases hz : x = z
    · subst hz; simp [hpc]
    · rw [release_ok, hex, ite_eq_right hz] at hr; subst hr
      simp [hz, hex, hp]
  | rollback z hpc =>
    by_cases hz : x = z
    · subst hz; rcases hpc with hpc | hpc <;> simp_all [Pc.held]
    · simp [hz, hex, hp]
  | remove z hpc =>
    by_cases hz : x = z
    · subst hz; simp [hpc, Pc.held] at hp
    · simp [hz, hex, hp]

/-- A step keeps the commit of a transaction with writes. -/
theorem committed_step {txIds : List U64} {s s' : Sys} {y ey : U64} (h : Inv txIds s)
    (hs : Step txIds s s') (hy : (s.tx y).st = .Committed ey) (hw : (s.tx y).ws = true) :
    (s'.tx y).st = .Committed ey ∧ (s'.tx y).ws = true := by
  have hearly : Pc.early (s.tx y).pc = false := by
    cases he : Pc.early (s.tx y).pc
    · rfl
    · have := h.early y he; simp_all
  have hcm : ∀ ts, (s.tx y).pc ≠ .committing ts := fun ts hc => by
    have := h.committingSt y ts hc; simp_all
  cases hs with
  | begin z next _ _ hpc _ _ =>
    by_cases hz : y = z
    · subst hz; simp [hpc, Pc.early] at hearly
    · simp [hz, hy, hw]
  | write z _ => by_cases hz : y = z <;> simp_all
  | cas z next v hpc _ _ _ =>
    by_cases hz : y = z
    · subst hz; simp [hpc, Pc.early] at hearly
    · simp [hz, hy, hw]
  | casFail => simp [hy, hw]
  | scan z y' next b r hpc _ _ _ _ =>
    by_cases hz : y = z
    · subst hz; simp [hpc, Pc.early] at hearly
    · split <;> simp [hz, hy, hw]
  | check z next b r hpc _ _ _ =>
    by_cases hz : y = z
    · subst hz; simp [hpc, Pc.early] at hearly
    · split <;> simp [hz, hy, hw]
  | giveUp z r hpc _ =>
    by_cases hz : y = z
    · subst hz; simp [hpc, Pc.early] at hearly
    · simp [hz, hy, hw]
  | prepCheck z next c hpc _ _ _ =>
    by_cases hz : y = z
    · subst hz; rcases hpc with hpc | hpc <;> simp [hpc, Pc.early] at hearly
    · simp [hz, hy, hw]
  | prepStore z ts c sc r hpc _ =>
    by_cases hz : y = z
    · subst hz; simp [hpc, Pc.early] at hearly
    · cases r <;> simp [hz, hy, hw]
  | commit z ts p hpc _ =>
    by_cases hz : y = z
    · subst hz; exact absurd hpc (hcm ts)
    · simp [hz, hy, hw]
  | abortPrepared z ts hpc =>
    by_cases hz : y = z
    · subst hz; exact absurd hpc (hcm ts)
    · simp [hz, hy, hw]
  | publish z ts r hpc _ => by_cases hz : y = z <;> simp_all
  | release z r hpc _ => by_cases hz : y = z <;> simp_all
  | rollback z hpc =>
    by_cases hz : y = z
    · subst hz; rcases hpc with hpc | hpc <;> simp [hpc, Pc.early] at hearly
    · simp [hz, hy, hw]
  | remove z hpc => by_cases hz : y = z <;> simp_all

/-- A step that ends with `x` in `holding` keeps the begin timestamp of `x`. -/
theorem holding_begin {txIds : List U64} {s s' : Sys} {x : U64} (hs : Step txIds s s')
    (hh : (s'.tx x).pc = .holding) : (s'.tx x).begin = (s.tx x).begin := by
  cases hs <;> (try split) <;> simp only [Sys.set, Function.update_apply] at hh ⊢ <;>
    split_ifs at hh ⊢ <;> simp_all

end TursoProtocols.MvccExclProofs
