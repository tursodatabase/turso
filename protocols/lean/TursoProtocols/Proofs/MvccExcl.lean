import TursoProtocols.Proofs.MvccExclSteps

/-! # The proofs of the properties of the exclusive transaction model -/

namespace TursoProtocols.MvccExclProofs
open Aeneas Aeneas.Std Result turso_protocols TursoProtocols.MvccExcl

theorem step_inv {ids : List U64} {s s' : Sys} (h : Inv ids s) (hs : Step ids true s s') :
    Inv ids s' := by
  cases hs with
  | begin x next hx hx0 hpc hl hn => exact inv_begin h hx hx0 hpc hl hn
  | write x hpc => exact inv_write h hpc
  | cas x next v hpc hv ht _ =>
    rw [acquire_ok] at hv
    split at hv
    · cases hv; exact inv_cas h hpc ‹_› (ht rfl).1 (ht rfl).2
    · cases hv
  | casFail x next _ _ _ _ hn => exact inv_casFail h hn
  | scan x y rest b r hpc _ hb hr =>
    rw [release_ok, if_pos (h.holderScan x rest hpc)] at hr
    subst hr
    split
    · exact inv_drop h (Or.inl ⟨rest, hpc⟩)
    · exact inv_scanKeep h hpc hb ‹_›
  | check x b r hpc hb hr =>
    rw [committed_since_begin_ok] at hb
    rw [release_ok, if_pos (h.holderScan x [] hpc)] at hr
    subst hb hr
    split
    · exact inv_drop h (Or.inl ⟨[], hpc⟩)
    · exact inv_checkHold h hpc (fun hlt => by simp_all)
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
    have e : (if s.excl = x then some mvcc_exclusive.NO_EXCLUSIVE_TX else none).getD s.excl =
        if s.excl = x then mvcc_exclusive.NO_EXCLUSIVE_TX else s.excl := by split <;> rfl
    rw [e]
    exact inv_release h hpc
  | rollback x hpc => exact inv_rollback h hpc
  | remove x hpc => exact inv_remove h hpc

theorem reach_inv {ids : List U64} {s : Sys} (h : Reach ids true s) : Inv ids s := by
  induction h with
  | init => exact inv_init ids
  | step _ _ _ hs ih => exact step_inv ih hs

theorem exclusive_serial_holds : MvccExclProps.exclusive_serial := by
  intro ids s x y ex ey hr hxy hep hx hy hw
  have := (reach_inv hr).serial x y ex ey hxy hep (Or.inr hx) hw (Or.inr hy)
  simpa using this

theorem reachNext {ids : List U64} {c : Bool} {s s' : Sys} (h : Reach ids c s)
    (hs : Step ids c s s') : Reach ids c s' :=
  Reach.step _ _ h hs

theorem one_ne_noex : (1#u64) ≠ mvcc_exclusive.NO_EXCLUSIVE_TX := by rw [noex_val]; decide
theorem two_ne_noex : (2#u64) ≠ mvcc_exclusive.NO_EXCLUSIVE_TX := by rw [noex_val]; decide

theorem cc_noex (x : U64) :
    mvcc_exclusive.commit_conflict mvcc_exclusive.NO_EXCLUSIVE_TX x = ok false := by
  unfold mvcc_exclusive.commit_conflict; split <;> simp

theorem nonvacuous_exclusive_holds : MvccExclProps.nonvacuous_exclusive := by
  have r0 := Reach.init (ids := [1#u64, 2#u64]) (casUnderLock := true)
  have r1 := reachNext r0 (Step.begin _ 1#u64 1#u64 (by decide) one_ne_noex rfl rfl rfl)
  have r2 := reachNext r1 (Step.cas _ 1#u64 2#u64 1#u64 rfl (by rw [acquire_ok]; simp [init]) (fun _ => ⟨rfl, rfl⟩) (by simp))
  have r3 := reachNext r2 (Step.scan _ 1#u64 1#u64 _ false _ rfl (by decide) rfl rfl)
  have r4 := reachNext r3 (Step.scan _ 1#u64 2#u64 _ false _ rfl (by decide) rfl rfl)
  have r5 := reachNext r4 (Step.check _ 1#u64 false _ rfl rfl rfl)
  have r6 := reachNext r5 (Step.prepCheck _ 1#u64 3#u64 false (Or.inr rfl) rfl rfl rfl)
  have r7 := reachNext r6 (Step.prepStore _ 1#u64 _ false false _ rfl rfl)
  have r8 := reachNext r7 (Step.commit _ 1#u64 _ true rfl (fun _ => rfl))
  have r9 := reachNext r8 (Step.publish _ 1#u64 _ _ rfl rfl)
  have r10 := reachNext r9 (Step.release _ 1#u64 _ rfl rfl)
  have r11 := reachNext r10 (Step.begin _ 2#u64 4#u64 (by decide) two_ne_noex rfl rfl rfl)
  have r12 := reachNext r11 (Step.write _ 2#u64 (Or.inl rfl))
  have r13 := reachNext r12 (Step.prepCheck _ 2#u64 5#u64 false (Or.inl rfl) rfl rfl
    (cc_noex _))
  have r14 := reachNext r13 (Step.prepStore _ 2#u64 _ false false _ rfl rfl)
  have r15 := reachNext r14 (Step.commit _ 2#u64 _ true rfl (fun _ => rfl))
  exact ⟨_, r15, rfl, ⟨_, rfl⟩, ⟨_, rfl⟩, rfl⟩

theorem cas_outside_lock_breaks_serial_holds : MvccExclProps.cas_outside_lock_breaks_serial := by
  have r0 := Reach.init (ids := [1#u64, 2#u64]) (casUnderLock := false)
  have r1 := reachNext r0 (Step.begin _ 1#u64 1#u64 (by decide) one_ne_noex rfl rfl rfl)
  have r2 := reachNext r1 (Step.begin _ 2#u64 2#u64 (by decide) two_ne_noex rfl rfl rfl)
  have r3 := reachNext r2 (Step.write _ 2#u64 (Or.inl rfl))
  have r4 := reachNext r3 (Step.prepCheck _ 2#u64 3#u64 false (Or.inl rfl) rfl rfl
    (cc_noex _))
  have r5 := reachNext r4 (Step.cas _ 1#u64 _ 1#u64 rfl (by rw [acquire_ok]; simp [init]) (by simp) (fun _ => rfl))
  have r6 := reachNext r5 (Step.scan _ 1#u64 1#u64 _ false _ rfl (by decide) rfl rfl)
  have r7 := reachNext r6 (Step.scan _ 1#u64 2#u64 _ false _ rfl (by decide) rfl rfl)
  have r8 := reachNext r7 (Step.check _ 1#u64 false _ rfl rfl rfl)
  have r9 := reachNext r8 (Step.prepStore _ 2#u64 _ false false _ rfl rfl)
  have r10 := reachNext r9 (Step.prepCheck _ 1#u64 4#u64 false (Or.inr rfl) rfl rfl rfl)
  have r11 := reachNext r10 (Step.prepStore _ 1#u64 _ false false _ rfl rfl)
  have r12 := reachNext r11 (Step.commit _ 2#u64 _ true rfl (fun _ => rfl))
  have r13 := reachNext r12 (Step.commit _ 1#u64 _ true rfl (fun _ => rfl))
  exact ⟨_, _, _, r13, rfl, rfl, rfl, rfl, by decide⟩

end TursoProtocols.MvccExclProofs
