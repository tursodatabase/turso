import TursoProtocols.Proofs.Mvcc.SysGc
import TursoProtocols.Proofs.Mvcc.SysNoPanic

/-! # The proofs of the properties in `Trusted/MvccSysProps.lean` -/

open Aeneas Aeneas.Std Result
open turso_protocols TursoProtocols.MvccSys TursoProtocols.MvccSysProps

namespace TursoProtocols.Proofs.MvccSys

/-- Transaction 1 inserts a version and commits. Transaction 2 begins, reads
the version of 1 and commits. -/
theorem nonvacuous_read : ∃ s, Reach [1#u64, 2#u64] s ∧ Ev.read 2#u64 0 (some 0) false ∈ s.log ∧
    (∃ c, (s.tx 2#u64).state = .Committed c) ∧
    (∃ v ∈ s.chain 0, liveAt s (s.tx 2#u64).begin v) := by
  have r1 := reach_tail (ids := [1#u64, 2#u64]) Relation.ReflTransGen.refl
    (Step.begin _ 1#u64 1#u64 (by simp) rfl rfl)
  have r2 := reach_tail r1 (Step.insert _ _ 1#u64 0 rfl rfl (by lock_free) (fun _ hv => absurd hv List.not_mem_nil) rfl)
  have r3 := reach_tail r2 (Step.prepare _ _ 1#u64 2#u64 rfl rfl rfl (prepareTx_free (Or.inl rfl) (by decide)))
  have r4 := reach_tail r3 (tick_step (x := 1#u64) .prepared rfl (by lock_free) rfl)
  have r5 := reach_tail r4 (tick_step (x := 1#u64) (.chk [0] 1) rfl trivial rfl)
  have r6 := reach_tail r5 (tick_step (x := 1#u64) (.chkBegin [0] 0) rfl trivial rfl)
  have r7 := reach_tail r6 (tick_step (x := 1#u64) (.chk [0] 0) rfl trivial rfl)
  have r8 := reach_tail r7 (Step.commit _ 1#u64 1#u64 rfl rfl (by intro a h; cases h))
  have r9 := reach_tail r8 (rewrite_step (x := 1#u64) (e := 1#u64) rfl rfl (by lock_free))
  have r10 := reach_tail r9 (Step.begin _ 2#u64 3#u64 (by simp) rfl rfl)
  have r11 := reach_tail r10 (Step.readStart _ 2#u64 0 rfl rfl (by lock_free))
  have r12 := reach_tail r11 (tick_step (x := 2#u64) (.read 0 1) rfl trivial rfl)
  have r13 := reach_tail r12 (tick_step (x := 2#u64) (.readEnd 0 0) rfl trivial rfl)
  have r14 := reach_tail r13 (Step.prepare _ _ 2#u64 4#u64 rfl rfl rfl (prepareTx_free (Or.inl rfl) (by decide)))
  have r15 := reach_tail r14 (Step.commit _ 2#u64 3#u64 rfl rfl (by intro a h; cases h))
  refine ⟨_, r15, List.mem_singleton.2 rfl, ⟨3#u64, rfl⟩,
    ⟨0, some (.ts 1#u64), none⟩, List.mem_singleton.2 rfl, ⟨1#u64, rfl, by decide⟩, ?_⟩
  intro e h; cases h

/-- Transactions 1 and 2 begin. 1 inserts a version and commits. 2 inserts a
version, and its conflict check finds the version of 1. -/
theorem nonvacuous_conflict : ∃ s, Reach [1#u64, 2#u64] s ∧
    (∃ c, (s.tx 1#u64).state = .Committed c) ∧ Ev.conflict 2#u64 ∈ s.log := by
  have r1 := reach_tail (ids := [1#u64, 2#u64]) Relation.ReflTransGen.refl
    (Step.begin _ 1#u64 1#u64 (by simp) rfl rfl)
  have r2 := reach_tail r1 (Step.begin _ 2#u64 2#u64 (by simp) rfl rfl)
  have r3 := reach_tail r2 (Step.insert _ _ 1#u64 0 rfl rfl (by lock_free) (fun _ hv => absurd hv List.not_mem_nil) rfl)
  have r4 := reach_tail r3 (Step.prepare _ _ 1#u64 3#u64 rfl rfl rfl (prepareTx_free (Or.inl rfl) (by decide)))
  have r5 := reach_tail r4 (tick_step (x := 1#u64) .prepared rfl (by lock_free) rfl)
  have r6 := reach_tail r5 (tick_step (x := 1#u64) (.chk [0] 1) rfl trivial rfl)
  have r7 := reach_tail r6 (tick_step (x := 1#u64) (.chkBegin [0] 0) rfl trivial rfl)
  have r8 := reach_tail r7 (tick_step (x := 1#u64) (.chk [0] 0) rfl trivial rfl)
  have r9 := reach_tail r8 (Step.commit _ 1#u64 2#u64 rfl rfl (by intro a h; cases h))
  have r10 := reach_tail r9 (rewrite_step (x := 1#u64) (e := 2#u64) rfl rfl (by lock_free))
  have r11 := reach_tail r10 (Step.insert _ _ 2#u64 0 rfl rfl (by lock_free) (fun _ hv hb => by rcases List.mem_singleton.1 hv with rfl; cases hb) rfl)
  have r12 := reach_tail r11 (Step.prepare _ _ 2#u64 4#u64 rfl rfl rfl (prepareTx_free (Or.inl rfl) (by decide)))
  have r13 := reach_tail r12 (tick_step (x := 2#u64) .prepared rfl (by lock_free) rfl)
  have r14 := reach_tail r13 (tick_step (x := 2#u64) (.chk [0] 2) rfl trivial rfl)
  have r15 := reach_tail r14 (tick_step (x := 2#u64) (.chkBegin [0] 1) rfl trivial rfl)
  exact ⟨_, r15, ⟨2#u64, rfl⟩, List.mem_singleton.2 rfl⟩

theorem nonvacuous_holds : nonvacuous := by
  obtain ⟨s1, h1, r1⟩ := nonvacuous_read
  obtain ⟨s2, h2, r2⟩ := nonvacuous_conflict
  exact ⟨⟨s1, (reach_iff _ _).2 h1, r1⟩, ⟨s2, (reach_iff _ _).2 h2, r2⟩⟩


theorem timestamps_unique_holds : timestamps_unique := by
  intro ids s x y hr hx hy
  replace hr := (reach_iff _ _).1 hr
  have h := TU.reach hr
  refine ⟨fun hxy => h.beginNe x y hxy hx hy, fun e he => h.endBegin x y e hy he,
    fun hxy e he => h.endNe x y e hxy he⟩

theorem chain_well_formed_holds : chain_well_formed := by
  intro ids s hr k
  replace hr := (reach_iff _ _).1 hr
  exact (Inv.reach hr).cwf k

theorem first_committer_wins_holds : first_committer_wins := by
  intro ids s x y ex ey k hr hxy hx hy hwx hwy
  replace hr := (reach_iff _ _).1 hr
  exact (FInv.reach hr).fcw k x y ex ey hxy hx hy hwx hwy

theorem gc_safe_holds : gc_safe := by
  intro ids s k v x hr hv hl hst hlive
  replace hr := (reach_iff _ _).1 hr
  obtain ⟨e, b, hend, -, hla, -, -⟩ := (GInv.reach hr).dropped k v hv
  have h3 : (s.tx x).begin.val < e.val := hlive.2 e (by simp [resolve, hend])
  have := hla x ⟨hl, hst⟩
  omega

theorem marks_resolvable_holds : marks_resolvable := by
  intro ids s k v t hr hv hm
  replace hr := (reach_iff _ _).1 hr
  exact Or.inl ((Inv.reach hr).fo k v hv t hm).1

theorem speculative_commit_holds : speculative_commit := by
  intro ids s x a e hr hd hc
  replace hr := (reach_iff _ _).1 hr
  exact (RInv.reach hr).dc x e hc a hd

/-- A delete marks a visible version when the conflict check finds no conflict. -/
theorem tick_delMark (s : Sys) (x : U64) (k i : Nat) (v : Ver) (hv : (s.chain k)[i]? = some v)
    (hc : TursoProtocols.Mvcc.conflict s.table (s.reader x) v.rv = ok false) :
    tick s x (.delDecide k i true) =
      .go (({ s with chain := Function.update s.chain k ((s.chain k).set i { v with «end» := some (.tx x) }) }.modTx x
            fun t => addKey t k).setPc x .idle) := by
  simp [tick, hv, hc, mvcc_versions.delete_checks_conflict, mvcc_versions.delete_step, Result.match.ok, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end]

/-- The collection at the mark `u64::MAX` drops the deleted version of the
run of `nonvacuous_gc_holds` and keeps the new version. -/
theorem gcVC_ex (a b : Nat) :
    gcVersionChain core.num.U64.MAX false [⟨a, some (.ts 1#u64), some (.ts 3#u64)⟩, ⟨b, some (.ts 3#u64), none⟩] =
      .go ([⟨b, some (.ts 3#u64), none⟩], [⟨a, some (.ts 1#u64), some (.ts 3#u64)⟩]) := by
  have h : ¬ (U64.rMax < (3 : Nat)) := by simp [U64.rMax]
  simp [gcVersionChain, gcRetain, hasCurrent, coreField, mvcc_versions.gc_keep, mvcc_versions.gc_drop_last, Result.match.ok, h]

set_option maxHeartbeats 2000000 in
theorem nonvacuous_gc_holds : nonvacuous_gc := by
  have r1 := reach_tail (ids := [1#u64, 2#u64]) Relation.ReflTransGen.refl
    (Step.begin _ 1#u64 1#u64 (by simp) rfl rfl)
  have r2 := reach_tail r1 (Step.insert _ _ 1#u64 0 rfl rfl (by lock_free) (fun _ hv => absurd hv List.not_mem_nil) rfl)
  have r3 := reach_tail r2 (Step.prepare _ _ 1#u64 2#u64 rfl rfl rfl (prepareTx_free (Or.inl rfl) (by decide)))
  have r4 := reach_tail r3 (tick_step (x := 1#u64) .prepared rfl (by lock_free) rfl)
  have r5 := reach_tail r4 (tick_step (x := 1#u64) (.chk [0] 1) rfl trivial rfl)
  have r6 := reach_tail r5 (tick_step (x := 1#u64) (.chkBegin [0] 0) rfl trivial rfl)
  have r7 := reach_tail r6 (tick_step (x := 1#u64) (.chk [0] 0) rfl trivial rfl)
  have r8 := reach_tail r7 (Step.commit _ 1#u64 1#u64 rfl rfl (by intro a h; cases h))
  have r9 := reach_tail r8 (rewrite_step (x := 1#u64) (e := 1#u64) rfl rfl (by lock_free))
  have r10 := reach_tail r9 (Step.begin _ 2#u64 3#u64 (by simp) rfl rfl)
  have r11 := reach_tail r10 (Step.delStart _ 2#u64 0 rfl rfl (by lock_free))
  have r12 := reach_tail r11 (tick_step (x := 2#u64) (.delBegin 0 1) rfl trivial rfl)
  have r13 := reach_tail r12 (tick_step (x := 2#u64) (.delEnd 0 0) rfl trivial rfl)
  have r14 := reach_tail r13 (tick_step (x := 2#u64) (.delDecide 0 0 true) rfl trivial (tick_delMark _ _ _ _ _ rfl rfl))
  have r15 := reach_tail r14 (Step.insert _ _ 2#u64 0 rfl rfl (by lock_free)
    (fun _ hv hb => by rcases List.mem_singleton.1 hv with rfl; cases hb) rfl)
  have r16 := reach_tail r15 (Step.prepare _ _ 2#u64 4#u64 rfl rfl rfl (prepareTx_free (Or.inl rfl) (by decide)))
  have r17 := reach_tail r16 (tick_step (x := 2#u64) .prepared rfl (by lock_free) rfl)
  have r18 := reach_tail r17 (tick_step (x := 2#u64) (.chk [0] 2) rfl trivial rfl)
  have r19 := reach_tail r18 (tick_step (x := 2#u64) (.chkBegin [0] 1) rfl trivial rfl)
  have r20 := reach_tail r19 (tick_step (x := 2#u64) (.chk [0] 1) rfl trivial rfl)
  have r21 := reach_tail r20 (tick_step (x := 2#u64) (.chk [0] 0) rfl trivial rfl)
  have r22 := reach_tail r21 (Step.commit _ 2#u64 3#u64 rfl rfl (by intro a h; cases h))
  have r23 := reach_tail r22 (rewrite_step (x := 2#u64) (e := 3#u64) rfl rfl (by lock_free))
  have r24 := reach_tail r23 (Step.gcStart _ 5#u64 core.num.U64.MAX false [0] rfl rfl (by
    refine ⟨fun x hx => ?_, Or.inr ⟨rfl, fun x hx => ?_⟩⟩ <;>
    (obtain ⟨hl, hst⟩ := hx
     simp only [Sys.setPc, Sys.modTx, beginTx, Sys.init, Function.update_apply] at hl hst
     split_ifs at hl hst <;> simp_all)))
  have r25 := reach_tail r24 (Step.gcChain _ core.num.U64.MAX core.num.U64.MAX false 0 [] [] _ _ rfl
    (by intro y; refine ⟨?_, ?_⟩ <;>
      (simp only [Sys.setPc, Sys.modTx, beginTx, Sys.init, sampleLwm, Function.update_apply]; split_ifs <;> rfl)) (by
      unfold chainLwm; rw [ite_eq_left_iff.mpr (fun h => absurd rfl h)]
      refine ⟨fun x hx => ?_, Or.inr ⟨rfl, fun x hx => ?_⟩⟩ <;>
      (obtain ⟨hl, hst⟩ := hx
       simp only [Sys.setPc, Sys.modTx, beginTx, Sys.init, sampleLwm, Function.update_apply] at hl hst
       split_ifs at hl hst <;> simp_all)) (gcVC_ex _ _))
  exact ⟨_, (reach_iff _ _).2 r25, _, by show _ ∈ _ ++ _; exact List.mem_append_right _ (List.mem_singleton_self _)⟩

/-- The CAS of `exclusive_tx` when no transaction holds it. -/
theorem exclCas_step {ids : List U64} {s : Sys} {x next : U64} (hx : s.pc x = .idle)
    (ha : (s.tx x).state = .Active) (he : s.excl = mvcc_exclusive.NO_EXCLUSIVE_TX)
    (hxn : x ≠ mvcc_exclusive.NO_EXCLUSIVE_TX) (hn : s.clock.val + 1 = next.val) :
    Step ids s ({ s with clock := next, excl := x }.setPc x (.exclScan ids)) := by
  have h := Step.exclCas (ids := ids) s x next hx ha
    (by rw [he]; unfold mvcc_exclusive.is_holder; rw [decide_eq_false (fun h => hxn h.symm)]) hn
  unfold casExcl at h; rwa [if_pos he] at h

/-- The end of the rewrite of a commit that holds `exclusive_tx` and has
writes: it publishes `e` and releases `exclusive_tx`. -/
theorem rewriteNil_step {ids : List U64} {s : Sys} {x e : U64} (hp : s.pc x = .rewrite [])
    (hst : (s.tx x).state = .Committed e) (hex : s.excl = x) (hws : (s.tx x).ws ≠ [])
    (hlt : ¬ e ≤ s.lastCommitted) :
    Step ids s ({ s with lastCommitted := e, excl := mvcc_exclusive.NO_EXCLUSIVE_TX }.setPc x .finishing) := by
  have h1 : publishTx s x e = { s with lastCommitted := e } := by
    unfold publishTx; rw [if_neg (by tauto)]
  exact tick_step (.rewrite []) hp trivial (by simp [tick, hst, h1, releaseIfHolder_eq, hex, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true])

/-- 1 takes `exclusive_tx`, inserts the key 0, commits and releases
`exclusive_tx`. Then 2 inserts the key 1 and commits. -/
theorem nonvacuous_exclusive_holds : nonvacuous_exclusive := by
  have r1 := reach_tail (ids := [1#u64, 2#u64]) Relation.ReflTransGen.refl
    (Step.begin _ 1#u64 1#u64 (by simp) rfl rfl)
  have r2 := reach_tail r1 (exclCas_step (x := 1#u64) (next := 2#u64) rfl rfl rfl
    (by rw [noExcl_eq]; decide) rfl)
  have r3 := reach_tail r2 (Step.exclScan _ 1#u64 1#u64 [1#u64, 2#u64] false rfl (by simp)
    (by simp [mvcc_exclusive.blocks_acquire]))
  have r4 := reach_tail r3 (Step.exclScan _ 1#u64 2#u64 [2#u64] false rfl (by simp) rfl)
  have r5 := reach_tail r4 (tick_step (x := 1#u64) (.exclScan []) rfl trivial rfl)
  have r6 := reach_tail r5 (Step.insert _ _ 1#u64 0 rfl rfl (by lock_free) (fun _ hv => absurd hv List.not_mem_nil) rfl)
  have r7 := reach_tail r6 (Step.prepare _ _ 1#u64 3#u64 rfl rfl rfl (prepareTx_free (Or.inr rfl) (by decide)))
  have r8 := reach_tail r7 (tick_step (x := 1#u64) .prepared rfl (by lock_free) rfl)
  have r9 := reach_tail r8 (tick_step (x := 1#u64) (.chk [0] 1) rfl trivial rfl)
  have r10 := reach_tail r9 (tick_step (x := 1#u64) (.chkBegin [0] 0) rfl trivial rfl)
  have r11 := reach_tail r10 (tick_step (x := 1#u64) (.chk [0] 0) rfl trivial rfl)
  have r12 := reach_tail r11 (Step.commit _ 1#u64 2#u64 rfl rfl (by intro a h; cases h))
  have r13 := reach_tail r12 (rewrite_step (x := 1#u64) (e := 2#u64) rfl rfl (by lock_free))
  have r14 := reach_tail r13 (rewriteNil_step (x := 1#u64) (e := 2#u64) rfl rfl rfl (by decide) (by decide))
  have r15 := reach_tail r14 (Step.begin _ 2#u64 4#u64 (by simp) rfl rfl)
  have r16 := reach_tail r15 (Step.insert _ _ 2#u64 1 rfl rfl (by lock_free) (fun _ hv => absurd hv List.not_mem_nil) rfl)
  have r17 := reach_tail r16 (Step.prepare _ _ 2#u64 5#u64 rfl rfl rfl (prepareTx_free (Or.inl rfl) (by decide)))
  have r18 := reach_tail r17 (tick_step (x := 2#u64) .prepared rfl (by lock_free) rfl)
  have r19 := reach_tail r18 (tick_step (x := 2#u64) (.chk [1] 1) rfl trivial rfl)
  have r20 := reach_tail r19 (tick_step (x := 2#u64) (.chkBegin [1] 0) rfl trivial rfl)
  have r21 := reach_tail r20 (tick_step (x := 2#u64) (.chk [1] 0) rfl trivial rfl)
  have r22 := reach_tail r21 (Step.commit _ 2#u64 4#u64 rfl rfl (by intro a h; cases h))
  exact ⟨_, (reach_iff _ _).2 r22, rfl, ⟨2#u64, rfl⟩, ⟨4#u64, rfl⟩, by decide⟩

end TursoProtocols.Proofs.MvccSys
