import TursoProtocols.Proofs.Mvcc.DurSteps
import TursoProtocols.Proofs.Mvcc.DurImage
import TursoProtocols.Trusted.MvccDurProps

/-! # The proofs of the properties of the durability model -/

open Aeneas Aeneas.Std Result
open turso_protocols TursoProtocols.MvccDur

namespace TursoProtocols.Proofs.MvccDur

theorem replay_eq (a b : U64) :
    okTrue (mvcc_durability.replay_frame a b) = decide (b.val < a.val) := by
  simp [okTrue, mvcc_durability.replay_frame]

theorem surv_inL {s : Sys} {surv : List Rec} (h : Survivor s surv) : ∀ r ∈ surv, InL s r := by
  intro r hr
  rcases h with ⟨n, -, -, rfl⟩ | ⟨old, ho, n, rfl⟩
  · exact Or.inl (List.mem_of_mem_take hr)
  · exact Or.inr ⟨old, ho, List.mem_of_mem_take hr⟩

/-- A synced or checkpointed record survives a crash. -/
theorem kept {s : Sys} {surv : List Rec} {r : Rec} (C : CInv s) (h : Survivor s surv)
    (hr : r ∈ s.log.take s.durable ∨ r ∈ s.ckpt) : r ∈ s.ckpt ∨ r ∈ surv := by
  rcases hr with hr | hr
  · right
    rcases h with ⟨n, hn, -, rfl⟩ | ⟨old, ho, n, rfl⟩
    · exact List.take_subset_take_left _ hn hr
    · rw [C.oldsDur (List.ne_nil_of_mem ho)] at hr; simp at hr
  · exact Or.inl hr

theorem commit_lock_mutex_holds : TursoProtocols.MvccDurProps.commit_lock_mutex := by
  intro ids W sm pv s x y hr hx hy
  exact cm_holder (cinv_reach hr).cm hx hy

theorem checkpoint_excludes_transactions_holds :
    TursoProtocols.MvccDurProps.checkpoint_excludes_transactions := by
  intro ids W sm pv s x hr hpv hck
  exact (inv_reach hr).excl hpv hck x

theorem synced_not_lost_holds : TursoProtocols.MvccDurProps.synced_not_lost := by
  intro ids W sm pv s surv r hr hs hm
  exact kept (cinv_reach hr) hs hm

theorem commit_survives_holds : TursoProtocols.MvccDurProps.commit_survives := by
  intro ids W pv s surv x e hr hpc hs
  exact kept (cinv_reach hr) hs ((inv_reach hr).sync rfl x e hpc)

theorem recovery_state_holds : TursoProtocols.MvccDurProps.recovery_state := by
  intro ids W sm pv s surv k hr hs
  have I := inv_reach hr
  have hS := surv_inL hs
  have hU : ∀ r1 ∈ s.ckpt ++ surv, ∀ r2 ∈ s.ckpt ++ surv, r1.2 = r2.2 → r1 = r2 := by
    have hrec : ∀ r ∈ s.ckpt ++ surv, tsOf (s.pc r.1) = some r.2 := by
      intro r hr
      rcases List.mem_append.1 hr with hr | hr
      · exact tsOf_of_recOf (I.recs r (Or.inl hr))
      · exact tsOf_of_recOf (I.recs r (Or.inr (hS r hr)))
    intro r1 h1 r2 h2 he
    have hx := I.tsUniq r1.1 r2.1 r1.2 (hrec r1 h1) (he ▸ hrec r2 h2)
    exact Prod.ext hx he
  have hL : ∀ r ∈ surv, r.2.val ≤ s.metaTs.val → r ∈ s.ckpt := fun r hr => I.logMeta r (hS r hr)
  have hF : ∀ r, r ∈ surv.filter (fun r => okTrue (mvcc_durability.replay_frame r.2 s.metaTs)) ↔
      r ∈ surv ∧ s.metaTs.val < r.2.val := by
    intro r; simp [replay_eq]
  unfold recovered
  dsimp only
  cases hi : image W (surv.filter fun r => okTrue (mvcc_durability.replay_frame r.2 s.metaTs)) k with
  | some ev =>
    obtain ⟨e, v⟩ := ev
    obtain ⟨r, hrF, hre, hrv, hmax⟩ := image_some _ _ _ _ _ hi
    have ⟨hrs, hrm⟩ := (hF r).1 hrF
    refine (image_of_top hU ⟨r, List.mem_append_right _ hrs, hre, hrv, ?_⟩).symm
    intro r' hr' hw
    rcases List.mem_append.1 hr' with hr' | hr'
    · have := I.ckptMeta r' hr'; subst hre; omega
    · by_cases hm : s.metaTs.val < r'.2.val
      · exact hmax r' ((hF r').2 ⟨hr', hm⟩) hw
      · subst hre; omega
  | none =>
    have hn := (image_none _ _ _).1 hi
    dsimp only
    cases hc : image W s.ckpt k with
    | none =>
      have hc' := (image_none _ _ _).1 hc
      have : image W (s.ckpt ++ surv) k = none := by
        refine (image_none _ _ _).2 fun r hr => ?_
        rcases List.mem_append.1 hr with hr | hr
        · exact hc' r hr
        · by_cases hm : s.metaTs.val < r.2.val
          · exact hn r ((hF r).2 ⟨hr, hm⟩)
          · exact hc' r (hL r hr (by omega))
      rw [this]
    | some ev =>
      obtain ⟨e, v⟩ := ev
      obtain ⟨r, hrc, hre, hrv, hmax⟩ := image_some _ _ _ _ _ hc
      refine (image_of_top hU ⟨r, List.mem_append_left _ hrc, hre, hrv, ?_⟩).symm
      intro r' hr' hw
      rcases List.mem_append.1 hr' with hr' | hr'
      · exact hmax r' hr' hw
      · by_cases hm : s.metaTs.val < r'.2.val
        · rw [hn r' ((hF r').2 ⟨hr', hm⟩)] at hw; simp at hw
        · exact hmax r' (hL r' hr' (by omega)) hw

theorem read_of {w w' : U64} (h0 : w.val < 2 ^ 32) (h1 : w.val % 2 = 0 ∧ w.val / 2 ≠ 2 ^ 31 - 1)
    (h2 : core.num.U64.wrapping_add w 2#u64 = w') : rw_lock.try_read w = ok (some w') := by
  rw [try_read_eq w h0, if_neg (by omega), h2]

theorem write_of {w : U64} (h : w = 0#u64) : rw_lock.try_write w = ok (some 1#u64) := by
  subst h
  rw [try_write_eq 0#u64 0 0 rfl (by norm_num) (by norm_num)]
  simp

theorem unlockW_of {w w' : U64} (h1 : w.val % 2 = 1) (h2 : w &&& ~~~1#u64 = w') :
    rw_lock.unlock w = ok w' := by
  rw [unlock_eq, if_pos h1, h2]

theorem unlockR_of {w w' : U64} (h1 : w.val % 2 = 0) (h2 : core.num.U64.wrapping_sub w 2#u64 = w') :
    rw_lock.unlock w = ok w' := by
  rw [unlock_eq, if_neg (by omega), h2]

theorem max_val : core.num.U64.MAX.val = U64.max := by
  simp [core.num.U64.MAX, U64.rMax, U64.max_eq]

theorem snap_max {lc : U64} (hl : lc.val < U64.max - 1) :
    mvcc_durability.checkpoint_snapshot_ts lc core.num.U64.MAX = ok lc := by
  unfold mvcc_durability.checkpoint_snapshot_ts
  have hb : (core.num.U64.saturating_sub core.num.U64.MAX 1#u64).val = U64.max - 1 := by
    have hf := max_val
    rw [U64.max_eq] at hf ⊢
    simp only [core.num.U64.saturating_sub, UScalar.saturating_sub]
    show (BitVec.ofNat _ (max 0 (core.num.U64.MAX.val - 1))).toNat = _
    rw [BitVec.toNat_ofNat, hf]
    simp
  simp only [lift, bind_ok]
  have hlt : lc.val < (core.num.U64.saturating_sub core.num.U64.MAX 1#u64).val := by omega
  rw [if_pos (show lc < core.num.U64.saturating_sub core.num.U64.MAX 1#u64 from hlt)]

theorem nonvacuous_locks_holds : TursoProtocols.MvccDurProps.nonvacuous_locks := by
  have r1 := (Relation.ReflTransGen.refl : Reach [1#u64, 2#u64] (fun _ _ => some 0) false false Sys.init).tail
    (Step.beginExcl _ 1#u64 1#u64 2#u64 1#u64 (by simp) rfl rfl
      (fun _ => read_of (by decide) (by decide) (by decide)) (fun h => absurd h (by decide)) (write_of (by decide)))
  have r2 := r1.tail (Step.begin _ 2#u64 2#u64 4#u64 (by simp) rfl rfl
    (fun _ => read_of (by decide) (by decide) (by decide)) (fun h => absurd h (by decide)))
  exact ⟨_, r2, rfl, rfl⟩

theorem nonvacuous_recovery_holds : TursoProtocols.MvccDurProps.nonvacuous_recovery := by
  have r1 := (Relation.ReflTransGen.refl : Reach [1#u64, 2#u64] (fun _ _ => some 0) true false Sys.init).tail
    (Step.begin _ 1#u64 1#u64 2#u64 (by simp) rfl rfl
      (fun _ => read_of (by decide) (by decide) (by decide)) (fun h => absurd h (by decide)))
  have r2 := r1.tail (Step.prepare _ 1#u64 2#u64 false rfl rfl)
  have r3 := r2.tail (Step.lock _ 1#u64 1#u64 1#u64 rfl (write_of (by decide)))
  have r4 := r3.tail (Step.append _ 1#u64 1#u64 rfl)
  have r5 := r4.tail (Step.sync _)
  have r6 := r5.tail (Step.unlock _ 1#u64 1#u64 0#u64 rfl (fun _ => by decide)
    (unlockW_of (by decide) (by decide)))
  have r7 := r6.tail (Step.commit _ 1#u64 1#u64 rfl)
  have r8 := r7.tail (Step.finish _ 1#u64 1#u64 0#u64 rfl
    (fun _ => unlockR_of (by decide) (by decide)) (fun h => absurd h (by decide)))
  have r9 := r8.tail (Step.ckStart _ true core.num.U64.MAX 1#u64 1#u64 rfl (fun _ => write_of (by decide)) (fun h => absurd h (by decide))
    ⟨(by
      intro x hx e he
      simp only [List.mem_cons, List.not_mem_nil, or_false] at hx
      rcases hx with rfl | rfl <;>
        exact absurd (he.symm.trans (show _ = none from rfl)) (Option.some_ne_none e)),
     Or.inl max_val⟩
    (snap_max (by rw [U64.max_eq]; decide)))
  have r10 := r9.tail (Step.ckWrite _ true 1#u64 rfl)
  have r11 := r10.tail (Step.ckTrunc _ true true rfl rfl)
  have r12 := r11.tail (Step.ckEnd _ 0#u64 rfl (fun _ => unlockW_of (by decide) (by decide)) (fun h => absurd h (by decide)))
  have r13 := r12.tail (Step.begin _ 2#u64 3#u64 2#u64 (by simp) rfl rfl
    (fun _ => read_of (by decide) (by decide) (by decide)) (fun h => absurd h (by decide)))
  have r14 := r13.tail (Step.prepare _ 2#u64 4#u64 false rfl rfl)
  have r15 := r14.tail (Step.lock _ 2#u64 3#u64 1#u64 rfl (write_of (by decide)))
  have r16 := r15.tail (Step.append _ 2#u64 3#u64 rfl)
  have r17 := r16.tail (Step.sync _)
  refine ⟨_, [(2#u64, 3#u64)], r17, Or.inl ⟨1, by decide, by decide, rfl⟩, ⟨1#u64, by decide⟩,
    ⟨3#u64, by simp⟩, 0, 0, ?_⟩
  unfold recovered
  rfl

theorem nonvacuous_passive_holds : TursoProtocols.MvccDurProps.nonvacuous_passive := by
  have r1 := (Relation.ReflTransGen.refl : Reach [1#u64, 2#u64] (fun _ _ => some 0) true true Sys.init).tail
    (Step.begin _ 1#u64 1#u64 0#u64 (by simp) rfl rfl (fun h => absurd h (by decide)) (fun _ => rfl))
  have r2 := r1.tail (Step.prepare _ 1#u64 2#u64 false rfl rfl)
  have r3 := r2.tail (Step.lock _ 1#u64 1#u64 1#u64 rfl (write_of (by decide)))
  have r4 := r3.tail (Step.append _ 1#u64 1#u64 rfl)
  have r5 := r4.tail (Step.sync _)
  have r6 := r5.tail (Step.unlock _ 1#u64 1#u64 0#u64 rfl (fun _ => by decide)
    (unlockW_of (by decide) (by decide)))
  have r7 := r6.tail (Step.commit _ 1#u64 1#u64 rfl)
  have r8 := r7.tail (Step.finish _ 1#u64 1#u64 0#u64 rfl (fun h => absurd h (by decide)) (fun _ => rfl))
  have r9 := r8.tail (Step.begin _ 2#u64 3#u64 0#u64 (by simp) rfl rfl (fun h => absurd h (by decide)) (fun _ => rfl))
  have r10 := r9.tail (Step.ckStart _ false core.num.U64.MAX 1#u64 0#u64 rfl (fun h => absurd h (by decide)) (fun _ => rfl)
    ⟨(by
      intro x hx e he
      simp only [List.mem_cons, List.not_mem_nil, or_false] at hx
      rcases hx with rfl | rfl <;>
        exact absurd (he.symm.trans (show _ = none from rfl)) (Option.some_ne_none e)),
     Or.inl max_val⟩
    (snap_max (by rw [U64.max_eq]; decide)))
  have r11 := r10.tail (Step.ckWrite _ false 1#u64 rfl)
  exact ⟨_, r11, nofun, rfl, ⟨1#u64, by decide⟩⟩

end TursoProtocols.Proofs.MvccDur
