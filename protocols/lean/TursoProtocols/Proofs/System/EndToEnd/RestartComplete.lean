import TursoProtocols.Trusted.Props
import TursoProtocols.Proofs.System.EndToEnd.Readers

/-! # Only a restart makes the max frame or the backfill count smaller -/

open Aeneas Aeneas.Std Result ControlFlow
open turso_protocols turso_protocols.wal_commit

namespace TursoProtocols.System.EndToEnd

set_option maxHeartbeats 400000
open TursoProtocols.System TursoProtocols.System.Durability

/-- `k'` has the max frame, the backfill count, the frame cache and the writer of `k`. -/
def CkFr (k k' : CkSh) : Prop := k'.maxFrame = k.maxFrame ∧ k'.nbackfill = k.nbackfill ∧
  k'.cache = k.cache ∧ k'.cacheHw = k.cacheHw ∧ k'.writer = k.writer

/-- `r` gives `P v` when it gives `ok v`. -/
def PC {α : Type} (r : Result α) (P : α → Prop) : Prop := ∀ v, r = ok v → P v

theorem PC.bind {α β : Type} {x : Result α} {f : α → Result β} {P : β → Prop}
    (h : ∀ a, x = ok a → PC (f a) P) : PC (Std.bind x f) P := by
  intro v hv
  obtain ⟨a, ha, hf⟩ := (TursoProtocols.Proofs.bind_eq_ok _ _ _).1 hv
  exact h a ha v hf

theorem PC.ret {α : Type} {v : α} {P : α → Prop} (h : P v) : PC (ok v) P := by
  intro w hw; simp at hw; subst hw; exact h

theorem PC.fail' {α : Type} {e} {P : α → Prop} : PC (fail e) P := by
  intro w hw; simp at hw

theorem PC.bind_iff {α β : Type} {x : Result α} {f : α → Result β} {P : β → Prop} :
    PC (Std.bind x f) P ↔ ∀ a, x = ok a → PC (f a) P :=
  ⟨fun h a ha v hv => h v (by rw [ha]; simpa using hv), PC.bind⟩

theorem PC.ret_iff {α : Type} {v : α} {P : α → Prop} : PC (ok v) P ↔ P v :=
  ⟨fun h => h v rfl, PC.ret⟩

theorem PC.fail_iff {α : Type} {e} {P : α → Prop} : PC (fail e) P ↔ True :=
  ⟨fun _ => trivial, fun _ => PC.fail'⟩

theorem PC.ite_iff {α : Type} {c : Prop} [Decidable c] {a b : Result α} {P : α → Prop} :
    PC (if c then a else b) P ↔ (c → PC a P) ∧ (¬c → PC b P) := by
  by_cases h : c <;> simp [h]

theorem ite_bind' {α β : Type} {c : Prop} [Decidable c] {a b : Result α} {f : α → Result β} :
    Std.bind (if c then a else b) f = if c then Std.bind a f else Std.bind b f := by
  split <;> rfl

attribute [local simp] ite_bind' PC.bind_iff PC.ret_iff PC.fail_iff PC.ite_iff

theorem read_slots_val : wal_read.READ_SLOTS.val = 5 := by unfold wal_read.READ_SLOTS; rfl

theorem add1_meas {i : Usize} {n : Nat} (h : i.val < n) :
    (∀ a : Usize, i + 1#usize = ok a → n - a.val < n - i.val) = True := by
  simp only [eq_iff_iff, iff_true]
  intro a ha
  have := CkLoops.usize_add_ok_val ha
  simp at this; omega

/-- Closes the measure goals that `simp` leaves after a loop body. -/
macro "fin" : tactic => `(tactic| (
  repeat' (first | (refine ⟨?_, ?_⟩) | intro _)
  all_goals (try (rename_i ha; have := CkLoops.usize_add_ok_val ha; simp [read_slots_val] at *; omega))))

/-- Partial correctness of a loop with a measure that each continue makes smaller. -/
theorem loop_pc {α β : Type} (body : α → Result (ControlFlow α β)) (μ : α → Nat) (I : α → Prop)
    (Q : β → Prop)
    (hb : ∀ x, I x → PC (body x) fun r =>
      match r with | .done y => Q y | .cont x' => I x' ∧ μ x' < μ x) :
    ∀ x, I x → ∀ y, loop body x = ok y → Q y := by
  intro x
  induction hm : μ x using Nat.strong_induction_on generalizing x with
  | _ n ih =>
    intro hx y hy
    rw [loop] at hy
    obtain ⟨r, hr, hy⟩ := (TursoProtocols.Proofs.bind_eq_ok _ _ _).1 hy
    have h := hb x hx r hr
    cases r with
    | done z => simp at hy; subst hy; exact h
    | cont x' => exact ih (μ x') (hm ▸ h.2) x' rfl h.1 y hy

theorem msf_loop_fr (k : CkSh) : ∀ x, CkFr k x.1 → ∀ y,
    loop (fun (x : CkSh × Std.U64 × Std.Usize) => match x with
      | (sh1, ms, idx1) => wal_checkpoint.max_safe_frame_loop.body ckSlotsInst sh1 ms idx1) x = ok y →
    CkFr k y.1 := by
  refine loop_pc _ (fun x : CkSh × Std.U64 × Std.Usize => 5 - x.2.2.val)
    (fun x : CkSh × Std.U64 × Std.Usize => CkFr k x.1) (fun y : CkSh × Std.U64 => CkFr k y.1) ?_
  rintro ⟨sh1, ms, idx1⟩ hI
  simp only [CkFr] at hI
  simp [wal_checkpoint.max_safe_frame_loop.body, ckSlotsInst, slotsInst, lift, CkFr, hI, read_slots_val]
  fin

theorem msf_fr {sh sh' : CkSh} {m r : Std.U64}
    (h : wal_checkpoint.max_safe_frame ckSlotsInst sh m = ok (r, sh')) : CkFr sh sh' := by
  suffices key : PC (wal_checkpoint.max_safe_frame ckSlotsInst sh m) fun x => CkFr sh x.2 from key _ h
  simp only [wal_checkpoint.max_safe_frame, wal_checkpoint.max_safe_frame_loop, lift, massert]
  simp only [PC.bind_iff, bind_ok]
  rintro _ _ ⟨sh1, ms⟩ hx
  have := msf_loop_fr sh (sh, m, 1#usize) ⟨rfl, rfl, rfl, rfl, rfl⟩ _ hx
  simpa [ckSlotsInst] using this

theorem l00_fr {sh sh' : CkSh} {idx held : Usize}
    (h : wal_checkpoint.lock_restart_loop0_loop0 ckSlotsInst sh idx held = ok sh') : CkFr sh sh' := by
  unfold wal_checkpoint.lock_restart_loop0_loop0 at h
  refine loop_pc _ (fun x : CkSh × Std.Usize => idx.val - x.2.val)
    (fun x : CkSh × Std.Usize => CkFr sh x.1) (fun y : CkSh => CkFr sh y) ?_ (sh, held) ⟨rfl, rfl, rfl, rfl, rfl⟩ sh' h
  rintro ⟨sh1, h1⟩ hI
  simp only [CkFr] at hI
  simp [wal_checkpoint.lock_restart_loop0_loop0.body, ckSlotsInst, slotsInst, CkFr, hI]
  fin

theorem lr_fr {sh sh' : CkSh} {b : Bool}
    (h : wal_checkpoint.lock_restart ckSlotsInst sh = ok (b, sh')) : CkFr sh sh' := by
  simp only [wal_checkpoint.lock_restart, wal_checkpoint.lock_restart_loop0, ckSlotsInst, bind_ok] at h
  refine loop_pc _ (fun x : CkSh × Std.Usize => 5 - x.2.val)
    (fun x : CkSh × Std.Usize => CkFr sh x.1) (fun y : Bool × CkSh => CkFr sh y.2) ?_ (sh, 1#usize)
    ⟨rfl, rfl, rfl, rfl, rfl⟩ (b, sh') h
  rintro ⟨sh1, h1⟩ hI
  simp only [CkFr] at hI
  simp [wal_checkpoint.lock_restart_loop0.body, slotsInst, CkFr, hI, read_slots_val]
  fin
  all_goals
    have h' := l00_fr ‹wal_checkpoint.lock_restart_loop0_loop0 _ _ _ _ = ok _›
    simp only [CkFr] at h'; simp only [h', hI]

/-- Unfolds one step of the WAL checkpoint core. -/
macro "wsimp" : tactic => `(tactic| simp [wal_checkpoint.WalCkptCore.step_once, wal_checkpoint.WalCkptCore.start,
      wal_checkpoint.WalCkptCore.determine_result, wal_checkpoint.WalCkptCore.finalize,
      wal_checkpoint.WalCkptCore.fail_with, wal_checkpoint.WalCkptCore.emit,
      wal_checkpoint.WalCkptCore.finish, wal_checkpoint.WalCkptCore.take_result,
      restarts_log_eq, requires_all_eq, walCkInst, releaseGuard, unlockRestart, massert, CkFr,
      core.option.Option.expect])

/-- Closes the goals that `wsimp` leaves. -/
macro "wfin" : tactic => `(tactic| (
  all_goals (repeat' (first | (refine ⟨?_, ?_⟩) | intro _))
  all_goals first
    | done
    | (have h' := msf_fr ‹wal_checkpoint.max_safe_frame _ _ _ = ok _›
       simp only [CkFr] at h'; simp_all)
    | (have h' := lr_fr ‹wal_checkpoint.lock_restart _ _ = ok _›
       simp only [CkFr] at h'; simp_all)
    | simp_all))

set_option maxHeartbeats 1600000 in
theorem wck_once_fr (c : wal_checkpoint.WalCkptCore) (k : CkSh) :
    PC (wal_checkpoint.WalCkptCore.step_once walCkInst c k) fun x => CkFr k x.2.2 := by
  rcases c with ⟨ph, ⟨m, so, hl⟩, mn, mx, wm, gh, res⟩
  cases ph
  case Start | DetermineResult | Finalize =>
    cases m <;> (try (rename_i o; cases o)) <;> wsimp <;> wfin
  all_goals (rcases res with _ | (_ | n | _) <;> wsimp)

/-- `k'` has a max frame and a backfill count that are not smaller than those of `k`. -/
def CkUp (k k' : CkSh) : Prop := k.maxFrame.val ≤ k'.maxFrame.val ∧ k.nbackfill ≤ k'.nbackfill

theorem pck_once_up (c : wal_checkpoint.PagerCkptCore) (k : CkSh)
    (hn : ¬(c.wal.restart_held = true ∧ (c.phase = wal_checkpoint.PagerCkptPhase.TruncateWal ∨ c.phase = wal_checkpoint.PagerCkptPhase.Finalize))) :
    PC (wal_checkpoint.PagerCkptCore.step_once pagerCkInst c k) fun x => CkUp k x.2.2 := by
  rcases c with ⟨ph, cfg, w, res⟩
  rcases res with _ | (_ | _) <;> cases ph <;>
    simp_all [wal_checkpoint.PagerCkptCore.step_once, wal_checkpoint.PagerCkptCore.take_result,
      wal_checkpoint.PagerCkptCore.emit, wal_checkpoint.PagerCkptCore.fail_with,
      wal_checkpoint.PagerCkptCore.finish_restart, wal_checkpoint.PagerCkptCore.after_publish,
      is_truncate_eq, restarts_log_eq, pagerCkInst, releaseGuard, unlockRestart, massert, CkUp, core.option.Option.expect]
  all_goals
    refine ⟨fun b hb => ?_, fun b hb => ?_⟩ <;> obtain ⟨h1, h2⟩ := lr_fr hb <;> simp [h1, h2]

/-- `s'` has a max frame and a backfill count that are not smaller than those of `s`. -/
def Up (s s' : Sys) : Prop := s.maxFrame.val ≤ s'.maxFrame.val ∧ s.nbackfill ≤ s'.nbackfill

theorem wck_up (s : Sys) (i c ret) : Up s (wckStep gateOpts s i c ret).2 := by
  unfold wckStep
  split
  all_goals first
    | (rename_i h
       have hk := wck_once_fr _ _ _ (Result.match.isOk.1 h)
       simp only [CkFr, Sys.ck] at hk
       simp only [wckEffect, ckptEnd, gateOpts, Bool.false_and, Bool.false_eq_true, ite_false]
       repeat' split
       all_goals first
         | (rename_i h2; unfold submitSync at h2; split at h2 <;> cases h2
            simp [Up, Sys.setCk, Sys.updConn, hk])
         | simp [Up, Sys.setCk, Sys.updConn, hk])
    | exact ⟨Nat.le_refl _, Nat.le_refl _⟩

theorem pck_up (s : Sys) (i c ret) (hj : (s.conn i).job = .pck c ret) :
    ∀ x ∈ pckStep s i c ret, Up s x.2 ∨ RestartStep s x.2 := by
  intro x hx
  by_cases hn : c.wal.restart_held = true ∧
      (c.phase = wal_checkpoint.PagerCkptPhase.TruncateWal ∨ c.phase = wal_checkpoint.PagerCkptPhase.Finalize)
  · exact .inr ⟨i, c, ret, x.1, hj, hn.1, hn.2, hx⟩
  refine .inl ?_
  have hk : ∀ {o c' k}, wal_checkpoint.PagerCkptCore.step_once pagerCkInst c s.ck = ok (o, c', k) →
      s.maxFrame.val ≤ k.maxFrame.val ∧ s.nbackfill ≤ k.nbackfill := fun h => pck_once_up c s.ck hn _ h
  unfold pckStep at hx
  split at hx
  · rename_i h; have := hk (Result.match.isOk.1 h)
    simp at hx; subst hx; simpa [Up, Sys.setCk, Sys.updConn] using this
  · rename_i h; have := hk (Result.match.isOk.1 h)
    simp only [List.mem_append, List.mem_singleton] at hx
    rcases hx with hx | hx
    · subst hx; simpa [Up, Sys.setCk, Sys.updConn] using this
    · split at hx
      · simp at hx; obtain ⟨_, _, rfl⟩ := hx; simpa [Up, Sys.setCk, Sys.updConn, syncDbFail] using this
      · simp at hx
  all_goals first
    | (rename_i h; have := hk (Result.match.isOk.1 h)
       cases hsf : s.syncFailed <;> simp [hsf] at hx <;>
       (first | subst hx | rcases hx with rfl | ⟨-, rfl | rfl⟩) <;>
       simpa [Up, Sys.setCk, Sys.updConn, ckptEnd, releaseGuard, unlockRestart] using this)
    | (simp at hx; subst hx; exact ⟨Nat.le_refl _, Nat.le_refl _⟩)

section NbFrame
attribute [local simp] CommitCore.step_once CommitCore.emit CommitCore.take_result
  CommitCore.after_sync CommitCore.after_header CommitCore.sync_error CommitCore.committed_range
  CommitCore.complete core.option.Option.expect core.option.Option.take
  core.option.Option.is_some core.option.Option.is_none System.inst lift bind_tc_eq
  Sys.updConn

theorem step_once_nb {c : CommitCore} {s : Sys} {o c' s'}
    (h : CommitCore.step_once System.inst c s = ok (o, c', s')) : s'.nbackfill = s.nbackfill := by
  rcases c with ⟨ph, cfg, _ | rng, pg, res⟩ <;>
    cases ph <;> rcases res with _ | (_ | d | n | e) <;> crunch h <;> simp_all
end NbFrame

theorem foldl_inv {α β : Type} (P : β → Prop) (f : β → α → β) (hf : ∀ b a, P b → P (f b a)) :
    ∀ (l : List α) (b : β), P b → P (l.foldl f b) := by
  intro l
  induction l with
  | nil => intro b h; exact h
  | cons a l ih => intro b h; exact ih _ (hf b a h)

theorem wf_frame_eq (s : Sys) (first pages v commit) :
    (writeFrames s first pages v commit).maxFrame = s.maxFrame ∧
    (writeFrames s first pages v commit).nbackfill = s.nbackfill := by
  unfold writeFrames
  exact foldl_inv (fun t : Sys => t.maxFrame = s.maxFrame ∧ t.nbackfill = s.nbackfill) _
    (fun b a h => by simpa using h) _ _ ⟨rfl, rfl⟩

theorem effect_eq (s : Sys) (i tx sp c e) :
    (effect s i tx sp c e).maxFrame = s.maxFrame ∧ (effect s i tx sp c e).nbackfill = s.nbackfill := by
  unfold effect
  cases e with
  | WriteFrames r _ =>
    have := wf_frame_eq s r.first.bv.toNat (if sp then (if (s.conn i).svp.isSome then tx.undone else tx.spill) else tx.pages) tx.id (!sp)
    dsimp only
    split <;> simp_all [Sys.updConn]
  | SyncWal =>
    dsimp only
    split
    · simp [Sys.updConn]
    · rename_i h; unfold submitSync at h; split at h <;> cases h; simp [Sys.updConn]
  | Checkpoint => simp [ckptStart, Sys.updConn]
  | _ => simp [Sys.updConn]

theorem coreStep_nb (s : Sys) (i tx sp c) : (coreStep gateOpts s i tx sp c).2.nbackfill = s.nbackfill := by
  unfold coreStep
  split
  · rename_i h; have := step_once_nb (Result.match.isOk.1 h); simpa [Sys.updConn] using this
  · rename_i h; have := step_once_nb (Result.match.isOk.1 h)
    rw [(effect_eq _ _ _ _ _ _).2]; simpa using this
  · rename_i h; have := step_once_nb (Result.match.isOk.1 h)
    (repeat' split) <;> (try rw [rollbackTx_eq]) <;> simpa [Sys.updConn, rollbackSavepoint_nbackfill] using this
  · rename_i h; have := step_once_nb (Result.match.isOk.1 h); (try rw [rollbackTx_eq]); simpa [Sys.updConn] using this
  · rfl

theorem flat_prefix_le {P P' : List Tx} (h : P <+: P') : (flat P).length ≤ (flat P').length := by
  obtain ⟨t, rfl⟩ := h
  simp [flat]

theorem succs_up {sc z} {s : Sys} {B g P} (hgd : GoodScripts sc) (hG : G sc z s B g P) :
    ∀ x ∈ succs gateOpts s, Up s x.2 ∨ RestartStep s x.2 := by
  intro x hx
  unfold succs at hx
  simp only [List.mem_append, List.mem_flatMap, List.mem_range] at hx
  rcases hx with (⟨i, hi, hx⟩ | ⟨j, hj, hx⟩) | hx
  rotate_right
  · left
    simp only [rdrSuccs, List.mem_flatMap, List.mem_range] at hx
    obtain ⟨r, hr, hx⟩ := hx
    split at hx
    · split at hx
      · simp at hx
      · rw [List.mem_singleton] at hx; subst hx; simp [Up, rloadStep, Sys.updRdr]
    · rw [List.mem_singleton] at hx; subst hx
      unfold rbeginStep
      dsimp only
      split
      all_goals first
        | (rename_i h
           have hk := CkLoops.claim_read_slot_spec _ _ _ _ _ _ hG.guard.len.1 hG.guard.len.2
             (Result.match.isOk.1 h)
           simp [Up, Sys.setCk, Sys.updRdr, hk.1, hk.2.1, Sys.ck])
        | exact ⟨Nat.le_refl _, Nat.le_refl _⟩
    · rw [List.mem_singleton] at hx; subst hx; simp [Up, rendStep, Sys.updRdr]
  swap
  · left
    generalize hop : s.ops.getD j ⟨0, 0, none⟩ = op at hx
    simp only [gateOpts] at hx
    split at hx
    · rcases List.mem_append.1 hx with hx | hx
      · split at hx
        · simp at hx; subst hx; simp [Up]
        · simp at hx
      · repeat' split at hx
        all_goals first
          | (simp at hx; done)
          | (simp only [List.mem_singleton] at hx; subst hx; dsimp only
             simp [Up, Sys.updConn])
    · rw [List.mem_singleton] at hx; subst hx; dsimp only
      repeat' split
      all_goals simp [Up, Sys.updConn, apply_ite Sys.maxFrame, apply_ite Sys.nbackfill]
  rcases hjob : (s.conn i).job with _ | ⟨tx, sp, c, _ | _⟩ | ⟨c, _ | _, ret⟩ | ⟨c, ret⟩ <;>
    simp only [hjob] at hx
  · left
    rcases List.mem_append.1 hx with hx | hx
    · rcases hscr : (s.conn i).script with _ | ⟨tx, rest⟩ <;> rw [hscr] at hx
      · simp at hx
      · cases hwn : s.writer <;> cases hck : s.ckW <;> simp [hwn, hck] at hx
        subst hx; simp [Up, beginTx, Sys.updConn]
    · by_cases hc : s.ckpts > 0
      · simp only [hc, ite_true] at hx
        obtain ⟨m, hm, rfl⟩ := List.mem_map.1 hx
        simp [Up, ckptStart, Sys.updConn]
      · simp [hc] at hx
  · left
    rw [List.mem_singleton] at hx
    subst hx
    refine ⟨?_, (coreStep_nb s i tx sp c).ge⟩
    by_cases hw : s.writer = some i
    · obtain ⟨P', hp, h⟩ := G_wcore hgd hG hw hjob
      have := flat_prefix_le hp
      rw [hG.lenP, h.lenP] at this
      exact this
    · have h := G_ncore hG hi hw hjob
      exact (hG.lenP.symm.trans h.lenP).le
  · simp at hx
  · left; rw [List.mem_singleton] at hx; subst hx; exact wck_up s i c ret
  · simp at hx
  · exact pck_up s i c ret hjob x hx

theorem restart_complete_holds : TursoProtocols.Props.RestartComplete := by
  intro sc pages errs ckpts reads s s' hgd h hst hlt
  obtain ⟨B, g, P, hG⟩ := G_reach (step_keeps hgd) h
  obtain ⟨l, hx⟩ := hst
  rcases succs_up hgd hG (l, s') hx with hu | hr
  · exfalso; simp only [Up] at hu; omega
  · exact hr


end TursoProtocols.System.EndToEnd
