import TursoProtocols.Proofs.System.EndToEnd.NoPanic

/-! # The steps that give `ok`

Each core step in a state of `G` gives `ok`, when the extra facts that these
lemmas take as premises hold. -/

open Aeneas Aeneas.Std Result
open turso_protocols turso_protocols.wal_commit

namespace TursoProtocols.System.EndToEnd
open TursoProtocols.System TursoProtocols.System.Durability TursoProtocols.System.CkLoops
open turso_protocols.wal_checkpoint (WalCkptCore PagerCkptCore)

/-! ## The max frame fits in a `u32` -/

theorem length_segs (t : Tx) : (segs t).length = t.pages.length + t.spill.length := by
  simp [segs, segS, segC, seg]; omega

theorem length_flat (P : List Tx) :
    (flat P).length = (P.map fun t => t.pages.length + t.spill.length).sum := by
  induction P with
  | nil => rfl
  | cons t P ih => simp [flat, List.flatMap_cons, length_segs] at ih ⊢

/-- When `written` has no duplicates, the published transactions are different
transactions of the scripts, so the max frame is at most the size of all scripts. -/
theorem mf_lt {sc z} {s : Sys} {B g P} (hG : G sc z s B g P) (hgd : GoodScripts sc)
    (hb : ((sc.flatMap id).map fun t => t.pages.length + t.spill.length).sum < 2 ^ 32)
    (hnd : s.written.Nodup) : mf s < 2 ^ 32 := by
  have hids : (ids (B ++ P)).Nodup := hnd.sublist hG.wr.sublist
  have hP : P.Nodup := by
    have : (ids P).Nodup := by simp only [ids, List.map_append] at hids; exact (List.nodup_append.1 hids).2.1
    exact List.Nodup.of_map _ this
  have hsub : P ⊆ sc.flatMap id := fun t ht => by
    obtain ⟨l, hl, htl⟩ := hG.pin t (List.mem_append_right _ ht)
    exact List.mem_flatMap.2 ⟨l, hl, htl⟩
  obtain ⟨l, hpl, hsl⟩ := List.Nodup.subperm hP hsub
  have h1 := (hpl.map (fun t : Tx => t.pages.length + t.spill.length)).sum_eq
  have h2 := (hsl.map (fun t : Tx => t.pages.length + t.spill.length)).sum_le_sum
    (fun _ _ => Nat.zero_le _)
  rw [← hG.lenP, length_flat]
  omega

/-! ## The commit cores -/

attribute [local simp] CommitCore.step_once CommitCore.emit CommitCore.take_result
  CommitCore.after_sync CommitCore.after_header CommitCore.sync_error CommitCore.committed_range
  CommitCore.complete core.option.Option.expect core.option.Option.take
  core.option.Option.is_some core.option.Option.is_none System.inst lift bind_tc_eq

theorem u64_add_ok (x y : U64) (h : x.val + y.val < 2 ^ 64) : ∃ z, x + y = ok z := by
  have hs := U64.add_spec (x := x) (y := y) (by scalar_tac)
  generalize x + y = m at hs ⊢
  cases m with
  | ret r => exact ⟨r, rfl⟩
  | vis i k => simp at hs
  | div => simp_all

theorem so_rr_ok (cfg : CommitCfg) (d : DbSize) (p pg : U32) (sh : Sys)
    (h : (sh.conn sh.cur).localMax.val < 2 ^ 34) :
    ∃ v, CommitCore.step_once inst ⟨.ReserveRange d p, cfg, none, pg, none⟩ sh = ok v := by
  rcases so_rr cfg d p pg sh with ⟨r, -, -, he⟩ | hn
  · exact ⟨_, he⟩
  exfalso
  obtain ⟨a, ha⟩ := u64_add_ok (sh.conn sh.cur).localMax 1#u64 (by simp; omega)
  obtain ⟨b, hb⟩ := u64_add_ok (sh.conn sh.cur).localMax (core.convert.num.FromU64U32.from p)
    (by rw [core.convert.num.FromU64U32.from_val_eq]; have := p.hBounds; simp at this ⊢; omega)
  exact hn _ (by simp [ha, hb]; rfl)

theorem Run.bnd {s : Sys} {i tx Q L X0} (h : Run s i tx Q L X0)
    (ht : tx.spill.length < 2 ^ 32 ∧ tx.undone.length < 2 ^ 32) :
    Q.length < 2 ^ 32 ∧ L ≤ mf s + tx.spill.length := by
  rcases h with ⟨-, rfl, rfl, -⟩ | ⟨-, -, -, rfl, -, rfl, -, -⟩
  · exact ⟨ht.1, Nat.le_add_right _ _⟩
  · exact ⟨ht.2, le_refl _⟩

/-- The core of the writer gives `ok`. -/
theorem wst_ok {s : Sys} {B g P} {i tx sp c} (hst : WSt s B g P i tx sp c false)
    (htx : tx.pages ≠ [] ∧ tx.spill.length < 2 ^ 32 ∧ tx.pages.length < 2 ^ 32 ∧ tx.undone.length < 2 ^ 32)
    (hmf : mf s < 2 ^ 32) :
    ∃ v, CommitCore.step_once inst c { s with cur := i } = ok v := by
  cases hst
  case s2 h1 h2 h3 h4 =>
    exact ⟨_, so_s2 _ _ (u32_ne0 (fun e => h1 (List.length_eq_zero_iff.1 e)) (h4.bnd ⟨htx.2.1, htx.2.2.2⟩).1)⟩
  case c4 h1 h2 h3 =>
    exact ⟨_, so_c4 _ _ (u32_ne0 (fun e => htx.1 (List.length_eq_zero_iff.1 e)) htx.2.2.1)⟩
  case s4 h1 h2 h3 h4 =>
    have := (h4.bnd ⟨htx.2.1, htx.2.2.2⟩).2
    exact so_rr_ok _ _ _ _ _ (by show lmx s i < _; omega)
  case c5 h1 h2 h3 => exact so_rr_ok _ _ _ _ _ (by show lmx s i < _; omega)
  case c7 => cases s.syncFailed <;> simp [commitCfg]
  all_goals simp [commitCfg, appendCfg]

/-- A core that released the write lock gives `ok`, when a core at
`AwaitCheckpoint` holds the result of its checkpoint. -/
theorem post_ok {s : Sys} {i : Nat} {c : CommitCore} (hp : Post c)
    (hd2 : c.phase = .AwaitCheckpoint → c.result = some .Ok ∨ ∃ e, c.result = some (.Err e)) :
    ∃ v, CommitCore.step_once inst c { s with cur := i } = ok v := by
  cases hp with
  | d1 rg pg => simp [commitCfg]; split <;> simp
  | d2 rg pg r =>
    rcases hd2 rfl with h | ⟨e, h⟩ <;> simp only at h <;> subst h <;> simp
  | d3 rg pg o r => simp

/-! ## The checkpoint cores -/

/-- The pager checkpoint core gives `ok`, when each phase that takes a result
holds one, and the proof does not publish more than the WAL max frame. -/
theorem pck_ok (s : Sys) (c : PagerCkptCore) (hD : c.phase ≠ .Done) (hF : c.phase ≠ .Failed)
    (hres : c.phase = .AwaitTruncateDb ∨ c.phase = .AwaitSyncDb ∨ c.phase = .AwaitProof ∨
      c.phase = .AwaitTruncateWal → c.result = some .Ok ∨ c.result = some .Err)
    (htot : c.phase = .AwaitProof → c.wal.total.val ≤ c.wal.wal_max.val)
    (hmx : c.phase = .AwaitProof → c.wal.total.val ≤ s.maxFrame.val)
    (hnb : c.phase = .AwaitProof → s.nbackfill ≤ c.wal.total.val)
    (hL : ∃ r, wal_checkpoint.lock_restart ckSlotsInst s.ck = ok r) :
    ∃ v, PagerCkptCore.step_once pagerCkInst c s.ck = ok v := by
  rcases c with ⟨ph, cfg, w, res⟩
  by_cases hph : ph = .LockRestart
  · subst hph
    obtain ⟨⟨bL, shL⟩, hL⟩ := hL
    simp only [PagerCkptCore.step_once, pagerCkInst, hL]
    cases bL <;> simp [PagerCkptCore.fail_with, is_truncate_eq]
    all_goals (repeat' split)
    all_goals simp
  cases ph <;> (try exact absurd rfl hph) <;> simp only at hD hF hres htot hmx hnb <;> simp at hres htot hmx hnb <;>
    (try rcases hres with h | h) <;> (try subst h) <;>
    simp [PagerCkptCore.step_once, PagerCkptCore.take_result, core.option.Option.take,
      core.option.Option.expect, PagerCkptCore.fail_with, PagerCkptCore.finish_restart,
      PagerCkptCore.after_publish, PagerCkptCore.emit, pagerCkInst, is_truncate_eq,
      restarts_log_eq, wal_checkpoint.finish_restart, restartInst, applyRestart, unlockRestart,
      restartMarks, massert, Sys.ck] <;>
    (try split) <;> (try split) <;> (try split) <;> (try split) <;> simp_all <;>
    (try split) <;> simp_all <;> omega

/-- The WAL checkpoint core gives `ok` in the phases that take a result, when
the phase holds a result of the right kind. -/
theorem wck_await_ok (s : Sys) (c : WalCkptCore)
    (hres : (c.phase = .AwaitPages ∧ ∃ n, c.result = some (.Pages n)) ∨
      ((c.phase = .AwaitSyncWal ∨ c.phase = .AwaitBackfill) ∧
        (c.result = some .Ok ∨ c.result = some .Err))) :
    ∃ v, WalCkptCore.step_once walCkInst c s.ck = ok v := by
  rcases c with ⟨ph, cfg, mn, mx, wm, gh, res⟩
  rcases hres with ⟨hp, n, h⟩ | ⟨hp | hp, h | h⟩ <;> simp only at hp h <;> subst hp h <;>
    simp [WalCkptCore.step_once, WalCkptCore.take_result, core.option.Option.take,
      core.option.Option.expect, WalCkptCore.fail_with, WalCkptCore.emit, walCkInst] <;>
    (try split) <;> (try split) <;> (try split) <;> simp_all

/-- `Finalize` gives `ok`: `min_frame` is `nbackfill + 1`, so `min_frame - 1`
does not underflow. -/
theorem wck_fin_ok {sc z} {s : Sys} {B g P} {i c ret} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hj : (s.conn i).job = .wck c false ret)
    (hp : c.phase = .Finalize) :
    ∃ v, WalCkptCore.step_once walCkInst c s.ck = ok v := by
  obtain ⟨k, j, -, -, -, -, -, d6⟩ := hG.db
  have hinv := d6 i hi
  rw [hj] at hinv
  obtain ⟨-, -, -, -, -, -, -, a8⟩ := hinv
  obtain ⟨-, b2, -⟩ := a8 (by rw [hp]; simp)
  rcases c with ⟨ph, cfg, mn, mx, wm, gh, res⟩
  simp only at hp b2
  subst hp
  obtain ⟨bm, hbm, -⟩ := u64_sub_ok mn 1#u64 (by simp; omega)
  obtain ⟨bf, hbf, -⟩ := bf_ok mx bm
  simp [WalCkptCore.step_once, WalCkptCore.finalize, WalCkptCore.finish, walCkInst, Sys.ck, hbm, hbf]
  split <;> (try split) <;> (try split) <;> simp

/-- `DetermineResult` gives `ok`. -/
theorem wck_det_ok (s : Sys) (c : WalCkptCore) :
    ∃ v, WalCkptCore.step_once walCkInst { c with phase := .DetermineResult } s.ck = ok v := by
  rcases c with ⟨ph, cfg, mn, mx, wm, gh, res⟩
  simp only [WalCkptCore.step_once, WalCkptCore.determine_result, walCkInst]
  simp [requires_all_eq, WalCkptCore.fail_with]
  repeat' split
  all_goals simp

/-- `lock_restart` gives `ok`: it stops at the first busy read slot, or takes
all slots. -/
theorem lock_restart_ok {s : Sys} {sc z B g P} (hG : G sc z s B g P) :
    ∃ r, wal_checkpoint.lock_restart ckSlotsInst s.ck = ok r := by
  have hW := hG.guard.len.1
  have hM := hG.guard.len.2
  by_cases hall : ∀ n, 1 ≤ n → n < 5 → s.slotW.getD n false = false ∧ s.slotR.getD n 0 = 0
  · exact ⟨_, lock_restart_free_rd s.ck hW hM hG.guard.rd hall⟩
  have hex : ∃ n, 1 ≤ n ∧ n < 5 ∧ (s.slotW.getD n false = true ∨ s.slotR.getD n 0 ≠ 0) := by
    by_contra hne
    exact hall fun n h1 h5 => by
      by_contra h
      refine hne ⟨n, h1, h5, ?_⟩
      cases e : s.slotW.getD n false
      · exact .inr fun h0 => h ⟨e, h0⟩
      · exact .inl rfl
  classical
  obtain ⟨jj, hm1, hm5, hmb, hfree⟩ : ∃ jj, 1 ≤ jj ∧ jj < 5 ∧
      (s.ck.slotW.getD jj false = true ∨ s.ck.slotR.getD jj 0 ≠ 0) ∧
      ∀ n, 1 ≤ n → n < jj → s.ck.slotW.getD n false = false ∧ s.ck.slotR.getD n 0 = 0 := by
    refine ⟨Nat.find hex, (Nat.find_spec hex).1, (Nat.find_spec hex).2.1, (Nat.find_spec hex).2.2,
      fun n h1 hn => ?_⟩
    have := Nat.find_min hex hn
    show s.slotW.getD n false = false ∧ s.slotR.getD n 0 = 0
    by_contra h
    refine this ⟨h1, lt_trans hn (Nat.find_spec hex).2.1, ?_⟩
    cases e : s.slotW.getD n false
    · exact .inr fun h0 => h ⟨e, h0⟩
    · exact .inl rfl
  exact ⟨_, lock_restart_held s.ck jj hW hM hG.guard.rd hm1 hm5 hmb hfree⟩

set_option maxHeartbeats 1000000 in
/-- `Start` gives `ok` when the max frame fits in a `u32`
(`max_safe_frame` asserts it). The cases follow `G_wck_start`. -/
theorem wck_start_ok {sc z} {s : Sys} {B g P} {i c ret} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hj : (s.conn i).job = .wck c false ret)
    (hp : c.phase = .Start) (hsm : s.maxFrame.val ≤ 4294967295) :
    ∃ v, WalCkptCore.step_once walCkInst c s.ck = ok v := by
  obtain ⟨k, j, d1, d2, d3, d4, d5, d6⟩ := hG.db
  have hinv := d6 i hi
  rw [hj] at hinv
  obtain ⟨a1, a2, a3, -, -, -, a7, -⟩ := hinv
  rcases c with ⟨ph, cfg, mn, mx, wm, gh, res⟩
  obtain ⟨hres, hgh⟩ := a7 hp
  simp only at hp hres hgh a1 a2 a3
  subst hp hres hgh
  have hnb : s.nbackfill ≤ s.maxFrame.val := by have := d3.1; unfold mf at this; omega
  have hNB : (u64 s.nbackfill).val = s.nbackfill := by
    have := s.maxFrame.bv.isLt
    show (BitVec.ofNat 64 s.nbackfill).toNat = _
    simp only [BitVec.toNat_ofNat]
    exact Nat.mod_eq_of_lt (by have : s.maxFrame.val = s.maxFrame.bv.toNat := rfl; omega)
  by_cases hD : s.maxFrame.val ≤ s.nbackfill ∧ restarts cfg.mode = false
  · simp [WalCkptCore.step_once, WalCkptCore.start, WalCkptCore.finish, walCkInst, Sys.ck,
      restarts_log_eq, a2, hNB, hD.1, hD.2]
  by_cases hacq : s.ckptLock = true ∨ s.slotR[0]?.getD 0 ≠ 0 ∨
      (reqAll cfg.mode = true ∧ s.writer.isSome = true)
  · by_cases hle : s.maxFrame.val ≤ s.nbackfill
    · have hr : restarts cfg.mode = true := by
        cases h : restarts cfg.mode
        · exact absurd ⟨hle, h⟩ hD
        · rfl
      rcases hacq with h | h | h <;>
      simp [WalCkptCore.step_once, WalCkptCore.start, WalCkptCore.fail_with, walCkInst, Sys.ck,
        restarts_log_eq, requires_all_eq, a2, hNB, hle, hr, h]
    · rcases hacq with h | h | h <;>
      simp [WalCkptCore.step_once, WalCkptCore.start, WalCkptCore.fail_with, walCkInst, Sys.ck,
        requires_all_eq, a2, hNB, hle, h]
  have hl0 : s.ckptLock = false := by cases h : s.ckptLock <;> simp_all
  have hR0 : s.slotR[0]?.getD 0 = 0 := by
    by_contra h; exact hacq (.inr (.inl h))
  have hacq' : ¬(s.ckptLock = true ∨ (reqAll cfg.mode = true ∧ s.writer.isSome = true)) :=
    fun h => hacq (h.elim .inl fun h => .inr (.inr h))
  have hwr : reqAll cfg.mode = true → s.writer = none := fun h => by
    cases hw' : s.writer <;> simp_all
  have hoth : ∀ n < s.conns.length, guardOf (s.conn n).job = false := fun n hn => by
    cases e : guardOf (s.conn n).job
    · rfl
    · exact absurd (hG.guard.lock.2 ⟨n, hn, e⟩) (by simp [hl0])
  have hnr : ∀ n < s.conns.length, restartOf (s.conn n).job = false := fun n hn => by
    cases e : restartOf (s.conn n).job
    · rfl
    · exact absurd (hG.guard.rst n hn e) (by simp [hoth n hn])
  have hfree : ∀ n, s.slotW.getD n false = false := fun n => hG.guard.slots n (.inr hnr)
  have hW := hG.guard.len.1
  have hM := hG.guard.len.2
  obtain ⟨r, sh', hmsf, hI⟩ := max_safe_frame_readers
    ⟨s.maxFrame, s.nbackfill, s.writer, true, reqAll cfg.mode, s.marks, s.slotW, s.slotR, s.cache, s.cacheHw, s.gen⟩
    s.maxFrame hsm hM hW (fun n _ _ => hfree n)
  obtain ⟨M, hsh⟩ : ∃ M, sh' = ⟨s.maxFrame, s.nbackfill, s.writer, true, reqAll cfg.mode, M, s.slotW, s.slotR, s.cache, s.cacheHw, s.gen⟩ :=
    ⟨sh'.marks, hI.frame⟩
  subst hsh
  obtain ⟨X, hX, hXv⟩ := u64_add1_ok (u64 s.nbackfill) (by rw [hNB]; omega)
  have hmodes : cfg.mode = .Passive none ∨ cfg.mode = .Full ∨ cfg.mode = .Restart ∨
      cfg.mode = .Truncate none := by simpa [ckModes] using a3
  have e : WalCkptCore.step_once walCkInst ⟨.Start, cfg, mn, mx, wm, false, none⟩ s.ck =
      ok (some (.Emit (.PrepareBackfill X r)), ⟨.AwaitPages, cfg, X, r, wm, true, none⟩,
        ⟨s.maxFrame, s.nbackfill, s.writer, true, reqAll cfg.mode, M, s.slotW, s.slotR, s.cache, s.cacheHw, s.gen⟩) := by
    by_cases hle : s.maxFrame.val ≤ s.nbackfill
    · have hr : restarts cfg.mode = true := by
        cases h : restarts cfg.mode
        · exact absurd ⟨hle, h⟩ hD
        · rfl
      rcases hmodes with hm | hm | hm | hm <;> rw [hm] at hr hacq' hmsf ⊢ <;>
        simp_all [WalCkptCore.step_once, WalCkptCore.start, WalCkptCore.emit, walCkInst, Sys.ck,
          restarts_log_eq, requires_all_eq, restarts, reqAll]
    · have hwS : reqAll cfg.mode = true → s.writer.isSome = false := fun h => by simp [hwr h]
      rcases hmodes with hm | hm | hm | hm <;> rw [hm] at hmsf hwS ⊢ <;>
        simp only [reqAll, true_implies] at hmsf hwS <;>
        simp [WalCkptCore.step_once, WalCkptCore.start, WalCkptCore.emit, walCkInst, Sys.ck,
          requires_all_eq, reqAll, hR0, a2, hm, hle, hNB, hX, hl0, hmsf, hwS]
  exact ⟨_, e⟩

end TursoProtocols.System.EndToEnd
