import TursoProtocols.Proofs.System.EndToEnd.RestartComplete
import TursoProtocols.Proofs.System.EndToEnd.NoPanicNP

/-! # What one step of a checkpoint core changes

Facts about one `step_once` of the WAL checkpoint core and of the pager
checkpoint core that the proof of `NP` needs. -/

open Aeneas Aeneas.Std Result
open turso_protocols turso_protocols.wal_commit

namespace TursoProtocols.System.EndToEnd
open TursoProtocols.System TursoProtocols.System.Durability
open turso_protocols.wal_checkpoint (WalCkptCore PagerCkptCore)

attribute [local simp] ite_bind' PC.bind_iff PC.ret_iff PC.fail_iff PC.ite_iff

/-- The phase that the WAL checkpoint core goes to when it emits `e`. -/
def wckEmitPh : wal_checkpoint.WalCkptEffect → wal_checkpoint.WalCkptPhase → Prop
  | .PrepareBackfill _ _, p => p = .AwaitPages
  | .SyncWal, p => p = .AwaitSyncWal
  | .Backfill, p => p = .AwaitBackfill

/-- What one step of the WAL checkpoint core `c` on the shell `k` gives. -/
def WckOut (c : WalCkptCore) (k : CkSh)
    (x : Option wal_checkpoint.WalCkptStep × WalCkptCore × CkSh) : Prop :=
  (x.1 = none → x.2.1.phase ≠ .AwaitPages ∧ x.2.1.phase ≠ .AwaitSyncWal ∧
    x.2.1.phase ≠ .AwaitBackfill ∧
    (x.2.1.phase = .Finalize → c.phase = .DetermineResult ∧ x.2.1.max_frame = c.max_frame ∧
      x.2.1.wal_max = k.maxFrame)) ∧
  (∀ e, x.1 = some (.Emit e) → wckEmitPh e x.2.1.phase) ∧
  (∀ r, x.1 = some (.Done r) → r.guard_held = true →
    c.phase = .Finalize ∧ r.total = c.max_frame ∧ r.wal_max = c.wal_max)

set_option maxHeartbeats 1600000 in
theorem wck_once_out (c : WalCkptCore) (k : CkSh) :
    PC (WalCkptCore.step_once walCkInst c k) (WckOut c k) := by
  rcases c with ⟨ph, ⟨m, so, hl⟩, mn, mx, wm, gh, res⟩
  cases ph
  case Start | DetermineResult | Finalize =>
    cases m <;> (try (rename_i o; cases o)) <;> wsimp <;> simp_all [WckOut, wckEmitPh]
  all_goals (rcases res with _ | (_ | n | _) <;> wsimp <;> simp_all [WckOut, wckEmitPh])

/-- What one step of the pager checkpoint core `c` on the shell `k` gives. -/
def PckOut (c : PagerCkptCore) (k : CkSh)
    (x : Option wal_checkpoint.PagerCkptStep × PagerCkptCore × CkSh) : Prop :=
  x.2.1.wal.total = c.wal.total ∧ x.2.1.wal.wal_max = c.wal.wal_max ∧
  (x.2.1.wal.guard_held = true → c.wal.guard_held = true) ∧
  (x.2.2.nbackfill = k.nbackfill ∨
    ((c.wal.backfilled.val ≠ 0 ∨ c.wal.restart_held = true ∨ c.phase = .AwaitProof) ∧
      x.2.2.nbackfill ≤ c.wal.total.val)) ∧
  (x.1 = none → x.2.1.phase ≠ .AwaitTruncateDb ∧ x.2.1.phase ≠ .AwaitSyncDb ∧
    x.2.1.phase ≠ .AwaitProof ∧ x.2.1.phase ≠ .AwaitTruncateWal)

set_option maxHeartbeats 1600000 in
theorem pck_once_out (c : PagerCkptCore) (k : CkSh) :
    PC (PagerCkptCore.step_once pagerCkInst c k) (PckOut c k) := by
  rcases c with ⟨ph, cfg, w, res⟩
  rcases res with _ | (_ | _) <;> cases ph <;>
    simp_all [wal_checkpoint.PagerCkptCore.step_once, wal_checkpoint.PagerCkptCore.take_result,
      wal_checkpoint.PagerCkptCore.emit, wal_checkpoint.PagerCkptCore.fail_with,
      wal_checkpoint.PagerCkptCore.finish_restart, wal_checkpoint.PagerCkptCore.after_publish,
      wal_checkpoint.finish_restart, restartInst, applyRestart,
      is_truncate_eq, restarts_log_eq, pagerCkInst, releaseGuard, unlockRestart, massert, PckOut,
      core.option.Option.expect]
  all_goals
    refine ⟨fun b hb => ?_, fun b hb => ?_⟩ <;> obtain ⟨h1, h2⟩ := lr_fr hb <;> simp [h1, h2]

/-- `NP` holds after a step of a checkpoint job that sets the job of `i` to `J`
and changes no id, no writer and no reader. -/
theorem NP_ck {s s' : Sys} {i : Nat} {J : Job} (hN : NP s) (hi : i < s.conns.length)
    (hc : s'.conns = setAt s.conns i fun k => { k with job := J }) (hw : s'.written = s.written)
    (hwr : s'.writer = s.writer) (hr : s'.rdrs = s.rdrs)
    (hnb : ∀ j, j ≠ i → ∀ c ret, (s.conn j).job = .pck c ret → c.wal.guard_held = true →
      s'.nbackfill = s.nbackfill)
    (hwrote : wrote J = wrote (s.conn i).job) (hjtx : jtx J = jtx (s.conn i).job)
    (hd2 : ∀ tx sp c, J = .core tx sp c false → c.phase = .AwaitCheckpoint →
      c.result = some .Ok ∨ ∃ e, c.result = some (.Err e))
    (hwres : ∀ c ret, J = .wck c false ret →
      (c.phase = .AwaitPages → ∃ n, c.result = some (.Pages n)) ∧
      (c.phase = .AwaitSyncWal ∨ c.phase = .AwaitBackfill →
        c.result = some .Ok ∨ c.result = some .Err) ∧
      (c.phase = .Finalize → c.max_frame.val ≤ c.wal_max.val))
    (hpres : ∀ c ret, J = .pck c ret →
      (c.phase = .AwaitTruncateDb ∨ c.phase = .AwaitSyncDb ∨ c.phase = .AwaitProof ∨
        c.phase = .AwaitTruncateWal → c.result = some .Ok ∨ c.result = some .Err) ∧
      (c.wal.guard_held = true → c.wal.total.val ≤ c.wal.wal_max.val ∧
        s'.nbackfill ≤ c.wal.total.val)) : NP s' :=
  NP_upd hN hi hc hw hnb hr (fun _ _ h => hwr ▸ h)
    (by unfold pend; dsimp only; rw [hwrote])
    (fun tx h => hN.hd i tx (hjtx ▸ h)) (fun tx sp c h _ hph => hd2 tx sp c h hph) hwres hpres

/-- `NP_ck` for the state `s0` with the job of `i` set to `J`. -/
theorem NP_ck0 {s s0 : Sys} {i : Nat} {J : Job} (hN : NP s) (hi : i < s.conns.length)
    (h0 : s0.conns = s.conns) (h1 : s0.written = s.written) (h2 : s0.writer = s.writer)
    (h3 : s0.rdrs = s.rdrs)
    (hnb : ∀ j, j ≠ i → ∀ c ret, (s.conn j).job = .pck c ret → c.wal.guard_held = true →
      s0.nbackfill = s.nbackfill)
    (hwrote : wrote J = wrote (s.conn i).job) (hjtx : jtx J = jtx (s.conn i).job)
    (hd2 : ∀ tx sp c, J = .core tx sp c false → c.phase = .AwaitCheckpoint →
      c.result = some .Ok ∨ ∃ e, c.result = some (.Err e))
    (hwres : ∀ c ret, J = .wck c false ret →
      (c.phase = .AwaitPages → ∃ n, c.result = some (.Pages n)) ∧
      (c.phase = .AwaitSyncWal ∨ c.phase = .AwaitBackfill →
        c.result = some .Ok ∨ c.result = some .Err) ∧
      (c.phase = .Finalize → c.max_frame.val ≤ c.wal_max.val))
    (hpres : ∀ c ret, J = .pck c ret →
      (c.phase = .AwaitTruncateDb ∨ c.phase = .AwaitSyncDb ∨ c.phase = .AwaitProof ∨
        c.phase = .AwaitTruncateWal → c.result = some .Ok ∨ c.result = some .Err) ∧
      (c.wal.guard_held = true → c.wal.total.val ≤ c.wal.wal_max.val ∧
        s0.nbackfill ≤ c.wal.total.val)) :
    NP (s0.updConn i fun k => { k with job := J }) :=
  NP_ck hN hi (by simp only [Sys.updConn, h0]) h1 h2 h3 hnb hwrote hjtx hd2 hwres hpres

theorem wck_keeps_np {sc z} : WckKeepsNP sc z := by
  intro s B g P i c ret _ hG hN hi hj
  have hw := not_writer_of_job (i := i) hG (fun _ _ _ _ h => by rw [hj] at h; cases h)
  obtain ⟨-, hret, _k, _j, -, -, -, hinv⟩ := wck_job hG hi hw hj
  unfold wckStep
  split
  · rename_i c' k h
    have hv := Result.match.isOk.1 h
    have hout := (wck_once_out c s.ck _ hv).1 rfl
    have hnb : k.nbackfill = s.nbackfill := (wck_once_fr c s.ck _ hv).2.1
    refine NP_ck hN hi rfl rfl rfl rfl (fun _ _ _ _ _ _ => hnb) (by rw [hj]; rfl) (by rw [hj]; rcases ret with _ | ⟨_, _⟩ <;> rfl)
      (fun _ _ _ h => by simp at h) (fun c2 r2 h => ?_) (fun _ _ h => by simp at h)
    simp only [Job.wck.injEq] at h
    obtain ⟨rfl, -, -⟩ := h
    obtain ⟨p1, p2, p3, p4⟩ := hout
    refine ⟨fun h => absurd h p1, fun h => h.elim (fun h => absurd h p2) (fun h => absurd h p3),
      fun hF => ?_⟩
    obtain ⟨hD, hmx, hwm⟩ := p4 hF
    have b := hinv.2.2.2.2.2.2.2 (by rw [hD]; simp)
    have := b.2.2.2.1.1
    unfold mf at this
    rw [hmx, hwm]
    exact this
  · rename_i e c' k h
    have hv := Result.match.isOk.1 h
    have hph := (wck_once_out c s.ck _ hv).2.1 e rfl
    have hnb : k.nbackfill = s.nbackfill := (wck_once_fr c s.ck _ hv).2.1
    have hres : c'.result = none := by
      rcases wck_emit_res hv with h1 | ⟨hs, h1⟩
      · exact h1
      · rw [h1]; exact (hinv.2.2.2.2.2.2.1 hs).1
    cases e with
    | PrepareBackfill mn mx =>
      simp only [wckEffect]
      rw [completeW_none _ hres]
      refine NP_ck hN hi rfl rfl rfl rfl (fun _ _ _ _ _ _ => hnb) (by rw [hj]; rfl) (by rw [hj]; rcases ret with _ | ⟨_, _⟩ <;> rfl)
        (fun _ _ _ h => by simp at h) (fun c2 r2 h => ?_) (fun _ _ h => by simp at h)
      simp only [Job.wck.injEq] at h
      obtain ⟨rfl, -, -⟩ := h
      simp only [wckEmitPh] at hph
      exact ⟨fun _ => ⟨_, rfl⟩, fun h => by simp [hph] at h, fun h => by simp [hph] at h⟩
    | SyncWal =>
      simp only [wckEffect]
      split
      · rw [completeW_none _ hres]
        refine NP_ck hN hi rfl rfl rfl rfl (fun _ _ _ _ _ _ => hnb) (by rw [hj]; rfl) (by rw [hj]; rcases ret with _ | ⟨_, _⟩ <;> rfl)
          (fun _ _ _ h => by simp at h) (fun c2 r2 h => ?_) (fun _ _ h => by simp at h)
        simp only [Job.wck.injEq] at h
        obtain ⟨rfl, -, -⟩ := h
        simp only [wckEmitPh] at hph
        exact ⟨fun h => by simp [hph] at h, fun _ => .inr rfl, fun h => by simp [hph] at h⟩
      · rename_i s2 hs
        unfold submitSync at hs
        split at hs
        · cases hs
        · cases hs
          exact NP_ck hN hi rfl rfl rfl rfl (fun _ _ _ _ _ _ => hnb) (by rw [hj]; rfl) (by rw [hj]; rcases ret with _ | ⟨_, _⟩ <;> rfl)
            (fun _ _ _ h => by simp at h) (fun _ _ h => by simp at h) (fun _ _ h => by simp at h)
    | Backfill =>
      simp only [wckEffect]
      rw [completeW_none _ hres]
      refine NP_ck hN hi rfl rfl rfl rfl (fun _ _ _ _ _ _ => hnb) (by rw [hj]; rfl) (by rw [hj]; rcases ret with _ | ⟨_, _⟩ <;> rfl)
        (fun _ _ _ h => by simp at h) (fun c2 r2 h => ?_) (fun _ _ h => by simp at h)
      simp only [Job.wck.injEq] at h
      obtain ⟨rfl, -, -⟩ := h
      simp only [wckEmitPh] at hph
      exact ⟨fun h => by simp [hph] at h, fun _ => .inl rfl, fun h => by simp [hph] at h⟩
  · rename_i r c' k h
    have hv := Result.match.isOk.1 h
    have hdone := (wck_once_out c s.ck _ hv).2.2 r rfl
    have hnb : k.nbackfill = s.nbackfill := (wck_once_fr c s.ck _ hv).2.1
    simp only [gateOpts, Bool.false_and, Bool.false_eq_true, ite_false]
    refine NP_ck hN hi rfl rfl rfl rfl (fun _ _ _ _ _ _ => hnb) (by rw [hj]; rfl)
      (by rw [hj]; rcases ret with _ | ⟨_, _⟩ <;> rfl)
      (fun _ _ _ h => by simp at h) (fun _ _ h => by simp at h) (fun c2 r2 h => ?_)
    simp only [Job.pck.injEq] at h
    obtain ⟨rfl, -⟩ := h
    refine ⟨fun h => by simp [newPck] at h, fun hg => ?_⟩
    obtain ⟨hF, ht, hm⟩ := hdone hg
    have hle := (hN.wres i c ret hj).2.2 hF
    have b := hinv.2.2.2.2.2.2.2 (by rw [hF]; simp)
    show r.total.val ≤ r.wal_max.val ∧ k.nbackfill ≤ r.total.val
    rw [ht, hm, hnb]
    exact ⟨hle, b.2.2.1⟩
  · rename_i fe c' k h
    have hv := Result.match.isOk.1 h
    have hnb : k.nbackfill = s.nbackfill := (wck_once_fr c s.ck _ hv).2.1
    unfold ckptEnd
    rcases hret with rfl | ⟨tx, rg, pg, -, rfl⟩
    · exact NP_ck hN hi rfl rfl rfl rfl (fun _ _ _ _ _ _ => hnb) (by rw [hj]; rfl) (by rw [hj]; rfl)
        (fun _ _ _ h => by simp at h) (fun _ _ h => by simp at h) (fun _ _ h => by simp at h)
    · refine NP_ck hN hi rfl rfl rfl rfl (fun _ _ _ _ _ _ => hnb)
        (by rw [hj]; simp only [Bool.false_eq_true, ite_false]; rw [complete_none _ rfl]; rfl)
        (by rw [hj]; rfl)
        (fun tx' sp c2 h _ => ?_) (fun _ _ h => by simp at h) (fun _ _ h => by simp at h)
      simp only [Job.core.injEq] at h
      obtain ⟨-, -, rfl, -⟩ := h
      rw [complete_none _ rfl]
      exact .inr ⟨_, rfl⟩
  · exact hN

theorem pck_keeps_np {sc z} : PckKeepsNP sc z := by
  intro s B g P i c ret x _ hG hN hi hj hx
  have hw := not_writer_of_job (i := i) hG (fun _ _ _ _ h => by rw [hj] at h; cases h)
  obtain ⟨-, hret, _k, _j, -, -, -, -, -, hinv⟩ := pck_job hG hi hw hj
  have hg0 := hinv.2.2.2.2.1
  have hp := hN.pres i c ret hj
  have key : ∀ n : Nat, (n = s.nbackfill ∨ ((c.wal.backfilled.val ≠ 0 ∨ c.wal.restart_held = true ∨
      c.phase = .AwaitProof) ∧ n ≤ c.wal.total.val)) →
      (∀ j, j ≠ i → ∀ c2 ret2, (s.conn j).job = .pck c2 ret2 → c2.wal.guard_held = true →
        n = s.nbackfill) ∧ (c.wal.guard_held = true → n ≤ c.wal.total.val) := by
    intro n hk
    rcases hk with hk | ⟨hc, hk⟩
    · exact ⟨fun _ _ _ _ _ _ => hk, fun hg => hk ▸ (hp.2 hg).2⟩
    · have hg : c.wal.guard_held = true := by
        cases e : c.wal.guard_held
        · obtain ⟨hb, hr, -, hse⟩ := hg0 e
          rcases hc with hc | hc | hc
          · exact absurd hb hc
          · rw [hr] at hc; cases hc
          · rw [hc] at hse; simp at hse
        · rfl
      refine ⟨fun j hji c2 ret2 hj2 hg2 => ?_, fun _ => hk⟩
      have := guard_others hG.guard hi (by rw [hj]; exact hg) j (lt_of_job (by simp [hj2])) hji
      rw [hj2] at this
      simp [guardOf, hg2] at this
  have hset : ∀ (c'' : PagerCkptCore) (s0 : Sys), s0.conns = s.conns → s0.written = s.written →
      s0.writer = s.writer → s0.rdrs = s.rdrs →
      (s0.nbackfill = s.nbackfill ∨ ((c.wal.backfilled.val ≠ 0 ∨ c.wal.restart_held = true ∨
        c.phase = .AwaitProof) ∧ s0.nbackfill ≤ c.wal.total.val)) →
      c''.wal.total = c.wal.total → c''.wal.wal_max = c.wal.wal_max →
      (c''.wal.guard_held = true → c.wal.guard_held = true) →
      (c''.phase = .AwaitTruncateDb ∨ c''.phase = .AwaitSyncDb ∨ c''.phase = .AwaitProof ∨
        c''.phase = .AwaitTruncateWal → c''.result = some .Ok ∨ c''.result = some .Err) →
      NP (s0.updConn i fun k => { k with job := .pck c'' ret }) := by
    intro c'' s0 h0 h1 h2 h3 hk ht hm hgg hph
    have kk := key _ hk
    refine NP_ck0 hN hi h0 h1 h2 h3 kk.1
      (by rw [hj]; rfl) (by rw [hj]; rcases ret with _ | ⟨_, _⟩ <;> rfl)
      (fun _ _ _ h => by simp at h) (fun _ _ h => by simp at h) (fun c2 r2 h => ?_)
    simp only [Job.pck.injEq] at h
    obtain ⟨rfl, -⟩ := h
    refine ⟨hph, fun hg => ⟨?_, ?_⟩⟩
    · rw [ht, hm]; exact (hp.2 (hgg hg)).1
    · rw [ht]; exact kk.2 (hgg hg)
  have hend : ∀ (s0 : Sys) (ok : Bool), s0.conns = s.conns → s0.written = s.written →
      s0.writer = s.writer → s0.rdrs = s.rdrs →
      (s0.nbackfill = s.nbackfill ∨ ((c.wal.backfilled.val ≠ 0 ∨ c.wal.restart_held = true ∨
        c.phase = .AwaitProof) ∧ s0.nbackfill ≤ c.wal.total.val)) →
      NP (ckptEnd s0 i ret ok) := by
    intro s0 ok h0 h1 h2 h3 hk
    have kk := key _ hk
    unfold ckptEnd
    rcases hret with rfl | ⟨tx, rg, pg, -, rfl⟩
    · exact NP_ck0 hN hi h0 h1 h2 h3 kk.1
        (by rw [hj]; rfl) (by rw [hj]; rfl)
        (fun _ _ _ h => by simp at h) (fun _ _ h => by simp at h) (fun _ _ h => by simp at h)
    · refine NP_ck0 hN hi h0 h1 h2 h3 kk.1
        (by rw [hj]; simp [complete_none, wrote, preW]) (by rw [hj]; rfl)
        (fun tx' sp c2 h _ => ?_) (fun _ _ h => by simp at h) (fun _ _ h => by simp at h)
      simp only [Job.core.injEq] at h
      obtain ⟨-, -, rfl, -⟩ := h
      rw [complete_none _ rfl]
      cases ok <;> simp
  have hres : ∀ {e c' k}, PagerCkptCore.step_once pagerCkInst c s.ck = ok (some (.Emit e), c', k) →
      c'.result = none := by
    intro e c' k hs
    rcases pck_emit_res hs with h | ⟨h, hph⟩
    · exact h
    · rw [h]
      cases hgd' : c.wal.guard_held
      · obtain ⟨hb, -, ht, hse⟩ := hg0 hgd'
        rcases hph with hph | ⟨-, hph | hph⟩
        · rw [hph] at hse; simp at hse
        · exact absurd hb hph
        · have := restarts_of_isTrunc hph; rw [ht] at this; cases this
      · exact (hinv.2.2.2.2.2 hgd').2.2.2.2.2.2.2.1
          ((hph.imp_right And.left).symm.elim .inl (fun h => .inr (.inl h)))
  have hcp : ∀ (c' : PagerCkptCore) r, c'.result = none →
      (completeP c' r).wal = c'.wal ∧ (completeP c' r).phase = c'.phase ∧
        (completeP c' r).result = some r := by
    intro c' r h
    rcases c' with ⟨ph, cfg, w, res⟩
    cases h
    rw [completeP_none]
    exact ⟨rfl, rfl, rfl⟩
  unfold pckStep at hx
  split at hx
  · rename_i c' k h
    have ho := pck_once_out c s.ck _ (Result.match.isOk.1 h)
    simp only [List.mem_singleton] at hx
    subst hx
    exact hset c' _ rfl rfl rfl rfl ho.2.2.2.1 ho.1 ho.2.1 ho.2.2.1
      (fun hh => by rcases (ho.2.2.2.2 rfl) with ⟨a, b, c, d⟩; rcases hh with hh | hh | hh | hh <;> contradiction)
  · rename_i c' k h
    have hv := Result.match.isOk.1 h
    have ho := pck_once_out c s.ck _ hv
    obtain ⟨cw, cph, cr⟩ := hcp c' .Ok (hres hv)
    obtain ⟨cw2, cph2, cr2⟩ := hcp c' .Err (hres hv)
    simp only [List.mem_append, List.mem_singleton] at hx
    rcases hx with rfl | hx
    · exact hset _ _ rfl rfl rfl rfl ho.2.2.2.1 (cw ▸ ho.1) (cw ▸ ho.2.1) (cw ▸ ho.2.2.1)
        (fun _ => .inl cr)
    · split at hx
      · obtain ⟨m, -, rfl⟩ := List.mem_map.1 hx
        exact hset _ _ rfl rfl rfl rfl ho.2.2.2.1 (cw2 ▸ ho.1) (cw2 ▸ ho.2.1) (cw2 ▸ ho.2.2.1)
          (fun _ => .inr cr2)
      · simp at hx
  · rename_i c' k h
    have hv := Result.match.isOk.1 h
    have ho := pck_once_out c s.ck _ hv
    obtain ⟨cw, cph, cr⟩ := hcp c' .Ok (hres hv)
    split at hx
    · simp only [List.mem_append, List.mem_singleton] at hx
      rcases hx with rfl | rfl
      · exact hend _ _ rfl rfl rfl rfl ho.2.2.2.1
      · exact hend _ _ rfl rfl rfl rfl ho.2.2.2.1
    · simp only [List.mem_append, List.mem_singleton] at hx
      rcases hx with rfl | hx
      · exact hset _ _ rfl rfl rfl rfl ho.2.2.2.1 (cw ▸ ho.1) (cw ▸ ho.2.1) (cw ▸ ho.2.2.1)
          (fun _ => .inl cr)
      · split at hx
        · simp only [List.mem_append, List.mem_singleton] at hx
          rcases hx with rfl | rfl
          · exact hend _ _ rfl rfl rfl rfl ho.2.2.2.1
          · exact hend _ _ rfl rfl rfl rfl ho.2.2.2.1
        · simp at hx
  · rename_i e c' k _ _ h
    have hv := Result.match.isOk.1 h
    have ho := pck_once_out c s.ck _ hv
    obtain ⟨cw, cph, cr⟩ := hcp c' .Ok (hres hv)
    simp only [List.mem_singleton] at hx
    subst hx
    exact hset _ _ rfl rfl rfl rfl ho.2.2.2.1 (cw ▸ ho.1) (cw ▸ ho.2.1) (cw ▸ ho.2.2.1)
      (fun _ => .inl cr)
  · rename_i c' k h
    have ho := pck_once_out c s.ck _ (Result.match.isOk.1 h)
    simp only [List.mem_singleton] at hx
    subst hx
    exact hend _ _ rfl rfl rfl rfl ho.2.2.2.1
  · rename_i fe c' k h
    have ho := pck_once_out c s.ck _ (Result.match.isOk.1 h)
    simp only [List.mem_singleton] at hx
    subst hx
    exact hend _ _ rfl rfl rfl rfl ho.2.2.2.1
  · simp only [List.mem_singleton] at hx
    subst hx
    exact hN

/-! ## The step of a commit core -/

/-- `NP` after a step that sets the job of the commit core `i` to a core
that is not at `AwaitCheckpoint`. -/
theorem NP_job {s s0 : Sys} {i : Nat} {tx : Tx} {sp : Bool} {c : CommitCore} {sp' : Bool}
    {c' : CommitCore} {b' : Bool} (hN : NP s) (hi : i < s.conns.length)
    (hj : (s.conn i).job = .core tx sp c false) (h0 : s0.conns = s.conns)
    (h1 : s0.written = s.written) (h2 : ∀ j, j ≠ i → s.writer = some j → s0.writer = some j)
    (h3 : s0.rdrs = s.rdrs) (h4 : s0.nbackfill = s.nbackfill)
    (hwr : wrote (.core tx sp c false) = true → wrote (.core tx sp' c' b') = true)
    (hph : c'.phase ≠ .AwaitCheckpoint) : NP (setJ s0 i tx sp' c' b') :=
  NP_upd (f := fun k => { k with job := .core tx sp' c' b' }) hN hi
    (by simp only [setJ, Sys.updConn, h0]) h1 (fun _ _ _ _ _ _ => h4) h3 h2
    (by
      simp only [pend, hj]
      split <;> split <;> first
        | exact List.Sublist.refl _
        | exact (List.drop_sublist 1 _).map _
        | exact absurd (hwr (by assumption)) (by assumption))
    (fun t h => by
      simp only [jtx, Option.some.injEq] at h; subst h; exact hN.hd i tx (by rw [hj]; rfl))
    (fun _ _ _ h _ hp => by
      simp only [Job.core.injEq] at h; obtain ⟨-, -, rfl, -⟩ := h; exact absurd hp hph)
    (fun _ _ h => by simp at h) (fun _ _ h => by simp at h)

/-- `NP` after a step that changes neither the job nor the script of `i`. -/
theorem NP_lm {s : Sys} {i : Nat} {g : Conn → Conn} (hN : NP s) (hi : i < s.conns.length)
    (hg1 : ∀ k, (g k).job = k.job) (hg2 : ∀ k, (g k).script = k.script) : NP (s.updConn i g) :=
  NP_upd (f := g) hN hi rfl rfl (fun _ _ _ _ _ _ => rfl) rfl (fun _ _ h => h)
    (by unfold pend; rw [hg1, hg2])
    (fun t h => by rw [hg2]; rw [hg1] at h; exact hN.hd i t h)
    (fun t sp c h hw hp => by rw [hg1] at h; exact hN.d2 i t sp c h hw hp)
    (fun c ret h => by rw [hg1] at h; exact hN.wres i c ret h)
    (fun c ret h => by rw [hg1] at h; exact hN.pres i c ret h)

/-- `NP` after a step that ends the job of `i`, which wrote the head of its
script. -/
theorem NP_drop {s s0 : Sys} {i : Nat} (hN : NP s) (hi : i < s.conns.length)
    (hwt : wrote (s.conn i).job = true) (h0 : s0.conns = s.conns) (h1 : s0.written = s.written)
    (h2 : ∀ j, j ≠ i → s.writer = some j → s0.writer = some j) (h3 : s0.rdrs = s.rdrs)
    (h4 : s0.nbackfill = s.nbackfill) :
    NP (s0.updConn i fun k => { k with job := .idle, script := k.script.drop 1 }) :=
  NP_upd (f := fun k => { k with job := .idle, script := k.script.drop 1 }) hN hi
    (by simp only [Sys.updConn, h0]) h1 (fun _ _ _ _ _ _ => h4) h3 h2
    (by unfold pend; simp only [hwt, ite_true]; simp [wrote])
    (fun _ h => by simp [jtx] at h) (fun _ _ _ h => by simp at h)
    (fun _ _ h => by simp at h) (fun _ _ h => by simp at h)

/-- `NP` after a rollback of the job of `i`: the head of its script leaves the
pending ids, and `written` does not change. -/
theorem NP_undo {s s0 : Sys} {i : Nat} {m : Std.U64} (hN : NP s) (hi : i < s.conns.length)
    (h0 : s0.conns = s.conns) (h1 : s0.written = s.written)
    (h2 : ∀ j, j ≠ i → s.writer = some j → s0.writer = some j) (h3 : s0.rdrs = s.rdrs)
    (h4 : s0.nbackfill = s.nbackfill) :
    NP (s0.updConn i fun k => { k with job := .idle, script := k.script.drop 1, localMax := m }) :=
  NP_upd (f := fun k => { k with job := .idle, script := k.script.drop 1, localMax := m }) hN hi
    (by simp only [Sys.updConn, h0]) h1 (fun _ _ _ _ _ _ => h4) h3 h2
    (by
      unfold pend
      simp only [show wrote .idle = false from rfl, Bool.false_eq_true, ite_false]
      cases (wrote (s.conn i).job)
      · exact (List.drop_sublist 1 _).map _
      · exact List.Sublist.refl _)
    (fun _ h => by simp [jtx] at h) (fun _ _ _ h => by simp at h)
    (fun _ _ h => by simp at h) (fun _ _ h => by simp at h)

theorem flatMap_modify_perm {α β} (g : α → List β) (f : α → α) (a : β) :
    ∀ (l : List α) (i : Nat) (h : i < l.length), g l[i] = a :: g (f l[i]) →
      (a :: (l.modify i f).flatMap g).Perm (l.flatMap g)
  | [], _, h, _ => by simp at h
  | b :: t, 0, _, h => by
    have e : (b :: t).modify 0 f = f b :: t := rfl
    rw [e, List.flatMap_cons, List.flatMap_cons]
    simp only [List.getElem_cons_zero] at h
    rw [h]; exact List.Perm.refl _
  | b :: t, n + 1, hl, h => by
    have e : (b :: t).modify (n + 1) f = b :: t.modify n f := rfl
    rw [e, List.flatMap_cons, List.flatMap_cons]
    have ih := flatMap_modify_perm g f a t n (by simpa using hl) (by simpa using h)
    exact List.perm_middle.symm.trans (List.Perm.append_left _ ih)

/-- `NP` after the step that writes the frames of `tx` and adds its id to
`written`: the id leaves the pending ids of `i`. -/
theorem NP_wrt {s T0 : Sys} {i a : Nat} {F : Conn → Conn} {tx : Tx} {sp' : Bool}
    {c' : CommitCore} {b' : Bool} {ca : List (Nat × Nat)} {ch : Nat} (hN : NP s) (hi : i < s.conns.length)
    (hT : NP (setJ ({ T0 with cache := ca, cacheHw := ch }.updConn i F) i tx sp' c' b'))
    (hc : T0.conns = s.conns) (hw : T0.written = s.written)
    (hp : pend (s.conn i) = a :: pend { F (s.conn i) with job := .core tx sp' c' b' }) :
    NP (setJ ({ T0 with written := T0.written ++ [a], cache := ca, cacheHw := ch }.updConn i F) i tx sp' c' b') := by
  have hperm := flatMap_modify_perm pend (fun k => { F k with job := .core tx sp' c' b' }) a
    s.conns i hi (by rw [← conn_getElem hi]; exact hp)
  refine ⟨?_, hT.d2, hT.wres, hT.pres, hT.rd, hT.hd⟩
  show (T0.written ++ [a] ++
    ((T0.conns.modify i F).modify i fun k => { k with job := .core tx sp' c' b' }).flatMap pend).Nodup
  rw [List.modify_modify_eq, hc, hw, List.append_assoc, List.singleton_append]
  exact (List.Perm.append_left s.written hperm).nodup_iff.2 hN.pnd

theorem core_keeps_np {sc z} (hgd : GoodScripts sc) : CoreKeepsNP sc z := by
  intro s B g P i tx sp c _ hG hN hi hj
  have hJ : ∀ {s0 : Sys} {sp' c' b'}, s0.conns = s.conns → s0.written = s.written →
      (∀ j, j ≠ i → s.writer = some j → s0.writer = some j) → s0.rdrs = s.rdrs →
      s0.nbackfill = s.nbackfill →
      (wrote (.core tx sp c false) = true → wrote (.core tx sp' c' b') = true) →
      c'.phase ≠ .AwaitCheckpoint → NP (setJ s0 i tx sp' c' b') :=
    fun h0 h1 h2 h3 h4 h5 h6 => NP_job hN hi hj h0 h1 h2 h3 h4 h5 h6
  have hU : ∀ {s1 : Sys} {g : Conn → Conn} {sp' c' b'}, s1.conns = s.conns →
      s1.written = s.written → s1.writer = s.writer → s1.rdrs = s.rdrs →
      s1.nbackfill = s.nbackfill → (∀ k, (g k).job = k.job) → (∀ k, (g k).script = k.script) →
      (wrote (.core tx sp c false) = true → wrote (.core tx sp' c' b') = true) →
      c'.phase ≠ .AwaitCheckpoint → NP (setJ (s1.updConn i g) i tx sp' c' b') := by
    intro s1 g sp' c' b' h0 h1 h2 h3 h4 hg1 hg2 h5 h6
    have hi1 : i < s1.conns.length := h0 ▸ hi
    have hc1 : s1.conn i = s.conn i := by simp only [Sys.conn, h0]
    have hN1 : NP s1 := NP_same hN h0 h1 h4 h2 fun r mf nb ls h =>
      hN.rd r mf nb ls (by simpa only [Sys.rdr, h3] using h)
    exact NP_job (NP_lm hN1 hi1 hg1 hg2) (by rw [length_upd]; exact hi1)
      ((congrArg Conn.job (conn_upd_self s1 i g hi1)).trans ((hg1 _).trans (by rw [hc1]; exact hj)))
      rfl rfl (fun _ _ h => h) rfl rfl h5 h6
  by_cases hw : s.writer = some i
  · obtain ⟨-, tx', sp', c', b', hj', hin, hst⟩ := hG.wtr i hw
    rw [hj] at hj'
    injection hj' with e1 e2 e3 e4
    subst e1 e2 e3 e4
    have hb := gs_of hgd hin
    have hk : ∀ j, j ≠ i → s.writer = some j → (none : Option Nat) = some j :=
      fun _ hji e => absurd (Option.some.inj (hw.symm.trans e)).symm hji
    cases hst with
    | s1 _ _ _ hR => rw [e_s1 _ _ _ hR.q]; exact hJ rfl rfl (fun _ _ h => h) rfl rfl (by simp [wrote, preW]) (by simp)
    | s2 h1 _ _ hR =>
      rw [e_s2 _ _ _ (u32_ne0 (fun e => h1 (List.length_eq_zero_iff.1 e)) (hR.qlen hgd hin))]
      exact hJ rfl rfl (fun _ _ h => h) rfl rfl (by simp [wrote, preW]) (by simp)
    | s3 => rw [e_s3]; exact hJ rfl rfl (fun _ _ h => h) rfl rfl (by simp [wrote, preW]) (by simp)
    | s4 _ h2 _ hR =>
      rcases so_rr appendCfg 0#u32 (u32 _) (u32 _) { s with cur := i } with
        ⟨r, hr1, -, hso⟩ | hf
      · have hq : runQ { s with cur := i } i tx = _ := hR.q
        rw [coreStep_emit _ _ _ _ _ _ _ _ _ hso, e_ws _ _ _ _ _ _ rfl hq]
        have hf1 : r.first.bv.toNat = lmx s i + 1 := hr1
        obtain ⟨nf, hwf, -⟩ := writeFrames_eq { s with cur := i } (lmx s i) _ tx.id false
          (by rw [h2]; exact (hR.base hG).2.1)
        rw [hf1, hwf]
        exact hU rfl rfl rfl rfl rfl (fun _ => rfl) (fun _ => rfl) (by simp [wrote, preW]) (by simp)
      · rw [coreStep_fail _ _ _ _ _ _ hf]; exact hN
    | s5 => rw [e_s5]; exact hJ rfl rfl (fun _ _ h => h) rfl rfl (by simp [wrote, preW]) (by simp)
    | s6 =>
      rw [e_s6]
      exact hU rfl rfl rfl rfl rfl (fun _ => rfl) (fun _ => rfl) (by simp [wrote, preW]) (by simp)
    | s7 => rw [e_s7]; exact hJ rfl rfl (fun _ _ h => h) rfl rfl (by simp [wrote, preW]) (by simp)
    | s8 r _ h2 _ _ hR =>
      rcases hR with ⟨hsv, -, rfl, -⟩ | ⟨m, hsv, hmL, hL, -, -, -, -⟩
      · cases hu : tx.undo
        · by_cases hd : tx.undone = []
          · rw [e_s8 _ _ _ _ _ hsv hu hd]
            exact hJ rfl rfl (fun _ _ h => h) rfl rfl (by simp [wrote, preW]) (by simp)
          · rw [e_s8v _ _ _ _ _ hsv hu hd]
            exact hU rfl rfl rfl rfl rfl (fun _ => rfl) (fun _ => rfl) (by simp [wrote, preW]) (by simp)
        · rw [e_s8u _ _ _ _ _ hsv hu]; exact NP_undo hN hi rfl rfl hk rfl rfl
      · have hml : m.val ≤ (s.conn i).localMax.val := by show m.val ≤ lmx s i; omega
        have hmm : s.maxFrame.val ≤ m.val := by show mf s ≤ m.val; omega
        rw [e_s8r _ _ _ _ _ m hsv hmm hml]
        exact hU rfl rfl rfl rfl rfl (fun _ => rfl) (fun _ => rfl) (by simp [wrote, preW]) (by simp)
    | c1 => rw [e_c1]; exact hJ rfl rfl (fun _ _ h => h) rfl rfl (by simp [wrote, preW]) (by simp)
    | c2 => rw [e_c2]; exact hJ rfl rfl (fun _ _ h => h) rfl rfl (by simp [wrote, preW]) (by simp)
    | c3 => rw [e_c3]; exact hJ rfl rfl (fun _ _ h => h) rfl rfl (by simp [wrote, preW]) (by simp)
    | c4 =>
      rw [e_c4 _ _ _ (u32_ne0 (fun e => hb.1 (List.length_eq_zero_iff.1 e)) hb.2.2.1)]
      exact hJ rfl rfl (fun _ _ h => h) rfl rfl (by simp [wrote, preW]) (by simp)
    | c5 h1 h2 =>
      rcases so_rr commitCfg (u32 1) (u32 tx.pages.length) 0#u32 { s with cur := i } with
        ⟨r, hr1, -, hso⟩ | hf
      · rw [coreStep_emit _ _ _ _ _ _ _ _ _ hso, e_wc _ _ _ _ _ _ rfl]
        have hf1 : r.first.bv.toNat = lmx s i + 1 := hr1
        obtain ⟨nf, hwf, -⟩ := writeFrames_eq { s with cur := i } (lmx s i) tx.pages tx.id true
          (by rw [h1]; exact h2)
        rw [hf1, hwf]
        have hs := hN.hd i tx (by rw [hj]; rfl)
        obtain ⟨rest, hr⟩ : ∃ rest, (s.conn i).script = tx :: rest :=
          ⟨_, List.eq_cons_of_mem_head? hs⟩
        refine NP_wrt hN hi
          (hU rfl rfl rfl rfl rfl (fun _ => rfl) (fun _ => rfl) (by simp [wrote, preW]) (by simp))
          rfl rfl ?_
        simp [pend, hj, hr, wrote, preW, ids]
      · rw [coreStep_fail _ _ _ _ _ _ hf]; exact hN
    | c6 => rw [e_c6]; exact hJ rfl rfl (fun _ _ h => h) rfl rfl (by simp [wrote, preW]) (by simp)
    | c7 =>
      cases hsf : s.syncFailed
      · rw [e_c7 _ _ _ _ hsf]
        exact hJ rfl rfl (fun _ _ h => h) rfl rfl (by simp [wrote, preW]) (by simp)
      · rw [e_c7f _ _ _ _ hsf]
        exact hJ rfl rfl (fun _ _ h => h) rfl rfl (by simp [wrote, preW]) (by simp)
    | c9 =>
      rw [e_c9]
      exact hU rfl rfl rfl rfl rfl (fun _ => rfl) (fun _ => rfl) (by simp [wrote, preW]) (by simp)
    | c10 => rw [e_c10]; exact hJ rfl rfl (fun _ _ h => h) rfl rfl (by simp [wrote, preW]) (by simp)
    | c11 =>
      rw [e_c11]
      exact hU rfl rfl rfl rfl rfl (fun _ => rfl) (fun _ => rfl) (by simp [wrote, preW]) (by simp)
    | c12 => rw [e_c12]; exact hJ rfl rfl (fun _ _ h => h) rfl rfl (by simp [wrote, preW]) (by simp)
    | c13 => rw [e_c13]; exact NP_undo hN hi rfl rfl hk rfl rfl
    | c14 => rw [e_c14]; exact hJ rfl rfl hk rfl rfl (by simp [wrote, preW]) (by simp)
  · have hN' : NJ B P (s.conn i).job := hG.oth i hi hw
    rw [hj] at hN'
    obtain ⟨-, rfl, -, hpost⟩ := hN'
    cases hpost with
    | d1 rg pg =>
      rcases e_d1 s i tx rg pg with e | e <;> rw [e]
      · unfold ckptStart
        exact NP_ck0 hN hi rfl rfl rfl rfl (fun _ _ _ _ _ _ => rfl) (by rw [hj]; rfl) (by rw [hj]; rfl)
          (fun _ _ _ h => by simp at h)
          (fun c' ret h => by
            simp only [Job.wck.injEq] at h; obtain ⟨rfl, -, -⟩ := h; simp [newWck])
          (fun _ _ h => by simp at h)
      · exact hJ rfl rfl (fun _ _ h => h) rfl rfl (by simp [wrote, preW]) (by simp)
    | d2 rg pg r =>
      rcases e_d2 s i tx rg pg r with e | ⟨o, e⟩ <;> rw [e]
      · exact hN
      · exact hJ rfl rfl (fun _ _ h => h) rfl rfl (by simp [wrote, preW]) (by simp)
    | d3 o rg pg r =>
      rw [e_d3]
      exact NP_drop hN hi (by rw [hj]; rfl) rfl rfl (fun _ _ h => h) rfl rfl

theorem no_panic_holds : TursoProtocols.Props.NoPanic :=
  no_panic_of_keepsNP fun _ _ hgd hb =>
    step_keeps_np_of hgd hb (core_keeps_np hgd) wck_keeps_np pck_keeps_np

theorem savepoint_plan_ok_holds : TursoProtocols.Props.SavepointPlanOk := by
  intro sc pages errs ckpts reads s i tx c sv hgd hb hr hj hs
  obtain ⟨_, _, _, hG⟩ := G_reach (step_keeps hgd) hr
  have hok := stepsOk_of hG hgd hb (NP_reach hgd
    (step_keeps_np_of hgd hb (core_keeps_np hgd) wck_keeps_np pck_keeps_np) hr)
  obtain ⟨m, q⟩ := sv
  obtain ⟨hm, hl, he⟩ := hok.svp i tx c _ hj hs
  simp only at hm hl he
  subst he
  have hlt : ¬ (m < s.maxFrame) := by
    intro h; have : m.val < s.maxFrame.val := h; omega
  exact ⟨hl, by simp [wal_rollback.plan, hlt]⟩

end TursoProtocols.System.EndToEnd
