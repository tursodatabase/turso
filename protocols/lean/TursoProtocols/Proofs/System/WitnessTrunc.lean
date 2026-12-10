import TursoProtocols.Proofs.System.Witness
import TursoProtocols.Trusted.Props

/-! # A witness run for a TRUNCATE checkpoint

One writer commits one transaction. Then the same connection starts a standalone
checkpoint in mode `.Truncate none`. The checkpoint copies the frame, takes the
restart slots, syncs the database file and gets to the pager phase
`TruncateWal`, where it restarts the WAL and emits `TruncateWal`. -/

open Aeneas Aeneas.Std Result
open turso_protocols turso_protocols.wal_commit

namespace TursoProtocols.System.WitnessTrunc
open TursoProtocols.System TursoProtocols.System.EndToEnd TursoProtocols.System.CkLoops
open TursoProtocols.System.Witness
open turso_protocols.wal_checkpoint (WalCkptCore PagerCkptCore CkptMode)

attribute [local simp] CommitCore.step_once CommitCore.emit CommitCore.take_result
  CommitCore.after_sync CommitCore.after_header CommitCore.sync_error CommitCore.committed_range
  CommitCore.complete core.option.Option.expect core.option.Option.take
  core.option.Option.is_some core.option.Option.is_none System.inst lift bind_tc_eq
attribute [local simp] u32_0 u32_1 u64_0 U32.rMax NU_val c32_1 c32_2 c64_0 c64_1 c64_NU u64_1

/-- Evaluates one `step_once` of a checkpoint core on a concrete `CkSh`, with
the restart paths. -/
local macro "ck_eval" : tactic => `(tactic| (
  simp [WalCkptCore.step_once, WalCkptCore.start, WalCkptCore.emit, WalCkptCore.take_result,
    WalCkptCore.finish, WalCkptCore.finalize, WalCkptCore.determine_result,
    PagerCkptCore.step_once, PagerCkptCore.emit, PagerCkptCore.take_result, PagerCkptCore.after_publish,
    PagerCkptCore.finish_restart, wal_checkpoint.finish_restart,
    wal_checkpoint.max_safe_frame, wal_checkpoint.max_safe_frame_loop,
    wal_checkpoint.lock_restart, wal_checkpoint.lock_restart_loop0,
    wal_checkpoint.restarts_log, wal_checkpoint.requires_all, wal_checkpoint.is_truncate,
    walCkInst, ckSlotsInst, pagerCkInst, restartInst, applyRestart, unlockRestart, restartMarks,
    massert, lift, core.option.Option.take,
    add01, sub10, sub11]
  repeat
    rw [loop]
    simp [wal_checkpoint.max_safe_frame_loop.body, wal_checkpoint.lock_restart_loop0.body,
      slotsInst, lift, massert, wal_read.READ_SLOTS,
      add_1_1, add_2_1, add_3_1, add_4_1, add01]))

/-- The checkpoint part after the commit of `tx1`. -/
def K0 : CkSh := ⟨1#u64, 0, none, false, false, restartMarks, List.replicate 5 false, List.replicate 5 0, [(0, 1)], 1, 0⟩
/-- After the guard: slot 1 moved up to frame 1. -/
def KT : CkSh := ⟨1#u64, 0, none, true, true, [u32 0, u32 1, NU, NU, NU], List.replicate 5 false, List.replicate 5 0, [(0, 1)], 1, 0⟩
/-- After `lock_restart`: slots 1..4 held exclusively. -/
def KR : CkSh := ⟨1#u64, 0, none, true, true, [u32 0, NU, NU, NU, NU], [false, true, true, true, true],
  List.replicate 5 0, [(0, 1)], 1, 0⟩
/-- After `finish_restart`: the new WAL generation. -/
def KA : CkSh := ⟨0#u64, 0, none, true, true, restartMarks, List.replicate 5 false, List.replicate 5 0, [], 0, 1⟩

def cfgT : wal_checkpoint.WalCkptCfg := { mode := .Truncate none, sync_off := false, held_lock := false }
def wt (ph : wal_checkpoint.WalCkptPhase) (wm : U64) (r : Option wal_checkpoint.WalCkptEffectResult) :
    WalCkptCore := ⟨ph, cfgT, 1#u64, 1#u64, wm, true, r⟩
def rrT : wal_checkpoint.CkptResult :=
  { wal_max := 1#u64, total := 1#u64, backfilled := 1#u64, restart_held := true, guard_held := true }
def cfgPT : wal_checkpoint.PagerCkptCfg := { mode := .Truncate none, sync_off := false }
def pt (ph : wal_checkpoint.PagerCkptPhase) (r : Option wal_checkpoint.PagerCkptEffectResult) :
    PagerCkptCore := ⟨ph, cfgPT, rrT, r⟩
/-- The WAL result before the pager core takes the restart slots. -/
def rr0 : wal_checkpoint.CkptResult := { rrT with restart_held := false }
/-- The pager core before `LockRestart`. -/
def pt0 (ph : wal_checkpoint.PagerCkptPhase) (r : Option wal_checkpoint.PagerCkptEffectResult) :
    PagerCkptCore := ⟨ph, cfgPT, rr0, r⟩
/-- The pager core after the `TruncateWal` step. -/
def ptA : PagerCkptCore := ⟨.AwaitTruncateWal, cfgPT, rr0, none⟩

theorem w1 : WalCkptCore.step_once walCkInst (newWck (.Truncate none)) K0 =
    ok (some (.Emit (.PrepareBackfill 1#u64 1#u64)), wt .AwaitPages 0#u64 none, KT) := by
  simp [newWck, K0, KT, wt, cfgT]
  ck_eval
theorem w2 : WalCkptCore.step_once walCkInst (wt .AwaitPages 0#u64 (some (.Pages 1#u64))) KT =
    ok (some (.Emit .SyncWal), wt .AwaitSyncWal 0#u64 none, KT) := by
  simp [wt, cfgT]; ck_eval
theorem w5 : WalCkptCore.step_once walCkInst (wt .AwaitSyncWal 0#u64 (some .Ok)) KT =
    ok (some (.Emit .Backfill), wt .AwaitBackfill 0#u64 none, KT) := by
  simp [wt, cfgT]; ck_eval
theorem w6 : WalCkptCore.step_once walCkInst (wt .AwaitBackfill 0#u64 (some .Ok)) KT =
    ok (none, wt .DetermineResult 0#u64 none, KT) := by
  simp [wt, cfgT]; ck_eval
theorem w7 : WalCkptCore.step_once walCkInst (wt .DetermineResult 0#u64 none) KT =
    ok (none, wt .Finalize 1#u64 none, KT) := by
  simp [wt, cfgT, KT]; ck_eval
theorem w8 : WalCkptCore.step_once walCkInst (wt .Finalize 1#u64 none) KT =
    ok (some (.Done rr0), wt .Done 1#u64 none, KT) := by
  simp [wt, cfgT, rr0, rrT]; ck_eval
theorem p1 : PagerCkptCore.step_once pagerCkInst (newPck (.Truncate none) rr0) KT =
    ok (some (.Emit .TruncateDb), pt0 .AwaitTruncateDb none, KT) := by
  simp [newPck, pt0, cfgPT, rr0, rrT]; ck_eval
theorem p2 : PagerCkptCore.step_once pagerCkInst (pt0 .AwaitTruncateDb (some .Ok)) KT =
    ok (some (.Emit .SyncDb), pt0 .AwaitSyncDb none, KT) := by
  simp [pt0, cfgPT, rr0, rrT]; ck_eval
theorem p3 : PagerCkptCore.step_once pagerCkInst (pt0 .AwaitSyncDb (some .Ok)) KT =
    ok (none, pt0 .LockRestart none, KT) := by
  simp [pt0, cfgPT, rr0, rrT]; ck_eval
theorem pL : PagerCkptCore.step_once pagerCkInst (pt0 .LockRestart none) KT =
    ok (none, pt .TruncateWal none, KR) := by
  simp [pt0, pt, cfgPT, rr0, rrT, KT, KR]; ck_eval
theorem p4 : PagerCkptCore.step_once pagerCkInst (pt .TruncateWal none) KR =
    ok (some (.Emit .TruncateWal), ptA, KA) := by
  simp [pt, ptA, cfgPT, rr0, rrT, KR, KA]; ck_eval

theorem cwT (ph : wal_checkpoint.WalCkptPhase) wm x : completeW (wt ph wm none) x = wt ph wm (some x) := by
  simp [completeW, WalCkptCore.complete, wt, massert, core.option.Option.is_none]

theorem cpT (ph : wal_checkpoint.PagerCkptPhase) x : completeP (pt0 ph none) x = pt0 ph (some x) := by
  simp [completeP, PagerCkptCore.complete, pt0, massert, core.option.Option.is_none]

theorem e_w1 (s : Sys) (i : Nat) ret (hck : s.ck = K0) :
    (wckStep gateOpts s i (newWck (.Truncate none)) ret).2 = setJob (s.setCk KT) i
      (.wck (wt .AwaitPages 0#u64 (some (.Pages (u64 ((frameRange (s.setCk KT) 1 1).map (·.page)).eraseDups.length)))) false ret) := by
  simp only [wckStep, hck, w1, Result.match.ok, wckEffect, cwT]
  rfl

theorem e_w2 (s : Sys) (i : Nat) ret p (hck : s.ck = KT) (hp : p = u64 1) (hsf : s.syncFailed = false) :
    (wckStep gateOpts s i (wt .AwaitPages 0#u64 (some (.Pages p))) ret).2 =
      setJob { s.setCk KT with ops := s.ops ++ [(⟨i, s.wal.length, none⟩ : Op)] } i (.wck (wt .AwaitSyncWal 0#u64 none) true ret) := by
  subst hp
  simp only [u64_1, wckStep, hck, w2, Result.match.ok, wckEffect, submitSync]
  simp [Sys.setCk, hsf]

theorem e_w5 (s : Sys) (i : Nat) ret (hck : s.ck = KT) :
    (wckStep gateOpts s i (wt .AwaitSyncWal 0#u64 (some .Ok)) ret).2 =
      setJob { s.setCk KT with dbVol := (frameRange (s.setCk KT) 1 1).foldl (fun (db : List (Option Nat)) (f : Frame) => db.set f.page (some f.val)) (s.setCk KT).dbVol }
        i (.wck (wt .AwaitBackfill 0#u64 (some .Ok)) false ret) := by
  simp only [wckStep, hck, w5, Result.match.ok, wckEffect, cwT]
  rfl

theorem e_w6 (s : Sys) (i : Nat) ret (hck : s.ck = KT) :
    (wckStep gateOpts s i (wt .AwaitBackfill 0#u64 (some .Ok)) ret).2 =
      setJob (s.setCk KT) i (.wck (wt .DetermineResult 0#u64 none) false ret) := by
  simp only [wckStep, hck, w6, Result.match.ok]

theorem e_w7 (s : Sys) (i : Nat) ret (hck : s.ck = KT) :
    (wckStep gateOpts s i (wt .DetermineResult 0#u64 none) ret).2 =
      setJob (s.setCk KT) i (.wck (wt .Finalize 1#u64 none) false ret) := by
  simp only [wckStep, hck, w7, Result.match.ok]

theorem e_w8 (s : Sys) (i : Nat) ret (hck : s.ck = KT) :
    (wckStep gateOpts s i (wt .Finalize 1#u64 none) ret).2 =
      setJob (s.setCk KT) i (.pck (newPck (.Truncate none) rr0) ret) := by
  simp only [wckStep, hck, w8, Result.match.ok]
  rfl

theorem e_p1 (s : Sys) (i : Nat) ret (hck : s.ck = KT) :
    ∃ l, (l, setJob (s.setCk KT) i (.pck (pt0 .AwaitTruncateDb (some .Ok)) ret)) ∈
      pckStep s i (newPck (.Truncate none) rr0) ret := by
  simp only [pckStep, hck, p1, Result.match.ok, cpT]
  exact ⟨_, List.mem_singleton_self _⟩

theorem e_p2 (s : Sys) (i : Nat) ret (hck : s.ck = KT) :
    ∃ l, (l, setJob (okS (s.setCk KT)) i (.pck (pt0 .AwaitSyncDb (some .Ok)) ret)) ∈
      pckStep s i (pt0 .AwaitTruncateDb (some .Ok)) ret := by
  simp only [pckStep, hck, p2, Result.match.ok, cpT]
  exact ⟨_, List.mem_append_left _ (List.mem_singleton_self _)⟩

theorem e_p3 (s : Sys) (i : Nat) ret (hck : s.ck = KT) :
    ∃ l, (l, setJob (s.setCk KT) i (.pck (pt0 .LockRestart none) ret)) ∈
      pckStep s i (pt0 .AwaitSyncDb (some .Ok)) ret := by
  simp only [pckStep, hck, p3, Result.match.ok]
  exact ⟨_, List.mem_singleton_self _⟩

theorem e_pL (s : Sys) (i : Nat) ret (hck : s.ck = KT) :
    ∃ l, (l, setJob (s.setCk KR) i (.pck (pt .TruncateWal none) ret)) ∈
      pckStep s i (pt0 .LockRestart none) ret := by
  simp only [pckStep, hck, pL, Result.match.ok]
  exact ⟨_, List.mem_singleton_self _⟩

theorem e_p4 (s : Sys) (i : Nat) ret (hck : s.ck = KR) (hsf : s.syncFailed = false) :
    ∃ l, (l, setJob { s.setCk KA with wal := [] } i (.pck (completeP ptA .Ok) ret)) ∈
      pckStep s i (pt .TruncateWal none) ret := by
  simp only [pckStep, hck, p4, Result.match.ok, hsf]
  exact ⟨_, List.mem_append_left _ (List.mem_singleton_self _)⟩

/-- The run: commit `tx1`, then a TRUNCATE checkpoint up to the pager phase
`TruncateWal`. -/
theorem wit_t : ∃ s, Reach [[tx1]] 1 0 1 [] s ∧ (s.conn 0).job = .pck (pt .TruncateWal none) none ∧
    s.ck = KR ∧ s.wal ≠ [] ∧ s.maxFrame = 1#u64 ∧ s.syncFailed = false := by
  refine ⟨?s, ?h, ?j, ?k, ?w, ?m, ?f⟩
  case h =>
    refine .head (step0 _ (e_begin _ 0 tx1 rfl rfl) rfl) ?_
    refine .head (step0 _ (e_c1 _ 0 tx1) rfl) ?_
    refine .head (step0 _ (e_c2 _ 0 tx1) rfl) ?_
    refine .head (step0 _ (e_c3 _ 0 tx1) rfl) ?_
    refine .head (step0 _ (e_c4 _ 0 tx1 (u32_ne0 (by simp [tx1]) (by simp [tx1]))) rfl) ?_
    refine .head (step0 _ (e_rr _ 0 tx1 rfl) rfl) ?_
    refine .head (step0 _ (e_c6 _ 0 tx1 r1) rfl) ?_
    refine .head (step0 _ (e_c7 _ 0 tx1 r1 rfl) rfl) ?_
    refine .head (step_kcheck rfl) ?_
    refine .head (step_deliver (tx := tx1) (complete_sync r1) rfl) ?_
    refine .head (step0 _ (e_c9 _ 0 tx1 r1) rfl) ?_
    refine .head (step0 _ (e_c11 _ 0 tx1 r1) rfl) ?_
    refine .head (step0 _ (e_c12 _ 0 tx1 r1) rfl) ?_
    refine .head (step0 _ (e_c14 _ 0 tx1 r1) rfl) ?_
    refine .head (step0 _ (e_d1' _ 0 tx1 _ _ (by show ¬(0 < 1 ∧ 1 + 0 < 1); omega)) rfl) ?_
    refine .head (step0 _ (e_d3 _ 0 tx1 _ _ _ _) rfl) ?_
    refine .head (step_of (i := 3) _ rfl rfl) ?_
    refine .head (step0 _ (e_w1 _ 0 _ (by rfl)) rfl) ?_
    refine .head (step0 _ (e_w2 _ 0 _ _ (by rfl) (by rfl) (by rfl)) rfl) ?_
    refine .head (step_kcheck rfl) ?_
    refine .head (step_deliverW (cwT _ _ _) rfl) ?_
    refine .head (step0 _ (e_w5 _ 0 _ (by rfl)) rfl) ?_
    refine .head (step0 _ (e_w6 _ 0 _ (by rfl)) rfl) ?_
    refine .head (step0 _ (e_w7 _ 0 _ (by rfl)) rfl) ?_
    refine .head (step0 _ (e_w8 _ 0 _ (by rfl)) rfl) ?_
    refine .head (step_pck (i := 0) Nat.zero_lt_one rfl (e_p1 _ 0 _ (by rfl))) ?_
    refine .head (step_pck (i := 0) Nat.zero_lt_one rfl (e_p2 _ 0 _ (by rfl))) ?_
    refine .head (step_pck (i := 0) Nat.zero_lt_one rfl (e_p3 _ 0 _ (by rfl))) ?_
    refine .head (step_pck (i := 0) Nat.zero_lt_one rfl (e_pL _ 0 _ (by rfl))) ?_
    exact .refl
  case j => rfl
  case k => rfl
  case w => exact List.cons_ne_nil _ _
  case m => rfl
  case f => rfl

theorem good_tx1 : GoodScripts [[tx1]] := by
  unfold GoodScripts; simp [tx1, ids]

theorem truncate_reachable_holds : TursoProtocols.Props.TruncateReachable := by
  unfold TursoProtocols.Props.TruncateReachable
  obtain ⟨s, h, hj, hk, hw, -, -⟩ := wit_t
  exact ⟨[[tx1]], 1, 0, 1, [], s, 0, pt .TruncateWal none, ptA, none, KA, good_tx1, h, hj,
    by rw [hk]; exact p4, hw⟩

theorem restart_reachable_holds : TursoProtocols.Props.RestartReachable := by
  unfold TursoProtocols.Props.RestartReachable
  obtain ⟨s, h, hj, hk, -, hm, hf⟩ := wit_t
  obtain ⟨l, hl⟩ := e_p4 s 0 none hk hf
  exact ⟨[[tx1]], 1, 0, 1, [], s, _, good_tx1, h, ⟨0, pt .TruncateWal none, none, l, hj, rfl, .inl rfl, hl⟩,
    by rw [hm]; exact Nat.zero_lt_one⟩

end TursoProtocols.System.WitnessTrunc
