import TursoProtocols.Trusted.Props
import TursoProtocols.Proofs.System.Witness

/-! # A slot-0 reader after a backfill

One writer commits one transaction. A Passive checkpoint then backfills the
frame and ends, so `nbackfill = maxFrame = 1` and the checkpoint lock is free.
Then a reader takes read slot 0 (protocols/src/wal_read.rs:66). -/

open Aeneas Aeneas.Std Result
open turso_protocols turso_protocols.wal_commit

namespace TursoProtocols.System.WitnessR0
open TursoProtocols.System TursoProtocols.System.EndToEnd TursoProtocols.System.CkLoops
open TursoProtocols.System.Witness
open turso_protocols.wal_checkpoint (WalCkptCore PagerCkptCore CkptMode)

attribute [local simp] CommitCore.step_once CommitCore.emit CommitCore.take_result
  CommitCore.after_sync CommitCore.after_header CommitCore.sync_error CommitCore.committed_range
  CommitCore.complete core.option.Option.expect core.option.Option.take
  core.option.Option.is_some core.option.Option.is_none System.inst lift bind_tc_eq
attribute [local simp] u32_0 u32_1 u64_0 U32.rMax NU_val c32_1 c32_2 c64_0 c64_1 c64_NU u64_1

/-- Evaluates one `step_once` of a checkpoint core on a concrete `CkSh`. -/
local macro "ck_eval" : tactic => `(tactic| (
  simp [WalCkptCore.step_once, WalCkptCore.start, WalCkptCore.emit, WalCkptCore.take_result,
    WalCkptCore.finish, WalCkptCore.finalize, WalCkptCore.determine_result,
    PagerCkptCore.step_once, PagerCkptCore.emit, PagerCkptCore.take_result, PagerCkptCore.after_publish,
    wal_checkpoint.max_safe_frame, wal_checkpoint.max_safe_frame_loop,
    wal_checkpoint.restarts_log, wal_checkpoint.requires_all, wal_checkpoint.is_truncate,
    walCkInst, ckSlotsInst, pagerCkInst, massert, lift, core.option.Option.take,
    add01, sub10, sub11]
  repeat
    rw [loop]
    simp [wal_checkpoint.max_safe_frame_loop.body, slotsInst, lift, massert, wal_read.READ_SLOTS,
      add_1_1, add_2_1, add_3_1, add_4_1, add01]))

/-- The checkpoint part after the commit of `tx1`. -/
def J0 : CkSh := ⟨1#u64, 0, none, false, false, restartMarks, List.replicate 5 false, List.replicate 5 0, [(0, 1)], 1, 0⟩
/-- The checkpoint part under the checkpoint guard. -/
def J0L : CkSh := ⟨1#u64, 0, none, true, false, [u32 0, u32 1, NU, NU, NU], List.replicate 5 false, List.replicate 5 0, [(0, 1)], 1, 0⟩
def rr0 : wal_checkpoint.CkptResult :=
  { wal_max := 1#u64, total := 1#u64, backfilled := 1#u64, restart_held := false, guard_held := true }
def pc0 (ph : wal_checkpoint.PagerCkptPhase) (r : Option wal_checkpoint.PagerCkptEffectResult) :
    PagerCkptCore := ⟨ph, cfgPP, rr0, r⟩

theorem v1 : WalCkptCore.step_once walCkInst (newWck (.Passive none)) J0 =
    ok (some (.Emit (.PrepareBackfill 1#u64 1#u64)), wc .AwaitPages 0#u64 none, J0L) := by
  simp [newWck, J0, J0L, wc, cfgP, restartMarks]
  ck_eval

theorem v2 : WalCkptCore.step_once walCkInst (wc .AwaitPages 0#u64 (some (.Pages 1#u64))) J0L =
    ok (some (.Emit .SyncWal), wc .AwaitSyncWal 0#u64 none, J0L) := by
  simp [wc, cfgP]; ck_eval
theorem v5 : WalCkptCore.step_once walCkInst (wc .AwaitSyncWal 0#u64 (some .Ok)) J0L =
    ok (some (.Emit .Backfill), wc .AwaitBackfill 0#u64 none, J0L) := by
  simp [wc, cfgP]; ck_eval
theorem v6 : WalCkptCore.step_once walCkInst (wc .AwaitBackfill 0#u64 (some .Ok)) J0L =
    ok (none, wc .DetermineResult 0#u64 none, J0L) := by
  simp [wc, cfgP]; ck_eval
theorem v7 : WalCkptCore.step_once walCkInst (wc .DetermineResult 0#u64 none) J0L =
    ok (none, wc .Finalize 1#u64 none, J0L) := by
  simp [wc, cfgP, J0L]; ck_eval
theorem v8 : WalCkptCore.step_once walCkInst (wc .Finalize 1#u64 none) J0L =
    ok (some (.Done rr0), wc .Done 1#u64 none, J0L) := by
  simp [wc, cfgP, rr0]; ck_eval
theorem q1 : PagerCkptCore.step_once pagerCkInst (newPck (.Passive none) rr0) J0L =
    ok (some (.Emit .SyncDb), pc0 .AwaitSyncDb none, J0L) := by
  simp [newPck, pc0, cfgPP, rr0]; ck_eval
theorem q2 : PagerCkptCore.step_once pagerCkInst (pc0 .AwaitSyncDb (some .Ok)) J0L =
    ok (some (.Emit (.PublishProof 1#u64)), pc0 .AwaitProof none, J0L) := by
  simp [pc0, cfgPP, rr0]; ck_eval
theorem q3 : PagerCkptCore.step_once pagerCkInst (pc0 .AwaitProof (some .Ok)) J0L =
    ok (none, pc0 .Finalize none, { J0L with nbackfill := 1 }) := by
  simp [pc0, cfgPP, rr0, J0L]; ck_eval
/-- The checkpoint part after the checkpoint ends. -/
def J1 : CkSh := ⟨1#u64, 1, none, false, false, [u32 0, u32 1, NU, NU, NU], List.replicate 5 false, List.replicate 5 0, [(0, 1)], 1, 0⟩

theorem q4 : ∃ c', PagerCkptCore.step_once pagerCkInst (pc0 .Finalize none) { J0L with nbackfill := 1 } =
    ok (some .Done, c', J1) := by
  simp [pc0, cfgPP, rr0, J0L, J1]; ck_eval
  simp [PagerCkptCore.finish_restart, releaseGuard, unlockRestart]

theorem e_v1 (s : Sys) (i : Nat) ret (hck : s.ck = J0) :
    (wckStep gateOpts s i (newWck (.Passive none)) ret).2 = setJob (s.setCk J0L) i
      (.wck (wc .AwaitPages 0#u64 (some (.Pages (u64 ((frameRange (s.setCk J0L) 1 1).map (·.page)).eraseDups.length)))) false ret) := by
  simp only [wckStep, hck, v1, Result.match.ok, wckEffect, cw]
  rfl

theorem e_v2 (s : Sys) (i : Nat) ret p (hck : s.ck = J0L) (hp : p = u64 1) (hsf : s.syncFailed = false) :
    (wckStep gateOpts s i (wc .AwaitPages 0#u64 (some (.Pages p))) ret).2 =
      setJob { s.setCk J0L with ops := s.ops ++ [(⟨i, s.wal.length, none⟩ : Op)] } i (.wck (wc .AwaitSyncWal 0#u64 none) true ret) := by
  subst hp
  simp only [u64_1, wckStep, hck, v2, Result.match.ok, wckEffect, submitSync]
  simp [Sys.setCk, hsf]

theorem e_v5 (s : Sys) (i : Nat) ret (hck : s.ck = J0L) :
    (wckStep gateOpts s i (wc .AwaitSyncWal 0#u64 (some .Ok)) ret).2 =
      setJob { s.setCk J0L with dbVol := (frameRange (s.setCk J0L) 1 1).foldl (fun (db : List (Option Nat)) (f : Frame) => db.set f.page (some f.val)) (s.setCk J0L).dbVol }
        i (.wck (wc .AwaitBackfill 0#u64 (some .Ok)) false ret) := by
  simp only [wckStep, hck, v5, Result.match.ok, wckEffect, cw]
  rfl

theorem e_v6 (s : Sys) (i : Nat) ret (hck : s.ck = J0L) :
    (wckStep gateOpts s i (wc .AwaitBackfill 0#u64 (some .Ok)) ret).2 =
      setJob (s.setCk J0L) i (.wck (wc .DetermineResult 0#u64 none) false ret) := by
  simp only [wckStep, hck, v6, Result.match.ok]

theorem e_v7 (s : Sys) (i : Nat) ret (hck : s.ck = J0L) :
    (wckStep gateOpts s i (wc .DetermineResult 0#u64 none) ret).2 =
      setJob (s.setCk J0L) i (.wck (wc .Finalize 1#u64 none) false ret) := by
  simp only [wckStep, hck, v7, Result.match.ok]

theorem e_v8 (s : Sys) (i : Nat) ret (hck : s.ck = J0L) :
    (wckStep gateOpts s i (wc .Finalize 1#u64 none) ret).2 =
      setJob (s.setCk J0L) i (.pck (newPck (.Passive none) rr0) ret) := by
  simp only [wckStep, hck, v8, Result.match.ok]
  rfl

theorem cp0 (ph : wal_checkpoint.PagerCkptPhase) x : completeP (pc0 ph none) x = pc0 ph (some x) := by
  simp [completeP, PagerCkptCore.complete, pc0, massert, core.option.Option.is_none]

theorem e_q1 (s : Sys) (i : Nat) ret (hck : s.ck = J0L) :
    ∃ l, (l, setJob (okS (s.setCk J0L)) i (.pck (pc0 .AwaitSyncDb (some .Ok)) ret)) ∈
      pckStep s i (newPck (.Passive none) rr0) ret := by
  simp only [pckStep, hck, q1, Result.match.ok, cp0]
  exact ⟨_, List.mem_append_left _ (List.mem_singleton_self _)⟩

theorem e_q2 (s : Sys) (i : Nat) ret (hck : s.ck = J0L) :
    ∃ l, (l, setJob (s.setCk J0L) i (.pck (pc0 .AwaitProof (some .Ok)) ret)) ∈
      pckStep s i (pc0 .AwaitSyncDb (some .Ok)) ret := by
  simp only [pckStep, hck, q2, Result.match.ok, cp0]
  exact ⟨_, List.mem_singleton_self _⟩

theorem e_q3 (s : Sys) (i : Nat) ret (hck : s.ck = J0L) :
    ∃ l, (l, setJob (s.setCk { J0L with nbackfill := 1 }) i (.pck (pc0 .Finalize none) ret)) ∈
      pckStep s i (pc0 .AwaitProof (some .Ok)) ret := by
  simp only [pckStep, hck, q3, Result.match.ok]
  exact ⟨_, List.mem_singleton_self _⟩

theorem e_q4 (s : Sys) (i : Nat) ret (hck : s.ck = { J0L with nbackfill := 1 }) :
    ∃ l, (l, ckptEnd (s.setCk J1) i ret true) ∈ pckStep s i (pc0 .Finalize none) ret := by
  obtain ⟨c', h⟩ := q4
  simp only [pckStep, hck, h, Result.match.ok]
  exact ⟨_, List.mem_singleton_self _⟩

theorem crs_db1 (c : CkSh) (hw : c.slotW.getD 0 false = false) (hl : c.ckptLock = false) :
    wal_read.claim_read_slot (readSlotsInst true) c 1#u64 1#u64 =
      ok (some .DbFile, { c with slotR := c.slotR.modify 0 (· + 1) }) := by
  have hw' : c.slotW[0]?.getD false = false := by simpa [List.getD_eq_getElem?_getD] using hw
  unfold wal_read.claim_read_slot
  simp [lift, massert, readSlotsInst, slotsInst, hw', hl]

theorem e_rb01 (s : Sys) (r ls : Nat) (hm : s.maxFrame = 1#u64) (hn : s.nbackfill = 1)
    (hw : s.slotW.getD 0 false = false) (hl : s.ckptLock = false) (hls : lastSeq s = ls) :
    rbeginStep s r 1 1 ls = (.rbegin r, (s.setCk { s.ck with slotR := s.slotR.modify 0 (· + 1) }).updRdr r
      fun d => { d with st := .active 0 1 1 }) := by
  unfold rbeginStep
  rw [show s.ck = { s.ck with maxFrame := 1#u64 } by simp [Sys.ck, hm]]
  rw [hm, hn, hls, u64_1]
  simp only [show ((1#u64 : U64).val == 1) = true from rfl, beq_self_eq_true, Bool.and_self]
  rw [crs_db1 _ hw hl]
  simp [Sys.ck]

theorem reader0_backfill_reachable_holds : TursoProtocols.Props.Reader0BackfillReachable := by
  refine ⟨[[tx1]], 1, 0, 1, [1], ?s, 0, 1, 1, by simp [GoodScripts, tx1, ids], ?h, ?a, ?p⟩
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
    refine .head (step0 _ (e_d1' _ 0 tx1 _ _ (by simp; rfl)) rfl) ?_
    refine .head (step0 _ (e_d3 _ 0 tx1 _ _ _ _) rfl) ?_
    refine .head (step0 _ rfl rfl) ?_
    refine .head (step0 _ (e_v1 _ 0 _ (by rfl)) rfl) ?_
    refine .head (step0 _ (e_v2 _ 0 _ _ (by rfl) (by rfl) (by rfl)) rfl) ?_
    refine .head (step_kcheck rfl) ?_
    refine .head (step_deliverW (cw _ _ _) rfl) ?_
    refine .head (step0 _ (e_v5 _ 0 _ (by rfl)) rfl) ?_
    refine .head (step0 _ (e_v6 _ 0 _ (by rfl)) rfl) ?_
    refine .head (step0 _ (e_v7 _ 0 _ (by rfl)) rfl) ?_
    refine .head (step0 _ (e_v8 _ 0 _ (by rfl)) rfl) ?_
    refine .head (step_pck (i := 0) Nat.one_pos rfl (e_q1 _ 0 _ (by rfl))) ?_
    refine .head (step_pck (i := 0) Nat.one_pos rfl (e_q2 _ 0 _ (by rfl))) ?_
    refine .head (step_pck (i := 0) Nat.one_pos rfl (e_q3 _ 0 _ (by rfl))) ?_
    refine .head (step_pck (i := 0) Nat.one_pos rfl (e_q4 _ 0 _ (by rfl))) ?_
    refine .head (step_rload (i := 0) (r := 0) rfl) ?_
    refine .head (step0 _ (congrArg Prod.snd (e_rb01 _ 0 _ rfl rfl rfl rfl rfl)) rfl) ?_
    exact .refl
  case a => rfl
  case p => exact Nat.one_pos

end TursoProtocols.System.WitnessR0
