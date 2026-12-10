import TursoProtocols.Trusted.Props
import TursoProtocols.Proofs.System.Witness

set_option maxHeartbeats 800000

/-! # A transaction with a spill run is acked

A reader takes read slot 0 on the empty WAL. Then one writer runs a
transaction with one spill page and one commit page. The append core writes
frame 1, then the commit core writes frame 2 and syncs the WAL. The commit
starts a PASSIVE auto-checkpoint, which cannot take the guard because the
reader holds slot 0, so the commit ends with `CommittedNeedsCheckpoint` and the
transaction is acked. -/

open Aeneas Aeneas.Std Result
open turso_protocols turso_protocols.wal_commit

namespace TursoProtocols.System.WitnessSpill
open TursoProtocols.System TursoProtocols.System.EndToEnd TursoProtocols.System.Witness
open turso_protocols.wal_checkpoint (WalCkptCore PagerCkptCore CkptMode)
open TursoProtocols.System.Durability (cacheFrames)

attribute [local simp] CommitCore.step_once CommitCore.emit CommitCore.take_result
  CommitCore.after_sync CommitCore.after_header CommitCore.sync_error CommitCore.committed_range
  CommitCore.complete core.option.Option.expect core.option.Option.take
  core.option.Option.is_some core.option.Option.is_none System.inst lift bind_tc_eq

/-- The transaction: spill page 0, then commit page 0. -/
def tS : Tx := ⟨1, [0], [0], false, []⟩

theorem e_sb (s : Sys) (i : Nat) (tx : Tx) (h : tx.spill.isEmpty = false) :
    (Label.begin i, beginTx s i tx).2 =
      { (s.updConn i fun k => { k with localMax := s.maxFrame, job := .core tx true ⟨.LoadPages, appendCfg, none, 0#u32, none⟩ false, svp := none }) with writer := some i } := by
  simp [beginTx, h, newCore_append]

theorem e_s4 (s : Sys) (i : Nat) (tx : Tx) (h : (s.conn i).localMax = 0#u64) (hl : tx.spill.length = 1)
    (hv : (s.conn i).svp = none) :
    (coreStep gateOpts s i tx true ⟨.ReserveRange 0#u32 (u32 tx.spill.length), appendCfg, none, u32 tx.spill.length, none⟩).2 =
      setJ (({ writeFrames { s with cur := i } 1 tx.spill tx.id false with
          cache := (cacheFrames (writeFrames { s with cur := i } 1 tx.spill tx.id false) 1 tx.spill).cache,
          cacheHw := (cacheFrames (writeFrames { s with cur := i } 1 tx.spill tx.id false) 1 tx.spill).cacheHw }).updConn i
          fun k => { k with dirty := true })
        i tx true ⟨.AwaitWrites, appendCfg, some r1, u32 tx.spill.length, some .Ok⟩ false := by
  have hl' : ({ s with cur := i }.conn { s with cur := i }.cur).localMax = 0#u64 := h
  rw [hl]
  rw [coreStep_emit gateOpts s i tx true _ ⟨.AwaitWrites, appendCfg, some r1, u32 1, none⟩ { s with cur := i }
    (.WriteFrames r1 0#u32) (by simp [hl', add01, add01', r1])]
  rw [e_ws { s with cur := i } _ _ _ _ _ rfl
    (show runQ { s with cur := i } i tx = tx.spill from by
      show (if (s.conn i).svp.isSome then tx.undone else tx.spill) = tx.spill; simp [hv])]; rfl

/-- The first `step_once` of a PASSIVE checkpoint fails when a reader holds
read slot 0 and the WAL has frames to copy. -/
theorem passive_busy (k : CkSh) (hm : k.maxFrame = 2#u64) (hn : k.nbackfill = 0)
    (hl : k.ckptLock = false) (hr : k.slotR.getD 0 0 = 1) :
    ∃ e c', WalCkptCore.step_once walCkInst (newWck (.Passive none)) k = ok (some (.Failed e), c', k) := by
  have hr' : k.slotR[0]?.getD 0 = 1 := by simpa [List.getD_eq_getElem?_getD] using hr
  simp [WalCkptCore.step_once, WalCkptCore.start, newWck, walCkInst, ckSlotsInst, massert,
    wal_checkpoint.restarts_log, wal_checkpoint.requires_all, hm, hn, hl, hr', WalCkptCore.fail_with,
    Witness.u64_0]

theorem e_wbp (s : Sys) (i : Nat) ret (hm : s.maxFrame = 2#u64) (hn : s.nbackfill = 0)
    (hl : s.ckptLock = false) (hr : s.slotR.getD 0 0 = 1) :
    (wckStep gateOpts s i (newWck (.Passive none)) ret).2 = ckptEnd (s.setCk s.ck) i ret false := by
  obtain ⟨e, c', h⟩ := passive_busy s.ck hm hn hl hr
  simp only [wckStep, h, Result.match.ok]

theorem e_ac (s : Sys) (i : Nat) (tx : Tx) rg pg :
    (coreStep gateOpts s i tx false (complete ⟨.AwaitCheckpoint, commitCfg, rg, pg, none⟩ (.Err .Effect))).2 =
      setJ { s with cur := i } i tx false ⟨.Done .CommittedNeedsCheckpoint, commitCfg, rg, pg, none⟩ false := by
  simp [coreStep, commitCfg, complete]

theorem spill_ack_reachable_holds : TursoProtocols.Props.SpillAckReachable := by
  refine ⟨[[tS]], 1, 0, 0, [1], ?s, tS, by simp [GoodScripts, tS, ids], ?h, ⟨[tS], by simp, by simp⟩,
    by simp [tS], ?p⟩
  case h =>
    refine .head (step_rload (i := 1) (r := 0) rfl) ?_
    refine .head (step_of (i := 1) _ (congrArg Prod.snd (e_rb0 _ 0 rfl rfl rfl rfl)) rfl) ?_
    refine .head (step0 _ (e_sb _ 0 tS rfl) rfl) ?_
    refine .head (step0 _ (e_s1 _ 0 tS (Q := tS.spill) (by rfl)) rfl) ?_
    refine .head (step0 _ (e_s2 _ 0 tS (u32_ne0 (by decide) (by decide))) rfl) ?_
    refine .head (step0 _ (e_s3 _ 0 tS _) rfl) ?_
    refine .head (step0 _ (e_s4 _ 0 tS rfl rfl rfl) rfl) ?_
    refine .head (step0 _ (e_s5 _ 0 tS r1 _) rfl) ?_
    refine .head (step0 _ (e_s6 _ 0 tS r1 _) rfl) ?_
    refine .head (step0 _ (e_s7 _ 0 tS r1 _) rfl) ?_
    refine .head (step0 _ (e_s8 _ 0 tS r1 _ rfl rfl rfl) rfl) ?_
    refine .head (step0 _ (e_c1 _ 0 tS) rfl) ?_
    refine .head (step0 _ (e_c2 _ 0 tS) rfl) ?_
    refine .head (step0 _ (e_c3 _ 0 tS) rfl) ?_
    refine .head (step0 _ (e_c4 _ 0 tS (u32_ne0 (by decide) (by decide))) rfl) ?_
    refine .head (step0 _ (e_rr2 _ 0 tS rfl) rfl) ?_
    refine .head (step0 _ (e_c6 _ 0 tS r2) rfl) ?_
    refine .head (step0 _ (e_c7 _ 0 tS r2 rfl) rfl) ?_
    refine .head (step_kcheck rfl) ?_
    refine .head (step_deliver (tx := tS) (complete_sync r2) rfl) ?_
    refine .head (step0 _ (e_c9 _ 0 tS r2) rfl) ?_
    refine .head (step0 _ (e_c11 _ 0 tS r2) rfl) ?_
    refine .head (step0 _ (e_c12 _ 0 tS r2) rfl) ?_
    refine .head (step0 _ (e_c14 _ 0 tS r2) rfl) ?_
    refine .head (step0 _ (e_d1t _ 0 tS _ _ (by decide)) rfl) ?_
    refine .head (step0 _ (e_wbp _ 0 _ rfl rfl rfl rfl) rfl) ?_
    refine .head (step0 _ (e_ac _ 0 tS _ _) rfl) ?_
    refine .head (step0 _ (e_d3 _ 0 tS _ _ _ _) rfl) ?_
    exact .refl
  case p => decide


end TursoProtocols.System.WitnessSpill
