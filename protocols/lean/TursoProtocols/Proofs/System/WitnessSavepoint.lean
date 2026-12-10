import TursoProtocols.Trusted.Props
import TursoProtocols.Proofs.System.WitnessSpill

set_option maxHeartbeats 800000

/-! # A transaction that rolls back to a savepoint is acked

The run of `WitnessSpill`, with one more append run. A reader takes read slot 0
on the empty WAL. The writer writes its spill page 0 to frame 1, takes a
savepoint at frame 1, writes page 1 to frame 2, rolls back to the savepoint and
commits page 0 to frame 2. The PASSIVE auto-checkpoint cannot take the guard
because the reader holds slot 0, so the transaction is acked. -/

open Aeneas Aeneas.Std Result
open turso_protocols turso_protocols.wal_commit

namespace TursoProtocols.System.WitnessSavepoint
open TursoProtocols.System TursoProtocols.System.EndToEnd TursoProtocols.System.Witness
open TursoProtocols.System.WitnessSpill
open TursoProtocols.System.Durability (cacheFrames)

attribute [local simp] CommitCore.step_once CommitCore.emit CommitCore.take_result
  CommitCore.after_sync CommitCore.after_header CommitCore.sync_error CommitCore.committed_range
  CommitCore.complete core.option.Option.expect core.option.Option.take
  core.option.Option.is_some core.option.Option.is_none System.inst lift bind_tc_eq

/-- The transaction: spill page 0, the dropped page 1, then commit page 0. -/
def tV : Tx := ⟨1, [0], [0], false, [1]⟩

theorem e_s4v (s : Sys) (i : Nat) (tx : Tx) (h : (s.conn i).localMax = 1#u64) (hl : tx.undone.length = 1)
    (hv : (s.conn i).svp.isSome = true) :
    (coreStep gateOpts s i tx true ⟨.ReserveRange 0#u32 (u32 tx.undone.length), appendCfg, none, u32 tx.undone.length, none⟩).2 =
      setJ (({ writeFrames { s with cur := i } 2 tx.undone tx.id false with
          cache := (cacheFrames (writeFrames { s with cur := i } 2 tx.undone tx.id false) 2 tx.undone).cache,
          cacheHw := (cacheFrames (writeFrames { s with cur := i } 2 tx.undone tx.id false) 2 tx.undone).cacheHw }).updConn i
          fun k => { k with dirty := true })
        i tx true ⟨.AwaitWrites, appendCfg, some r2, u32 tx.undone.length, some .Ok⟩ false := by
  have hl' : ({ s with cur := i }.conn { s with cur := i }.cur).localMax = 1#u64 := h
  rw [hl]
  rw [coreStep_emit gateOpts s i tx true _ ⟨.AwaitWrites, appendCfg, some r2, u32 1, none⟩ { s with cur := i }
    (.WriteFrames r2 0#u32) (by simp [hl', add11, add11', r2])]
  rw [e_ws { s with cur := i } _ _ _ _ _ rfl
    (show runQ { s with cur := i } i tx = tx.undone from by
      show (if (s.conn i).svp.isSome then tx.undone else tx.spill) = tx.undone; simp [hv])]; rfl

theorem savepoint_reachable_holds : TursoProtocols.Props.SavepointReachable := by
  refine ⟨[[tV]], 2, 0, 0, [1], ?s, tV, by simp [GoodScripts, tV, ids], ?h, ⟨[tV], by simp, by simp⟩,
    by simp [tV], by simp [tV, Tx.writes], ?p⟩
  case h =>
    refine .head (step_rload (i := 1) (r := 0) rfl) ?_
    refine .head (step_of (i := 1) _ (congrArg Prod.snd (e_rb0 _ 0 rfl rfl rfl rfl)) rfl) ?_
    refine .head (step0 _ (e_sb _ 0 tV rfl) rfl) ?_
    refine .head (step0 _ (e_s1 _ 0 tV (Q := tV.spill) (by rfl)) rfl) ?_
    refine .head (step0 _ (e_s2 _ 0 tV (u32_ne0 (by decide) (by decide))) rfl) ?_
    refine .head (step0 _ (e_s3 _ 0 tV _) rfl) ?_
    refine .head (step0 _ (WitnessSpill.e_s4 _ 0 tV rfl rfl rfl) rfl) ?_
    refine .head (step0 _ (e_s5 _ 0 tV r1 _) rfl) ?_
    refine .head (step0 _ (e_s6 _ 0 tV r1 _) rfl) ?_
    refine .head (step0 _ (e_s7 _ 0 tV r1 _) rfl) ?_
    refine .head (step0 _ (e_s8v _ 0 tV r1 _ rfl rfl (by simp [tV])) rfl) ?_
    refine .head (step0 _ (e_s1 _ 0 tV (Q := tV.undone) (by rfl)) rfl) ?_
    refine .head (step0 _ (e_s2 _ 0 tV (u32_ne0 (by decide) (by decide))) rfl) ?_
    refine .head (step0 _ (e_s3 _ 0 tV _) rfl) ?_
    refine .head (step0 _ (e_s4v _ 0 tV rfl rfl rfl) rfl) ?_
    refine .head (step0 _ (e_s5 _ 0 tV r2 _) rfl) ?_
    refine .head (step0 _ (e_s6 _ 0 tV r2 _) rfl) ?_
    refine .head (step0 _ (e_s7 _ 0 tV r2 _) rfl) ?_
    refine .head (step0 _ (e_s8r _ 0 tV r2 _ 1#u64 rfl (by decide) (by decide)) rfl) ?_
    refine .head (step0 _ (e_c1 _ 0 tV) rfl) ?_
    refine .head (step0 _ (e_c2 _ 0 tV) rfl) ?_
    refine .head (step0 _ (e_c3 _ 0 tV) rfl) ?_
    refine .head (step0 _ (e_c4 _ 0 tV (u32_ne0 (by decide) (by decide))) rfl) ?_
    refine .head (step0 _ (e_rr2 _ 0 tV rfl) rfl) ?_
    refine .head (step0 _ (e_c6 _ 0 tV r2) rfl) ?_
    refine .head (step0 _ (e_c7 _ 0 tV r2 rfl) rfl) ?_
    refine .head (step_kcheck rfl) ?_
    refine .head (step_deliver (tx := tV) (complete_sync r2) rfl) ?_
    refine .head (step0 _ (e_c9 _ 0 tV r2) rfl) ?_
    refine .head (step0 _ (e_c11 _ 0 tV r2) rfl) ?_
    refine .head (step0 _ (e_c12 _ 0 tV r2) rfl) ?_
    refine .head (step0 _ (e_c14 _ 0 tV r2) rfl) ?_
    refine .head (step0 _ (e_d1t _ 0 tV _ _ (by decide)) rfl) ?_
    refine .head (step0 _ (e_wbp _ 0 _ rfl rfl rfl rfl) rfl) ?_
    refine .head (step0 _ (e_ac _ 0 tV _ _) rfl) ?_
    refine .head (step0 _ (e_d3 _ 0 tV _ _ _ _) rfl) ?_
    exact .refl
  case p => decide

end TursoProtocols.System.WitnessSavepoint
