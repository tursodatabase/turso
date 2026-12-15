import TursoProtocols.Trusted.Props
import TursoProtocols.Proofs.System.WitnessSpill

set_option maxHeartbeats 800000

/-! # A transaction rolls back after its spill

The run of `WitnessSpill` up to the end of the append core, with a transaction
that has `undo = true`. The connection then runs `ROLLBACK`: it releases the
write lock, and spill frame 1 stays in the WAL above `maxFrame`. -/

open Aeneas Aeneas.Std Result
open turso_protocols turso_protocols.wal_commit

namespace TursoProtocols.System.WitnessRollback
open TursoProtocols.System TursoProtocols.System.EndToEnd TursoProtocols.System.Witness
open TursoProtocols.System.WitnessSpill

/-- The transaction: spill page 0, commit page 0, then `ROLLBACK`. -/
def tU : Tx := ⟨1, [0], [0], true, []⟩

theorem rollback_reachable_holds : TursoProtocols.Props.RollbackReachable := by
  refine ⟨[[tU]], 1, 0, 0, [1], ?s, tU, by simp [GoodScripts, tU, ids], ?h, ⟨[tU], by simp, by simp⟩,
    by simp [tU], rfl, ?w, ?p⟩
  case h =>
    refine .head (step_rload (i := 1) (r := 0) rfl) ?_
    refine .head (step_of (i := 1) _ (congrArg Prod.snd (e_rb0 _ 0 rfl rfl rfl rfl)) rfl) ?_
    refine .head (step0 _ (e_sb _ 0 tU rfl) rfl) ?_
    refine .head (step0 _ (e_s1 _ 0 tU (Q := tU.spill) (by rfl)) rfl) ?_
    refine .head (step0 _ (e_s2 _ 0 tU (u32_ne0 (by decide) (by decide))) rfl) ?_
    refine .head (step0 _ (e_s3 _ 0 tU _) rfl) ?_
    refine .head (step0 _ (e_s4 _ 0 tU rfl rfl rfl) rfl) ?_
    refine .head (step0 _ (e_s5 _ 0 tU r1 _) rfl) ?_
    refine .head (step0 _ (e_s6 _ 0 tU r1 _) rfl) ?_
    refine .head (step0 _ (e_s7 _ 0 tU r1 _) rfl) ?_
    refine .head (step0 _ (e_s8u _ 0 tU r1 _ rfl rfl) rfl) ?_
    exact .refl
  case w => rfl
  case p => exact ⟨0, by decide, rfl⟩

end TursoProtocols.System.WitnessRollback
