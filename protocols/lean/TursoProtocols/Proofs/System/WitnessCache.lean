import TursoProtocols.Trusted.Props
import TursoProtocols.Proofs.System.WitnessSpill

set_option maxHeartbeats 800000

/-! # `find_frame` finds the frames of a page

The run of `WitnessSpill`: spill frame 1 and commit frame 2 are frames of
page 0, and the commit publishes max frame 2. -/

open Aeneas Aeneas.Std Result
open turso_protocols turso_protocols.wal_commit

namespace TursoProtocols.System.WitnessCache
open TursoProtocols.System TursoProtocols.System.EndToEnd TursoProtocols.System.Witness
open TursoProtocols.System.WitnessSpill

theorem cache_find_reachable_holds : TursoProtocols.Props.CacheFindReachable := by
  refine ⟨[[tS]], 1, 0, 0, [1], ?s, 0, by simp [GoodScripts, tS, ids], ?h, ?p⟩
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

end TursoProtocols.System.WitnessCache
