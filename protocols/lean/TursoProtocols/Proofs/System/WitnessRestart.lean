import TursoProtocols.Trusted.Props
import TursoProtocols.Proofs.System.Witness

/-! # A RESTART checkpoint while a reader is active

A reader takes read slot 0 on the empty WAL. Then an idle connection starts a
standalone RESTART checkpoint. The checkpoint cannot take the guard, because
the reader holds slot 0 (`acquire_guard`), so it ends with `Busy` and the
connection goes idle. The reader stays active during the whole run. -/

open Aeneas Aeneas.Std Result
open turso_protocols turso_protocols.wal_commit

namespace TursoProtocols.System.WitnessRestart
open TursoProtocols.System TursoProtocols.System.Witness
open turso_protocols.wal_checkpoint (WalCkptCore PagerCkptCore CkptMode)

/-- The first `step_once` of a RESTART checkpoint on an empty WAL fails when a
reader holds read slot 0. -/
theorem restart_busy (k : CkSh) (hm : k.maxFrame = 0#u64)
    (hl : k.ckptLock = false) (hr : k.slotR.getD 0 0 = 1) :
    ∃ e c', WalCkptCore.step_once walCkInst (newWck .Restart) k = ok (some (.Failed e), c', k) := by
  have hr' : k.slotR[0]?.getD 0 = 1 := by simpa [List.getD_eq_getElem?_getD] using hr
  simp [WalCkptCore.step_once, WalCkptCore.start, newWck, walCkInst, ckSlotsInst, massert,
    wal_checkpoint.restarts_log, wal_checkpoint.requires_all, hm, hl, hr',
    WalCkptCore.fail_with]

theorem e_wb (s : Sys) (i : Nat) ret (hm : s.maxFrame = 0#u64) (hl : s.ckptLock = false)
    (hr : s.slotR.getD 0 0 = 1) :
    (wckStep gateOpts s i (newWck .Restart) ret).2 = ckptEnd (s.setCk s.ck) i ret false := by
  obtain ⟨e, c', h⟩ := restart_busy s.ck hm hl hr
  simp only [wckStep, h, Result.match.ok]

theorem reader_restart_reachable_holds : TursoProtocols.Props.ReaderRestartReachable := by
  refine ⟨[[]], 0, 0, 1, [1], ?s, ?s1, ?s2, 0, 0, 0, 0, 0, newWck .Restart, false, none,
    by simp [GoodScripts, ids], ?h, ?a, ?r1, ?j1, rfl, ?r2, ?j2⟩
  case h =>
    refine .head (step_rload (i := 4) (r := 0) rfl) ?_
    refine .head (step_of (i := 4) _ (congrArg Prod.snd (e_rb0 _ 0 rfl rfl rfl rfl)) rfl) ?_
    exact .refl
  case a => rfl
  case r1 =>
    refine .head (stepA_of (step_of (i := 2) _ rfl rfl) rfl) ?_
    exact .refl
  case j1 => rfl
  case r2 =>
    refine .head (stepA_of (step0 _ (e_wb _ 0 none rfl rfl rfl) rfl) rfl) ?_
    exact .refl
  case j2 => rfl


end TursoProtocols.System.WitnessRestart
