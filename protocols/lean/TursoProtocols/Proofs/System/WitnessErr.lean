import TursoProtocols.Proofs.System.Witness
import TursoProtocols.Trusted.Props

set_option maxHeartbeats 400000

/-! # A witness run with a failed WAL fsync

One writer commits one transaction. The kernel fails a writeback while the WAL
fsync of the commit is in flight, so the fsync fails, `syncFailed` is set, the
commit core ends with `Failed` and the connection goes idle. -/

open Aeneas Aeneas.Std Result
open turso_protocols turso_protocols.wal_commit

namespace TursoProtocols.System.WitnessErr
open TursoProtocols.System TursoProtocols.System.EndToEnd TursoProtocols.System.Witness

/-- The state after a writeback failure while the first WAL fsync is in flight. -/
def kf (s : Sys) : Sys :=
  { s with wal := dropVolatile s.wal, errPending := true, errs := s.errs - 1 }

theorem step_kfail {s : Sys} (h : (succs gateOpts s)[0]? = some (.kfail 0, kf s)) :
    Step gateOpts s (kf s) :=
  step_of _ rfl h

/-- The state after the kernel check of the first WAL fsync in flight reports
the pending writeback error. -/
def kcE (s : Sys) : Sys :=
  { s with errPending := false,
           ops := s.ops.set 0 { s.ops.getD 0 ⟨0, 0, none⟩ with res := some false } }

theorem step_kcheckE {s : Sys} (h : (succs gateOpts s)[0]? = some (.kcheck 0, kcE s)) :
    Step gateOpts s (kcE s) :=
  step_of _ rfl h

theorem complete_syncE (r : FrameRange) :
    complete ⟨.AwaitSync, commitCfg, some r, 0#u32, none⟩ (.Err .Effect) =
      ⟨.AwaitSync, commitCfg, some r, 0#u32, some (.Err .Effect)⟩ := by
  simp [complete, CommitCore.complete, massert, core.option.Option.is_none]

theorem step_deliverE {s : Sys} {tx : Tx} {c c' : CommitCore} (hc : complete c (.Err .Effect) = c')
    (h : (succs gateOpts s)[0]? = some (.deliver 0,
      setJ { s with ops := s.ops.eraseIdx 0, syncFailed := true } 0 tx false (complete c (.Err .Effect)) false)) :
    Step gateOpts s (setJ { s with ops := s.ops.eraseIdx 0, syncFailed := true } 0 tx false c' false) :=
  step_of _ (by rw [hc]) h

/-- When the only writer connection ends its job, every writer connection is idle. -/
theorem idle_all (s : Sys) (hl : s.conns.length = 1) :
    ∀ i < (s.updConn 0 fun k => { k with job := .idle, script := k.script.drop 1 }).conns.length,
      ((s.updConn 0 fun k => { k with job := .idle, script := k.script.drop 1 }).conn i).job = .idle := by
  intro i hi
  have hi0 : i = 0 := by simp [Sys.updConn, setAt, hl] at hi; omega
  subst hi0
  rcases hc : s.conns with _ | ⟨c, _ | ⟨d, t⟩⟩ <;> rw [hc] at hl
  · simp at hl
  · simp [Sys.updConn, Sys.conn, setAt, hc]
  · simp at hl

theorem fsync_fail_reachable_holds : TursoProtocols.Props.FsyncFailReachable := by
  refine ⟨[[tx1]], 1, 1, 0, [], ?s, ?g, ?h, ?p⟩
  case g => refine ⟨?_, ?_, ?_⟩ <;> simp [ids, tx1]
  case h =>
    refine .head (step0 _ (e_begin _ 0 tx1 rfl) rfl) ?_
    refine .head (step0 _ (e_c1 _ 0 tx1) rfl) ?_
    refine .head (step0 _ (e_c2 _ 0 tx1) rfl) ?_
    refine .head (step0 _ (e_c3 _ 0 tx1) rfl) ?_
    refine .head (step0 _ (e_c4 _ 0 tx1 (u32_ne0 (by simp [tx1]) (by simp [tx1]))) rfl) ?_
    refine .head (step0 _ (e_rr _ 0 tx1 rfl) rfl) ?_
    refine .head (step0 _ (e_c6 _ 0 tx1 r1) rfl) ?_
    refine .head (step0 _ (e_c7 _ 0 tx1 r1 rfl) rfl) ?_
    refine .head (step_kfail rfl) ?_
    refine .head (step_kcheckE rfl) ?_
    refine .head (step_deliverE (tx := tx1) (complete_syncE r1) rfl) ?_
    refine .head (step0 _ (e_c10 _ 0 tx1 r1 _) rfl) ?_
    refine .head (step0 _ (e_c13 _ 0 tx1 r1 _) rfl) ?_
    exact .refl
  case p =>
    refine ⟨rfl, ?_, rfl, idle_all _ rfl⟩
    show [1] ≠ []
    exact List.cons_ne_nil _ _

end TursoProtocols.System.WitnessErr
