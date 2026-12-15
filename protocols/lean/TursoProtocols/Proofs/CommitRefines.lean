import TursoProtocols.Trusted.Props
import TursoProtocols.Proofs.Steps

open Aeneas Aeneas.Std Result ControlFlow
open turso_protocols turso_protocols.wal_commit

namespace TursoProtocols.Proofs.CommitRefines
open TursoProtocols.CommitEnv

attribute [local simp] CommitCore.step_once CommitCore.emit CommitCore.take_result
  CommitCore.after_sync CommitCore.after_header CommitCore.sync_error CommitCore.committed_range
  CommitCore.complete core.option.Option.expect core.option.Option.take
  core.option.Option.is_some core.option.Option.is_none lift bind_tc_eq System.inst

@[local simp] theorem i_wi (s : St) : inst.wal_initialized s = ok (s.initialized, s) := rfl
@[local simp] theorem i_mi (s : St) : inst.mark_initialized s =
    ok { s with initialized := true, log := s.log ++ [.markInitialized] } := rfl
@[local simp] theorem i_lm (s : St) : inst.local_max_frame s = ok (s.localMax, s) := rfl
@[local simp] theorem i_id (s : St) : inst.is_dirty s = ok (s.dirty, s) := rfl
@[local simp] theorem i_cd (s : St) : inst.clear_dirty s = ok { s with dirty := false, log := s.log ++ [.clearDirty] } := rfl
@[local simp] theorem i_pf (s : St) r : inst.publish_frames s r = ok { s with log := s.log ++ [.publishFrames r] } := rfl
@[local simp] theorem i_pc (s : St) : inst.publish_commit s = ok { s with log := s.log ++ [.publishCommit] } := rfl
@[local simp] theorem i_rl (s : St) : inst.release_locks s = ok { s with log := s.log ++ [.releaseLocks] } := rfl
@[local simp] theorem i_sc (s : St) t : inst.should_checkpoint s t = ok (s.ckpt t, s) := rfl
@[local simp] theorem i_sf (s : St) : inst.sync_failed s = ok (s.syncFailed, s) := rfl
@[local simp] theorem i_ms (s : St) : inst.mark_sync_failed s =
    ok { s with syncFailed := true, log := s.log ++ [.markSyncFailed] } := rfl

/-- The environment: one database page, one dirty page, and success for every
other effect. -/
def env0 : Env := fun _ e => match e with
  | .ReadDbSize => .DbSize (U32.ofNat 1)
  | .LoadDirtyPages => .Pages (U32.ofNat 1)
  | _ => .Ok

/-- A commit with full sync and no auto-checkpoint. -/
def cfg0 : CommitCfg :=
  { mode := .Commit, sync_full := true, data_sync_retry := false, ckpt_threshold := 0#u32,
    auto_ckpt := false, release_locks := false }

def s0 : St :=
  { initialized := true, localMax := 0#u64, dirty := false, syncFailed := false,
    ckpt := fun _ => false, log := [] }

def c0 : CommitCore := ⟨.CheckHeader, cfg0, none, 0#u32, none⟩

theorem new_c0 : CommitCore.new cfg0 = .ok c0 := by
  simp [CommitCore.new, cfg0, c0]

@[local simp] theorem add01 : (0#u64 : U64) + 1#u64 = ok 1#u64 := rfl
@[local simp] theorem add01' : (0#u64 : U64) + core.convert.num.FromU64U32.from 1#u32 = ok 1#u64 := rfl

theorem so_p (n : U32) (s : St) (cfg : CommitCfg) (hm : cfg.mode = .Commit) :
    CommitCore.step_once inst ⟨.AwaitPages n, cfg, none, 0#u32, some (.Pages 1#u32)⟩ s =
      ok (none, ⟨.ReserveRange n 1#u32, cfg, none, 0#u32, none⟩, s) := by
  have h : (1#u32 : U32) ≠ 0#u32 := by decide
  simp [hm]
  split
  · next hh => exact absurd hh h
  · rfl

theorem run_done : ∃ o s', run env0 10 c0 s0 = .ok (some (.Done o), s') ∧ Call.publishCommit ∈ s'.log := by
  repeat (first
    | (rw [Proofs.step_eq, so_p] <;> simp [c0, cfg0, s0, env0])
    | (rw [Proofs.step_eq]; simp [c0, cfg0, s0, env0])
    | (rw [run]; simp [c0, cfg0, s0, env0]))

theorem commit_done_reachable_holds : Props.CommitDoneReachable := by
  obtain ⟨o, s', h, hp⟩ := run_done
  exact ⟨env0, cfg0, c0, s0, s', 10, o, fun _ e => by cases e <;> rfl, rfl, rfl, new_c0, rfl, h, hp⟩

@[local simp] theorem conn_cur (s : System.Sys) (i : Nat) : ({ s with cur := i }).conn i = s.conn i := rfl

theorem upd_dirty_false (x : System.Sys) (i : Nat) :
    ((x.updConn i fun c => { c with dirty := false }).conn i).dirty = false := by
  simp only [System.Sys.updConn, System.Sys.conn, System.setAt, List.getD_eq_getElem?_getD,
    List.getElem?_modify]
  cases x.conns[i]? <;> rfl

theorem upd_lm_dirty (x : System.Sys) (i : Nat) (r : U64) :
    ((x.updConn i fun c => { c with localMax := r }).conn i).dirty = (x.conn i).dirty := by
  simp only [System.Sys.updConn, System.Sys.conn, System.setAt, List.getD_eq_getElem?_getD,
    List.getElem?_modify]
  cases x.conns[i]? <;> rfl

set_option hygiene false in
/-- Closes a case of `commit_refines_holds` where both sides of `h` and of the
goal are one concrete result. -/
macro "fin" h:ident : tactic => `(tactic| (
  (try simp at $h:ident ⊢)
  (try (rcases $h:ident with ⟨rfl, rfl, rfl⟩))
  (try (exact ⟨_, rfl, by simp [upd_dirty_false, upd_lm_dirty, *], by simp [*]⟩))
  (try (refine ⟨rfl, rfl, ?_, ?_⟩ <;> first | rfl | simp [upd_dirty_false, upd_lm_dirty, *] <;> done))))

set_option maxHeartbeats 4000000 in
theorem commit_refines_holds : Props.CommitRefines := by
  intro s s' i c c' t l h
  rcases c with ⟨ph, ⟨_ | _, sf, dsr, thr, ac, rl⟩, _ | rg, pg, _ | (_ | d | n | e)⟩ <;>
    cases ph <;> simp at h ⊢
  all_goals (repeat' (split_ifs at h ⊢))
  all_goals (try (cases dsr <;> simp [massert] at h ⊢))
  all_goals (try (simp only [Proofs.bind_eq_ok] at h; obtain ⟨a, ha, b, hb, h⟩ := h; simp [ha, hb] at h ⊢))
  all_goals (try (split at h <;> split <;> (try simp_all) <;> done))
  all_goals fin h
  all_goals (split at h <;> fin h)


end TursoProtocols.Proofs.CommitRefines
