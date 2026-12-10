import TursoProtocols.Trusted.Props
import TursoProtocols.Proofs.System.EndToEnd.Main
import TursoProtocols.Proofs.System.EndToEnd.StepCore

/-! # No double result

`CompleteOk` of `Trusted/Props.lean`. -/

open Aeneas Aeneas.Std Result
open turso_protocols turso_protocols.wal_commit

namespace TursoProtocols.System.EndToEnd
open TursoProtocols.System TursoProtocols.System.Durability
open turso_protocols.wal_checkpoint (WalCkptCore PagerCkptCore)

attribute [local simp] CommitCore.step_once CommitCore.emit CommitCore.take_result
  CommitCore.after_sync CommitCore.after_header CommitCore.sync_error CommitCore.committed_range
  CommitCore.complete core.option.Option.expect core.option.Option.take
  core.option.Option.is_some core.option.Option.is_none System.inst lift bind_tc_eq

theorem wst_emit_none {s : Sys} {B : List Tx} {g : Nat} {P : List Tx} {i : Nat} {tx : Tx}
    {sp : Bool} {c c' : CommitCore} {sh k : Sys} {e : Effect}
    (hw : WSt s B g P i tx sp c false)
    (h : CommitCore.step_once inst c sh = ok (some (.Emit e), c', k)) : c'.result = none := by
  cases hw <;> crunch h <;> rfl

theorem post_emit_none {c c' : CommitCore} {sh k : Sys} {e : Effect} (hp : Post c)
    (h : CommitCore.step_once inst c sh = ok (some (.Emit e), c', k)) : c'.result = none := by
  cases hp <;> crunch h <;> rfl

theorem bind_ok_iff {α β : Type} (x : Result α) (f : α → Result β) (y : β) :
    Std.bind x f = ok y ↔ ∃ a, x = ok a ∧ f a = ok y := TursoProtocols.Proofs.bind_eq_ok x f y

/-- Splits `h : (do ...) = ok x` along the binds and branches of the code. -/
macro "dig" h:ident : tactic => `(tactic| (
  repeat' (first
    | (simp at $h:ident; done)
    | (rw [bind_ok_iff] at $h:ident; obtain ⟨⟨_, _⟩, -, $h:ident⟩ := $h:ident)
    | (rw [bind_ok_iff] at $h:ident; obtain ⟨_, -, $h:ident⟩ := $h:ident)
    | (split at $h:ident)
    | (split_ifs at $h:ident)
    | (simp at $h:ident))
  all_goals (try (obtain ⟨-, rfl, -⟩ := $h:ident))))

/-- Like `dig`, but splits matches before binds and keeps each bind equation. -/
macro "dig2" h:ident : tactic => `(tactic| (
  repeat' (first
    | (simp at $h:ident; done)
    | (split at $h:ident)
    | (split_ifs at $h:ident)
    | (rw [bind_ok_iff] at $h:ident; obtain ⟨⟨_, _⟩, hq, $h:ident⟩ := $h:ident
       try simp at hq
       try (obtain ⟨rfl, rfl⟩ := hq))
    | (rw [bind_ok_iff] at $h:ident; obtain ⟨_, hq, $h:ident⟩ := $h:ident
       try simp at hq
       try subst hq)
    | (simp at $h:ident))
  all_goals (try (obtain ⟨-, rfl, -⟩ := $h:ident))))
set_option maxHeartbeats 1000000 in
attribute [local simp] WalCkptCore.emit WalCkptCore.fail_with WalCkptCore.finish
  wal_checkpoint.restarts_log wal_checkpoint.requires_all System.walCkInst in
theorem start_emit {c c' : WalCkptCore} {sh k : CkSh} {e : wal_checkpoint.WalCkptEffect}
    (h : WalCkptCore.start walCkInst c sh = ok (some (.Emit e), c', k)) : c'.result = c.result := by
  rcases c with ⟨ph, ⟨mode, so, hl⟩, mn, mx, wm, gh, res⟩
  unfold WalCkptCore.start at h
  cases mode <;> dig h
  all_goals (try subst_vars)
  all_goals rfl

attribute [local simp] WalCkptCore.emit WalCkptCore.take_result WalCkptCore.fail_with
  WalCkptCore.determine_result WalCkptCore.finalize WalCkptCore.finish System.walCkInst
  wal_checkpoint.restarts_log wal_checkpoint.requires_all core.option.Option.take
  core.option.Option.expect in
theorem wck_emit_res {c c' : WalCkptCore} {sh k : CkSh} {e : wal_checkpoint.WalCkptEffect}
    (h : WalCkptCore.step_once walCkInst c sh = ok (some (.Emit e), c', k)) :
    c'.result = none ∨ (c.phase = .Start ∧ c'.result = c.result) := by
  rcases c with ⟨ph, cfg, mn, mx, wm, gh, res⟩
  cases ph <;> simp only [WalCkptCore.step_once] at h
  case Start => exact .inr ⟨rfl, start_emit h⟩
  all_goals cases res <;> try simp only [WalCkptCore.take_result, core.option.Option.take,
    core.option.Option.expect] at h
  all_goals dig2 h
  all_goals (try subst_vars)
  all_goals simp_all

set_option maxHeartbeats 2000000 in
attribute [local simp] PagerCkptCore.emit PagerCkptCore.take_result
  PagerCkptCore.fail_with PagerCkptCore.finish_restart PagerCkptCore.after_publish
  System.pagerCkInst System.restartInst wal_checkpoint.finish_restart
  wal_checkpoint.restarts_log wal_checkpoint.is_truncate
  core.option.Option.take core.option.Option.expect in
theorem pck_emit_res {c c' : PagerCkptCore} {sh k : CkSh} {e : wal_checkpoint.PagerCkptEffect}
    (h : PagerCkptCore.step_once pagerCkInst c sh = ok (some (.Emit e), c', k)) :
    c'.result = none ∨ (c'.result = c.result ∧ (c.phase = .TruncateWal ∨
      (c.phase = .Start ∧ (c.wal.backfilled.val ≠ 0 ∨ isTrunc c.cfg.mode = true)))) := by
  rcases c with ⟨ph, ⟨mode, so⟩, ⟨wm, tot, bf, rh, gh⟩, res⟩
  cases ph <;> cases mode <;> simp only [PagerCkptCore.step_once] at h
  all_goals cases rh <;> cases res <;> try simp only [PagerCkptCore.take_result, core.option.Option.take,
    core.option.Option.expect] at h
  all_goals dig2 h
  all_goals (try subst_vars)
  all_goals simp_all [isTrunc]

theorem lt_of_job {s : Sys} {i : Nat} (h : (s.conn i).job ≠ .idle) : i < s.conns.length := by
  by_contra hl
  apply h
  simp [Sys.conn, List.getD_eq_getElem?_getD, List.getElem?_eq_none (Nat.le_of_not_lt hl)]

/-- The job of connection `i` is the writer job or a job that `NJ` describes. -/
theorem job_cases {sc z} {s : Sys} {B g P} (hG : G sc z s B g P) {i : Nat}
    (hi : (s.conn i).job ≠ .idle) :
    (∃ tx sp c b, (s.conn i).job = .core tx sp c b ∧ WSt s B g P i tx sp c b) ∨
    NJ B P (s.conn i).job := by
  by_cases hw : s.writer = some i
  · obtain ⟨-, tx, sp, c, b, h, -, hs⟩ := hG.wtr i hw
    exact .inl ⟨tx, sp, c, b, h, hs⟩
  · exact .inr (hG.oth i (lt_of_job hi) hw)

theorem complete_ok_holds : TursoProtocols.Props.CompleteOk := by
  intro sc pages errs ckpts reads s i hgd hr
  obtain ⟨B, g, P, hG⟩ := G_reach (step_keeps hgd) hr
  obtain ⟨k, j, -, -, -, -, -, hck⟩ := hG.db
  refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_⟩
  · intro tx sp c hj
    rcases job_cases hG (i := i) (by simp [hj]) with ⟨tx', sp', c', b', hj', hw⟩ | hn
    · rw [hj] at hj'
      cases hj'
      cases hw
      rfl
    · simp [hj, NJ] at hn
  · intro tx sp c c' k' e hj hs
    rcases job_cases hG (i := i) (by simp [hj]) with ⟨tx', sp', c', b', hj', hw⟩ | hn
    · rw [hj] at hj'
      cases hj'
      exact wst_emit_none hw hs
    · simp only [hj, NJ] at hn
      exact post_emit_none hn.2.2.2 hs
  · intro c w ret c' k' e hj hs
    have hw := hck i (lt_of_job (by simp [hj]))
    rw [hj] at hw
    rcases wck_emit_res hs with h | ⟨hp, h⟩
    · exact h
    · rw [h]; exact (hw.2.2.2.2.2.2.1 hp).1
  · intro c ret c' k' e hj hs
    have hp := hck i (lt_of_job (by simp [hj]))
    rw [hj] at hp
    obtain ⟨-, -, -, -, hg0, hg1⟩ := hp
    rcases pck_emit_res hs with h | ⟨h, hph⟩
    · exact h
    · rw [h]
      cases hgd' : c.wal.guard_held
      · obtain ⟨hb, -, ht, hse⟩ := hg0 hgd'
        rcases hph with hph | ⟨-, hph | hph⟩
        · rw [hph] at hse; simp at hse
        · exact absurd hb hph
        · have := restarts_of_isTrunc hph; rw [ht] at this; cases this
      · exact (hg1 hgd').2.2.2.2.2.2.2.1
          ((hph.imp_right And.left).symm.elim .inl (fun h => .inr (.inl h)))
  · intro c w tx core hj
    rcases job_cases hG (i := i) (by simp [hj]) with ⟨tx', sp', c', b', hj', -⟩ | hn
    · rw [hj] at hj'; cases hj'
    · simp only [hj, NJ, RetOk] at hn
      obtain ⟨tx', rg, pg, -, hq⟩ := hn.resolve_left (by simp)
      cases hq
      rfl
  · intro c tx core hj
    rcases job_cases hG (i := i) (by simp [hj]) with ⟨tx', sp', c', b', hj', -⟩ | hn
    · rw [hj] at hj'; cases hj'
    · simp only [hj, NJ, RetOk] at hn
      obtain ⟨tx', rg, pg, -, hq⟩ := hn.resolve_left (by simp)
      cases hq
      rfl
  · intro c ret hj
    have hw := hck i (lt_of_job (by simp [hj]))
    rw [hj] at hw
    exact (hw.2.2.2.2.2.1 rfl).2

end TursoProtocols.System.EndToEnd
