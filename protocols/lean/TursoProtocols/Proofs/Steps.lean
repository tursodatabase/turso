import TursoProtocols.Trusted.CommitEnv
import Mathlib.Logic.Relation

open Aeneas Aeneas.Std Result ControlFlow
open turso_protocols turso_protocols.wal_commit TursoProtocols.CommitEnv

namespace TursoProtocols.Proofs

/-! # Steps of the core

`Next` is one call of `step_once` that does not end the run. When the call
emits an effect, the shell gives a valid result and calls `complete` in the
same step. `run_reach` reduces every run to a chain of `Next` steps. -/

theorem bind_eq_ok {α β : Type} (x : Result α) (f : α → Result β) (y : β) :
    Std.bind x f = ok y ↔ ∃ a, x = ok a ∧ f a = ok y := by
  cases x using Result.cases with
  | ret a => simp
  | vis i k => simp
  | div => simp

attribute [local simp] CommitCore.step_once CommitCore.emit CommitCore.take_result
  CommitCore.after_sync CommitCore.after_header CommitCore.sync_error CommitCore.committed_range
  CommitCore.complete core.option.Option.expect core.option.Option.take
  core.option.Option.is_some core.option.Option.is_none inst lift bind_tc_eq

/-- Splits a hypothesis `step_once inst c s = ok x` into the cases of the code
and replaces the variables of `x` with their values. -/
macro "crunch" h:ident : tactic => `(tactic| (
  repeat' (first | (simp at $h:ident; done) | (simp at $h:ident) | (split at $h:ident) | (split_ifs at $h:ident))
  all_goals (try (simp only [bind_eq_ok] at $h:ident))
  all_goals (try (simp at $h:ident))
  all_goals (try (casesm* _ ∧ _, ∃ _, _))
  all_goals (try subst_vars)))

inductive Next : CommitCore → St → CommitCore → St → Prop
  | int {c s c' s'} : CommitCore.step_once inst c s = ok (none, c', s') → Next c s c' s'
  | emit {c s} (c1 s1 c2 e r) : CommitCore.step_once inst c s = ok (some (.Emit e), c1, s1) →
      valid e r = true → CommitCore.complete c1 r = ok c2 →
      Next c s c2 { s1 with log := s1.log ++ [.effect e r] }

def isEmit : Step → Bool
  | .Emit _ => true
  | _ => false

def Reach : CommitCore × St → CommitCore × St → Prop :=
  Relation.ReflTransGen (fun a b => Next a.1 a.2 b.1 b.2)

theorem step_eq (c : CommitCore) (s : St) : CommitCore.step inst c s =
    (do let (o, c1, s1) ← CommitCore.step_once inst c s
        match o with
        | none => CommitCore.step inst c1 s1
        | some t => ok (t, c1, s1)) := by
  conv_lhs => simp only [CommitCore.step, CommitCore.step_loop]; rw [loop]
  simp only [CommitCore.step_loop.body, CommitCore.step, CommitCore.step_loop, Std.bind_assoc]
  congr 1; funext x; rcases x with ⟨_ | t, c1, s1⟩ <;> simp

def rank : Phase → Nat
  | .AwaitPages _ => 15 | .CheckHeader => 14 | .AwaitHeader => 13 | .AwaitHeaderSync => 13
  | .GetDbSize => 12 | .ReserveRange _ _ => 12 | .LoadPages => 12 | .AwaitDbSize => 12
  | .AwaitWrites => 11 | .CheckSync => 10 | .AwaitSync => 10 | .PublishFrames => 9
  | .PublishCommit => 8 | .AwaitMarkSpilled => 7 | .ReleaseLocks => 7 | .CheckCheckpoint => 6
  | .AwaitCheckpoint => 6 | .Done _ => 0 | .Failed _ => 0

theorem rank_dec {c : CommitCore} {s : St} {c' s'}
    (h : CommitCore.step_once inst c s = ok (none, c', s')) : rank c'.phase < rank c.phase := by
  rcases c with ⟨ph, cfg, _ | rng, pg, res⟩ <;>
  cases ph <;> rcases res with _ | (_ | d | n | e) <;> crunch h <;> simp [rank]

theorem step_reach : ∀ (k : Nat) c s t c' s', rank c.phase < k →
    CommitCore.step inst c s = ok (t, c', s') →
    ∃ c1 s1, Reach (c, s) (c1, s1) ∧ CommitCore.step_once inst c1 s1 = ok (some t, c', s') := by
  intro k
  induction k with
  | zero => intro _ _ _ _ _ hk; omega
  | succ k ih =>
    intro c s t c' s' hk h
    rw [step_eq, bind_eq_ok] at h
    obtain ⟨⟨o, c1, s1⟩, h1, h2⟩ := h
    cases o with
    | none =>
      have := rank_dec h1
      obtain ⟨c2, s2, hr, h3⟩ := ih c1 s1 t c' s' (by omega) h2
      exact ⟨c2, s2, Relation.ReflTransGen.head (Next.int h1) hr, h3⟩
    | some t' =>
      simp at h2
      obtain ⟨rfl, rfl, rfl⟩ := h2
      exact ⟨c, s, .refl, h1⟩

theorem run_reach (env : List Call → Effect → EffectResult) (hv : ∀ l e, valid e (env l e) = true) :
    ∀ n c s t s', run env n c s = ok (some t, s') →
    ∃ c1 s1 c2, Reach (c, s) (c1, s1) ∧ CommitCore.step_once inst c1 s1 = ok (some t, c2, s') ∧
      isEmit t = false := by
  intro n
  induction n with
  | zero =>
    intro c s t s' h
    rw [run, bind_eq_ok] at h
    obtain ⟨⟨t0, c1, s1⟩, h1, h2⟩ := h
    obtain ⟨cA, sA, hr, hA⟩ := step_reach _ c s t0 c1 s1 (Nat.lt_succ_self _) h1
    rcases t0 with e | o | ce <;> simp at h2
    · obtain ⟨rfl, rfl⟩ := h2; exact ⟨cA, sA, c1, hr, hA, rfl⟩
    · obtain ⟨rfl, rfl⟩ := h2; exact ⟨cA, sA, c1, hr, hA, rfl⟩
  | succ n ih =>
    intro c s t s' h
    rw [run, bind_eq_ok] at h
    obtain ⟨⟨t0, c1, s1⟩, h1, h2⟩ := h
    obtain ⟨cA, sA, hr, hA⟩ := step_reach _ c s t0 c1 s1 (Nat.lt_succ_self _) h1
    rcases t0 with e | o | ce
    · change Std.bind (c1.complete (env s1.log e)) (fun c2 => run env n c2
        { s1 with log := s1.log ++ [.effect e (env s1.log e)] }) = _ at h2
      rw [bind_eq_ok] at h2
      obtain ⟨c2, hc, h3⟩ := h2
      obtain ⟨cB, sB, cC, hr2, hB, hne⟩ := ih _ _ t s' h3
      exact ⟨cB, sB, cC, Relation.ReflTransGen.trans hr
        (Relation.ReflTransGen.head (Next.emit _ _ _ _ _ hA (hv _ _) hc) hr2), hB, hne⟩
    · simp at h2; obtain ⟨rfl, rfl⟩ := h2; exact ⟨cA, sA, c1, hr, hA, rfl⟩
    · simp at h2; obtain ⟨rfl, rfl⟩ := h2; exact ⟨cA, sA, c1, hr, hA, rfl⟩

/-- The phase that gives the last step `t`. -/
def termPhase : Step → Phase
  | .Done o => .Done o
  | .Failed e => .Failed e
  | .Emit _ => .LoadPages

/-- A step that ends the run reads a `Done` or `Failed` phase and changes nothing. -/
theorem term_step {c : CommitCore} {s t c' s'}
    (h : CommitCore.step_once inst c s = ok (some t, c', s')) (ht : isEmit t = false) :
    s' = s ∧ c.phase = termPhase t := by
  rcases c with ⟨ph, cfg, _ | rng, pg, res⟩ <;>
  cases ph <;> rcases res with _ | (_ | d | n | e) <;> crunch h <;> simp [isEmit] at ht <;> simp_all [termPhase]

/-! # Invariant of every reachable state -/

def awaits : Phase → Bool
  | .AwaitHeader | .AwaitHeaderSync | .AwaitDbSize | .AwaitPages _ | .AwaitWrites | .AwaitSync
  | .AwaitMarkSpilled | .AwaitCheckpoint => true
  | _ => false

/-- The results that an awaiting phase can hold. -/
def resOk : Phase → EffectResult → Bool
  | .AwaitHeader, .Ok | .AwaitHeader, .Err _ => true
  | .AwaitHeaderSync, .Ok | .AwaitHeaderSync, .Err _ => true
  | .AwaitDbSize, .DbSize _ => true
  | .AwaitPages _, .Pages _ | .AwaitPages _, .Err _ => true
  | .AwaitWrites, .Ok | .AwaitWrites, .Err _ => true
  | .AwaitSync, .Ok | .AwaitSync, .Err _ => true
  | .AwaitMarkSpilled, .Ok => true
  | .ReleaseLocks, .Ok => true
  | .AwaitCheckpoint, .Ok | .AwaitCheckpoint, .Err _ => true
  | _, _ => false

def needsRange : Phase → Bool
  | .AwaitWrites | .PublishFrames | .PublishCommit | .AwaitMarkSpilled | .CheckCheckpoint
  | .AwaitCheckpoint => true
  | _ => false

def commitPhase : Phase → Bool
  | .LoadPages | .AwaitMarkSpilled | .Done .Appended => false
  | _ => true

def appendPhase : Phase → Bool
  | .LoadPages | .AwaitPages _ | .CheckHeader | .AwaitHeader | .AwaitHeaderSync | .ReserveRange _ _
  | .AwaitWrites | .PublishFrames | .AwaitMarkSpilled | .Done .Appended | .Failed _ => true
  | _ => false

def Good (c : CommitCore) : Prop :=
  (match c.result with | none => awaits c.phase = false | some r => resOk c.phase r = true) ∧
  (needsRange c.phase = true → c.range.isSome = true) ∧
  (c.cfg.mode = .Commit → commitPhase c.phase = true) ∧
  (c.cfg.mode = .Append → appendPhase c.phase = true ∧ c.cfg.sync_full = false ∧
    c.cfg.auto_ckpt = false ∧ c.cfg.release_locks = false)

set_option hygiene false in
/-- Cases of a `Next` step with all values of the new state computed. -/
macro "next_cases" hn:ident "using" t:tactic : tactic => `(tactic| (
  cases $hn:ident with
  | int h =>
    rcases c with ⟨ph, cfg, _ | rng, pg, res⟩ <;>
    cases ph <;> rcases res with _ | (_ | d | n | e) <;> crunch h <;> $t
  | emit c1 s1 c2 e r h hv hc =>
    rcases c with ⟨ph, cfg, _ | rng, pg, res⟩ <;>
    cases ph <;> rcases res with _ | (_ | d | n | e) <;> crunch h <;>
    rcases r with _ | _ | _ | _ <;> simp [valid] at hv <;> simp at hc <;> subst_vars <;> $t))

theorem good_next {c s c' s'} (hg : Good c) (hn : Next c s c' s') : Good c' := by
  next_cases hn using simp_all [Good, awaits, resOk, needsRange, commitPhase, appendPhase]

theorem new_spec {cfg c} (h : CommitCore.new cfg = ok c) :
    c.cfg = cfg ∧ c.result = none ∧ c.range = none ∧
    (cfg.mode = .Commit → c.phase = .CheckHeader) ∧
    (cfg.mode = .Append → c.phase = .LoadPages ∧ cfg.sync_full = false ∧ cfg.auto_ckpt = false ∧
      cfg.release_locks = false) := by
  unfold CommitCore.new at h
  (try simp only [massert] at h); crunch h <;> simp_all

theorem new_good {cfg c} (h : CommitCore.new cfg = ok c) : Good c := by
  obtain ⟨h1, h2, h3, h4, h5⟩ := new_spec h
  subst h1
  unfold Good
  rw [h2]
  cases hm : c.cfg.mode <;> simp_all [awaits, needsRange, commitPhase, appendPhase]

/-- Carries an invariant `I` along a chain of steps. -/
theorem reach_inv (I : CommitCore → St → Prop)
    (hI : ∀ c s c' s', Good c → I c s → Next c s c' s' → I c' s')
    {a b} (hr : Reach a b) (hg : Good a.1) (hi : I a.1 a.2) : Good b.1 ∧ I b.1 b.2 := by
  induction hr with
  | refl => exact ⟨hg, hi⟩
  | tail _ hn ih => exact ⟨good_next ih.1 hn, hI _ _ _ _ ih.1 ih.2 hn⟩

end TursoProtocols.Proofs
