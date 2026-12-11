import TursoProtocols.Proofs.System.EndToEnd.NoPanic
import TursoProtocols.Proofs.System.EndToEnd.NoPanicRd
import TursoProtocols.Proofs.System.EndToEnd.NoPanicOk
import TursoProtocols.Proofs.System.EndToEnd.View

/-! # No panic

`NoPanic`: no gated step from a reachable state is a core panic or a reader
panic. The proof reduces the claim to `StepsOk`: in each reachable state each
core that can take a step gives `ok`, and each loaded reader snapshot fits in a
`u32`. -/

open Aeneas Aeneas.Std Result
open turso_protocols turso_protocols.wal_commit

namespace TursoProtocols.System.EndToEnd
open TursoProtocols.System TursoProtocols.System.Durability
open turso_protocols.wal_checkpoint (WalCkptCore PagerCkptCore)

/-- The statement of the property `NoPanic`, as the `property` macro expands it. -/
def NoPanicP : Prop :=
  ∀ (scripts : List (List Tx)) (pages errs ckpts : Nat) (reads : List Nat)
    (s s' : Sys) (l : Label),
    GoodScripts scripts →
    ((scripts.flatMap id).map fun t => t.pages.length + t.spill.length).sum < 2 ^ 32 →
    Reach scripts pages errs ckpts reads s →
    (l, s') ∈ succs gateOpts s →
    (∀ i, l ≠ .panic i) ∧ ∀ r, l ≠ .rpanic r

/-- A WAL checkpoint core that waits for its WAL fsync holds no effect result,
so `deliver` can give it one. -/
theorem wck_wait_none {scripts : List (List Tx)} {pages errs ckpts : Nat} {reads : List Nat}
    {s : Sys} {i : Nat} {c : WalCkptCore} {ret : Option (Tx × CommitCore)}
    (hgd : GoodScripts scripts) (hr : Reach scripts pages errs ckpts reads s)
    (hj : (s.conn i).job = .wck c true ret) : c.result = none := by
  obtain ⟨B, g, P, hG⟩ := G_reach (step_keeps hgd) hr
  obtain ⟨k, j, -, -, -, -, -, hck⟩ := hG.db
  have hw := hck i (lt_of_job (by simp [hj]))
  rw [hj] at hw
  exact (hw.2.2.2.2.2.1 rfl).2

/-! ## A step that gives `ok` is not a panic -/

/-- No step in `L` is a panic. -/
def NoP (L : List (Label × Sys)) : Prop := ∀ x ∈ L, (∀ i, x.1 ≠ .panic i) ∧ ∀ r, x.1 ≠ .rpanic r

/-- Splits `h : x ∈ L` along the branches of `L` and closes each branch that
cannot hold. -/
macro "mem_cases" h:ident : tactic => `(tactic| (
  repeat' (first
    | (simp at $h:ident; done)
    | (split at $h:ident)
    | (simp at $h:ident))))

/-- The savepoint `sv` of the connection `i` is in this WAL generation, at or
after the max frame and at or before the local max frame. -/
def SvFits (s : Sys) (i : Nat) (sv : U64 × U32) : Prop :=
  s.maxFrame.val ≤ sv.1.val ∧ sv.1.val ≤ (s.conn i).localMax.val ∧ sv.2 = u32 s.gen

theorem rollbackSavepoint_np {s : Sys} {i : Nat} {tx : Tx} {sv : U64 × U32} (h : SvFits s i sv) :
    (∀ j, (rollbackSavepoint s i tx sv).1 ≠ .panic j) ∧ ∀ r, (rollbackSavepoint s i tx sv).1 ≠ .rpanic r := by
  obtain ⟨m, q⟩ := sv
  obtain ⟨hm, hl, rfl⟩ := h
  rw [rollbackSavepoint_eq s i tx m hm hl]
  simp

theorem coreStep_ok {o : Opts} {s : Sys} {i : Nat} {tx : Tx} {sp : Bool} {c : CommitCore}
    (h : ∃ v, CommitCore.step_once inst c { s with cur := i } = ok v)
    (hsv : sp = true → ∀ sv, (s.conn i).svp = some sv → SvFits s i sv) :
    NoP [coreStep o s i tx sp c] := by
  obtain ⟨⟨st, c', s'⟩, hv⟩ := h
  simp only [NoP, List.mem_singleton, forall_eq]
  unfold coreStep
  rw [hv]
  rcases st with _ | (_ | _ | _) <;> (try cases sp) <;> cases hu : tx.undo <;> simp [rollbackTx_eq, hu]
  all_goals
    obtain rfl := step_once_done hv
    rcases hs : ({ s with cur := i } : Sys).conn i |>.svp with _ | sv
    · simp only [hs]; first | (split <;> simp) | simp
    · simp only [hs]; exact rollbackSavepoint_np (hsv rfl sv hs)

theorem wckStep_ok {o : Opts} {s : Sys} {i : Nat} {c : WalCkptCore} {ret : Option (Tx × CommitCore)}
    (h : ∃ v, WalCkptCore.step_once walCkInst c s.ck = ok v) :
    NoP [wckStep o s i c ret] := by
  obtain ⟨⟨st, c', k⟩, hv⟩ := h
  simp only [NoP, List.mem_singleton, forall_eq]
  unfold wckStep
  rw [hv]
  rcases st with _ | (_ | _ | _) <;> simp

theorem pckStep_ok {s : Sys} {i : Nat} {c : PagerCkptCore} {ret : Option (Tx × CommitCore)}
    (h : ∃ v, PagerCkptCore.step_once pagerCkInst c s.ck = ok v) :
    NoP (pckStep s i c ret) := by
  obtain ⟨⟨st, c', k⟩, hv⟩ := h
  rintro ⟨l, s'⟩ hx
  unfold pckStep at hx
  rw [hv] at hx
  simp only [Result.match.ok] at hx
  refine ⟨fun i' he => ?_, fun r he => ?_⟩ <;> simp only at he <;> subst he <;>
    rcases st with _ | (e | _ | _) <;> (try cases e) <;> mem_cases hx

theorem rbeginStep_ok {s : Sys} {r mf nb ls : Nat} (hW : s.slotW.length = 5)
    (hle : mf ≤ 4294967295) : NoP [rbeginStep s r mf nb ls] := by
  have hv : (u64 mf).val = mf := by
    show (BitVec.ofNat 64 mf).toNat = mf
    rw [BitVec.toNat_ofNat]; exact Nat.mod_eq_of_lt (by omega)
  obtain ⟨⟨res, k⟩, h⟩ := CkLoops.crs_ok (s.maxFrame.val == mf && s.nbackfill == nb && lastSeq s == ls)
    s.ck (u64 mf) (u64 nb) hW (by rw [hv]; exact hle)
  simp only [NoP, List.mem_singleton, forall_eq]
  unfold rbeginStep
  simp only
  rw [h]
  rcases res with _ | (_ | _) <;> simp

/-! ## The reduction to `StepsOk` -/

/-- Each core of `s` that can take a step gives `ok`, and each loaded reader
snapshot fits in a `u32`. -/
structure StepsOk (s : Sys) : Prop where
  core : ∀ i tx sp c, (s.conn i).job = .core tx sp c false →
    ∃ v, CommitCore.step_once inst c { s with cur := i } = ok v
  wck : ∀ i c ret, (s.conn i).job = .wck c false ret →
    ∃ v, WalCkptCore.step_once walCkInst c s.ck = ok v
  pck : ∀ i c ret, (s.conn i).job = .pck c ret →
    ∃ v, PagerCkptCore.step_once pagerCkInst c s.ck = ok v
  rd : ∀ r mf nb ls, (s.rdr r).st = .loaded mf nb ls → mf ≤ 4294967295
  svp : ∀ i tx c sv, (s.conn i).job = .core tx true c false → (s.conn i).svp = some sv → SvFits s i sv

/-- No step from a state with `StepsOk` is a panic. -/
theorem no_panic_step {s s' : Sys} {l : Label} (hW : s.slotW.length = 5) (hok : StepsOk s)
    (hx : (l, s') ∈ succs gateOpts s) : (∀ i, l ≠ .panic i) ∧ ∀ r, l ≠ .rpanic r := by
  suffices h : NoP (succs gateOpts s) from h _ hx
  intro x hx
  unfold succs at hx
  simp only [List.mem_append, List.mem_flatMap, List.mem_range] at hx
  rcases hx with (⟨i, hi, hx⟩ | ⟨j, hj, hx⟩) | hx
  · rcases hjob : (s.conn i).job with _ | ⟨tx, sp, c, _ | _⟩ | ⟨c, _ | _, ret⟩ | ⟨c, ret⟩ <;>
      simp only [hjob] at hx
    · rcases List.mem_append.1 hx with hx | hx
      · rcases hscr : (s.conn i).script with _ | ⟨tx, rest⟩ <;> rw [hscr] at hx
        · simp at hx
        · cases hwn : s.writer <;> cases hck : s.ckW <;>
            simp only [hwn, hck, Option.isNone_none, Option.isNone_some, Bool.not_true,
              Bool.not_false, Bool.and_true, Bool.and_false, Bool.true_and, Bool.false_and,
              Bool.false_eq_true, ite_true, ite_false, List.mem_singleton,
              List.not_mem_nil] at hx <;> subst hx <;> simp
      · by_cases hc : s.ckpts > 0
        · simp only [hc, ite_true, List.mem_map] at hx
          obtain ⟨m, -, rfl⟩ := hx
          simp
        · simp [hc] at hx
    · exact coreStep_ok (hok.core i tx sp c hjob) (fun h sv hs => hok.svp i tx c sv (h ▸ hjob) hs) x hx
    · simp at hx
    · exact wckStep_ok (hok.wck i c ret hjob) x hx
    · simp at hx
    · exact pckStep_ok (hok.pck i c ret hjob) x hx
  · generalize hop : s.ops.getD j ⟨0, 0, none⟩ = op at hx
    simp only [gateOpts] at hx
    split at hx
    · rcases List.mem_append.1 hx with hx | hx
      · by_cases he : s.errs > 0
        · simp only [he, ite_true, List.mem_singleton] at hx
          subst hx; simp
        · simp [he] at hx
      · by_cases hgf : (s.ops.all fun x => x.res.isNone) = true
        · by_cases hsf : s.syncFailed = true
          · simp only [syncRefused_eq, hgf, hsf, Bool.not_true, Bool.false_eq_true, ite_false, ite_true,
              List.mem_singleton] at hx
            subst hx; simp
          · by_cases hep : s.errPending = true
            · simp only [syncRefused_eq, hgf, hsf, hep, Bool.not_true, Bool.false_eq_true, ite_false, ite_true,
                List.mem_singleton] at hx
              subst hx; simp
            · simp only [syncRefused_eq, hgf, hsf, hep, Bool.not_true, Bool.false_eq_true, ite_false, ite_true,
                List.mem_singleton] at hx
              subst hx; simp
        · simp [hgf] at hx
    · rw [List.mem_singleton] at hx
      subst hx; simp
  · simp only [rdrSuccs, List.mem_flatMap, List.mem_range] at hx
    obtain ⟨r, hr, hx⟩ := hx
    split at hx
    · rcases x with ⟨l, s'⟩
      refine ⟨fun i' he => ?_, fun r he => ?_⟩ <;> simp only at he <;> subst he <;> mem_cases hx
    · rename_i mf nb ls hst
      exact rbeginStep_ok hW (hok.rd r mf nb ls hst) x hx
    · rcases x with ⟨l, s'⟩
      refine ⟨fun i' he => ?_, fun r he => ?_⟩ <;> simp only at he <;> subst he <;> mem_cases hx

/-- `NoPanic` from `StepsOk` in each reachable state. -/
theorem no_panic_of_stepsOk
    (h : ∀ (scripts : List (List Tx)) (pages errs ckpts : Nat) (reads : List Nat) (s : Sys),
      GoodScripts scripts →
      ((scripts.flatMap id).map fun t => t.pages.length + t.spill.length).sum < 2 ^ 32 →
      Reach scripts pages errs ckpts reads s → StepsOk s) : NoPanicP := by
  intro sc pages errs ckpts reads s s' l hgd hb hr hx
  obtain ⟨B, g, P, hG⟩ := G_reach (step_keeps hgd) hr
  exact no_panic_step hG.guard.len.1 (h sc pages errs ckpts reads s hgd hb hr) hx

end TursoProtocols.System.EndToEnd
