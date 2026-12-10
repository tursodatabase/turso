import TursoProtocols.Trusted.MvccSysProps
import TursoProtocols.Proofs.Mvcc.SysSpec

/-! # The proofs of the properties in `Trusted/MvccSysProps.lean` -/

open Aeneas Aeneas.Std Result
open turso_protocols TursoProtocols.MvccSys TursoProtocols.MvccSysProps

namespace TursoProtocols.Proofs.MvccSys

macro "lock_free" : tactic => `(tactic| (
  first
  | (intro y; refine ⟨?_, ?_⟩ <;>
      (simp only [Sys.setPc, Sys.modTx, beginTx, Sys.init, Function.update_apply];
       split_ifs <;> rfl))
  | (intro y;
      (simp only [Sys.setPc, Sys.modTx, beginTx, Sys.init, Function.update_apply];
       split_ifs <;> rfl))))

theorem tick_step {ids : List U64} {s s' : Sys} {x : U64} (p : Pc) (hp : s.pc x = p)
    (hl : lockOk s x p) (ht : tick s x p = .go s') : Step ids s s' :=
  Step.tick s s' x (hp ▸ hl) (hp ▸ ht)

@[simp] theorem addKey_begin (t : Tx) (k : Nat) : (addKey t k).begin = t.begin := by
  unfold addKey; split <;> rfl

@[simp] theorem addKey_end_ts (t : Tx) (k : Nat) : (addKey t k).end_ts = t.end_ts := by
  unfold addKey; split <;> rfl

@[simp] theorem addKey_state (t : Tx) (k : Nat) : (addKey t k).state = t.state := by
  unfold addKey; split <;> rfl

theorem addKey_ws (t : Tx) (k : Nat) : ∀ j, j ∈ (addKey t k).ws ↔ j ∈ t.ws ∨ j = k := by
  intro j; unfold addKey; split
  · rename_i hk; constructor
    · exact Or.inl
    · rintro (h | rfl)
      · exact h
      · exact hk
  · simp

@[simp] theorem chkFrom_ne_init (s : Sys) (ks : List Nat) : chkFrom s ks ≠ .init := by
  cases ks <;> simp [chkFrom]

theorem reach_tail {ids : List U64} {s s' : Sys} (h : Reach ids s) (hs : Step ids s s') :
    Reach ids s' := Relation.ReflTransGen.tail h hs

/-! ## The exclusive lock -/

/-- `t` is `s` with other values of `excl`, `lastCommitted` and `exclPrep`. -/
def XEq (s t : Sys) : Prop :=
  t = { s with excl := t.excl, lastCommitted := t.lastCommitted, exclPrep := t.exclPrep }

theorem XEq.pc {s t : Sys} (h : XEq s t) : t.pc = s.pc := by rw [h]
theorem XEq.tx {s t : Sys} (h : XEq s t) : t.tx = s.tx := by rw [h]
theorem XEq.clock {s t : Sys} (h : XEq s t) : t.clock = s.clock := by rw [h]
theorem XEq.chain {s t : Sys} (h : XEq s t) : t.chain = s.chain := by rw [h]
theorem XEq.live {s t : Sys} (h : XEq s t) : t.live = s.live := by rw [h]

theorem XEq.symm {s t : Sys} (h : XEq s t) : XEq t s := by
  unfold XEq at *; rw [h]

theorem XEq.trans {s t u : Sys} (h1 : XEq s t) (h2 : XEq t u) : XEq s u := by
  unfold XEq at *; rw [h2, h1]

theorem XEq.ex {s t : Sys} (h : XEq s t) :
    ∃ a b c, t = { s with excl := a, lastCommitted := b, exclPrep := c } := ⟨_, _, _, h⟩

theorem setPc_same {s : Sys} {x : U64} {p : Pc} (h : s.pc x = p) : s.setPc x p = s := by
  subst h; simp [Sys.setPc]

theorem noExcl_eq : mvcc_exclusive.NO_EXCLUSIVE_TX = 0#u64 := by
  unfold mvcc_exclusive.NO_EXCLUSIVE_TX; rfl

theorem releaseExcl_go {s s' : Sys} {x : U64} (h : releaseExcl s x = .go s') :
    s.excl = x ∧ s' = { s with excl := mvcc_exclusive.NO_EXCLUSIVE_TX } := by
  unfold releaseExcl at h; split at h
  · cases h; exact ⟨‹_›, rfl⟩
  · cases h

theorem releaseIfHolder_eq (s : Sys) (x : U64) :
    releaseIfHolder s x =
      .go (if s.excl = x then { s with excl := mvcc_exclusive.NO_EXCLUSIVE_TX } else s) := by
  by_cases hx : s.excl = x <;>
    simp [releaseIfHolder, releaseExcl, mvcc_exclusive.is_holder, hx, Result.match.ok]

theorem publishTx_lc (s : Sys) (x e : U64) :
    publishTx s x e = { s with lastCommitted := (publishTx s x e).lastCommitted } := by
  unfold publishTx; split <;> rfl

theorem publishTx_xeq (s : Sys) (x e : U64) : XEq s (publishTx s x e) := by
  unfold XEq publishTx; split <;> rfl

theorem commit_conflict_eq (h x : U64) :
    mvcc_exclusive.commit_conflict h x = .ok (decide (h ≠ x ∧ h ≠ mvcc_exclusive.NO_EXCLUSIVE_TX)) := by
  by_cases h1 : h = x
  · simp [mvcc_exclusive.commit_conflict, h1]
  · simp only [mvcc_exclusive.commit_conflict, h1]
    by_cases h2 : h = mvcc_exclusive.NO_EXCLUSIVE_TX
    · subst h2; simp
    · have : h.val ≠ mvcc_exclusive.NO_EXCLUSIVE_TX.val := fun e => h2 (UScalar.eq_of_val_eq e)
      simp [h1, h2, this]

/-- The system after a prepare that stores `Preparing`, without the ghost
`exclPrep`. -/
def prepOld (s : Sys) (x next : U64) : Sys :=
  { (s.modTx x fun t => { t with end_ts := some s.clock, state := .Preparing s.clock }) with
    clock := next }.setPc x (if (s.tx x).ws = [] then .waitDeps else .prepared)

/-- A prepare when no other transaction holds `exclusive_tx`. -/
theorem prepareTx_free {s : Sys} {x next : U64}
    (he : s.excl = mvcc_exclusive.NO_EXCLUSIVE_TX ∨ s.excl = x) (hb : ¬ s.clock ≤ (s.tx x).begin) :
    prepareTx s x next = .go ({ (s.modTx x fun t => { t with end_ts := some s.clock, state := .Preparing s.clock })
      with clock := next, exclPrep := Function.update s.exclPrep x (decide (s.excl = x)) }.setPc x
      (if (s.tx x).ws = [] then .waitDeps else .prepared)) := by
  unfold prepareTx
  rw [if_neg hb, commit_conflict_eq]
  simp only [Result.match.ok]
  rw [if_neg (by simp only [decide_eq_true_eq]; tauto)]

/-- The two results of a prepare that does not panic. -/
theorem prepareTx_go {s s' : Sys} {x next : U64} (hx : s.pc x = .idle)
    (h : prepareTx s x next = .go s') :
    ¬ s.clock ≤ (s.tx x).begin ∧
    ((s.excl ≠ x ∧ s.excl ≠ mvcc_exclusive.NO_EXCLUSIVE_TX ∧ (s.tx x).ws ≠ [] ∧
        s' = skipTs s next) ∨
     (¬ (s.excl ≠ x ∧ s.excl ≠ mvcc_exclusive.NO_EXCLUSIVE_TX ∧ (s.tx x).ws ≠ []) ∧
      XEq (prepOld s x next) s' ∧
      s'.excl = s.excl ∧ s'.lastCommitted = s.lastCommitted ∧
      s'.exclPrep = Function.update s.exclPrep x (decide (s.excl = x)))) := by
  unfold prepareTx at h
  by_cases hb : s.clock ≤ (s.tx x).begin
  · simp [hb] at h
  simp only [hb, ite_false, commit_conflict_eq, Result.match.ok] at h
  refine ⟨hb, ?_⟩
  by_cases hc : s.excl ≠ x ∧ s.excl ≠ mvcc_exclusive.NO_EXCLUSIVE_TX ∧ (s.tx x).ws ≠ []
  · left
    have hc' : decide (s.excl ≠ x ∧ s.excl ≠ mvcc_exclusive.NO_EXCLUSIVE_TX) = true ∧ (s.tx x).ws ≠ [] :=
      ⟨by simp [hc.1, hc.2.1], hc.2.2⟩
    rw [if_pos hc'] at h; cases h
    exact ⟨hc.1, hc.2.1, hc.2.2, setPc_same (s := { s with clock := next }) hx⟩
  · right
    have hc' : ¬ (decide (s.excl ≠ x ∧ s.excl ≠ mvcc_exclusive.NO_EXCLUSIVE_TX) = true ∧ (s.tx x).ws ≠ []) := by
      simp only [decide_eq_true_eq]; tauto
    rw [if_neg hc'] at h; cases h
    exact ⟨hc, rfl, rfl, rfl, rfl⟩

/-- The field that `rewriteField x e` gives. -/
def rwF (x e : U64) : Option Mvcc.Field → Option Mvcc.Field
  | some (.tx y) => if y = x then some (.ts e) else some (.tx y)
  | f => f

theorem rewriteField_eq (x e : U64) (f : Option Mvcc.Field) :
    rewriteField x e f = .go (rwF x e f) := by
  rcases f with _ | ⟨t⟩ | ⟨y⟩ <;>
    simp [rewriteField, coreField, shellField, rwF, mvcc_versions.rewrite_field,
      mvcc_versions.is_tx, Result.match.ok]
  split_ifs <;> simp [Result.match.ok]

/-- The chain that `rewriteChain x e` gives. -/
def rwC (x e : U64) (c : List Ver) : List Ver :=
  c.map fun v => ⟨v.id, rwF x e v.begin, rwF x e v.end⟩

theorem rewriteChain_eq (x e : U64) (c : List Ver) :
    rewriteChain x e c = .go (rwC x e c) := by
  induction c with
  | nil => rfl
  | cons v vs ih => simp [rewriteChain, rewriteField_eq, ih, rwC]

theorem rewrite_step {ids : List U64} {s : Sys} {x e : U64} {k : Nat} {ks : List Nat}
    (hp : s.pc x = .rewrite (k :: ks))
    (hst : (s.tx x).state = .Committed e) (hl : lockFree s k) :
    Step ids s ({ s with chain := Function.update s.chain k (rwC x e (s.chain k)) }.setPc x
      (.rewrite ks)) :=
  tick_step (.rewrite (k :: ks)) hp hl (by simp [tick, hst, rewriteChain_eq, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true])

theorem delMark_step {ids : List U64} {s : Sys} {x : U64} {k i : Nat} {v : Ver}
    (hp : s.pc x = .delDecide k i true) (hv : (s.chain k)[i]? = some v)
    (hc : Mvcc.conflict s.table (s.reader x) v.rv = .ok false) :
    Step ids s (({ s with
      chain := Function.update s.chain k ((s.chain k).set i { v with «end» := some (.tx x) }) }.modTx x
      fun t => addKey t k).setPc x .idle) :=
  tick_step (.delDecide k i true) hp trivial (by
    simp [tick, hv, hc, mvcc_versions.delete_checks_conflict, mvcc_versions.delete_step, Result.match.ok, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end])

theorem tick_rewriteNil {s t : Sys} {x : U64} (hp : s.pc x = .rewrite [])
    (h : tick s x (s.pc x) = .go t) :
    ∃ e, (s.tx x).state = .Committed e ∧ XEq (s.setPc x .finishing) t ∧
      t.excl = (if s.excl = x then mvcc_exclusive.NO_EXCLUSIVE_TX else s.excl) ∧
      t.lastCommitted = (publishTx s x e).lastCommitted ∧ t.exclPrep = s.exclPrep := by
  rw [hp] at h; simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at h
  split at h
  · rename_i e he
    rw [releaseIfHolder_eq] at h; simp only at h; cases h
    refine ⟨e, he, ?_, ?_, ?_, ?_⟩
    · rw [publishTx_lc s x e]
      generalize (publishTx s x e).lastCommitted = L
      split_ifs <;> rfl
    · rw [publishTx_lc s x e]; split_ifs <;> rfl
    · rw [publishTx_lc s x e]; split_ifs <;> rfl
    · rw [publishTx_lc s x e]; split_ifs <;> rfl
  · cases h

theorem tick_exclBusy {s t : Sys} {x : U64} (hp : s.pc x = .exclBusy)
    (h : tick s x (s.pc x) = .go t) :
    s.excl = x ∧ t = ({ s with excl := mvcc_exclusive.NO_EXCLUSIVE_TX }).setPc x .idle := by
  rw [hp] at h; simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at h
  split at h
  · rename_i s' hs; cases h; obtain ⟨h1, rfl⟩ := releaseExcl_go hs; exact ⟨h1, rfl⟩
  · cases h

theorem tick_exclScanNil {s t : Sys} {x : U64} (hp : s.pc x = .exclScan [])
    (h : tick s x (s.pc x) = .go t) :
    t = s.setPc x (if (s.tx x).begin < s.lastCommitted then .exclBusy else .idle) := by
  rw [hp] at h; simp only [tick, mvcc_exclusive.committed_since_begin, Result.match.ok, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end] at h
  cases h; congr 1; simp

theorem releaseIfHolder_xeq {s s' : Sys} {x : U64} (h : releaseIfHolder s x = .go s') :
    XEq s s' := by
  rw [releaseIfHolder_eq] at h; cases h; split_ifs <;> rfl

theorem releaseIfHolder_ne_panic {s : Sys} {x : U64} (h : releaseIfHolder s x = .panic) : False := by
  rw [releaseIfHolder_eq] at h; cases h

theorem releaseExcl_xeq {s s' : Sys} {x : U64} (h : releaseExcl s x = .go s') : XEq s s' := by
  obtain ⟨-, rfl⟩ := releaseExcl_go h; rfl

theorem casExcl_cases (ids : List U64) (s : Sys) (x next : U64) :
    (s.excl = mvcc_exclusive.NO_EXCLUSIVE_TX ∧
      XEq ((skipTs s next).setPc x (.exclScan ids)) (casExcl ids s x next) ∧
      (casExcl ids s x next).excl = x) ∨
    (s.excl ≠ mvcc_exclusive.NO_EXCLUSIVE_TX ∧ casExcl ids s x next = skipTs s next) := by
  unfold casExcl; split_ifs with h
  · exact Or.inl ⟨h, rfl, rfl⟩
  · exact Or.inr ⟨h, rfl⟩

/-- Replace the result of `releaseIfHolder (publishTx ..)` and of `releaseExcl`
in the hypotheses by `s` with other lock fields. -/
theorem pub_ex {s t : Sys} {x e : U64} (h : releaseIfHolder (publishTx s x e) x = .go t) :
    ∃ a b c, t = { s with excl := a, lastCommitted := b, exclPrep := c } :=
  (XEq.trans (publishTx_xeq _ _ _) (releaseIfHolder_xeq h)).ex

macro "excl_subst" : tactic => `(tactic| (
  all_goals (try (have hr := pub_ex (by assumption); obtain ⟨_, _, _, hq⟩ := hr; subst hq))
  all_goals (try (have hr := releaseExcl_go (by assumption); obtain ⟨-, hq⟩ := hr; subst hq))))

/-! ## Timestamps -/

/-- The step from `s` to `s'` does not move the clock back, keeps the
timestamps of each transaction, and keeps the set of transactions that did not
begin. -/
structure Frame (s s' : Sys) : Prop where
  clock : s.clock.val ≤ s'.clock.val
  begin : ∀ y, (s'.tx y).begin = (s.tx y).begin
  end_ts : ∀ y, (s'.tx y).end_ts = (s.tx y).end_ts
  pc : ∀ y, s'.pc y = .init ↔ s.pc y = .init

theorem Frame.rfl' (s : Sys) : Frame s s := ⟨le_refl _, fun _ => rfl, fun _ => rfl, fun _ => Iff.rfl⟩

theorem Frame.setPc {s s' : Sys} {x : U64} {p : Pc} (h : Frame s s') (hx : s.pc x ≠ .init)
    (hp : p ≠ .init) : Frame s (s'.setPc x p) := by
  refine ⟨h.clock, h.begin, h.end_ts, fun y => ?_⟩
  by_cases hxy : y = x
  · subst hxy; simp [Sys.setPc, hp, hx]
  · simpa [Sys.setPc, hxy] using h.pc y

theorem Frame.modTx {s s' : Sys} {x : U64} {f : Tx → Tx} (h : Frame s s')
    (hf : ∀ t, (f t).begin = t.begin ∧ (f t).end_ts = t.end_ts) : Frame s (s'.modTx x f) := by
  refine ⟨h.clock, fun y => ?_, fun y => ?_, h.pc⟩ <;>
  · by_cases hxy : y = x
    · subst hxy; simp [Sys.modTx, (hf _).1, (hf _).2, h.begin, h.end_ts]
    · simp [Sys.modTx, hxy, h.begin, h.end_ts]

theorem runVerdict_frame {s s' : Sys} {x : U64} {vd : mvcc_visibility.Verdict} {b : Bool}
    (h : runVerdict s x vd = .go (s', b)) : Frame s s' := by
  cases vd <;> simp [runVerdict] at h <;> obtain ⟨rfl, -⟩ := h <;>
    exact ⟨le_refl _, fun _ => rfl, fun _ => rfl, fun _ => Iff.rfl⟩

theorem beginVisible_frame {s s' : Sys} {x : U64} {v : Ver} {b : Bool}
    (h : beginVisible s x v = .go (s', b)) : Frame s s' := by
  unfold beginVisible at h; split at h
  · exact runVerdict_frame h
  · cases h

theorem endVisible_frame {s s' : Sys} {x : U64} {v : Ver} {b : Bool}
    (h : endVisible s x v = .go (s', b)) : Frame s s' := by
  unfold endVisible at h; split at h
  · exact runVerdict_frame h
  · cases h

theorem Frame.note {s s' : Sys} (h : Frame s s') (e : Ev) : Frame s (s'.note e) :=
  ⟨h.clock, h.begin, h.end_ts, h.pc⟩

theorem frame_base {s s' : Sys} (hc : s'.clock = s.clock) (ht : s'.tx = s.tx)
    (hpc : s'.pc = s.pc) : Frame s s' :=
  ⟨hc ▸ le_refl _, fun _ => ht ▸ rfl, fun _ => ht ▸ rfl, fun _ => hpc ▸ Iff.rfl⟩

theorem removeTx_frame {s : Sys} {x : U64} (hx : s.pc x ≠ .init) : Frame s (removeTx s x) :=
  have h := (Frame.rfl' s).setPc (p := .gone) hx (by simp)
  ⟨h.clock, h.begin, h.end_ts, h.pc⟩

macro "frame_tac" hx:ident : tactic => `(tactic| first
  | exact removeTx_frame $hx
  | (refine Frame.setPc ?_ $hx (by simp)
     first
     | exact Frame.rfl' _
     | exact frame_base (by rfl) (by rfl) (by rfl)
     | exact (Frame.rfl' _).note _
     | exact (Frame.rfl' _).modTx (fun _ => ⟨rfl, rfl⟩)
     | exact (frame_base (by rfl) (by rfl) (by rfl)).modTx (fun _ => ⟨rfl, rfl⟩)
     | exact (frame_base (by rfl) (by rfl) (by rfl)).modTx
         (fun t => ⟨addKey_begin t _, addKey_end_ts t _⟩)
     | exact beginVisible_frame ‹_›
     | exact (endVisible_frame ‹_›).note _
     | exact endVisible_frame ‹_›))

theorem Frame.xeq {s t u : Sys} (h : Frame s t) (e : XEq t u) : Frame s u :=
  ⟨e.clock ▸ h.clock, fun y => by rw [e.tx]; exact h.begin y,
    fun y => by rw [e.tx]; exact h.end_ts y, fun y => by rw [e.pc]; exact h.pc y⟩

theorem tick_frame {s s' : Sys} {x : U64} {p : Pc} (hp : s.pc x = p)
    (h : tick s x p = .go s') : Frame s s' := by
  have hx : s.pc x ≠ .init := by rintro h0; rw [h0] at hp; subst hp; cases h
  cases p with
  | rewrite ks =>
    cases ks with
    | nil =>
      obtain ⟨e, -, hq, -⟩ := tick_rewriteNil hp (by rw [hp]; exact h)
      exact ((Frame.rfl' s).setPc hx (by simp)).xeq hq
    | cons k ks =>
      simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at h
      repeat' split at h
      all_goals cases h
      all_goals frame_tac hx
  | exclBusy =>
    obtain ⟨-, rfl⟩ := tick_exclBusy hp (by rw [hp]; exact h)
    exact Frame.setPc ⟨le_refl _, fun _ => rfl, fun _ => rfl, fun _ => Iff.rfl⟩ hx (by simp)
  | exclScan r =>
    cases r with
    | nil =>
      rw [tick_exclScanNil (t := s') hp (by rw [hp]; exact h)]
      exact (Frame.rfl' s).setPc hx (by split <;> simp)
    | cons => simp [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at h
  | _ =>
    simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at h
    repeat' split at h
    all_goals (try (exfalso; simp_all; done))
    all_goals cases h
    all_goals frame_tac hx

/-- The invariant of the timestamps. -/
structure TU (s : Sys) : Prop where
  initEnd : ∀ x, s.pc x = .init → (s.tx x).end_ts = none
  beginLt : ∀ x, s.pc x ≠ .init → (s.tx x).begin.val < s.clock.val
  endLt : ∀ x e, (s.tx x).end_ts = some e → (s.tx x).begin.val < e.val ∧ e.val < s.clock.val
  beginNe : ∀ x y, x ≠ y → s.pc x ≠ .init → s.pc y ≠ .init → (s.tx x).begin ≠ (s.tx y).begin
  endBegin : ∀ x y e, s.pc y ≠ .init → (s.tx x).end_ts = some e → (s.tx y).begin ≠ e
  endNe : ∀ x y e, x ≠ y → (s.tx x).end_ts = some e → (s.tx y).end_ts ≠ some e

theorem u64_ne {a b : U64} (h : a.val ≠ b.val) : a ≠ b := fun e => h (e ▸ rfl)

theorem TU.init : TU Sys.init where
  initEnd _ _ := rfl
  beginLt _ h := absurd rfl h
  endLt _ _ h := by cases h
  beginNe _ _ _ h := absurd rfl h
  endBegin _ _ _ h := absurd rfl h
  endNe _ _ _ _ h := by cases h

theorem TU.frame {s s' : Sys} (h : TU s) (f : Frame s s') : TU s' where
  initEnd x hx := by rw [f.end_ts]; exact h.initEnd x ((f.pc x).1 hx)
  beginLt x hx := by
    rw [f.begin]; have := h.beginLt x (fun h0 => hx ((f.pc x).2 h0)); have := f.clock; omega
  endLt x e he := by
    rw [f.end_ts] at he; rw [f.begin]; have := h.endLt x e he; have := f.clock; omega
  beginNe x y hxy hx hy := by
    rw [f.begin, f.begin]
    exact h.beginNe x y hxy (fun h0 => hx ((f.pc x).2 h0)) (fun h0 => hy ((f.pc y).2 h0))
  endBegin x y e hy he := by
    rw [f.end_ts] at he; rw [f.begin]; exact h.endBegin x y e (fun h0 => hy ((f.pc y).2 h0)) he
  endNe x y e hxy he := by
    rw [f.end_ts] at he; rw [f.end_ts]; exact h.endNe x y e hxy he

theorem u64_val_ne {a b : U64} (h : a ≠ b) : a.val ≠ b.val :=
  fun e => h (UScalar.val_eq_imp a b e)

macro "val_tac" : tactic => `(tactic| first | omega | exact u64_ne (by omega))

theorem TU.begin {s : Sys} {x next : U64} (h : TU s) (hx : s.pc x = .init)
    (hn : s.clock.val + 1 = next.val) : TU (beginTx s x next) := by
  have hex := h.initEnd x hx
  constructor
  · intro y hy
    by_cases hyx : y = x
    · subst hyx; simp [beginTx] at hy
    · simp [beginTx, hyx] at hy ⊢; exact h.initEnd y hy
  · intro y hy
    by_cases hyx : y = x
    · subst hyx; simp [beginTx]; omega
    · simp [beginTx, hyx] at hy ⊢; have := h.beginLt y hy; omega
  · intro y e he
    by_cases hyx : y = x
    · subst hyx; simp [beginTx] at he
    · simp [beginTx, hyx] at he ⊢; have := h.endLt y e he; omega
  · intro y z hyz hy hz
    by_cases hyx : y = x
    · subst hyx
      have hzx : z ≠ y := fun e => hyz e.symm
      simp [beginTx, hzx] at hz ⊢
      have := h.beginLt z hz; val_tac
    · by_cases hzx : z = x
      · subst hzx; simp [beginTx, hyx] at hy ⊢
        have := h.beginLt y hy; val_tac
      · simp [beginTx, hyx, hzx] at hy hz ⊢
        have := u64_val_ne (h.beginNe y z hyz hy hz); val_tac
  · intro y z e hz he
    by_cases hyx : y = x
    · subst hyx; simp [beginTx] at he
    · simp only [beginTx, Function.update_apply, hyx, ite_false] at he hz ⊢
      have := h.endLt y e he
      by_cases hzx : z = x
      · subst hzx; simp; val_tac
      · simp [hzx] at hz ⊢; have := u64_val_ne (h.endBegin y z e hz he); val_tac
  · intro y z e hyz he
    by_cases hyx : y = x
    · subst hyx; simp [beginTx] at he
    · by_cases hzx : z = x
      · subst hzx; simp [beginTx]
      · simp [beginTx, hyx, hzx] at he ⊢; exact h.endNe y z e hyz he

theorem TU.xeq {s t : Sys} (h : TU s) (e : XEq s t) : TU t := h.frame ((Frame.rfl' s).xeq e)

theorem TU.prepare {s : Sys} {x next : U64} (h : TU s) (hx : s.pc x = .idle)
    (hn : s.clock.val + 1 = next.val) (hb : ¬ s.clock ≤ (s.tx x).begin) :
    TU (prepOld s x next) := by
  unfold prepOld
  generalize hq : (if (s.tx x).ws = [] then Pc.waitDeps else Pc.prepared) = q
  have hqi : q ≠ .init := by rw [← hq]; split <;> simp
  have hb : (s.tx x).begin.val < s.clock.val := by
    simp only [not_le] at hb; exact hb
  have hxi : s.pc x ≠ .init := by rw [hx]; simp
  have hpc : ∀ y, (({ (s.modTx x fun t => { t with end_ts := some s.clock, state := .Preparing s.clock }) with clock := next } : Sys).setPc x q).pc y = .init ↔ s.pc y = .init := by
    intro y
    by_cases hyx : y = x
    · subst hyx; simp [Sys.setPc, hxi, hqi]
    · simp [Sys.setPc, Sys.modTx, hyx]
  constructor
  · intro y hy
    have hy := (hpc y).1 hy
    have hyx : y ≠ x := fun e => hxi (e ▸ hy)
    simp [Sys.setPc, Sys.modTx, hyx]; exact h.initEnd y hy
  · intro y hy
    have hy := fun e => hy ((hpc y).2 e)
    by_cases hyx : y = x
    · subst hyx; simp [Sys.setPc, Sys.modTx]; omega
    · simp [Sys.setPc, Sys.modTx, hyx]; have := h.beginLt y hy; omega
  · intro y e he
    by_cases hyx : y = x
    · subst hyx; simp [Sys.setPc, Sys.modTx] at he ⊢; subst he; omega
    · simp [Sys.setPc, Sys.modTx, hyx] at he ⊢; have := h.endLt y e he; omega
  · intro y z hyz hy hz
    have hy := fun e => hy ((hpc y).2 e)
    have hz := fun e => hz ((hpc z).2 e)
    have := u64_val_ne (h.beginNe y z hyz hy hz)
    by_cases hyx : y = x
    · subst hyx
      have hzx : z ≠ y := fun e => hyz e.symm
      simp [Sys.setPc, Sys.modTx, hzx]; val_tac
    · by_cases hzx : z = x
      · subst hzx; simp [Sys.setPc, Sys.modTx, hyx]; val_tac
      · simp [Sys.setPc, Sys.modTx, hyx, hzx]; val_tac
  · intro y z e hz he
    have hz := fun e => hz ((hpc z).2 e)
    have hzb := h.beginLt z hz
    by_cases hyx : y = x
    · subst hyx
      simp [Sys.setPc, Sys.modTx] at he; subst he
      by_cases hzx : z = y
      · subst hzx; simp [Sys.setPc, Sys.modTx]; val_tac
      · simp [Sys.setPc, Sys.modTx, hzx]; val_tac
    · simp [Sys.setPc, Sys.modTx, hyx] at he
      have := u64_val_ne (h.endBegin y z e hz he)
      by_cases hzx : z = x
      · subst hzx; simp [Sys.setPc, Sys.modTx]; val_tac
      · simp [Sys.setPc, Sys.modTx, hzx]; val_tac
  · intro y z e hyz he
    by_cases hyx : y = x
    · subst hyx
      have hzx : z ≠ y := fun e => hyz e.symm
      simp [Sys.setPc, Sys.modTx] at he; subst he
      simp [Sys.setPc, Sys.modTx, hzx]
      intro hz
      have := (h.endLt z _ hz).2; omega
    · simp [Sys.setPc, Sys.modTx, hyx] at he
      by_cases hzx : z = x
      · subst hzx; simp [Sys.setPc, Sys.modTx]
        intro hh; have := (h.endLt y _ he).2; omega
      · simp [Sys.setPc, Sys.modTx, hzx]; exact h.endNe y z e hyz he

theorem tick_ne_init {s : Sys} {x : U64} {o : Out Sys} (h : tick s x (s.pc x) = o) (hs : o ≠ .block) :
    s.pc x ≠ .init := by
  intro h0; rw [h0] at h; exact hs (h ▸ rfl)

theorem TU.step {ids : List U64} {s s' : Sys} (h : TU s) (hs : Step ids s s') : TU s' := by
  cases hs with
  | begin x next _ hx hn => exact h.begin hx hn
  | skip next hn =>
    exact h.frame ⟨by simp [skipTs]; omega, fun _ => rfl, fun _ => rfl, fun _ => Iff.rfl⟩
  | readStart x k hx => exact h.frame ((Frame.rfl' _).setPc (by rw [hx]; simp) (by simp))
  | delStart x k hx => exact h.frame ((Frame.rfl' _).setPc (by rw [hx]; simp) (by simp))
  | insert _ x k hx _ _ _ hi =>
    unfold insertVer at hi
    dsimp only at hi
    split at hi <;> cases hi
    exact h.frame ⟨le_refl _, fun y => by
      by_cases hyx : y = x
      · subst hyx; simp [Sys.modTx]
      · simp [Sys.modTx, hyx], fun y => by
      by_cases hyx : y = x
      · subst hyx; simp [Sys.modTx]
      · simp [Sys.modTx, hyx], fun _ => Iff.rfl⟩
  | insertPanic x k hx => exact h.frame ((Frame.rfl' _).setPc (by rw [hx]; simp) (by simp))
  | prepare _ x next hx _ hn hp =>
    obtain ⟨hb, ⟨-, -, -, rfl⟩ | ⟨-, hq, -⟩⟩ := prepareTx_go hx hp
    · exact h.frame ⟨by simp [skipTs]; omega, fun _ => rfl, fun _ => rfl, fun _ => Iff.rfl⟩
    · exact (h.prepare hx hn hb).xeq hq
  | preparePanic x _ hx => exact h.frame ((Frame.rfl' _).setPc (by rw [hx]; simp) (by simp))
  | commit x e hx =>
    refine h.frame (Frame.setPc (Frame.modTx (Frame.rfl' _) ?_) (by rw [hx]; simp) ?_)
    · exact fun _ => ⟨rfl, rfl⟩
    · simp
  | rollback _ x hx _ _ hr =>
    refine h.frame (Frame.xeq (Frame.setPc (Frame.modTx (Frame.rfl' _) ?_)
      (by rcases hx with hx | hx <;> rw [hx] <;> simp) ?_) (releaseIfHolder_xeq hr))
    · exact fun _ => ⟨rfl, rfl⟩
    · simp
  | rollbackPanic x _ _ _ hr => exact (releaseIfHolder_ne_panic hr).elim
  | exclCas x next hx _ _ hn =>
    have hf : Frame s (skipTs s next) :=
      ⟨by simp [skipTs]; omega, fun _ => rfl, fun _ => rfl, fun _ => Iff.rfl⟩
    rcases casExcl_cases ids s x next with ⟨-, hq, -⟩ | ⟨-, hq⟩
    · exact h.frame ((hf.setPc (by rw [hx]; simp) (by simp)).xeq hq)
    · rw [hq]; exact h.frame hf
  | exclScan x y rest b hx =>
    exact h.frame ((Frame.rfl' _).setPc (by rw [hx]; simp) (by split <;> simp))
  | exclGiveUp _ x _ _ hr => exact h.xeq (releaseExcl_xeq hr)
  | tick _ x _ ht => exact h.frame (tick_frame rfl ht)
  | tickPanic x _ ht =>
    exact h.frame ((Frame.rfl' _).setPc (tick_ne_init ht (by simp)) (by simp))
  | gcStart next _ _ _ _ hn _ =>
    exact h.frame ⟨by simp [sampleLwm]; omega, fun _ => rfl, fun _ => rfl, fun _ => Iff.rfl⟩
  | gcChain => exact h.frame ⟨le_refl _, fun _ => rfl, fun _ => rfl, fun _ => Iff.rfl⟩
  | gcChainPanic => exact h.frame ⟨le_refl _, fun _ => rfl, fun _ => rfl, fun _ => Iff.rfl⟩
  | gcScanEnd => exact h.frame ⟨le_refl _, fun _ => rfl, fun _ => rfl, fun _ => Iff.rfl⟩
  | gcPrune => exact h.frame ⟨le_refl _, fun _ => rfl, fun _ => rfl, fun _ => Iff.rfl⟩
  | gcEnd => exact h.frame ⟨le_refl _, fun _ => rfl, fun _ => rfl, fun _ => Iff.rfl⟩

theorem TU.reach {ids : List U64} {s : Sys} (h : Reach ids s) : TU s := by
  induction h with
  | refl => exact TU.init
  | tail _ hs ih => exact ih.step hs

end TursoProtocols.Proofs.MvccSys
