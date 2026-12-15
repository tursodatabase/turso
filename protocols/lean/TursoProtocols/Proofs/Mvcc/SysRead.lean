import TursoProtocols.Proofs.Mvcc.SysFcw
import TursoProtocols.Proofs.Mvcc.SysSpecEq

/-! # A read sees the snapshot at the begin timestamp of the reader

While a read of `x` scans, it keeps a fact about each version that it passed:
the begin field takes effect after the begin of `x`, or the end field takes
effect at or before it. The read that finds a version knows that its begin field
took effect before the begin of `x` and that its end field takes effect after
it. Each later step keeps these facts while `x` has no dependency that rolled
back. A commit of `x` needs each dependency to be committed. -/

open Aeneas Aeneas.Std Result
open turso_protocols TursoProtocols.MvccSys TursoProtocols.MvccSysProps

namespace TursoProtocols.Proofs.MvccSys

/-- The field `f` takes effect after the begin of `x`, or never. -/
def Late (s : Sys) (x : U64) (f : Option Mvcc.Field) : Prop :=
  f = none ∨ (∃ t, f = some (.ts t) ∧ (s.tx x).begin.val < t.val) ∨
  ∃ d, f = some (.tx d) ∧ ((s.tx d).state = .Aborted ∨ (s.tx d).state = .Terminated ∨
    ∀ ed, (s.tx d).end_ts = some ed → (s.tx x).begin.val < ed.val)

/-- The end field `f` takes effect at or before the begin of `x`. -/
def Ee (s : Sys) (x : U64) (f : Option Mvcc.Field) : Prop :=
  (∃ e, f = some (.ts e) ∧ e.val ≤ (s.tx x).begin.val) ∨
  ∃ d ed, f = some (.tx d) ∧ (s.deps x d = true ∨ isCommitted s d) ∧
    (s.tx d).end_ts = some ed ∧ ed.val ≤ (s.tx x).begin.val

/-- What one step keeps about the memory of transactions. -/
structure SM (s t : Sys) : Prop where
  mo : Mono s t
  endNew : ∀ d ed, (t.tx d).end_ts = some ed → (s.tx d).end_ts = some ed ∨ s.clock.val ≤ ed.val
  wr : ∀ y k, k ∈ (s.tx y).ws → k ∈ (t.tx y).ws
  dc : ∀ y c, (t.tx y).state = .Committed c → ∀ a, t.deps y a = true →
    ((s.tx y).state = .Committed c ∧ s.deps y a = true) ∨ isCommitted s a

theorem SM.modX {s t : Sys} {x : U64}
    (htx : ∀ y, y ≠ x → t.tx y = s.tx y) (hd : t.deps = s.deps)
    (hb : s.pc x ≠ .init → (t.tx x).begin = (s.tx x).begin)
    (he : ∀ e, (s.tx x).end_ts = some e → (t.tx x).end_ts = some e)
    (hen : ∀ ed, (t.tx x).end_ts = some ed → (s.tx x).end_ts = some ed ∨ s.clock.val ≤ ed.val)
    (hc : ∀ c, (s.tx x).state = .Committed c → (t.tx x).state = .Committed c)
    (ha : (s.tx x).state = .Aborted ∨ (s.tx x).state = .Terminated →
      (t.tx x).state = .Aborted ∨ (t.tx x).state = .Terminated)
    (hw : ∀ k, k ∈ (s.tx x).ws → k ∈ (t.tx x).ws)
    (hdc : ∀ c, (t.tx x).state = .Committed c →
      (s.tx x).state = .Committed c ∨ ∀ a, s.deps x a = true → isCommitted s a) : SM s t := by
  refine ⟨⟨fun y hy => ?_, fun y e h => ?_, fun y a h => by rw [hd]; exact h, fun a c h => ?_,
    fun a h => ?_⟩, fun d ed h => ?_, fun y k h => ?_, fun y c h a hda => ?_⟩
  · by_cases hyx : y = x
    · subst hyx; exact hb hy
    · rw [htx y hyx]
  · by_cases hyx : y = x
    · subst hyx; exact he e h
    · rw [htx y hyx]; exact h
  · by_cases hyx : a = x
    · subst hyx; exact hc c h
    · rw [htx a hyx]; exact h
  · by_cases hyx : a = x
    · subst hyx; exact ha h
    · rw [htx a hyx]; exact h
  · by_cases hyx : d = x
    · subst hyx; exact hen ed h
    · rw [htx d hyx] at h; exact Or.inl h
  · by_cases hyx : y = x
    · subst hyx; exact hw k h
    · rw [htx y hyx]; exact h
  · rw [hd] at hda
    by_cases hyx : y = x
    · subst hyx
      rcases hdc c h with h1 | h1
      · exact Or.inl ⟨h1, hda⟩
      · exact Or.inr (h1 a hda)
    · rw [htx y hyx] at h; exact Or.inl ⟨h, hda⟩

theorem SM.same {s t : Sys} (ht : t.tx = s.tx) (hg : ∀ y a, s.deps y a = true → t.deps y a = true)
    (hf : ∀ y, t.deps y = s.deps y ∨ ∀ c, (s.tx y).state ≠ .Committed c) : SM s t := by
  refine ⟨⟨fun y _ => by rw [ht], fun y e h => by rw [ht]; exact h, hg,
    fun a c h => by rw [ht]; exact h, fun a h => by rw [ht]; exact h⟩,
    fun d ed h => by rw [ht] at h; exact Or.inl h, fun y k h => by rw [ht]; exact h,
    fun y c h a hda => ?_⟩
  rw [ht] at h
  rcases hf y with h1 | h1
  · rw [h1] at hda; exact Or.inl ⟨h, hda⟩
  · exact absurd h (h1 c)

theorem Late.mono {s t : Sys} {x : U64} {f : Option Mvcc.Field} (sm : SM s t) (htu : TU s)
    (hx : s.pc x ≠ .init) (h : Late s x f) : Late t x f := by
  have hb := htu.beginLt x hx
  unfold Late at *; rw [sm.mo.begin x hx]
  rcases h with h | ⟨u, h1, h2⟩ | ⟨d, h1, h2⟩
  · exact Or.inl h
  · exact Or.inr (Or.inl ⟨u, h1, h2⟩)
  · refine Or.inr (Or.inr ⟨d, h1, ?_⟩)
    rcases h2 with h2 | h2 | h2
    · rcases sm.mo.ab d (Or.inl h2) with h3 | h3
      · exact Or.inl h3
      · exact Or.inr (Or.inl h3)
    · rcases sm.mo.ab d (Or.inr h2) with h3 | h3
      · exact Or.inl h3
      · exact Or.inr (Or.inl h3)
    · refine Or.inr (Or.inr fun ed hed => ?_)
      rcases sm.endNew d ed hed with h3 | h3
      · exact h2 ed h3
      · omega

theorem Ee.mono {s t : Sys} {x : U64} {f : Option Mvcc.Field} (mo : Mono s t)
    (hx : s.pc x ≠ .init) (h : Ee s x f) : Ee t x f := by
  unfold Ee at *; rw [mo.begin x hx]
  rcases h with h | ⟨d, ed, h1, h2, h3, h4⟩
  · exact Or.inl h
  · exact Or.inr ⟨d, ed, h1, h2.imp (mo.dg _ _) mo.isC, mo.end_ts _ _ h3, h4⟩

theorem bv_ee {s : Sys} {x : U64} {f : Option Mvcc.Field} (h : BeginVis s x f)
    (hne : f ≠ some (.tx x)) : EndEarly s x f := by
  rcases h with h | ⟨t, h1, h2⟩ | ⟨a, ea, h1, -, h3, h4, h5⟩
  · exact absurd h hne
  · exact Or.inl ⟨t, h1, h2⟩
  · exact Or.inr ⟨a, ea, h1, h3, h4, h5⟩

theorem bv_false {s s' : Sys} {x : U64} {v : Ver} (hb : beginVisible s x v = .go (s', false))
    (hlive : ∀ d, v.begin = some (.tx d) → s.live d = true)
    (hb4 : ∀ a, (s.tx a).state = .Active → (s.tx a).end_ts = none)
    (hb4p : ∀ a e, (s.tx a).state = .Preparing e → (s.tx a).end_ts = some e)
    (hb4c : ∀ a e, (s.tx a).state = .Committed e → (s.tx a).end_ts = some e) :
    Late s x v.begin := by
  unfold beginVisible at hb
  rcases hv : v.begin with _ | ⟨t⟩ | ⟨d⟩
  · exact Or.inl rfl
  · rw [hv] at hb
    simp only [Mvcc.markOf, mvcc_visibility.begin_visible, mvcc_visibility.visible_after] at hb
    split_ifs at hb with h1 h2 <;> simp [Result.match.ok, runVerdict] at hb
    refine Or.inr (Or.inl ⟨t, rfl, ?_⟩)
    simp [Sys.reader] at h1 h2
    omega
  · rw [hv] at hb
    have hl := hlive d hv
    simp only [Mvcc.markOf, Sys.table, hl, ite_true, mvcc_visibility.begin_visible] at hb
    refine Or.inr (Or.inr ⟨d, rfl, ?_⟩)
    cases hst : (s.tx d).state with
    | Active => exact Or.inr (Or.inr fun ed hed => by rw [hb4 d hst] at hed; cases hed)
    | Preparing e =>
      rw [hst] at hb; simp only at hb
      split_ifs at hb with h1 h2 h3 <;> simp [Result.match.ok, runVerdict] at hb
      refine Or.inr (Or.inr fun ed hed => ?_)
      rw [hb4p d e hst] at hed; cases hed
      simp [Sys.reader] at h2 h3
      omega
    | Aborted => exact Or.inl rfl
    | Terminated => exact Or.inr (Or.inl rfl)
    | Committed c =>
      rw [hst] at hb; simp only [mvcc_visibility.visible_after] at hb
      split_ifs at hb with h1 h2 <;> simp [Result.match.ok, runVerdict] at hb
      refine Or.inr (Or.inr fun ed hed => ?_)
      rw [hb4c d c hst] at hed; cases hed
      simp [Sys.reader] at h1 h2
      omega

theorem ev_late {s s' : Sys} {x : U64} {v : Ver} (hb : endVisible s x v = .go (s', true))
    (hlive : ∀ d, v.end = some (.tx d) → s.live d = true)
    (hb4 : ∀ a, (s.tx a).state = .Active → (s.tx a).end_ts = none)
    (hb4p : ∀ a e, (s.tx a).state = .Preparing e → (s.tx a).end_ts = some e)
    (hb4c : ∀ a e, (s.tx a).state = .Committed e → (s.tx a).end_ts = some e) :
    Late s x v.end := by
  have hts := ev_true hb
  unfold endVisible at hb
  rcases hv : v.end with _ | ⟨t⟩ | ⟨d⟩
  · exact Or.inl rfl
  · exact Or.inr (Or.inl ⟨t, rfl, hts t hv⟩)
  · rw [hv] at hb
    have hl := hlive d hv
    simp only [Mvcc.markOf, Sys.table, hl, ite_true, mvcc_visibility.end_visible] at hb
    refine Or.inr (Or.inr ⟨d, rfl, ?_⟩)
    cases hst : (s.tx d).state with
    | Active => exact Or.inr (Or.inr fun ed hed => by rw [hb4 d hst] at hed; cases hed)
    | Preparing e =>
      rw [hst] at hb; simp only at hb
      split_ifs at hb with h1 h2 <;> simp [Result.match.ok, runVerdict] at hb
      refine Or.inr (Or.inr fun ed hed => ?_)
      rw [hb4p d e hst] at hed; cases hed
      simp [Sys.reader] at h2
      exact h2
    | Aborted => exact Or.inl rfl
    | Terminated => exact Or.inr (Or.inl rfl)
    | Committed c =>
      rw [hst] at hb; simp only [mvcc_visibility.hidden_after] at hb
      split_ifs at hb with h1 <;> simp [Result.match.ok, runVerdict] at hb
      refine Or.inr (Or.inr fun ed hed => ?_)
      rw [hb4c d c hst] at hed; cases hed
      simp [Sys.reader] at h1
      exact h1

theorem ev_ee {s s' : Sys} {x : U64} {v : Ver} (hb : endVisible s x v = .go (s', false))
    (hlive : ∀ d, v.end = some (.tx d) → s.live d = true)
    (hb4p : ∀ a e, (s.tx a).state = .Preparing e → (s.tx a).end_ts = some e)
    (hb4c : ∀ a e, (s.tx a).state = .Committed e → (s.tx a).end_ts = some e)
    (hne : v.end ≠ some (.tx x)) : Ee s' x v.end := by
  unfold endVisible at hb
  rcases hv : v.end with _ | ⟨t⟩ | ⟨d⟩
  · rw [hv] at hb
    simp [Mvcc.markOf, mvcc_visibility.end_visible, Result.match.ok, runVerdict] at hb
  · rw [hv] at hb
    simp only [Mvcc.markOf, mvcc_visibility.end_visible, mvcc_visibility.hidden_after] at hb
    split_ifs at hb with h1 <;> simp [Result.match.ok, runVerdict] at hb
    obtain ⟨rfl, -⟩ := hb
    simp [Sys.reader] at h1
    exact Or.inl ⟨t, rfl, h1⟩
  · rw [hv] at hb
    have hl := hlive d hv
    have hdx : d ≠ x := fun e => hne (by rw [hv, e])
    simp only [Mvcc.markOf, Sys.table, hl, ite_true, mvcc_visibility.end_visible] at hb
    cases hst : (s.tx d).state with
    | Active =>
      rw [hst] at hb; simp only at hb
      split_ifs at hb with h1 <;> simp [Result.match.ok, runVerdict] at hb
      simp only [Sys.reader, bne_iff_ne, ne_eq, Decidable.not_not] at h1; exact absurd h1.symm hdx
    | Preparing e =>
      rw [hst] at hb; simp only at hb
      split_ifs at hb with h1 h2 <;> simp [Result.match.ok, runVerdict] at hb
      obtain ⟨rfl, -⟩ := hb
      simp [Sys.reader] at h2
      exact Or.inr ⟨d, e, rfl, Or.inl (by simp), hb4p d e hst, h2⟩
    | Aborted => rw [hst] at hb; simp [Result.match.ok, runVerdict] at hb
    | Terminated => rw [hst] at hb; simp [Result.match.ok, runVerdict] at hb
    | Committed c =>
      rw [hst] at hb; simp only [mvcc_visibility.hidden_after] at hb
      split_ifs at hb with h1 <;> simp [Result.match.ok, runVerdict] at hb
      obtain ⟨rfl, -⟩ := hb
      simp [Sys.reader] at h1
      exact Or.inr ⟨d, c, rfl, Or.inr ⟨c, hst⟩, hb4c d c hst, h1⟩

theorem SM.addK {s t : Sys} {x : U64} {k : Nat}
    (htx : t.tx = Function.update s.tx x (addKey (s.tx x) k)) (hd : t.deps = s.deps) :
    SM s t :=
  SM.modX (x := x) (fun y hy => by rw [htx]; simp [hy]) hd (fun _ => by rw [htx]; simp)
    (fun e h => by rw [htx]; simpa using h) (fun ed h => by rw [htx] at h; simp at h; exact Or.inl h)
    (fun c h => by rw [htx]; simpa using h) (fun h => by rw [htx]; simpa using h)
    (fun j h => by rw [htx, Function.update_self]; exact (addKey_ws _ _ j).2 (Or.inl h))
    (fun c h => by rw [htx] at h; simp at h; exact Or.inl h)

theorem rv_lp {s s' : Sys} {x : U64} {vd : mvcc_visibility.Verdict} {b : Bool}
    (h : runVerdict s x vd = .go (s', b)) :
    s'.log = s.log ∧ s'.pc = s.pc ∧ ∀ y, y ≠ x → s'.deps y = s.deps y := by
  cases vd <;> simp [runVerdict] at h <;> obtain ⟨rfl, -⟩ := h <;>
    exact ⟨rfl, rfl, fun y hy => by simp [Function.update_of_ne hy]⟩

theorem bvis_lp {s s' : Sys} {x : U64} {v : Ver} {b : Bool}
    (h : beginVisible s x v = .go (s', b)) :
    s'.log = s.log ∧ s'.pc = s.pc ∧ ∀ y, y ≠ x → s'.deps y = s.deps y := by
  unfold beginVisible at h; split at h
  · exact rv_lp h
  · cases h

theorem evis_lp {s s' : Sys} {x : U64} {v : Ver} {b : Bool}
    (h : endVisible s x v = .go (s', b)) :
    s'.log = s.log ∧ s'.pc = s.pc ∧ ∀ y, y ≠ x → s'.deps y = s.deps y := by
  unfold endVisible at h; split at h
  · exact rv_lp h
  · cases h

theorem dgu {s : Sys} {x a : U64} : ∀ y a', s.deps y a' = true →
    Function.update s.deps x (Function.update (s.deps x) a true) y a' = true := by
  intro y a' hy
  by_cases hyx : y = x
  · subst hyx; simp only [Function.update_self, Function.update_apply]; split_ifs <;> simp_all
  · simp [Function.update_apply, hyx, hy]

theorem deps_fin {s t : Sys} {x : U64} (hA : ∀ c, (s.tx x).state ≠ .Committed c)
    (hg : ∀ y a, s.deps y a = true → t.deps y a = true)
    (ho : ∀ y, y ≠ x → t.deps y = s.deps y) :
    (∀ y a, s.deps y a = true → t.deps y a = true) ∧
    ∀ y, t.deps y = s.deps y ∨ ∀ c, (s.tx y).state ≠ .Committed c := by
  refine ⟨hg, fun y => ?_⟩
  by_cases hy : y = x
  · right; subst hy; exact hA
  · exact Or.inl (ho y hy)

/-- A tick changes only the dependencies of `x`, and only at a scan. -/
theorem tick_deps {s t : Sys} {x : U64} {p : Pc} (hst : PcSt p (s.tx x).state)
    (h : tick s x p = .go t) :
    (∀ y a, s.deps y a = true → t.deps y a = true) ∧
    ∀ y, t.deps y = s.deps y ∨ ∀ c, (s.tx y).state ≠ .Committed c := by
  cases p <;> simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at h
  all_goals (repeat' split at h)
  all_goals cases h
  all_goals (try (first | contradiction | (injections; done)))
  excl_subst
  all_goals first
    | exact ⟨fun _ _ h => h, fun _ => Or.inl rfl⟩
    | exact deps_fin (x := x) (fun c hc => by simp only [PcSt] at hst; rw [hst] at hc; cases hc) (beginVisible_move ‹beginVisible _ _ _ = _› _).dg
        (fun y hy => by simpa [Sys.setPc] using (bvis_lp ‹beginVisible _ _ _ = _›).2.2 y hy)
    | exact deps_fin (x := x) (fun c hc => by simp only [PcSt] at hst; rw [hst] at hc; cases hc) ((endVisible_move ‹endVisible _ _ _ = _› _).2 _ _ _).dg
        (fun y hy => by simpa [Sys.setPc, Sys.note] using (evis_lp ‹endVisible _ _ _ = _›).2.2 y hy)
    | exact deps_fin (x := x) (fun c hc => by simp only [PcSt] at hst; rw [hst] at hc; cases hc) (endVisible_move ‹endVisible _ _ _ = _› _).1.dg
        (fun y hy => by simpa [Sys.setPc] using (evis_lp ‹endVisible _ _ _ = _›).2.2 y hy)
    | exact deps_fin (x := x) (fun c hc => by obtain ⟨e, he⟩ := hst; rw [hc] at he; cases he) dgu
        (fun y hy => by simp [Sys.setPc, Function.update_of_ne hy])
    | (exfalso; simp_all)

theorem SM.tickDelDecide {s t : Sys} {x : U64} {k i : Nat} {vis : Bool}
    (ht : tick s x (.delDecide k i vis) = .go t) : SM s t := by
  have same : SM s (s.setPc x .idle) := SM.same rfl (fun _ _ h => h) (fun _ => Or.inl rfl)
  simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht
  rcases hv : (s.chain k)[i]? with _ | v <;> simp only [hv] at ht
  · cases ht
  split at ht
  · split at ht
    · cases ht; exact same
    · cases ht; exact SM.addK rfl rfl
    · cases ht; exact SM.same rfl (fun _ _ h => h) (fun _ => Or.inl rfl)
    · cases ht
  · cases ht

theorem SM.step {ids : List U64} {s t : Sys} (hi : Inv s) (hs : Step ids s t) : SM s t := by
  have same : ∀ q, SM s q → SM s q := fun _ h => h
  have triv : ∀ x p, SM s (s.setPc x p) := fun _ _ => SM.same rfl (fun _ _ h => h) (fun _ => Or.inl rfl)
  cases hs with
  | begin x next _ hx _ =>
    have h0 := hi.initTx x hx
    refine SM.modX (x := x) (fun y hy => by simp [beginTx, Function.update_of_ne hy]) rfl
      (fun h => absurd hx h) ?_ ?_ ?_ ?_ ?_ ?_ <;> simp [beginTx, h0, Tx.empty]
  | skip next _ => exact SM.same rfl (fun _ _ h => h) (fun _ => Or.inl rfl)
  | readStart x k _ _ _ => exact triv _ _
  | delStart x k _ _ _ => exact triv _ _
  | insert _ x k _ _ _ _ hi' =>
    obtain ⟨j, _, rfl⟩ := insertVer_eq hi'
    exact SM.addK rfl rfl
  | insertPanic x k _ => exact triv _ _
  | prepare _ x next hx hact _ hp =>
    obtain ⟨-, ⟨-, -, -, rfl⟩ | ⟨-, hq, -⟩⟩ := prepareTx_go hx hp
    · exact SM.same rfl (fun _ _ h => h) (fun _ => Or.inl rfl)
    obtain ⟨_, _, _, rfl⟩ := hq.ex
    unfold prepOld
    have he := (hi.b4 x).1 hact
    refine SM.modX (x := x) (fun y hy => by simp [Sys.setPc, Sys.modTx, hy]) rfl
      (fun _ => by simp [Sys.setPc, Sys.modTx]) (fun e h => by rw [he] at h; cases h)
      (fun ed h => by simp [Sys.setPc, Sys.modTx] at h; subst h; exact Or.inr (le_refl _))
      (fun c h => by rw [hact] at h; cases h) (fun h => by rw [hact] at h; simp at h)
      (fun _ h => by simpa [Sys.setPc, Sys.modTx] using h)
      (fun c h => by simp [Sys.setPc, Sys.modTx] at h)
  | preparePanic x _ _ => exact triv _ _
  | commit x e _ hxe hdeps =>
    refine SM.modX (x := x) (fun y hy => by simp [Sys.setPc, Sys.modTx, hy]) rfl
      (fun _ => by simp [Sys.setPc, Sys.modTx]) (fun e h => by simp [Sys.setPc, Sys.modTx]; exact h)
      (fun ed h => by simp [Sys.setPc, Sys.modTx] at h; exact Or.inl h)
      (fun c h => by rw [hxe] at h; cases h) (fun h => by rw [hxe] at h; simp at h)
      (fun _ h => by simpa [Sys.setPc, Sys.modTx] using h) (fun c _ => Or.inr hdeps)
  | rollbackPanic x _ _ _ hr => exact (releaseIfHolder_ne_panic hr).elim
  | exclCas x next =>
    exact SM.same (by unfold casExcl; split <;> rfl) (fun _ _ h => by unfold casExcl; split <;> exact h)
      (fun _ => Or.inl (by unfold casExcl; split <;> rfl))
  | exclGiveUp _ x _ _ hr =>
    obtain ⟨-, rfl⟩ := releaseExcl_go hr
    exact SM.same rfl (fun _ _ h => h) (fun _ => Or.inl rfl)
  | rollback _ x _ _ hnc hr =>
    obtain ⟨_, _, _, rfl⟩ := (releaseIfHolder_xeq hr).ex
    refine SM.modX (x := x) (fun y hy => by simp [Sys.setPc, Sys.modTx, hy]) rfl
      (fun _ => by simp [Sys.setPc, Sys.modTx]) (fun e h => by simp [Sys.setPc, Sys.modTx]; exact h)
      (fun ed h => by simp [Sys.setPc, Sys.modTx] at h; exact Or.inl h)
      (fun c h => absurd h (hnc c)) (fun _ => by simp [Sys.setPc, Sys.modTx])
      (fun _ h => by simpa [Sys.setPc, Sys.modTx] using h)
      (fun c h => by simp [Sys.setPc, Sys.modTx] at h)
  | tick _ x hlk ht =>
    have hst := hi.pcst x
    generalize hq : s.pc x = q at hlk ht hst
    cases q with
    | delDecide k i vis => exact SM.tickDelDecide ht
    | rewrite ks =>
      cases ks with
      | nil =>
        obtain ⟨e, -, he, -⟩ := tick_rewriteNil hq (by rw [hq]; exact ht)
        obtain ⟨_, _, _, rfl⟩ := he.ex
        exact SM.same rfl (fun _ _ h => h) (fun _ => Or.inl rfl)
      | cons k0 ks =>
        obtain ⟨e, he⟩ := hst
        simp only [tick, he, rewriteChain_eq, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht
        cases ht; exact SM.same rfl (fun _ _ h => h) (fun _ => Or.inl rfl)
    | rbChain ks =>
      cases ks with
      | nil => simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht; cases ht; exact triv _ _
      | cons k0 ks =>
        simp only [tick, rollbackChain_eq, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht
        cases ht; exact SM.same rfl (fun _ _ h => h) (fun _ => Or.inl rfl)
    | terminate =>
      simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht; cases ht
      have hab : (s.tx x).state = .Aborted := hst
      refine SM.modX (x := x) (fun y hy => by simp [Sys.setPc, Sys.modTx, hy]) rfl
        (fun _ => by simp [Sys.setPc, Sys.modTx]) (fun e h => by simp [Sys.setPc, Sys.modTx]; exact h)
        (fun ed h => by simp [Sys.setPc, Sys.modTx] at h; exact Or.inl h)
        (fun c h => by rw [hab] at h; cases h) (fun _ => by simp [Sys.setPc, Sys.modTx])
        (fun _ h => by simpa [Sys.setPc, Sys.modTx] using h)
        (fun c h => by simp [Sys.setPc, Sys.modTx] at h)
    | finishing =>
      simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht; cases ht
      exact SM.same rfl (fun _ _ h => h) (fun _ => Or.inl rfl)
    | _ =>
      obtain ⟨h1, -⟩ := tick_same ht (by simp) (by simp) (by simp) (by simp)
      obtain ⟨h2, h3⟩ := tick_deps hst ht
      exact SM.same h1 h2 h3
  | tickPanic x _ _ => exact triv _ _
  | _ => exact SM.same rfl (fun _ _ h => h) (fun _ => Or.inl rfl)

theorem step_pcI {ids : List U64} {s t : Sys} (hs : Step ids s t) (z : U64)
    (hz : s.pc z ≠ .init) : t.pc z ≠ .init := by
  cases hs with
  | tick _ x _ ht => exact fun h => hz ((tick_frame rfl ht).pc z |>.1 h)
  | insert _ x k _ _ _ _ hi =>
    obtain ⟨j, -, rfl⟩ := insertVer_eq hi; simpa [Sys.modTx] using hz
  | prepare _ x next hx _ _ hp =>
    obtain ⟨-, ⟨-, -, -, rfl⟩ | ⟨-, hq, -⟩⟩ := prepareTx_go hx hp
    · exact hz
    · rw [hq.pc]; simp only [prepOld, Sys.setPc, Sys.modTx, Function.update_apply]
      split_ifs <;> simp_all
  | rollback _ x _ _ _ hr =>
    rw [(releaseIfHolder_xeq hr).pc]; simp only [Sys.setPc, Sys.modTx, Function.update_apply]
    split_ifs <;> simp_all
  | exclCas x next =>
    rcases casExcl_cases ids s x next with ⟨-, hq, -⟩ | ⟨-, hq⟩
    · rw [hq.pc]; simp only [skipTs, Sys.setPc, Function.update_apply]; split_ifs <;> simp_all
    · rw [hq]; exact hz
  | exclGiveUp _ x _ _ hr => rw [(releaseExcl_xeq hr).pc]; exact hz
  | begin x next _ _ _ =>
    simp only [beginTx, Function.update_apply]; split_ifs <;> simp_all
  | skip next _ => exact hz
  | gcStart => exact hz
  | gcChain => exact hz
  | gcChainPanic => exact hz
  | gcScanEnd => exact hz
  | gcPrune => exact hz
  | gcEnd => exact hz
  | _ => simp only [Sys.setPc, Sys.modTx, Function.update_apply]; split_ifs <;> simp_all

/-! ## The read invariant -/

/-- What a read of `x` that gave `r` knows about the chain `ch`. The found
version can also be in `dr`, the versions that the garbage collection dropped. -/
def Snap (s : Sys) (ch dr : List Ver) (x : U64) (r : Option Nat) : Prop :=
  (∀ i, r = some i → ∃ v ∈ ch ++ dr, v.id = i ∧ EndEarly s x v.begin ∧ Late s x v.end) ∧
  (r = none → ∀ v ∈ ch, Late s x v.begin ∨ Ee s x v.end)

/-- What the read scan of `x` knows at its place, when `x` did not write the
key that it reads. -/
def Scan (s : Sys) (x : U64) : Pc → Prop
  | .read k n => k ∉ (s.tx x).ws →
      ∀ j v, n ≤ j → (s.chain k)[j]? = some v → Late s x v.begin ∨ Ee s x v.end
  | .readEnd k i => k ∉ (s.tx x).ws →
      (∀ j v, i < j → (s.chain k)[j]? = some v → Late s x v.begin ∨ Ee s x v.end) ∧
      ∃ v, (s.chain k)[i]? = some v ∧ EndEarly s x v.begin
  | _ => True

structure RInv (s : Sys) : Prop where
  ne : ∀ x k r w, Ev.read x k r w ∈ s.log → s.pc x ≠ .init
  snap : ∀ x k r, Ev.read x k r false ∈ s.log → ¬ blocked s x → Snap s (s.chain k) (s.dropped k) x r
  dc : ∀ y c, (s.tx y).state = .Committed c → ∀ a, s.deps y a = true → isCommitted s a
  scan : ∀ x, ¬ blocked s x → Scan s x (s.pc x)

theorem RInv.init : RInv Sys.init where
  ne _ _ _ _ h := by simp [Sys.init] at h
  snap _ _ _ h := by simp [Sys.init] at h
  dc _ _ h := by simp [Sys.init, Tx.empty] at h
  scan _ _ := by simp [Sys.init, Scan]

theorem scan_triv {s : Sys} {x : U64} {p : Pc} (h : ∀ k n, p ≠ .read k n ∧ p ≠ .readEnd k n) :
    Scan s x p := by
  cases p with
  | read k n => exact absurd rfl (h k n).1
  | readEnd k n => exact absurd rfl (h k n).2
  | _ => trivial

theorem Mono.setPc (s : Sys) (x : U64) (p : Pc) : Mono s (s.setPc x p) :=
  ⟨fun _ _ => rfl, fun _ _ h => h, fun _ _ h => h, fun _ _ h => h, fun _ h => h⟩

theorem Mono.noteSetPc (s : Sys) (e : Ev) (x : U64) (p : Pc) : Mono s ((s.note e).setPc x p) :=
  ⟨fun _ _ => rfl, fun _ _ h => h, fun _ _ h => h, fun _ _ h => h, fun _ h => h⟩

theorem SM.wrF {s t : Sys} (sm : SM s t) {z : U64} {k : Nat} (hw : k ∉ (t.tx z).ws) :
    k ∉ (s.tx z).ws :=
  fun h => hw (sm.wr z k h)

theorem SM.nb {s t : Sys} (sm : SM s t) {z : U64} (hb : ¬ blocked t z) : ¬ blocked s z :=
  fun h => hb (sm.mo.blocked h)

theorem Snap.mono {s t : Sys} {ch dr : List Ver} {x : U64} {r : Option Nat} (sm : SM s t)
    (htu : TU s) (hx : s.pc x ≠ .init) (h : Snap s ch dr x r) : Snap t ch dr x r :=
  ⟨fun i hi => let ⟨v, hv, h1, h2, h3⟩ := h.1 i hi
     ⟨v, hv, h1, sm.mo.endEarly hx h2, Late.mono sm htu hx h3⟩,
   fun hr v hv => (h.2 hr v hv).imp (Late.mono sm htu hx) (Ee.mono sm.mo hx)⟩

theorem Scan.mono {s t : Sys} {x : U64} {p : Pc} (sm : SM s t) (htu : TU s)
    (hc : ∀ k n, (p = .read k n ∨ p = .readEnd k n) → t.chain k = s.chain k)
    (hp : s.pc x = p) (h : Scan s x p) : Scan t x p := by
  cases p with
  | read k n =>
    have hx : s.pc x ≠ .init := by rw [hp]; simp
    have hck := hc k n (Or.inl rfl)
    intro hk j v hj hv; rw [hck] at hv
    exact (h (sm.wrF hk) j v hj hv).imp (Late.mono sm htu hx) (Ee.mono sm.mo hx)
  | readEnd k i =>
    have hx : s.pc x ≠ .init := by rw [hp]; simp
    have hck := hc k i (Or.inr rfl)
    intro hk
    obtain ⟨h1, v, h2, h3⟩ := h (sm.wrF hk)
    refine ⟨fun j u hj hu => ?_, v, by rw [hck]; exact h2, sm.mo.endEarly hx h3⟩
    rw [hck] at hu
    exact (h1 j u hj hu).imp (Late.mono sm htu hx) (Ee.mono sm.mo hx)
  | _ => trivial

theorem RInv.dcStep {s t : Sys} (h : RInv s) (sm : SM s t) :
    ∀ y c, (t.tx y).state = .Committed c → ∀ a, t.deps y a = true → isCommitted t a := by
  intro y c hc a ha
  rcases sm.dc y c hc a ha with ⟨h1, h2⟩ | h1
  · exact sm.mo.isC (h.dc y c h1 a h2)
  · exact sm.mo.isC h1

/-- A step that keeps the chains and moves only `x`. -/
theorem RInv.quiet {s t : Sys} {x : U64} (h : RInv s) (hi : Inv s) (sm : SM s t)
    (hpcI : ∀ z, s.pc z ≠ .init → t.pc z ≠ .init) (hc : t.chain = s.chain)
    (hpc : ∀ z, z ≠ x → t.pc z = s.pc z)
    (hlog : ∀ z k r w, Ev.read z k r w ∈ t.log → Ev.read z k r w ∈ s.log ∨
      (z = x ∧ t.pc x ≠ .init ∧ (w = false → ¬ blocked t x → Snap t (t.chain k) (t.dropped k) x r)))
    (hx : ¬ blocked t x → Scan t x (t.pc x)) (hd : t.dropped = s.dropped := by rfl) : RInv t where
  ne z k r w hz := by
    rcases hlog z k r w hz with h1 | ⟨rfl, h2, -⟩
    · exact hpcI z (h.ne z k r w h1)
    · exact h2
  snap z k r hz hb := by
    rcases hlog z k r false hz with h1 | ⟨rfl, -, h2⟩
    · rw [hc, hd]; exact (h.snap z k r h1 (sm.nb hb)).mono sm hi.tu (h.ne z k r false h1)
    · exact h2 rfl hb
  dc := h.dcStep sm
  scan z hb := by
    by_cases hzx : z = x
    · subst hzx; exact hx hb
    · rw [hpc z hzx]
      exact (h.scan z (sm.nb hb)).mono sm hi.tu (fun k _ _ => congrFun hc k) rfl

/-- A step that changes the chain of `k0` while no other scan reads it, and
moves only `x`, to a place that is not a read. -/
theorem RInv.chg {s t : Sys} {x : U64} {k0 : Nat} (h : RInv s) (hi : Inv s) (sm : SM s t)
    (hpcI : ∀ z, s.pc z ≠ .init → t.pc z ≠ .init) (hlog : t.log = s.log)
    (hck : ∀ k, k ≠ k0 → t.chain k = s.chain k)
    (hpc : ∀ z, z ≠ x → t.pc z = s.pc z)
    (hrd : ∀ z, z ≠ x → readerAt k0 (s.pc z) = false)
    (hx : ∀ k n, t.pc x ≠ .read k n ∧ t.pc x ≠ .readEnd k n)
    (hsnap : ∀ z r, ¬ blocked t z → Snap t (s.chain k0) (s.dropped k0) z r →
      Snap t (t.chain k0) (s.dropped k0) z r) (hd : t.dropped = s.dropped := by rfl) :
    RInv t where
  ne z k r w hz := hpcI z (h.ne z k r w (hlog ▸ hz))
  snap z k r hz hb := by
    rw [hlog] at hz
    have hS := (h.snap z k r hz (sm.nb hb)).mono sm hi.tu (h.ne z k r false hz)
    by_cases hk : k = k0
    · subst hk; rw [hd]; exact hsnap z r hb hS
    · rw [hck k hk, hd]; exact hS
  dc := h.dcStep sm
  scan z hb := by
    by_cases hzx : z = x
    · subst hzx; exact scan_triv hx
    · rw [hpc z hzx]
      refine (h.scan z (sm.nb hb)).mono sm hi.tu (fun k n hp => hck k ?_) rfl
      rintro rfl
      have := hrd z hzx
      rcases hp with hp | hp <;> rw [hp] at this <;> simp [readerAt] at this

/-! ## The chain changes -/

theorem Snap.sub {t : Sys} {ch ch' dr dr' : List Ver} {x : U64} {r : Option Nat}
    (h1 : ∀ v ∈ ch ++ dr, v ∈ ch' ++ dr') (h2 : ∀ v ∈ ch', v ∈ ch ∨ Late t x v.begin)
    (h : Snap t ch dr x r) : Snap t ch' dr' x r :=
  ⟨fun i hi => let ⟨v, hv, h3⟩ := h.1 i hi; ⟨v, h1 v hv, h3⟩,
   fun hr v hv => (h2 v hv).elim (h.2 hr v) Or.inl⟩

theorem Snap.mark {t : Sys} {ch ch' dr : List Ver} {x z : U64} {i : Nat} {v : Ver} {r : Option Nat}
    (hv : ch[i]? = some v) (hct : ch' = ch.set i { v with «end» := some (.tx x) })
    (hlx : Late t z (some (.tx x))) (hnee : ¬ Ee t z v.end)
    (h : Snap t ch dr z r) : Snap t ch' dr z r := by
  have hil : i < ch.length := (List.getElem?_eq_some_iff.1 hv).1
  rw [hct]
  refine ⟨fun j hj => ?_, fun hr u hu => ?_⟩
  · obtain ⟨u, hu, h1, h2, h3⟩ := h.1 j hj
    rcases List.mem_append.1 hu with hu | hu
    swap
    · exact ⟨u, List.mem_append_right _ hu, h1, h2, h3⟩
    rcases mem_set_or (a := { v with «end» := some (.tx x) }) hv hu with hu2 | hu2
    · exact ⟨u, List.mem_append_left _ hu2, h1, h2, h3⟩
    · subst hu2
      exact ⟨{ u with «end» := some (.tx x) }, List.mem_append_left _ <|
        mem_of_get (l := ch.set i { u with «end» := some (.tx x) }) (i := i)
          (List.getElem?_set_self hil), h1, h2, hlx⟩
  · rcases List.mem_or_eq_of_mem_set hu with hu2 | hu2
    · exact h.2 hr u hu2
    · subst hu2
      rcases h.2 hr v (mem_of_get hv) with h1 | h1
      · exact Or.inl h1
      · exact absurd h1 hnee

theorem late_rwF {t : Sys} {x e z : U64} (hst : (t.tx x).state = .Committed e)
    (hen : (t.tx x).end_ts = some e) {f : Option Mvcc.Field} (h : Late t z f) :
    Late t z (rwF x e f) := by
  rcases f with _ | ⟨c⟩ | ⟨y⟩
  · exact h
  · exact h
  · simp only [rwF]
    split_ifs with hyx
    · subst hyx
      rcases h with h | ⟨u, h, -⟩ | ⟨d, h, h2⟩
      · cases h
      · cases h
      · cases h
        rcases h2 with h2 | h2 | h2
        · rw [hst] at h2; cases h2
        · rw [hst] at h2; cases h2
        · exact Or.inr (Or.inl ⟨e, rfl, h2 e hen⟩)
    · exact h

theorem ee_rwF {t : Sys} {x e z : U64} (hst : (t.tx x).state = .Committed e)
    (hen : (t.tx x).end_ts = some e) {f : Option Mvcc.Field} (h : Ee t z f) :
    Ee t z (rwF x e f) := by
  rcases f with _ | ⟨c⟩ | ⟨y⟩
  · exact h
  · exact h
  · simp only [rwF]
    split_ifs with hyx
    · subst hyx
      rcases h with ⟨u, h, -⟩ | ⟨d, ed, h, -, h3, h4⟩
      · cases h
      · cases h
        rw [hen] at h3; cases h3
        exact Or.inl ⟨e, rfl, h4⟩
    · exact h

theorem endEarly_rwF {t : Sys} {x e z : U64} (hst : (t.tx x).state = .Committed e)
    (hen : (t.tx x).end_ts = some e) {f : Option Mvcc.Field} (h : EndEarly t z f) :
    EndEarly t z (rwF x e f) := by
  rcases f with _ | ⟨c⟩ | ⟨y⟩
  · exact h
  · exact h
  · simp only [rwF]
    split_ifs with hyx
    · subst hyx
      rcases h with ⟨u, h, -⟩ | ⟨d, ed, h, -, h3, h4⟩
      · cases h
      · cases h
        rw [hen] at h3; cases h3
        exact Or.inl ⟨e, rfl, h4⟩
    · exact h

theorem Snap.rw {t : Sys} {ch dr : List Ver} {x e z : U64} {r : Option Nat}
    (hst : (t.tx x).state = .Committed e) (hen : (t.tx x).end_ts = some e)
    (h : Snap t ch dr z r) : Snap t (rwC x e ch) dr z r :=
  ⟨fun i hi => by
     obtain ⟨v, hv, h1, h2, h3⟩ := h.1 i hi
     rcases List.mem_append.1 hv with hv | hv
     · exact ⟨⟨v.id, rwF x e v.begin, rwF x e v.end⟩,
         List.mem_append_left _ (by unfold rwC; exact List.mem_map_of_mem hv), h1,
         endEarly_rwF hst hen h2, late_rwF hst hen h3⟩
     · exact ⟨v, List.mem_append_right _ hv, h1, h2, h3⟩,
   fun hr v' hv' => by
     obtain ⟨v, hv, rfl⟩ := mem_rwC hv'
     exact (h.2 hr v hv).imp (late_rwF hst hen) (ee_rwF hst hen)⟩

theorem noDep {t : Sys} {x z : U64} (hab : (t.tx x).state = .Aborted) (hb : ¬ blocked t z)
    (h : t.deps z x = true ∨ isCommitted t x) : False := by
  rcases h with h | ⟨c, hc⟩
  · exact hb ⟨x, h, Or.inl hab⟩
  · rw [hab] at hc; cases hc

theorem clrEnd_id (x : U64) (u : Ver) : (clrEnd x u).id = u.id := by
  unfold clrEnd; split <;> rfl

theorem Snap.rb {t : Sys} {ch dr : List Ver} {x z : U64} {r : Option Nat}
    (hab : (t.tx x).state = .Aborted) (hb : ¬ blocked t z)
    (h : Snap t ch dr z r) : Snap t (rbC x ch) dr z r := by
  refine ⟨fun i hi => ?_, fun hr w hw => ?_⟩
  · obtain ⟨v, hv, h1, h2, h3⟩ := h.1 i hi
    rcases List.mem_append.1 hv with hv | hv
    swap
    · exact ⟨v, List.mem_append_right _ hv, h1, h2, h3⟩
    have hnb : isTxOf x v.begin = false := by
      cases hh : isTxOf x v.begin
      · rfl
      · exfalso
        rw [isTxOf_iff.1 hh] at h2
        rcases h2 with ⟨u, h2, -⟩ | ⟨d, ed, h2, h4, -⟩
        · cases h2
        · cases h2; exact noDep hab hb h4
    refine ⟨clrEnd x v, List.mem_append_left _ (mem_rbC' hv hnb), by rw [clrEnd_id]; exact h1, by rw [clrEnd_begin]; exact h2, ?_⟩
    rcases clrEnd_end (x := x) (u := v) with h4 | ⟨h4, -⟩
    · rw [h4]; exact h3
    · rw [h4]; exact Or.inl rfl
  · obtain ⟨u, hu, -, rfl⟩ := mem_rbC hw
    rw [clrEnd_begin]
    rcases h.2 hr u hu with h1 | h1
    · exact Or.inl h1
    · right
      rcases clrEnd_end (x := x) (u := u) with h4 | ⟨-, h4⟩
      · rw [h4]; exact h1
      · exfalso
        rw [h4] at h1
        rcases h1 with ⟨e, h1, -⟩ | ⟨d, ed, h1, h2, -⟩
        · cases h1
        · cases h1; exact noDep hab hb h2


/-! ## One step -/

@[simp] theorem chkFrom_ne_read (s : Sys) (ks : List Nat) (k n : Nat) : chkFrom s ks ≠ .read k n := by
  cases ks <;> simp [chkFrom]

@[simp] theorem chkFrom_ne_readEnd (s : Sys) (ks : List Nat) (k n : Nat) :
    chkFrom s ks ≠ .readEnd k n := by
  cases ks <;> simp [chkFrom]

/-- A tick moves only `x`, and only a read scan logs a read of `x`. -/
theorem tick_lp {s t : Sys} {x : U64} {p : Pc} (h : tick s x p = .go t) :
    (∀ z, z ≠ x → t.pc z = s.pc z) ∧
    (∀ z k r w, Ev.read z k r w ∈ t.log → Ev.read z k r w ∈ s.log ∨
      (z = x ∧ (p = .read k 0 ∨ ∃ i, p = .readEnd k i))) ∧
    (∀ k n, t.pc x = .read k n ∨ t.pc x = .readEnd k n → ∃ m, p = .read k m ∨ p = .readEnd k m) := by
  cases p <;> simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at h
  all_goals (repeat' split at h)
  all_goals cases h
  all_goals (try (first | contradiction | (injections; done)))
  excl_subst
  all_goals first
    | ((refine ⟨fun z hz => ?_, fun z k r w hm => ?_, fun k n hn => ?_⟩ <;>
        simp_all [Sys.setPc, Sys.note, Sys.modTx, removeTx]); done)
    | (have hb := bvis_lp ‹beginVisible _ _ _ = _›
       (refine ⟨fun z hz => ?_, fun z k r w hm => ?_, fun k n hn => ?_⟩ <;>
        simp_all [Sys.setPc, Sys.note, Sys.modTx, removeTx]); done)
    | (have hb := evis_lp ‹endVisible _ _ _ = _›
       (refine ⟨fun z hz => ?_, fun z k r w hm => ?_, fun k n hn => ?_⟩ <;>
        simp_all [Sys.setPc, Sys.note, Sys.modTx, removeTx]); done)
    | (obtain ⟨⟩ := ‹Pc.read _ _ = Pc.read _ 0›
       refine ⟨fun z hz => by simp [Sys.setPc, Sys.note, Function.update_of_ne hz],
         fun z k r w hm => ?_, fun k n hn => by simp [Sys.setPc, Sys.note] at hn⟩
       simp only [Sys.setPc, Sys.note, List.mem_append, List.mem_singleton, Ev.read.injEq] at hm
       rcases hm with hm | ⟨rfl, rfl, -, -⟩
       · exact Or.inl hm
       · exact Or.inr ⟨rfl, Or.inl rfl⟩)
    | (have hb := evis_lp ‹endVisible _ _ _ = _›
       refine ⟨fun z hz => by simp [Sys.setPc, Sys.note, Function.update_of_ne hz, hb.2.1],
         fun z k r w hm => ?_, fun k n hn => by simp [Sys.setPc, Sys.note] at hn⟩
       simp only [Sys.setPc, Sys.note, List.mem_append, List.mem_singleton, Ev.read.injEq, hb.1] at hm
       rcases hm with hm | ⟨rfl, rfl, -, -⟩
       · exact Or.inl hm
       · exact Or.inr ⟨rfl, Or.inr ⟨_, rfl⟩⟩)

theorem RInv.setPc {s : Sys} {x : U64} {p : Pc} (h : RInv s) (hi : Inv s) (sm : SM s (s.setPc x p))
    (hpcI : ∀ z, s.pc z ≠ .init → (s.setPc x p).pc z ≠ .init)
    (hp : ∀ k n, p ≠ .read k n ∧ p ≠ .readEnd k n) : RInv (s.setPc x p) :=
  h.quiet (x := x) hi sm hpcI rfl (fun z hz => by simp [Sys.setPc, Function.update_of_ne hz])
    (fun _ _ _ _ hm => Or.inl hm)
    (fun _ => by rw [show (s.setPc x p).pc x = p by simp [Sys.setPc]]; exact scan_triv hp)

theorem RInv.tickRead {s t : Sys} {x : U64} {k n : Nat} (h : RInv s) (hi : Inv s) (sm : SM s t)
    (hpcI : ∀ z, s.pc z ≠ .init → t.pc z ≠ .init)
    (hq : s.pc x = .read k n) (ht : tick s x (.read k n) = .go t) : RInv t := by
  have hxI : s.pc x ≠ .init := by rw [hq]; simp
  have hpc := (tick_lp ht).1
  have hc := (tick_same ht (by simp) (by simp) (by simp) (by simp)).2.1
  have hd := (tick_same ht (by simp) (by simp) (by simp) (by simp)).2.2
  have hb4 := fun a => (hi.b4 a).1
  have hb4p := fun a => (hi.b4 a).2.1
  have hb4c := fun a => (hi.b4 a).2.2
  cases n with
  | zero =>
    simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht; cases ht
    refine h.quiet hi sm hpcI hc hpc (fun z k' r w hm => ?_) (fun _ => by simp [Sys.setPc, Scan]) hd
    simp only [Sys.setPc, Sys.note, List.mem_append, List.mem_singleton, Ev.read.injEq] at hm
    rcases hm with hm | ⟨hz, rfl, rfl, rfl⟩
    · exact Or.inl hm
    refine Or.inr ⟨hz, by simp [Sys.setPc], fun hw hb => ⟨fun i hi0 => (by cases hi0), fun _ v hv => ?_⟩⟩
    have hsc := h.scan x (sm.nb hb)
    rw [hq] at hsc
    rw [hc] at hv
    obtain ⟨j, hj⟩ := List.mem_iff_getElem?.1 hv
    exact (hsc (by simpa using hw) j v (Nat.zero_le _) hj).imp
      (Late.mono sm hi.tu hxI) (Ee.mono sm.mo hxI)
  | succ i =>
    simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht
    rcases hv : (s.chain k)[i]? with _ | v <;> simp only [hv] at ht
    · cases ht
    have hvm := mem_of_get hv
    have hnw : k ∉ (s.tx x).ws → (v.begin = some (.tx x) ∨ v.end = some (.tx x)) → False :=
      fun hw hm => hw (hi.fo k v hvm x hm).2.1
    split at ht
    · rename_i s' hb
      cases ht
      refine h.quiet hi sm hpcI hc hpc (fun z k' r w hm => Or.inl ?_) (fun hbl => ?_) hd
      · simp only [Sys.setPc, (bvis_lp hb).1] at hm; exact hm
      rw [show (s'.setPc x (.readEnd k i)).pc x = .readEnd k i by simp [Sys.setPc]]
      intro hw
      have hw' := sm.wrF hw
      have hsc := h.scan x (sm.nb hbl)
      rw [hq] at hsc
      have hsc := hsc hw'
      refine ⟨fun j u hj hu => ?_, v, by rw [hc]; exact hv, ?_⟩
      · rw [hc] at hu
        exact (hsc j u hj hu).imp (Late.mono sm hi.tu hxI) (Ee.mono sm.mo hxI)
      · have hbv := bv_true hb (fun d hd => (hi.fo k v hvm d (Or.inl hd)).1) hb4p hb4c
        exact (Mono.setPc s' x _).endEarly (by rw [(bvis_lp hb).2.1]; exact hxI)
          (bv_ee hbv fun e => hnw hw' (Or.inl e))
    · rename_i s' hb
      cases ht
      refine h.quiet hi sm hpcI hc hpc (fun z k' r w hm => Or.inl ?_) (fun hbl => ?_) hd
      · simp only [Sys.setPc, (bvis_lp hb).1] at hm; exact hm
      rw [show (s'.setPc x (.read k i)).pc x = .read k i by simp [Sys.setPc]]
      intro hw
      have hsc := h.scan x (sm.nb hbl)
      rw [hq] at hsc
      have hsc := hsc (sm.wrF hw)
      intro j u hj hu
      rw [hc] at hu
      rcases Nat.lt_or_eq_of_le hj with hj | rfl
      · exact (hsc j u hj hu).imp (Late.mono sm hi.tu hxI) (Ee.mono sm.mo hxI)
      · rw [hv, Option.some_inj] at hu; subst hu
        exact Or.inl (Late.mono sm hi.tu hxI
          (bv_false hb (fun d hd => (hi.fo k v hvm d (Or.inl hd)).1) hb4 hb4p hb4c))
    · cases ht
    · cases ht

theorem RInv.tickReadEnd {s t : Sys} {x : U64} {k i : Nat} (h : RInv s) (hi : Inv s) (sm : SM s t)
    (hpcI : ∀ z, s.pc z ≠ .init → t.pc z ≠ .init)
    (hq : s.pc x = .readEnd k i) (ht : tick s x (.readEnd k i) = .go t) : RInv t := by
  have hxI : s.pc x ≠ .init := by rw [hq]; simp
  have hpc := (tick_lp ht).1
  have hc := (tick_same ht (by simp) (by simp) (by simp) (by simp)).2.1
  have hd := (tick_same ht (by simp) (by simp) (by simp) (by simp)).2.2
  have hb4 := fun a => (hi.b4 a).1
  have hb4p := fun a => (hi.b4 a).2.1
  have hb4c := fun a => (hi.b4 a).2.2
  simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht
  rcases hv : (s.chain k)[i]? with _ | v <;> simp only [hv] at ht
  · cases ht
  have hvm := mem_of_get hv
  split at ht
  · rename_i s' hb
    cases ht
    refine h.quiet hi sm hpcI hc hpc (fun z k' r w hm => ?_) (fun _ => by simp [Sys.setPc, Scan]) hd
    simp only [Sys.setPc, Sys.note, List.mem_append, List.mem_singleton, Ev.read.injEq,
      (evis_lp hb).1] at hm
    rcases hm with hm | ⟨hz, rfl, rfl, rfl⟩
    · exact Or.inl hm
    refine Or.inr ⟨hz, by simp [Sys.setPc], fun hw hbl => ⟨fun j hj => ?_, fun hr => by cases hr⟩⟩
    have hsc := h.scan x (sm.nb hbl)
    rw [hq] at hsc
    obtain ⟨-, v', hv', hee⟩ := hsc (by simpa using hw)
    rw [hv, Option.some_inj] at hv'; subst hv'
    cases hj
    refine ⟨v, List.mem_append_left _ (by rw [hc]; exact hvm), rfl, sm.mo.endEarly hxI hee, Late.mono sm hi.tu hxI ?_⟩
    exact ev_late hb (fun d hd => (hi.fo _ v hvm d (Or.inr hd)).1) hb4 hb4p hb4c
  · rename_i s' hb
    cases ht
    refine h.quiet hi sm hpcI hc hpc (fun z k' r w hm => Or.inl ?_) (fun hbl => ?_) hd
    · simp only [Sys.setPc, (evis_lp hb).1] at hm; exact hm
    rw [show (s'.setPc x (.read k i)).pc x = .read k i by simp [Sys.setPc]]
    intro hw
    have hw' := sm.wrF hw
    have hsc := h.scan x (sm.nb hbl)
    rw [hq] at hsc
    have hsc := hsc hw'
    intro j u hj hu
    rw [hc] at hu
    rcases Nat.lt_or_eq_of_le hj with hj | rfl
    · exact (hsc.1 j u hj hu).imp (Late.mono sm hi.tu hxI) (Ee.mono sm.mo hxI)
    · rw [hv, Option.some_inj] at hu; subst hu
      have hne : v.end ≠ some (.tx x) := fun e => hw' (hi.fo k v hvm x (Or.inr e)).2.1
      exact Or.inr (Ee.mono (Mono.setPc s' x _) (by rw [(evis_lp hb).2.1]; exact hxI)
        (ev_ee hb (fun d hd => (hi.fo k v hvm d (Or.inr hd)).1) hb4p hb4c hne))
  · cases ht
  · cases ht

theorem RInv.mark {s t : Sys} {x : U64} {k0 i : Nat} {v : Ver} (h : RInv s) (hi : Inv s)
    (sm : SM s t) (hpcI : ∀ z, s.pc z ≠ .init → t.pc z ≠ .init)
    (hp : s.pc x = .delDecide k0 i true) (hv : (s.chain k0)[i]? = some v)
    (hc : Mvcc.conflict s.table (s.reader x) v.rv = .ok false)
    (ht : (({ s with
        chain := Function.update s.chain k0 ((s.chain k0).set i { v with «end» := some (.tx x) }) }.modTx x
      fun t => addKey t k0).setPc x .idle) = t) : RInv t := by
  have hvm := mem_of_get hv
  have hact : (s.tx x).state = .Active := by have := hi.pcst x; rw [hp] at this; exact this
  have hen : (s.tx x).end_ts = none := (hi.b4 x).1 hact
  have hds : DsAt s x (.delDecide k0 i true) := hp ▸ hi.ds x
  obtain ⟨w0, hv0, _, hts⟩ := hds
  rw [hv, Option.some_inj] at hv0; subst hv0
  have hcf := conflict_false hc (fun d hd => (hi.fo k0 v hvm d (Or.inr hd)).1) hts
  have htxx : (t.tx x).end_ts = none := by subst ht; simp [Sys.setPc, Sys.modTx, hen]
  have htxd : ∀ d, d ≠ x → t.tx d = s.tx d := fun d hd => by
    subst ht; simp [Sys.setPc, Sys.modTx, hd]
  refine h.chg (x := x) (k0 := k0) hi sm hpcI (by subst ht; rfl)
    (fun k hk => by subst ht; simp [Sys.setPc, Sys.modTx, Function.update_apply, hk])
    (fun z hz => by subst ht; simp [Sys.setPc, Sys.modTx, Function.update_of_ne hz])
    (fun z hz => (hi.lk k0 x z (Ne.symm hz) (by rw [hp]; simp [writerAt])).1)
    (fun _ _ => by subst ht; simp [Sys.setPc])
    (fun z r hb hS => Snap.mark (x := x) hv (by subst ht; simp [Sys.setPc, Sys.modTx]) ?_ ?_ hS)
    (by subst ht; rfl)
  · refine Or.inr (Or.inr ⟨x, rfl, Or.inr (Or.inr fun ed hed => ?_)⟩)
    rw [htxx] at hed; cases hed
  · rintro (⟨e, he, -⟩ | ⟨d, ed, hd, h2, h3, -⟩)
    · rcases hcf with h1 | h1 | ⟨d, h1, -, -⟩ <;> rw [h1] at he <;> cases he
    · rcases hcf with h1 | h1 | ⟨d', h1, hdx, hab⟩
      · rw [h1] at hd; cases hd
      · rw [h1] at hd; cases hd
        rw [htxx] at h3; cases h3
      · rw [h1] at hd; injection hd with hd; injection hd with hd; subst hd
        rcases h2 with h2 | ⟨c, h2⟩
        · exact hb ⟨d', h2, by rw [htxd d' hdx]; exact hab⟩
        · rw [htxd d' hdx] at h2
          rcases hab with hab | hab <;> rw [hab] at h2 <;> cases h2

theorem RInv.tickDelDecide {s t : Sys} {x : U64} {k i : Nat} {vis : Bool} (h : RInv s)
    (hi : Inv s) (sm : SM s t) (hpcI : ∀ z, s.pc z ≠ .init → t.pc z ≠ .init)
    (hp : s.pc x = .delDecide k i vis) (ht : tick s x (.delDecide k i vis) = .go t) : RInv t := by
  simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht
  rcases hv : (s.chain k)[i]? with _ | v <;> simp only [hv] at ht
  · cases ht
  split at ht
  · rename_i c hc
    have hc' := match_ok hc
    split at ht
    · cases ht; exact h.setPc hi sm hpcI fun _ _ => ⟨by simp, by simp⟩
    · rename_i hm
      have hm' := match_ok hm
      cases vis
      · simp [mvcc_versions.delete_step, mvcc_versions.delete_checks_conflict] at hm'
        split_ifs at hm' <;> simp at hm'
      · cases c
        · simp [mvcc_versions.delete_checks_conflict] at hc'
          cases ht
          exact h.mark hi sm hpcI hp hv hc' rfl
        · simp [mvcc_versions.delete_step, mvcc_versions.delete_checks_conflict] at hm'
    · cases ht; exact h.setPc hi sm hpcI fun _ _ => ⟨by simp, by simp⟩
    · cases ht
  · cases ht

/-- The garbage collection of the chain of `k0`: no scan reads it, the found
versions stay in the chain or move to the dropped versions. -/
theorem RInv.gcKey {s : Sys} {lwm : U64} {passive : Bool} {k0 : Nat} {ks : List Nat}
    {refs : List U64} {kept gone : List Ver} (h : RInv s) (hi : Inv s)
    (sm : SM s (gcKey s lwm passive k0 ks refs kept gone))
    (hlf : lockFree s k0) (hsub : kept.Sublist (s.chain k0))
    (hall : ∀ v ∈ s.chain k0, v ∈ kept ∨ v ∈ gone) :
    RInv (gcKey s lwm passive k0 ks refs kept gone) where
  ne := h.ne
  snap z k r hz hb := by
    have hS := h.snap z k r hz (sm.nb hb)
    show Snap s (Function.update s.chain k0 kept k)
      (Function.update s.dropped k0 (s.dropped k0 ++ gone) k) z r
    by_cases hk : k = k0
    · subst hk
      rw [Function.update_self, Function.update_self]
      refine Snap.sub (fun v hv => ?_) (fun v hv => Or.inl (hsub.subset hv)) hS
      simp only [List.mem_append] at hv ⊢
      rcases hv with hv | hv
      · rcases hall v hv with h1 | h1
        · exact Or.inl h1
        · exact Or.inr (Or.inr h1)
      · exact Or.inr (Or.inl hv)
    · rw [Function.update_of_ne hk, Function.update_of_ne hk]; exact hS
  dc := h.dc
  scan z hb := by
    refine (h.scan z (sm.nb hb)).mono sm hi.tu (fun k n hp => ?_) rfl
    have hk : k ≠ k0 := by
      rintro rfl
      have := (hlf z).1
      rcases hp with hp | hp <;> (change s.pc z = _ at hp) <;> rw [hp] at this <;> simp [readerAt] at this
    exact Function.update_of_ne hk _ _

theorem RInv.xeq {s t : Sys} (h : RInv s) (e : XEq s t) : RInv t := by
  obtain ⟨_, _, _, rfl⟩ := e.ex
  exact ⟨h.ne, h.snap, h.dc, h.scan⟩

theorem RInv.step {ids : List U64} {s t : Sys} (hi : Inv s) (h : RInv s) (hs : Step ids s t) :
    RInv t := by
  have sm := SM.step hi hs
  have hpcI := step_pcI hs
  cases hs with
  | begin x next _ hx _ =>
    refine h.quiet (x := x) hi sm hpcI rfl (fun z hz => by simp [beginTx, Function.update_of_ne hz])
      (fun _ _ _ _ hm => Or.inl hm) (fun _ => by simp [beginTx, Scan])
  | skip next _ =>
    refine h.quiet (x := next) hi sm hpcI rfl (fun _ _ => rfl) (fun _ _ _ _ hm => Or.inl hm)
      (fun hb => (h.scan next (sm.nb hb)).mono sm hi.tu (fun _ _ _ => rfl) rfl)
  | readStart x k _ _ _ =>
    refine h.quiet (x := x) hi sm hpcI rfl (fun z hz => by simp [Sys.setPc, Function.update_of_ne hz])
      (fun _ _ _ _ hm => Or.inl hm) (fun _ => ?_)
    rw [show (s.setPc x (.read k (s.chain k).length)).pc x = .read k (s.chain k).length by
      simp [Sys.setPc]]
    intro _ j v hj hv
    rw [show (s.setPc x (.read k (s.chain k).length)).chain = s.chain from rfl,
      List.getElem?_eq_none hj] at hv
    cases hv
  | delStart x k _ _ _ => exact h.setPc hi sm hpcI fun _ _ => ⟨by simp, by simp⟩
  | insert _ x k hx0 hact hl _ hi' =>
    obtain ⟨j, hj, rfl⟩ := insertVer_eq hi'
    have hen : (s.tx x).end_ts = none := (hi.b4 x).1 hact
    refine h.chg (x := x) (k0 := k) hi sm hpcI rfl
      (fun k' hk => by
        change Function.update s.chain k _ k' = s.chain k'; rw [Function.update_of_ne hk])
      (fun z _ => rfl) (fun z _ => (hl z).1)
      (fun _ _ => by
        change s.pc x ≠ _ ∧ s.pc x ≠ _; rw [hx0]; simp)
      (fun z r _ hS => Snap.sub (fun v hv => ?_) (fun v hv => ?_) hS)
    · rcases List.mem_append.1 hv with hv | hv
      · apply List.mem_append_left
        change v ∈ Function.update s.chain k _ k; rw [Function.update_self]
        exact (List.mem_insertIdx hj).2 (Or.inr hv)
      · exact List.mem_append_right _ hv
    · change v ∈ Function.update s.chain k _ k at hv; rw [Function.update_self] at hv
      rcases (List.mem_insertIdx hj).1 hv with rfl | hv
      · refine Or.inr (Or.inr (Or.inr ⟨x, rfl, Or.inr (Or.inr fun ed hed => ?_)⟩))
        simp [Sys.modTx, hen] at hed
      · exact Or.inl hv
  | insertPanic x k _ => exact h.setPc hi sm hpcI fun _ _ => ⟨by simp, by simp⟩
  | prepare _ x next hx _ _ hp =>
    obtain ⟨-, ⟨-, -, -, rfl⟩ | ⟨-, hq, -⟩⟩ := prepareTx_go hx hp
    · exact h.quiet (x := next) hi sm hpcI rfl (fun _ _ => rfl) (fun _ _ _ _ hm => Or.inl hm)
        (fun hb => (h.scan next (sm.nb hb)).mono sm hi.tu (fun _ _ _ => rfl) rfl)
    obtain ⟨_, _, _, rfl⟩ := hq.ex
    refine h.quiet (x := x) hi sm hpcI rfl
      (fun z hz => by simp [prepOld, Sys.setPc, Sys.modTx, Function.update_of_ne hz])
      (fun _ _ _ _ hm => Or.inl hm) (fun _ => ?_)
    by_cases hw : (s.tx x).ws = [] <;> simp [prepOld, Sys.setPc, Scan, hw]
  | preparePanic x _ _ => exact h.setPc hi sm hpcI fun _ _ => ⟨by simp, by simp⟩
  | commit x e _ _ _ =>
    refine h.quiet (x := x) hi sm hpcI rfl
      (fun z hz => by simp [Sys.setPc, Sys.modTx, Function.update_of_ne hz])
      (fun _ _ _ _ hm => Or.inl hm) (fun _ => by simp [Sys.setPc, Scan])
  | rollback _ x _ _ _ hr =>
    obtain ⟨_, _, _, rfl⟩ := (releaseIfHolder_xeq hr).ex
    refine h.quiet (x := x) hi sm hpcI rfl
      (fun z hz => by simp [Sys.setPc, Sys.modTx, Function.update_of_ne hz])
      (fun _ _ _ _ hm => Or.inl hm) (fun _ => by simp [Sys.setPc, Scan])
  | rollbackPanic x _ _ _ hr => exact (releaseIfHolder_ne_panic hr).elim
  | exclCas x next =>
    rcases casExcl_cases ids s x next with ⟨-, hq, -⟩ | ⟨-, hq⟩
    · obtain ⟨_, _, _, hq⟩ := hq.ex
      rw [hq] at sm hpcI ⊢
      refine h.quiet (x := x) hi sm hpcI rfl
        (fun z hz => by simp [skipTs, Sys.setPc, Function.update_of_ne hz])
        (fun _ _ _ _ hm => Or.inl hm) (fun _ => by simp [Sys.setPc, Scan])
    · rw [hq] at sm hpcI ⊢
      exact h.quiet (x := next) hi sm hpcI rfl (fun _ _ => rfl) (fun _ _ _ _ hm => Or.inl hm)
        (fun hb => (h.scan next (sm.nb hb)).mono sm hi.tu (fun _ _ _ => rfl) rfl)
  | exclScan x y rest b =>
    exact h.setPc hi sm hpcI fun _ _ => ⟨by split <;> simp, by split <;> simp⟩
  | exclGiveUp _ x _ _ hr => exact h.xeq (releaseExcl_xeq hr)
  | tick _ x hlk ht =>
    have hst := hi.pcst x
    generalize hq : s.pc x = q at hlk ht hst
    cases q with
    | read k n => exact h.tickRead hi sm hpcI hq ht
    | readEnd k i => exact h.tickReadEnd hi sm hpcI hq ht
    | delDecide k i vis => exact h.tickDelDecide hi sm hpcI hq ht
    | rewrite ks =>
      cases ks with
      | nil =>
        obtain ⟨e, -, he, -⟩ := tick_rewriteNil hq (by rw [hq]; exact ht)
        have hpc' := he.pc
        refine (h.setPc hi (x := x) (p := .finishing) (SM.same rfl (fun _ _ h => h)
          (fun _ => Or.inl rfl)) (fun z hz => by rw [← hpc']; exact hpcI z hz)
          fun _ _ => ⟨by simp, by simp⟩).xeq he
      | cons k0 ks =>
        obtain ⟨e, he⟩ := hst
        simp only [tick, he, rewriteChain_eq, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht
        cases ht
        refine h.chg (x := x) (k0 := k0) hi sm hpcI rfl
          (fun k hk => by simp [Sys.setPc, Function.update_apply, hk])
          (fun z hz => by simp [Sys.setPc, Function.update_of_ne hz])
          (fun z _ => (hlk z).1) (fun _ _ => by simp [Sys.setPc])
          (fun z r _ hS => by
            simp only [Sys.setPc, Function.update_self]; exact Snap.rw he ((hi.b4 x).2.2 e he) hS)
    | rbChain ks =>
      cases ks with
      | nil =>
        simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht; cases ht
        exact h.setPc hi sm hpcI fun _ _ => ⟨by simp, by simp⟩
      | cons k0 ks =>
        simp only [tick, rollbackChain_eq, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht
        cases ht
        refine h.chg (x := x) (k0 := k0) hi sm hpcI rfl
          (fun k hk => by simp [Sys.setPc, Function.update_apply, hk])
          (fun z hz => by simp [Sys.setPc, Function.update_of_ne hz])
          (fun z _ => (hlk z).1) (fun _ _ => by simp [Sys.setPc])
          (fun z r hb hS => by
            simp only [Sys.setPc, Function.update_self]; exact Snap.rb hst hb hS)
    | terminate =>
      simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht; cases ht
      refine h.quiet (x := x) hi sm hpcI rfl
        (fun z hz => by simp [Sys.setPc, Sys.modTx, Function.update_of_ne hz])
        (fun _ _ _ _ hm => Or.inl hm) (fun _ => by simp [Sys.setPc, Scan])
    | _ =>
      obtain ⟨hpc, hlp, hrd⟩ := tick_lp ht
      refine h.quiet (x := x) hi sm hpcI (tick_same ht (by simp) (by simp) (by simp) (by simp)).2.1
        hpc (fun z k r w hm => ?_) (fun _ => scan_triv fun k n => ⟨fun e => ?_, fun e => ?_⟩)
        (tick_same ht (by simp) (by simp) (by simp) (by simp)).2.2
      · rcases hlp z k r w hm with h1 | ⟨-, h1 | ⟨_, h1⟩⟩
        · exact Or.inl h1
        all_goals cases h1
      · obtain ⟨m, h1 | h1⟩ := hrd k n (Or.inl e) <;> cases h1
      · obtain ⟨m, h1 | h1⟩ := hrd k n (Or.inr e) <;> cases h1
  | tickPanic x _ _ => exact h.setPc hi sm hpcI fun _ _ => ⟨by simp, by simp⟩
  | gcChain _ _ _ k _ _ kept gone _ hlf _ hg =>
    obtain ⟨hsub, -, hall⟩ := gcVersionChain_spec hg
    exact h.gcKey hi sm hlf hsub hall
  | _ =>
    refine h.quiet (x := s.clock) hi sm hpcI rfl (fun _ _ => rfl) (fun _ _ _ _ hm => Or.inl hm)
      (fun hb => (h.scan s.clock (sm.nb hb)).mono sm hi.tu (fun _ _ _ => rfl) rfl)

theorem RInv.reach {ids : List U64} {s : Sys} (h : Reach ids s) : RInv s := by
  induction h with
  | refl => exact RInv.init
  | tail hr hs ih => exact ih.step (Inv.reach hr) hs

/-! ## The property -/

theorem endEarly_res {s : Sys} {x : U64} {f : Option Mvcc.Field} (hi : Inv s)
    (hdc : ∀ a, s.deps x a = true → isCommitted s a) (h : EndEarly s x f) :
    ∃ c, resolve s f = some c ∧ c < (s.tx x).begin := by
  rcases h with ⟨e, rfl, h⟩ | ⟨d, ed, rfl, h2, h3, h4⟩
  · exact ⟨e, rfl, h⟩
  · obtain ⟨c, hc⟩ := h2.elim (hdc d) id
    rw [(hi.b4 d).2.2 c hc] at h3; cases h3
    exact ⟨_, by simp [resolve, hc], h4⟩

theorem late_res {s : Sys} {x : U64} {f : Option Mvcc.Field} (hi : Inv s) (h : Late s x f) :
    ∀ e, resolve s f = some e → (s.tx x).begin < e := by
  intro e he
  rcases h with rfl | ⟨t, rfl, h⟩ | ⟨d, rfl, h⟩
  · cases he
  · cases he; exact h
  · simp only [resolve] at he
    rcases h with h | h | h
    · simp [h] at he
    · simp [h] at he
    · cases hst : (s.tx d).state <;> simp [hst] at he
      subst he; exact h _ ((hi.b4 d).2.2 _ hst)

theorem ee_res {s : Sys} {x : U64} {f : Option Mvcc.Field} (hi : Inv s)
    (hdc : ∀ a, s.deps x a = true → isCommitted s a) (h : Ee s x f) :
    ∃ e, resolve s f = some e ∧ e.val ≤ (s.tx x).begin.val := by
  rcases h with ⟨e, rfl, h⟩ | ⟨d, ed, rfl, h2, h3, h4⟩
  · exact ⟨e, rfl, h⟩
  · obtain ⟨c, hc⟩ := h2.elim (hdc d) id
    rw [(hi.b4 d).2.2 c hc] at h3; cases h3
    exact ⟨_, by simp [resolve, hc], h4⟩

theorem read_sees_snapshot_holds : read_sees_snapshot := by
  intro ids s x k r c hr hlog hc
  replace hr := (reach_iff _ _).1 hr
  have hi := Inv.reach hr
  have hR := RInv.reach hr
  have hdc := hR.dc x c hc
  have hnb : ¬ blocked s x := fun ⟨d, hd, hab⟩ => by
    obtain ⟨c', hc'⟩ := hdc d hd
    rcases hab with hab | hab <;> rw [hab] at hc' <;> cases hc'
  have hS := hR.snap x k r hlog hnb
  refine ⟨fun i hi' => ?_, fun hr' v hv hl => ?_⟩
  · obtain ⟨v, hv, h1, h2, h3⟩ := hS.1 i hi'
    exact ⟨v, hv, h1, endEarly_res hi hdc h2, late_res hi h3⟩
  · obtain ⟨⟨b, hb, hbl⟩, hend⟩ := hl
    rcases hS.2 hr' v hv with h1 | h1
    · have := late_res hi h1 b hb
      exact absurd (lt_trans this hbl) (lt_irrefl _)
    · obtain ⟨e, he, hle⟩ := ee_res hi hdc h1
      have := hend e he
      exact absurd hle (Nat.not_le.2 this)

end TursoProtocols.Proofs.MvccSys
