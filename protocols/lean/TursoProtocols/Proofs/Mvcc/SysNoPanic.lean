import TursoProtocols.Proofs.Mvcc.SysGc

/-! # The visibility checks of a scan do not panic

`beginVisible` and `endVisible` panic when the core gives `Impossible`. The core
gives it in three cases, and a reachable scan is in none of them:

- `OwnVersionWhilePreparing`: a transaction scans only while it is active
  (`Inv.pcst`).
- `EqualTimestamps`: a timestamp in a begin field, and the end timestamp of a
  transaction that prepares or committed, are end timestamps. The timestamp
  invariant `TU` says that no begin timestamp is equal to an end timestamp. A
  timestamp in a begin field comes from the rewrite of a committed writer, so it
  is the end timestamp of that writer (`TsB`).
- `LiveStateInFinalizedCache`: each transaction that a version names is in the
  map of live transactions (`Inv.fo`), so the lookup never reads the cache. -/

open Aeneas Aeneas.Std Result
open turso_protocols TursoProtocols.MvccSys TursoProtocols.MvccSysProps

namespace TursoProtocols.Proofs.MvccSys

/-- Each timestamp in a begin field of a chain is the end timestamp of a
transaction. -/
def TsB (s : Sys) : Prop :=
  ∀ k, ∀ v ∈ s.chain k, ∀ c, v.begin = some (.ts c) → ∃ y, (s.tx y).end_ts = some c

/-- Each timestamp in a begin field of `t` is in a begin field of `s`, or is an
end timestamp in `s`. -/
def BegSub (s t : Sys) : Prop :=
  ∀ k, ∀ v ∈ t.chain k, ∀ c, v.begin = some (.ts c) →
    (∃ k', ∃ u ∈ s.chain k', u.begin = some (.ts c)) ∨ ∃ y, (s.tx y).end_ts = some c

theorem BegSub.same {s t : Sys} (hc : t.chain = s.chain) : BegSub s t := by
  intro k v hv c hb; rw [hc] at hv; exact Or.inl ⟨k, v, hv, hb⟩

theorem TsB.init : TsB Sys.init := fun _ _ h => by simp [Sys.init] at h

theorem TsB.of {s t : Sys} (h : TsB s) (sm : SM s t) (hc : BegSub s t) : TsB t := by
  intro k v hv c hb
  rcases hc k v hv c hb with ⟨k', u, hu, hub⟩ | ⟨y, hy⟩
  · obtain ⟨y, hy⟩ := h k' u hu c hub; exact ⟨y, sm.mo.end_ts y c hy⟩
  · exact ⟨y, sm.mo.end_ts y c hy⟩

theorem tick_begSub {s t : Sys} {x : U64} (hi : Inv s) (ht : tick s x (s.pc x) = .go t) :
    BegSub s t := by
  generalize hq : s.pc x = q at ht
  cases q with
  | rewrite ks =>
    cases ks with
    | nil =>
      obtain ⟨_, -, hx, -⟩ := tick_rewriteNil hq (by rw [hq]; exact ht)
      obtain ⟨_, _, _, rfl⟩ := hx.ex; exact BegSub.same rfl
    | cons k0 ks =>
      obtain ⟨e0, he0⟩ : ∃ e, (s.tx x).state = .Committed e := by
        have := hi.pcst x; rw [hq] at this; exact this
      simp only [tick, he0, rewriteChain_eq, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht; cases ht
      intro k v hv c hb
      simp only [Sys.setPc, Function.update_apply] at hv
      split_ifs at hv with hk
      · subst hk
        obtain ⟨u, hu, rfl⟩ := mem_rwC hv
        simp only at hb
        rcases hub : u.begin with _ | ⟨c'⟩ | ⟨y⟩ <;> rw [hub] at hb <;> simp only [rwF] at hb
        · cases hb
        · cases hb; exact Or.inl ⟨_, u, hu, hub⟩
        · split_ifs at hb with hyx
          · cases hb; exact Or.inr ⟨x, (hi.b4 x).2.2 e0 he0⟩
          · cases hb
      · exact Or.inl ⟨k, v, hv, hb⟩
  | rbChain ks =>
    cases ks with
    | nil => simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht; cases ht; exact BegSub.same rfl
    | cons k0 ks =>
      simp only [tick, rollbackChain_eq, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht; cases ht
      intro k v hv c hb
      simp only [Sys.setPc, Function.update_apply] at hv
      split_ifs at hv with hk
      · subst hk
        obtain ⟨u, hu, -, rfl⟩ := mem_rbC hv
        rw [clrEnd_begin] at hb
        exact Or.inl ⟨_, u, hu, hb⟩
      · exact Or.inl ⟨k, v, hv, hb⟩
  | delDecide k0 i vis =>
    simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht
    rcases hv0 : (s.chain k0)[i]? with _ | u <;> simp only [hv0] at ht
    · cases ht
    repeat' split at ht
    all_goals cases ht
    all_goals intro k v hv c hb
    all_goals first
      | exact Or.inl ⟨k, v, hv, hb⟩
      | (simp only [Sys.setPc, Sys.modTx, Function.update_apply] at hv
         split_ifs at hv with hk
         · subst hk
           rcases List.mem_or_eq_of_mem_set hv with h | rfl
           · exact Or.inl ⟨_, v, h, hb⟩
           · exact Or.inl ⟨_, u, mem_of_get hv0, hb⟩
         · exact Or.inl ⟨k, v, hv, hb⟩)
  | terminate => simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht; cases ht; exact BegSub.same rfl
  | _ =>
    exact BegSub.same (tick_same ht (by simp) (by simp) (by simp) (by simp)).2.1

theorem step_begSub {ids : List U64} {s t : Sys} (hi : Inv s) (hs : Step ids s t) :
    BegSub s t := by
  cases hs with
  | tick _ x _ ht => exact tick_begSub hi ht
  | insert _ x k _ _ _ _ hins =>
    obtain ⟨j, hj, rfl⟩ := insertVer_eq hins
    intro k' v hv c hb
    simp only [Function.update_apply] at hv
    split_ifs at hv with hk
    · subst hk
      rcases (List.mem_insertIdx hj).1 hv with rfl | hv
      · cases hb
      · exact Or.inl ⟨_, v, hv, hb⟩
    · exact Or.inl ⟨k', v, hv, hb⟩
  | prepare _ x next hx _ _ hp =>
    rcases (prepareTx_go hx hp).2 with ⟨-, -, -, rfl⟩ | ⟨-, hq, -⟩
    · exact BegSub.same rfl
    · obtain ⟨_, _, _, rfl⟩ := hq.ex; exact BegSub.same rfl
  | rollback _ x _ _ _ hr =>
    obtain ⟨_, _, _, rfl⟩ := (releaseIfHolder_xeq hr).ex; exact BegSub.same rfl
  | exclGiveUp _ x _ _ hr => obtain ⟨-, rfl⟩ := releaseExcl_go hr; exact BegSub.same rfl
  | exclCas x next => exact BegSub.same (by unfold casExcl; split <;> rfl)
  | gcChain lwm l passive k ks refs kept gone _ _ _ hg =>
    obtain ⟨hsub, -, -⟩ := gcVersionChain_spec hg
    intro k' v hv c hb
    simp only [gcKey, Function.update_apply] at hv
    split_ifs at hv with hk
    · subst hk; exact Or.inl ⟨_, v, hsub.subset hv, hb⟩
    · exact Or.inl ⟨k', v, hv, hb⟩
  | _ => exact BegSub.same rfl

theorem TsB.reach {ids : List U64} {s : Sys} (h : Reach ids s) : TsB s := by
  induction h with
  | refl => exact TsB.init
  | tail hr hs ih => exact ih.of (SM.step (Inv.reach hr) hs) (step_begSub (Inv.reach hr) hs)

/-- The begin check of an active transaction on a version of a chain does not
panic. -/
theorem beginVisible_ne_panic {ids : List U64} {s : Sys} {x : U64} {k : Nat} {v : Ver}
    (hr : Reach ids s) (hx : s.pc x ≠ .init) (ha : (s.tx x).state = .Active)
    (hv : v ∈ s.chain k) : beginVisible s x v ≠ .panic := by
  have hi := Inv.reach hr
  unfold beginVisible
  rcases hvb : v.begin with _ | ⟨c⟩ | ⟨d⟩
  · simp [Mvcc.markOf, mvcc_visibility.begin_visible, Result.match.ok, runVerdict]
  · obtain ⟨y, hy⟩ := TsB.reach hr k v hv c hvb
    have hne := hi.tu.endBegin y x c hx hy
    simp only [Mvcc.markOf, mvcc_visibility.begin_visible, mvcc_visibility.visible_after,
      Sys.reader, hne, ite_false]
    split_ifs <;> simp [*, Result.match.ok, runVerdict]
  · have hl := hi.liveB hv d hvb
    simp only [Mvcc.markOf, Sys.table, hl, ite_true, mvcc_visibility.begin_visible, Sys.reader]
    cases hst : (s.tx d).state with
    | Active =>
      by_cases h1 : x = d <;> by_cases h2 : v.end = none <;>
        simp [h1, h2, Result.match.ok, runVerdict]
    | Preparing e =>
      have hxd : x ≠ d := by rintro rfl; rw [ha] at hst; cases hst
      have hne := hi.tu.endBegin d x e hx ((hi.b4 d).2.1 e hst)
      simp only [hxd, hne, ite_false]
      split_ifs <;> simp [*, Result.match.ok, runVerdict]
    | Aborted => simp [Result.match.ok, runVerdict]
    | Terminated => simp [Result.match.ok, runVerdict]
    | Committed c =>
      have hne := hi.tu.endBegin d x c hx ((hi.b4 d).2.2 c hst)
      simp only [mvcc_visibility.visible_after, hne, ite_false]
      split_ifs <;> simp [*, Result.match.ok, runVerdict]

/-- The end check of an active transaction on a version of a chain does not
panic. -/
theorem endVisible_ne_panic {ids : List U64} {s : Sys} {x : U64} {k : Nat} {v : Ver}
    (hr : Reach ids s) (ha : (s.tx x).state = .Active)
    (hv : v ∈ s.chain k) : endVisible s x v ≠ .panic := by
  have hi := Inv.reach hr
  unfold endVisible
  rcases hve : v.end with _ | ⟨c⟩ | ⟨d⟩
  · simp [Mvcc.markOf, mvcc_visibility.end_visible, Result.match.ok, runVerdict]
  · simp only [Mvcc.markOf, mvcc_visibility.end_visible, mvcc_visibility.hidden_after]
    split_ifs <;> simp [*, Result.match.ok, runVerdict]
  · have hl := hi.liveE hv d hve
    simp only [Mvcc.markOf, Sys.table, hl, ite_true, mvcc_visibility.end_visible, Sys.reader]
    cases hst : (s.tx d).state with
    | Active => split_ifs <;> simp [*, Result.match.ok, runVerdict]
    | Preparing e =>
      have hxd : x ≠ d := by rintro rfl; rw [ha] at hst; cases hst
      simp only [hxd, ite_false]
      split_ifs <;> simp [*, Result.match.ok, runVerdict]
    | Aborted => simp [Result.match.ok, runVerdict]
    | Terminated => simp [Result.match.ok, runVerdict]
    | Committed c =>
      simp only [mvcc_visibility.hidden_after]
      split_ifs <;> simp [*, Result.match.ok, runVerdict]

/-- A transaction at a scan place is active and began. -/
theorem scan_active {ids : List U64} {s : Sys} {x : U64} (hr : Reach ids s)
    (hp : PcSt (s.pc x) (s.tx x).state → (s.tx x).state = .Active) (hn : s.pc x ≠ .init) :
    s.pc x ≠ .init ∧ (s.tx x).state = .Active :=
  ⟨hn, hp ((Inv.reach hr).pcst x)⟩

/-! ## The places that call the visibility checks -/

/-- The read at `.read k (i + 1)` checks the begin field of a version without a
panic. -/
theorem read_begin_no_panic {ids : List U64} {s : Sys} {x : U64} {k i : Nat} {v : Ver}
    (hr : Reach ids s) (hp : s.pc x = .read k (i + 1)) (hv : (s.chain k)[i]? = some v) :
    beginVisible s x v ≠ .panic := by
  obtain ⟨hn, ha⟩ := scan_active hr (fun h => by rw [hp] at h; exact h) (by rw [hp]; simp)
  exact beginVisible_ne_panic hr hn ha (mem_of_get hv)

/-- The read at `.readEnd k i` checks the end field of a version without a
panic. -/
theorem read_end_no_panic {ids : List U64} {s : Sys} {x : U64} {k i : Nat} {v : Ver}
    (hr : Reach ids s) (hp : s.pc x = .readEnd k i) (hv : (s.chain k)[i]? = some v) :
    endVisible s x v ≠ .panic := by
  obtain ⟨-, ha⟩ := scan_active hr (fun h => by rw [hp] at h; exact h) (by rw [hp]; simp)
  exact endVisible_ne_panic hr ha (mem_of_get hv)

/-- The delete at `.delBegin k (i + 1)` checks the begin field of a version
without a panic. -/
theorem del_begin_no_panic {ids : List U64} {s : Sys} {x : U64} {k i : Nat} {v : Ver}
    (hr : Reach ids s) (hp : s.pc x = .delBegin k (i + 1)) (hv : (s.chain k)[i]? = some v) :
    beginVisible s x v ≠ .panic := by
  obtain ⟨hn, ha⟩ := scan_active hr (fun h => by rw [hp] at h; exact h) (by rw [hp]; simp)
  exact beginVisible_ne_panic hr hn ha (mem_of_get hv)

/-- The delete at `.delEnd k i` checks the end field of a version without a
panic. -/
theorem del_end_no_panic {ids : List U64} {s : Sys} {x : U64} {k i : Nat} {v : Ver}
    (hr : Reach ids s) (hp : s.pc x = .delEnd k i) (hv : (s.chain k)[i]? = some v) :
    endVisible s x v ≠ .panic := by
  obtain ⟨-, ha⟩ := scan_active hr (fun h => by rw [hp] at h; exact h) (by rw [hp]; simp)
  exact endVisible_ne_panic hr ha (mem_of_get hv)

end TursoProtocols.Proofs.MvccSys
