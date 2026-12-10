import TursoProtocols.Proofs.Mvcc.SysGc

/-! # The version cores of the version store do not panic

This is part (c) of the `no_panic` proof. In a reachable state:

- `prepareTx` does not panic: the clock is above the begin timestamp of each
  transaction that began.
- `insertVer` does not panic: each transaction that a begin field of the chain
  names is in the map, so `resolve_begin_timestamp` finds it.
- `gcVersionChain` does not panic on each chain.
- A panic of `tick` comes only from a visibility check or from an index that is
  not in the chain. Parts (a) and (b) of the proof treat these. The conflict
  check never sees an end timestamp equal to the begin timestamp of the
  committer, because each timestamp in an end field is the end timestamp of a
  transaction. -/

open Aeneas Aeneas.Std Result
open turso_protocols TursoProtocols.MvccSys TursoProtocols.MvccSysProps

namespace TursoProtocols.Proofs.MvccSys

/-! ## Prepare -/

theorem prepare_no_panic {ids : List U64} {s : Sys} {x next : U64} (h : Reach ids s)
    (hx : s.pc x = .idle) : prepareTx s x next ≠ .panic := by
  have hb := (TU.reach h).beginLt x (by rw [hx]; simp)
  have hnle : ¬ s.clock ≤ (s.tx x).begin := not_le.2 hb
  unfold prepareTx
  rw [if_neg hnle, commit_conflict_eq]
  simp only [Result.match.ok]
  split <;> simp

/-! ## Insert -/

theorem resolveBegin_some {s : Sys} {f : Option Mvcc.Field}
    (hl : ∀ d, f = some (.tx d) → s.live d = true) : ∃ b, resolveBegin s f = some b := by
  rcases f with _ | ⟨t⟩ | ⟨d⟩
  · exact ⟨_, rfl⟩
  · exact ⟨_, rfl⟩
  · exact ⟨(s.tx d).begin, by simp [resolveBegin, hl d rfl]⟩

theorem insert_scan_ok (eb nb : U64) (e n : mvcc_versions.Field) :
    ∃ r, mvcc_versions.insert_scan eb nb e n = ok r := by
  unfold mvcc_versions.insert_scan
  repeat' split
  all_goals exact ⟨_, rfl⟩

theorem insertWalk_no_panic {s : Sys} {k : Nat} {nv : Ver}
    (hl : ∀ v ∈ s.chain k, ∀ d, v.begin = some (.tx d) → s.live d = true)
    (hn : ∀ d, nv.begin = some (.tx d) → s.live d = true) :
    ∀ n, n ≤ (s.chain k).length → insertWalk s k nv n ≠ .panic := by
  intro n
  induction n with
  | zero => intro _; simp [insertWalk]
  | succ i ih =>
    intro hi
    have hv : (s.chain k)[i]? = some (s.chain k)[i] := List.getElem?_eq_getElem (by omega)
    obtain ⟨eb, heb⟩ := resolveBegin_some (hl _ (mem_of_get hv))
    obtain ⟨nb, hnb⟩ := resolveBegin_some hn
    obtain ⟨r, hr⟩ := insert_scan_ok eb nb (coreField (s.chain k)[i].begin) (coreField nv.begin)
    simp only [insertWalk, hv, heb, hnb, hr, Result.match.ok]
    cases r
    · exact ih (by omega)
    · simp
    · simp

theorem insertVer_no_panic {ids : List U64} {s : Sys} {x : U64} {k : Nat} (h : Reach ids s)
    (hx : s.pc x = .idle) : insertVer s x k ≠ .panic := by
  have hi := Inv.reach h
  have hlx : s.live x = true := hi.lv x (by rw [hx]; simp [neutral])
  have hw := insertWalk_no_panic (s := s) (k := k) (nv := ⟨s.nextVid, some (.tx x), none⟩)
    (fun v hv => hi.liveB hv) (fun d hd => by cases hd; exact hlx) _ (le_refl _)
  unfold insertVer
  dsimp only
  split
  · simp
  · simp
  · rename_i hc; exact absurd hc hw

/-! ## Garbage collection -/

theorem gc_keep_ok (l c : U64) (p : Bool) (b e : mvcc_versions.Field) (r m hc : Bool) :
    ∃ v, mvcc_versions.gc_keep l c p b e r m hc = ok v := by
  unfold mvcc_versions.gc_keep
  repeat' (first | split | simp only [bind_ok])
  all_goals exact ⟨_, rfl⟩

theorem gcRetain_go (l : U64) (p hc : Bool) :
    ∀ vs : List Ver, ∃ r, gcRetain l p hc vs = .go r
  | [] => ⟨_, rfl⟩
  | v :: vs => by
    obtain ⟨b, hb⟩ := gc_keep_ok l 0#u64 p (coreField v.begin) (coreField v.end) false false hc
    obtain ⟨⟨kept, gone⟩, hr⟩ := gcRetain_go l p hc vs
    cases b
    · exact ⟨(kept, v :: gone), by simp only [gcRetain, hb, hr, Result.match.ok]⟩
    · exact ⟨(v :: kept, gone), by simp only [gcRetain, hb, hr, Result.match.ok]⟩

/-- The collection of a chain never panics, for each mark, mode and chain. -/
theorem gcVersionChain_no_panic (l : U64) (p : Bool) (vs : List Ver) :
    gcVersionChain l p vs ≠ .panic := by
  obtain ⟨r, hr⟩ := gcRetain_go l p (hasCurrent vs) vs
  unfold gcVersionChain
  rw [hr]
  split
  · simp [gc_drop_last_false, Result.match.ok]
  · simp_all

/-! ## The end timestamps in the chains -/

/-- Each timestamp in an end field is the end timestamp of a transaction. -/
def TsEnd (s : Sys) : Prop :=
  ∀ k, ∀ v ∈ s.chain k, ∀ e, v.end = some (.ts e) → ∃ y, (s.tx y).end_ts = some e

theorem TsEnd.init : TsEnd Sys.init := fun _ _ h => by simp [Sys.init] at h

theorem tick_tsEnd {s t : Sys} {x : U64} (hi : Inv s)
    (old : ∀ k, ∀ v ∈ s.chain k, ∀ e, v.end = some (.ts e) → ∃ y, (t.tx y).end_ts = some e)
    (mo : Mono s t) (ht : tick s x (s.pc x) = .go t) : TsEnd t := by
  generalize hq : s.pc x = q at ht
  cases q with
  | rewrite ks =>
    cases ks with
    | nil =>
      obtain ⟨_, -, hx, -⟩ := tick_rewriteNil hq (by rw [hq]; exact ht)
      obtain ⟨_, _, _, rfl⟩ := hx.ex; exact old
    | cons k0 ks =>
      obtain ⟨e0, he0⟩ : ∃ e, (s.tx x).state = .Committed e := by
        have := hi.pcst x; rw [hq] at this; exact this
      have hend : (s.tx x).end_ts = some e0 := (hi.b4 x).2.2 e0 he0
      simp only [tick, he0, rewriteChain_eq, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht; cases ht
      intro k v hv e he
      simp only [Sys.setPc, Function.update_apply] at hv
      split_ifs at hv with hk
      · subst hk
        obtain ⟨u, hu, rfl⟩ := mem_rwC hv
        simp only at he
        rcases hue : u.end with _ | ⟨e'⟩ | ⟨y⟩ <;> rw [hue] at he <;> simp only [rwF] at he
        · cases he
        · cases he; exact old _ u hu _ hue
        · split_ifs at he with hyx
          · cases he; exact ⟨x, mo.end_ts x e0 hend⟩
          · cases he
      · exact old k v hv e he
  | rbChain ks =>
    cases ks with
    | nil => simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht; cases ht; exact old
    | cons k0 ks =>
      simp only [tick, rollbackChain_eq, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht; cases ht
      intro k v hv e he
      simp only [Sys.setPc, Function.update_apply] at hv
      split_ifs at hv with hk
      · subst hk
        obtain ⟨u, hu, -, rfl⟩ := mem_rbC hv
        rcases clrEnd_end (x := x) (u := u) with h | ⟨h, -⟩ <;> rw [h] at he
        · exact old _ u hu e he
        · cases he
      · exact old k v hv e he
  | delDecide k0 i vis =>
    simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht
    rcases hv0 : (s.chain k0)[i]? with _ | u <;> simp only [hv0] at ht
    · cases ht
    repeat' split at ht
    all_goals cases ht
    all_goals intro k v hv e he
    all_goals first
      | exact old k v hv e he
      | (simp only [Sys.setPc, Sys.modTx, Function.update_apply] at hv
         split_ifs at hv with hk
         · subst hk
           rcases List.mem_or_eq_of_mem_set hv with h | rfl
           · exact old _ v h e he
           · cases he
         · exact old k v hv e he)
  | terminate => simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht; cases ht; exact old
  | _ =>
    have hc := (tick_same ht (by simp) (by simp) (by simp) (by simp)).2.1
    intro k v hv
    rw [hc] at hv
    exact old k v hv

theorem TsEnd.step {ids : List U64} {s t : Sys} (g : TsEnd s) (hi : Inv s) (hs : Step ids s t) :
    TsEnd t := by
  have mo := (SM.step hi hs).mo
  have old : ∀ k, ∀ v ∈ s.chain k, ∀ e, v.end = some (.ts e) → ∃ y, (t.tx y).end_ts = some e :=
    fun k v hv e he => let ⟨y, hy⟩ := g k v hv e he; ⟨y, mo.end_ts y e hy⟩
  have same : t.chain = s.chain → TsEnd t := fun hc k v hv e he => old k v (hc ▸ hv) e he
  cases hs with
  | tick _ x _ ht => exact tick_tsEnd hi old mo ht
  | insert _ x k _ _ _ _ hins =>
    obtain ⟨j, hj, rfl⟩ := insertVer_eq hins
    intro k' v hv e he
    simp only [Function.update_apply] at hv
    split_ifs at hv with hk
    · subst hk
      rcases (List.mem_insertIdx hj).1 hv with rfl | hv
      · cases he
      · exact old _ v hv e he
    · exact old k' v hv e he
  | prepare _ x next hx _ _ hp =>
    rcases (prepareTx_go hx hp).2 with ⟨-, -, -, rfl⟩ | ⟨-, hq, -⟩
    · exact same rfl
    · obtain ⟨_, _, _, rfl⟩ := hq.ex; exact same rfl
  | rollback _ x _ _ _ hr => obtain ⟨_, _, _, rfl⟩ := (releaseIfHolder_xeq hr).ex; exact same rfl
  | exclGiveUp _ x _ _ hr => obtain ⟨-, rfl⟩ := releaseExcl_go hr; exact same rfl
  | exclCas x next => exact same (by unfold casExcl; split <;> rfl)
  | gcChain lwm l passive k ks refs kept gone _ _ _ hg =>
    obtain ⟨hsub, -, -⟩ := gcVersionChain_spec hg
    intro k' v hv e he
    simp only [gcKey, Function.update_apply] at hv
    split_ifs at hv with hk
    · subst hk; exact old _ v (hsub.subset hv) e he
    · exact old k' v hv e he
  | _ => exact same rfl

theorem TsEnd.reach {ids : List U64} {s : Sys} (h : Reach ids s) : TsEnd s := by
  induction h with
  | refl => exact TsEnd.init
  | tail hr hs ih => exact ih.step (Inv.reach hr) hs

/-! ## The ticks -/

theorem write_write_conflict_ok (w : mvcc_visibility.Reader) (m : mvcc_visibility.Mark) :
    ∃ b, mvcc_visibility.write_write_conflict w m = ok b := by
  unfold mvcc_visibility.write_write_conflict
  repeat' split
  all_goals exact ⟨_, rfl⟩

theorem check_begin_ok (c : mvcc_versions.Committer) (m : mvcc_visibility.Mark) :
    ∃ r, mvcc_versions.check_begin c m = ok r := by
  unfold mvcc_versions.check_begin
  repeat' split
  all_goals exact ⟨_, rfl⟩

/-- `committed_end` never gives `Impossible` when the timestamp is not the
begin of the committer. -/
theorem committed_end_good (c : mvcc_versions.Committer) (ts : U64) (h : ts ≠ c.begin_ts) :
    ∃ r, mvcc_versions.committed_end c ts = ok r ∧ ∀ vi, r ≠ .Impossible vi := by
  unfold mvcc_versions.committed_end
  simp only [h, ↓reduceIte]
  split <;> exact ⟨_, rfl, by simp⟩

/-- The conflict check of `x` on a version of a chain gives a decision that is
not `Impossible`. -/
theorem check_end_good {s : Sys} {x : U64} {k : Nat} {v : Ver} (hi : Inv s) (g : TsEnd s)
    (hx : s.pc x ≠ .init) (hv : v ∈ s.chain k) (b : Bool) :
    ∃ r, mvcc_versions.check_end (committer s x) (commitMark s x v.end) b = ok r ∧
      ∀ vi, r ≠ .Impossible vi := by
  rcases hE : v.end with _ | ⟨t⟩ | ⟨d⟩
  · exact ⟨.CheckBegin, by simp [commitMark, mvcc_versions.check_end], by simp⟩
  · obtain ⟨y, hy⟩ := g k v hv t hE
    have hne : t ≠ (committer s x).begin_ts := Ne.symm (hi.tu.endBegin y x t hx hy)
    simp only [commitMark, mvcc_versions.check_end]
    exact committed_end_good _ _ hne
  · by_cases hdx : d = x
    · subst hdx
      exact ⟨.Skip, by simp [commitMark, mvcc_versions.check_end, committer], by simp⟩
    · rw [commitMark_tx hdx (hi.liveE hv d hE)]
      have hdx' : d ≠ (committer s x).tx_id := hdx
      unfold mvcc_versions.check_end
      simp only [hdx', ↓reduceIte]
      cases hst : (s.tx d).state
      all_goals simp only
      all_goals first
        | exact ⟨_, rfl, by simp⟩
        | (split_ifs <;> exact ⟨_, rfl, by simp⟩)
        | exact committed_end_good _ _
            (Ne.symm (hi.tu.endBegin d x _ hx ((hi.b4 d).2.2 _ hst)))

/-- The places where a panic of `tick` comes from a visibility check, or from an
index that is not in the chain. Parts (a) and (b) of the `no_panic` proof treat
them. -/
def VisOrIndex (s : Sys) (x : U64) : Prop :=
  (∃ k i, s.pc x = .read k i ∨ s.pc x = .readEnd k i ∨ s.pc x = .delBegin k i ∨
    s.pc x = .delEnd k i) ∨
  ∃ k i, (s.chain k)[i]? = none ∧
    ((∃ vis, s.pc x = .delDecide k i vis) ∨ (∃ ks, s.pc x = .chk (k :: ks) (i + 1)) ∨
      ∃ ks, s.pc x = .chkBegin (k :: ks) i)

/-- Each panic of `tick` in a reachable state comes from a visibility check or
from an index that is not in the chain. The calls of `check_end`,
`check_begin`, `delete_step`, `write_write_conflict`, `rewrite_field` and
`rollback_action`, and the state check of the rewrite, do not panic. -/
theorem tick_panic_core {ids : List U64} {s : Sys} {x : U64} (h : Reach ids s)
    (hp : tick s x (s.pc x) = .panic) : VisOrIndex s x := by
  have hi := Inv.reach h
  have g := TsEnd.reach h
  have hx : s.pc x ≠ .init := (tick_panic_neutral hp).1
  generalize hq : s.pc x = q at hp
  cases q with
  | read k i => exact Or.inl ⟨k, i, Or.inl hq⟩
  | readEnd k i => exact Or.inl ⟨k, i, Or.inr (Or.inl hq)⟩
  | delBegin k i => exact Or.inl ⟨k, i, Or.inr (Or.inr (Or.inl hq))⟩
  | delEnd k i => exact Or.inl ⟨k, i, Or.inr (Or.inr (Or.inr hq))⟩
  | delDecide k i vis =>
    rcases hv : (s.chain k)[i]? with _ | v
    · exact Or.inr ⟨k, i, hv, Or.inl ⟨vis, hq⟩⟩
    · exfalso
      obtain ⟨c, hc⟩ := write_write_conflict_ok (s.reader x) (Mvcc.wwMarkOf s.table v.rv.end)
      simp only [tick, hv, mvcc_versions.delete_checks_conflict, Mvcc.conflict, hc, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at hp
      rcases hb : v.begin with _ | f <;> cases vis <;> cases c <;>
        simp [hb, mvcc_versions.delete_step, mvcc_versions.delete_checks_conflict,
          Result.match.ok] at hp
  | chk ks n =>
    rcases ks with _ | ⟨k, ks⟩
    · simp [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at hp
    rcases n with _ | i
    · simp [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at hp
    rcases hv : (s.chain k)[i]? with _ | v
    · exact Or.inr ⟨k, i, hv, Or.inr (Or.inl ⟨ks, hq⟩)⟩
    · exfalso
      obtain ⟨r, hr, hne⟩ := check_end_good hi g hx (mem_of_get hv) v.begin.isNone
      simp only [tick, hv, hr, Result.match.ok, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end] at hp
      cases r <;> first | exact hne _ rfl | simp at hp
  | chkBegin ks i =>
    rcases ks with _ | ⟨k, ks⟩
    · simp [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at hp
    rcases hv : (s.chain k)[i]? with _ | v
    · exact Or.inr ⟨k, i, hv, Or.inr (Or.inr ⟨ks, hq⟩)⟩
    · exfalso
      obtain ⟨r, hr⟩ := check_begin_ok (committer s x) (commitMark s x v.begin)
      simp only [tick, hv, hr, Result.match.ok, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end] at hp
      cases r <;> simp at hp
  | rewrite ks =>
    exfalso
    obtain ⟨e, he⟩ : ∃ e, (s.tx x).state = .Committed e := by
      have := hi.pcst x; rw [hq] at this; exact this
    rcases ks with _ | ⟨k, ks⟩
    · simp only [tick, he, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at hp
      rw [releaseIfHolder_eq] at hp; cases hp
    simp [tick, he, rewriteChain_eq, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at hp
  | exclBusy =>
    exfalso
    have hsx := (EInv.reach h x (by rw [hq]; trivial)).1
    simp [tick, releaseExcl, hsx, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at hp
  | exclScan r =>
    exfalso
    rcases r with _ | ⟨y, r⟩ <;> simp [tick, mvcc_exclusive.committed_since_begin, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at hp
  | rbChain ks =>
    exfalso
    rcases ks with _ | ⟨k, ks⟩
    · simp [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at hp
    simp [tick, rollbackChain_eq, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at hp
  | _ => exfalso; simp [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at hp

end TursoProtocols.Proofs.MvccSys
