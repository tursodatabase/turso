import TursoProtocols.Proofs.Mvcc.SysChain

/-! # First committer wins

A committed writer leaves a field in the chain that resolves to its commit
timestamp. The conflict check of a later writer passes that field only when the
earlier commit is before the begin of the later writer. -/

open Aeneas Aeneas.Std Result
open turso_protocols TursoProtocols.MvccSys TursoProtocols.MvccSysProps

namespace TursoProtocols.Proofs.MvccSys

/-- A field of a version of the chain of `k` resolves to `c`. -/
def Wit (s : Sys) (k : Nat) (c : U64) : Prop :=
  ∃ v ∈ s.chain k ++ s.dropped k, resolve s v.begin = some c ∨ resolve s v.end = some c

/-- Each field of a dropped version that resolves is at or before the begin of `x`. -/
def DropOld (s : Sys) (x : U64) : Prop :=
  ∀ k, ∀ v ∈ s.dropped k, ∀ c, (resolve s v.begin = some c ∨ resolve s v.end = some c) →
    c.val ≤ (s.tx x).begin.val

structure FInv (s : Sys) : Prop where
  fcw : ∀ k x y ex ey, x ≠ y → (s.tx x).state = .Committed ex →
    (s.tx y).state = .Committed ey → k ∈ (s.tx x).ws → k ∈ (s.tx y).ws →
    ex < (s.tx y).begin ∨ ey < (s.tx x).begin
  wit : ∀ y ey, (s.tx y).state = .Committed ey → ∀ k ∈ (s.tx y).ws, Wit s k ey

theorem FInv.init : FInv Sys.init where
  fcw _ _ _ _ _ _ h := by simp [Sys.init, Tx.empty] at h
  wit _ _ h := by simp [Sys.init, Tx.empty] at h

theorem resolve_keep {s t : Sys}
    (hcom : ∀ a c, (s.tx a).state = .Committed c → (t.tx a).state = .Committed c)
    {f : Option Mvcc.Field} {c : U64} (h : resolve s f = some c) : resolve t f = some c := by
  unfold resolve at h ⊢
  split at h
  · exact h
  · rename_i a
    split at h
    · rename_i c' hc; rw [hcom a c' hc]; exact h
    · cases h
  · cases h

theorem wit_sub {s t : Sys}
    (hsub : ∀ k, ∀ v ∈ s.chain k ++ s.dropped k, v ∈ t.chain k ++ t.dropped k) :
    (∀ f c, resolve s f = some c → resolve t f = some c) → ∀ k c, Wit s k c → Wit t k c :=
  fun hr k _ ⟨v, hv, h⟩ => ⟨v, hsub k v hv, h.imp (hr _ _) (hr _ _)⟩

theorem FInv.keep {s t : Sys} (h : FInv s)
    (hb : ∀ a c, (t.tx a).state = .Committed c → t.tx a = s.tx a)
    (hw : ∀ k c, Wit s k c → Wit t k c) : FInv t where
  fcw k x y ex ey hxy hx hy hwx hwy := by
    have ex' := hb x ex hx
    have ey' := hb y ey hy
    rw [ex'] at hx hwx ⊢; rw [ey'] at hy hwy ⊢
    exact h.fcw k x y ex ey hxy hx hy hwx hwy
  wit y ey hy k hk := by
    have e := hb y ey hy
    rw [e] at hy hk; exact hw k ey (h.wit y ey hy k hk)

theorem FInv.txEq {s t : Sys} (h : FInv s) (ht : t.tx = s.tx)
    (hw : ∀ k, ∀ v ∈ s.chain k ++ s.dropped k, v ∈ t.chain k ++ t.dropped k) : FInv t :=
  h.keep (fun a _ _ => by rw [ht])
    (wit_sub hw (fun _ _ hr => by rw [resolve_congr ht]; exact hr))

/-- A step that changes the memory of `x` only, and `x` is not committed before
or after it. -/
theorem FInv.modX {s t : Sys} {x : U64} (h : FInv s)
    (htx : ∀ y, y ≠ x → t.tx y = s.tx y) (hs : ∀ c, (s.tx x).state ≠ .Committed c)
    (ht : ∀ c, (t.tx x).state ≠ .Committed c)
    (hw : (∀ f c, resolve s f = some c → resolve t f = some c) → ∀ k c, Wit s k c → Wit t k c) :
    FInv t := by
  have hcom : ∀ a c, (s.tx a).state = .Committed c → (t.tx a).state = .Committed c := by
    intro a c ha
    have hax : a ≠ x := by rintro rfl; exact hs c ha
    rw [htx a hax]; exact ha
  refine h.keep (fun a c ha => ?_) (hw fun _ _ => resolve_keep hcom)
  have hax : a ≠ x := by rintro rfl; exact ht c ha
  exact htx a hax

/-- The commit of the writer `x` comes after each earlier committed writer `y`:
the conflict check of `x` passed the field that `y` left in the chain. -/
theorem commit_lt {s : Sys} {x e y ey : U64} {k : Nat} (hi : Inv s) (hf : FInv s)
    (hx : s.pc x = .waitDeps) (hxe : (s.tx x).state = .Preparing e)
    (hdeps : ∀ a, s.deps x a = true → ∃ c, (s.tx a).state = .Committed c)
    (hdo : DropOld s x) (hwx : k ∈ (s.tx x).ws)
    (hy : (s.tx y).state = .Committed ey) (hwy : k ∈ (s.tx y).ws) :
    ey < (s.tx x).begin := by
  obtain ⟨v, hv, hr⟩ := hf.wit y ey hy k hwy
  rcases List.mem_append.1 hv with hv | hv
  swap
  · have hle := hdo k v hv ey hr
    have hne := u64_val_ne (hi.tu.endBegin y x ey (by rw [hx]; simp) ((hi.b4 y).2.2 ey hy))
    show ey.val < (s.tx x).begin.val; omega
  have hok : OK s x v := by
    have := hi.okc x; rw [hx] at this; exact this k hwx (by simp) v hv
  have hnb : ¬ blocked s x := by
    rintro ⟨d, hd, hab⟩; obtain ⟨c, hc⟩ := hdeps d hd; rw [hc] at hab
    rcases hab with hab | hab <;> cases hab
  have rx : resolve s (some (.tx x)) = none := by simp [resolve, hxe]
  rcases hok with hm | hee | hbl | hbk
  · rcases hm with hm | hm
    · rcases hr with hr | hr
      · rw [hm, rx] at hr; cases hr
      · have := hi.rinv k v hv (by rw [hr]; simp); rw [hm, rx] at this; exact absurd rfl this
    · rcases hr with hr | hr
      · rcases hi.vinv k v hv x hm with hb | ⟨t0, hb, hlt⟩ | ⟨a, ea, hb, _, _, hea, hlt⟩
        · rw [hb, rx] at hr; cases hr
        · rw [hb] at hr; simp only [resolve, Option.some.injEq] at hr; subst hr; exact hlt
        · rw [hb] at hr; simp only [resolve] at hr
          split at hr
          · rename_i c hc
            have := (hi.b4 a).2.2 c hc; rw [this] at hea
            simp only [Option.some.injEq] at hr hea; subst hr; subst hea; exact hlt
          · cases hr
      · rw [hm, rx] at hr; cases hr
  · have : ∃ e', resolve s v.end = some e' ∧ e'.val < (s.tx x).begin.val := by
      rcases hee with ⟨e', he, hlt⟩ | ⟨d, ed, hd, hdc, hed, hlt⟩
      · exact ⟨e', by rw [he]; rfl, hlt⟩
      · obtain ⟨c, hc⟩ : isCommitted s d := hdc.elim (hdeps d) id
        have := (hi.b4 d).2.2 c hc; rw [this] at hed
        simp only [Option.some.injEq] at hed; subst hed
        exact ⟨c, by rw [hd]; simp [resolve, hc], hlt⟩
    obtain ⟨e', he', hlt⟩ := this
    rcases hr with hr | hr
    · have := hi.cw1 k v hv ey hr; simp only [lifeEnd, he'] at this
      show ey.val < (s.tx x).begin.val; omega
    · rw [he'] at hr; simp only [Option.some.injEq] at hr; subst hr; exact hlt
  · obtain ⟨a, hb, _, hst⟩ := hbl
    have ra : resolve s v.begin = none := by
      rw [hb]; simp only [resolve]
      rcases hst with h1 | h1 | h1 | ⟨ea, ew, h1, -⟩ <;> simp [h1]
    rcases hr with hr | hr
    · rw [ra] at hr; cases hr
    · exact absurd ra (hi.rinv k v hv (by rw [hr]; simp))
  · exact absurd hbk hnb

theorem FInv.commit {s : Sys} {x e : U64} {p : Pc} (hi : Inv s) (hf : FInv s)
    (hx : s.pc x = .waitDeps) (hxe : (s.tx x).state = .Preparing e)
    (hdeps : ∀ a, s.deps x a = true → ∃ c, (s.tx a).state = .Committed c) (hdo : DropOld s x) :
    FInv ((s.modTx x fun t => { t with state := .Committed e }).setPc x p) := by
  generalize ht : ((s.modTx x fun t => { t with state := .Committed e }).setPc x p) = t
  have htx : ∀ y, y ≠ x → t.tx y = s.tx y := fun y hy => by
    subst ht; simp [Sys.setPc, Sys.modTx, hy]
  have hxx : t.tx x = { s.tx x with state := .Committed e } := by
    subst ht; simp [Sys.setPc, Sys.modTx]
  have hc : t.chain = s.chain := by subst ht; rfl
  have hd : t.dropped = s.dropped := by subst ht; rfl
  have hnb : ¬ blocked s x := by
    rintro ⟨d, hd, hab⟩; obtain ⟨c, hc⟩ := hdeps d hd; rw [hc] at hab
    rcases hab with hab | hab <;> cases hab
  have hcom : ∀ a c, (s.tx a).state = .Committed c → (t.tx a).state = .Committed c := by
    intro a c ha
    have hax : a ≠ x := by rintro rfl; rw [hxe] at ha; cases ha
    rw [htx a hax]; exact ha
  refine ⟨fun k a b ea eb hab ha hb hwa hwb => ?_, fun y ey hy k hwy => ?_⟩
  · by_cases hax : a = x
    · rw [hax] at ha hwa ⊢
      have hbx : b ≠ x := hax ▸ Ne.symm hab
      rw [htx b hbx] at hb hwb ⊢; rw [hxx] at ha hwa ⊢
      simp only [mvcc_visibility.TxState.Committed.injEq] at ha hwa; subst ha
      exact Or.inr (commit_lt hi hf hx hxe hdeps hdo hwa hb hwb)
    · by_cases hbx : b = x
      · rw [hbx] at hb hwb ⊢
        rw [htx a hax] at ha hwa ⊢; rw [hxx] at hb hwb ⊢
        simp only [mvcc_visibility.TxState.Committed.injEq] at hb hwb; subst hb
        exact Or.inl (commit_lt hi hf hx hxe hdeps hdo hwb ha hwa)
      · rw [htx a hax] at ha hwa ⊢; rw [htx b hbx] at hb hwb ⊢
        exact hf.fcw k a b ea eb hab ha hb hwa hwb
  · by_cases hyx : y = x
    · rw [hyx, hxx] at hy hwy
      simp only [mvcc_visibility.TxState.Committed.injEq] at hy hwy; subst hy
      obtain ⟨v, hv, hm⟩ := hi.we x k hwy (Or.inr ⟨_, hxe⟩) hnb
      have rx : resolve t (some (.tx x)) = some e := by simp [resolve, hxx]
      refine ⟨v, by rw [hc, hd]; exact List.mem_append_left _ hv, ?_⟩
      rcases hm with hm | hm
      · left; rw [hm]; exact rx
      · right; rw [hm]; exact rx
    · rw [htx y hyx] at hy hwy
      obtain ⟨v, hv, hr⟩ := hf.wit y ey hy k hwy
      exact ⟨v, by rw [hc, hd]; exact hv, hr.imp (resolve_keep hcom) (resolve_keep hcom)⟩

/-- A tick that does not change the memory of transactions or the chain. -/
theorem tick_same {s t : Sys} {x : U64} {p : Pc} (h : tick s x p = .go t)
    (h1 : ∀ ks, p ≠ .rewrite ks) (h2 : ∀ ks, p ≠ .rbChain ks) (h3 : p ≠ .terminate)
    (h4 : ∀ k i b, p ≠ .delDecide k i b) : t.tx = s.tx ∧ t.chain = s.chain ∧ t.dropped = s.dropped := by
  cases p
  all_goals try first
    | exact absurd rfl (h1 _) | exact absurd rfl (h2 _) | exact absurd rfl h3
    | exact absurd rfl (h4 _ _ _)
  all_goals simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at h
  all_goals (repeat' split at h)
  all_goals (try (exfalso; simp_all; done))
  all_goals cases h
  all_goals first
    | exact ⟨rfl, rfl, rfl⟩
    | (obtain ⟨-, rfl⟩ := releaseExcl_go ‹_›; exact ⟨rfl, rfl, rfl⟩)
    | exact ⟨(beginVisible_move ‹_› _).tx, (beginVisible_move ‹_› _).chain,
        (beginVisible_move ‹_› _).dropped⟩
    | exact ⟨((endVisible_move ‹_› _).2 _ _ _).tx, ((endVisible_move ‹_› _).2 _ _ _).chain,
        ((endVisible_move ‹_› _).2 _ _ _).dropped⟩
    | exact ⟨(endVisible_move ‹_› _).1.tx, (endVisible_move ‹_› _).1.chain,
        (endVisible_move ‹_› _).1.dropped⟩
    | contradiction

theorem FInv.mark {s : Sys} {x : U64} {k0 i : Nat} {v : Ver} (hi : Inv s) (h : FInv s)
    (hp : s.pc x = .delDecide k0 i true) (hv : (s.chain k0)[i]? = some v)
    (hc : Mvcc.conflict s.table (s.reader x) v.rv = .ok false) :
    FInv (({ s with
        chain := Function.update s.chain k0 ((s.chain k0).set i { v with «end» := some (.tx x) }) }.modTx x
      fun t => addKey t k0).setPc x .idle) := by
  have hvm := mem_of_get hv
  have hact : (s.tx x).state = .Active := by have := hi.pcst x; rw [hp] at this; exact this
  have hds : DsAt s x (.delDecide k0 i true) := hp ▸ hi.ds x
  obtain ⟨w0, hv0, _, hts⟩ := hds
  rw [hv, Option.some_inj] at hv0; subst hv0
  have hcf := conflict_false hc (fun d hd => (hi.fo k0 v hvm d (Or.inr hd)).1) hts
  have hre : resolve s v.end = none := by
    rcases hcf with h1 | h1 | ⟨d, h1, _, h2⟩
    · rw [h1]; rfl
    · rw [h1]; simp [resolve, hact]
    · rw [h1]; simp only [resolve]; rcases h2 with h2 | h2 <;> simp [h2]
  have hil : i < (s.chain k0).length := (List.getElem?_eq_some_iff.1 hv).1
  generalize ht : (({ s with
        chain := Function.update s.chain k0 ((s.chain k0).set i { v with «end» := some (.tx x) }) }.modTx x
      fun t => addKey t k0).setPc x .idle) = t
  have hc0 : t.chain k0 = (s.chain k0).set i { v with «end» := some (.tx x) } := by
    subst ht; simp [Sys.setPc, Sys.modTx]
  have hck : ∀ k, k ≠ k0 → t.chain k = s.chain k := fun k hk => by
    subst ht; simp [Sys.setPc, Sys.modTx, Function.update_apply, hk]
  have htx : ∀ y, y ≠ x → t.tx y = s.tx y := fun y hy => by
    subst ht; simp [Sys.setPc, Sys.modTx, hy]
  have htxx : t.tx x = addKey (s.tx x) k0 := by subst ht; simp [Sys.setPc, Sys.modTx]
  have hdt : t.dropped = s.dropped := by subst ht; rfl
  refine h.modX (x := x) htx (by rw [hact]; simp) (by rw [htxx]; simp [hact])
    (fun hr k c ⟨u, hu, hu'⟩ => ?_)
  rcases List.mem_append.1 hu with hu | hu
  swap
  · exact ⟨u, List.mem_append_right _ (by rw [hdt]; exact hu), hu'.imp (hr _ _) (hr _ _)⟩
  by_cases hk : k = k0
  · subst hk
    rcases mem_set_or (a := { v with «end» := some (.tx x) }) hv hu with hu2 | hu2
    · exact ⟨u, List.mem_append_left _ (by rw [hc0]; exact hu2), hu'.imp (hr _ _) (hr _ _)⟩
    · subst hu2
      refine ⟨{ u with «end» := some (.tx x) }, ?_, ?_⟩
      · rw [hc0]; apply List.mem_append_left
        exact mem_of_get (l := (s.chain k).set i { u with «end» := some (.tx x) }) (i := i)
          (List.getElem?_set_self hil)
      rcases hu' with hu' | hu'
      · exact Or.inl (hr _ _ hu')
      · rw [hre] at hu'; cases hu'
  · exact ⟨u, List.mem_append_left _ (by rw [hck k hk]; exact hu), hu'.imp (hr _ _) (hr _ _)⟩

theorem FInv.tickDelDecide {s t : Sys} {x : U64} {k i : Nat} {vis : Bool} (hi : Inv s)
    (h : FInv s) (hp : s.pc x = .delDecide k i vis) (ht : tick s x (.delDecide k i vis) = .go t) :
    FInv t := by
  simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht
  rcases hv : (s.chain k)[i]? with _ | v <;> simp only [hv] at ht
  · cases ht
  split at ht
  · rename_i c hc
    have hc' := match_ok hc
    split at ht
    · cases ht; exact h.txEq rfl (fun _ _ hv => hv)
    · rename_i hm
      have hm' := match_ok hm
      cases vis
      · simp [mvcc_versions.delete_step, mvcc_versions.delete_checks_conflict] at hm'
        split_ifs at hm' <;> simp at hm'
      · cases c
        · simp [mvcc_versions.delete_checks_conflict] at hc'
          cases ht
          exact h.mark hi hp hv hc'
        · simp [mvcc_versions.delete_step, mvcc_versions.delete_checks_conflict] at hm'
    · cases ht; exact h.txEq rfl (fun _ _ hv => hv)
    · cases ht
  · cases ht

theorem FInv.rewrite {s : Sys} {x e : U64} {k0 : Nat} {ks : List Nat} (h : FInv s)
    (hst : (s.tx x).state = .Committed e) :
    FInv ({ s with chain := Function.update s.chain k0 (rwC x e (s.chain k0)) }.setPc x
      (.rewrite ks)) := by
  generalize ht : ({ s with chain := Function.update s.chain k0 (rwC x e (s.chain k0)) }.setPc x
      (.rewrite ks)) = t
  have htx : t.tx = s.tx := by subst ht; rfl
  have hc0 : t.chain k0 = rwC x e (s.chain k0) := by subst ht; simp [Sys.setPc]
  have hck : ∀ k, k ≠ k0 → t.chain k = s.chain k := fun k hk => by
    subst ht; simp [Sys.setPc, Function.update_apply, hk]
  have hres : resolve t = resolve s := resolve_congr htx
  have hdt : t.dropped = s.dropped := by subst ht; rfl
  refine h.keep (fun _ _ _ => by rw [htx]) fun k c ⟨v, hv, hr⟩ => ?_
  unfold Wit; rw [hres, hdt]
  rcases List.mem_append.1 hv with hv | hv
  swap
  · exact ⟨v, List.mem_append_right _ hv, hr⟩
  by_cases hk : k = k0
  · subst hk
    refine ⟨⟨v.id, rwF x e v.begin, rwF x e v.end⟩, List.mem_append_left _ ?_, ?_⟩
    · rw [hc0]; unfold rwC; exact List.mem_map_of_mem hv
    · show resolve s (rwF x e v.begin) = some c ∨ resolve s (rwF x e v.end) = some c
      rw [res_rwF hst, res_rwF hst]; exact hr
  · exact ⟨v, List.mem_append_left _ (by rw [hck k hk]; exact hv), hr⟩

theorem FInv.rbChain {s : Sys} {x : U64} {k0 : Nat} {ks : List Nat} (hi : Inv s) (h : FInv s)
    (hx : s.pc x = .rbChain (k0 :: ks)) :
    FInv ({ s with chain := Function.update s.chain k0 (rbC x (s.chain k0)) }.setPc x
      (.rbChain ks)) := by
  have hab : (s.tx x).state = .Aborted := by have := hi.pcst x; rw [hx] at this; exact this
  have rx : resolve s (some (.tx x)) = none := by simp [resolve, hab]
  generalize ht : ({ s with chain := Function.update s.chain k0 (rbC x (s.chain k0)) }.setPc x
      (.rbChain ks)) = t
  have htx : t.tx = s.tx := by subst ht; rfl
  have hc0 : t.chain k0 = rbC x (s.chain k0) := by subst ht; simp [Sys.setPc]
  have hck : ∀ k, k ≠ k0 → t.chain k = s.chain k := fun k hk => by
    subst ht; simp [Sys.setPc, Function.update_apply, hk]
  have hres : resolve t = resolve s := resolve_congr htx
  have hdt : t.dropped = s.dropped := by subst ht; rfl
  refine h.keep (fun _ _ _ => by rw [htx]) fun k c ⟨v, hv, hr⟩ => ?_
  unfold Wit; rw [hres, hdt]
  rcases List.mem_append.1 hv with hv | hv
  swap
  · exact ⟨v, List.mem_append_right _ hv, hr⟩
  by_cases hk : k = k0
  · subst hk
    rw [hc0]
    cases hb : isTxOf x v.begin
    · refine ⟨clrEnd x v, List.mem_append_left _ (mem_rbC' hv hb), ?_⟩
      rw [clrEnd_begin]
      rcases hr with hr | hr
      · exact Or.inl hr
      · right; rcases clrEnd_end (x := x) (u := v) with h1 | ⟨_, h2⟩
        · rw [h1]; exact hr
        · rw [h2, rx] at hr; cases hr
    · exfalso
      have h1 := isTxOf_iff.1 hb
      rcases hr with hr | hr
      · rw [h1, rx] at hr; cases hr
      · exact hi.rinv k v hv (by rw [hr]; simp) (by rw [h1, rx])
  · exact ⟨v, List.mem_append_left _ (by rw [hck k hk]; exact hv), hr⟩

theorem FInv.xeq {s t : Sys} (h : FInv s) (e : XEq s t) : FInv t :=
  h.txEq e.tx (fun _ _ hv => by rw [e]; exact hv)

theorem FInv.step {ids : List U64} {s s' : Sys} (hi : Inv s) (h : FInv s)
    (hdo : ∀ x e, s.pc x = .waitDeps → (s.tx x).state = .Preparing e → DropOld s x)
    (hs : Step ids s s') : FInv s' := by
  have same : ∀ k, ∀ v ∈ s.chain k ++ s.dropped k, v ∈ s.chain k ++ s.dropped k :=
    fun _ _ hv => hv
  cases hs with
  | begin x next _ hx _ =>
    have h0 := hi.initTx x hx
    exact h.modX (x := x) (fun y hy => by simp [beginTx, Function.update_apply, hy])
      (by rw [h0]; simp [Tx.empty]) (by simp [beginTx]) (wit_sub same)
  | skip next _ => exact h.txEq rfl same
  | readStart x k _ _ _ => exact h.txEq rfl same
  | delStart x k _ _ _ => exact h.txEq rfl same
  | insert _ x k _ hact _ _ hi' =>
    obtain ⟨j, hj, rfl⟩ := insertVer_eq hi'
    refine h.modX (x := x) (fun y hy => by simp [Sys.modTx, hy]) (by rw [hact]; simp)
      (by simp [Sys.modTx, hact]) (wit_sub fun k' v hv => ?_)
    rcases List.mem_append.1 hv with hv | hv
    swap
    · exact List.mem_append_right _ hv
    apply List.mem_append_left
    by_cases hk : k' = k
    · subst hk
      simpa [Sys.modTx, Function.update_apply] using (List.mem_insertIdx hj).2 (Or.inr hv)
    · simpa [Sys.modTx, Function.update_apply, hk] using hv
  | insertPanic x k _ => exact h.txEq rfl same
  | prepare _ x next hx hact _ hp =>
    obtain ⟨-, ⟨-, -, -, rfl⟩ | ⟨-, hq, -⟩⟩ := prepareTx_go hx hp
    · exact h.txEq rfl same
    refine FInv.xeq ?_ hq
    unfold prepOld
    exact h.modX (x := x) (fun y hy => by simp [Sys.setPc, Sys.modTx, hy]) (by rw [hact]; simp)
      (by simp [Sys.setPc, Sys.modTx]) (wit_sub same)
  | preparePanic x _ _ => exact h.txEq rfl same
  | commit x e hx hxe hdeps => exact FInv.commit hi h hx hxe hdeps (hdo x e hx hxe)
  | rollback _ x _ _ hnc hr =>
    refine FInv.xeq ?_ (releaseIfHolder_xeq hr)
    exact h.modX (x := x) (fun y hy => by simp [Sys.setPc, Sys.modTx, hy]) hnc
      (by simp [Sys.setPc, Sys.modTx]) (wit_sub same)
  | rollbackPanic x _ _ _ hr => exact (releaseIfHolder_ne_panic hr).elim
  | exclCas x next =>
    exact h.txEq (by unfold casExcl; split <;> rfl)
      (fun k v hv => by unfold casExcl; split <;> exact hv)
  | exclScan x => exact h.txEq rfl same
  | exclGiveUp _ x _ _ hr => exact h.xeq (releaseExcl_xeq hr)
  | tick _ x hlk ht =>
    generalize hq : s.pc x = q at hlk ht
    cases q with
    | delDecide k i vis => exact h.tickDelDecide hi hq ht
    | rewrite ks =>
      cases ks with
      | nil =>
        obtain ⟨e, -, he, -⟩ := tick_rewriteNil hq (by rw [hq]; exact ht)
        exact (h.txEq (t := s.setPc x .finishing) rfl same).xeq he
      | cons k0 ks =>
        have hst := hi.pcst x; rw [hq] at hst
        obtain ⟨e, he⟩ := hst
        simp only [tick, he, rewriteChain_eq, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht
        cases ht; exact h.rewrite he
    | rbChain ks =>
      cases ks with
      | nil => simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht; cases ht; exact h.txEq rfl same
      | cons k0 ks =>
        simp only [tick, rollbackChain_eq, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht
        cases ht; exact h.rbChain hi hq
    | terminate =>
      simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht; cases ht
      have hab : (s.tx x).state = .Aborted := by have := hi.pcst x; rw [hq] at this; exact this
      exact h.modX (x := x) (fun y hy => by simp [Sys.setPc, Sys.modTx, hy]) (by rw [hab]; simp)
        (by simp [Sys.setPc, Sys.modTx]) (wit_sub same)
    | _ =>
      obtain ⟨h1, h2, h3⟩ := tick_same ht (by simp) (by simp) (by simp) (by simp)
      exact h.txEq h1 (fun k v hv => h2 ▸ h3 ▸ hv)
  | tickPanic x _ _ => exact h.txEq rfl same
  | gcStart => exact h.txEq rfl same
  | gcChain _ _ _ k _ _ kept gone _ _ _ hg =>
    obtain ⟨_, -, hall⟩ := gcVersionChain_spec hg
    refine h.txEq rfl fun k' v hv => ?_
    show v ∈ Function.update s.chain k kept k' ++ Function.update s.dropped k (s.dropped k ++ gone) k'
    by_cases hk : k' = k
    · subst hk
      simp only [Function.update_self, List.mem_append] at hv ⊢
      rcases hv with hv | hv
      · rcases hall v hv with h1 | h1
        · exact Or.inl h1
        · exact Or.inr (Or.inr h1)
      · exact Or.inr (Or.inl hv)
    · simpa [Function.update_apply, hk] using hv
  | gcChainPanic => exact h.txEq rfl same
  | gcScanEnd => exact h.txEq rfl same
  | gcPrune => exact h.txEq rfl same
  | gcEnd => exact h.txEq rfl same

end TursoProtocols.Proofs.MvccSys
