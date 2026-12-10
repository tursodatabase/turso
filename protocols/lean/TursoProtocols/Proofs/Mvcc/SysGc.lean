import TursoProtocols.Proofs.Mvcc.SysRead

/-! # The garbage collection drops only versions that no open transaction sees

Each dropped version has an end timestamp `e` that is not above the begin
timestamp of each live transaction that is active or preparing. A transaction
that begins later takes a begin timestamp above the clock, and `e` is below the
clock. -/

open Aeneas Aeneas.Std Result
open turso_protocols TursoProtocols.MvccSys TursoProtocols.MvccSysProps

namespace TursoProtocols.Proofs.MvccSys

/-- `x` is in the map and is active or preparing: `compute_lwm` reads it. -/
def LA (s : Sys) (x : U64) : Prop :=
  s.live x = true ∧ ((s.tx x).state = .Active ∨ ∃ e, (s.tx x).state = .Preparing e)

/-- The invariant of the garbage collection. -/
structure GInv (s : Sys) : Prop where
  il : ∀ y, s.pc y = .init → s.live y = false
  tsLt : ∀ k, ∀ v ∈ s.chain k, ∀ e, v.end = some (.ts e) → e.val < s.clock.val
  lwm : ∀ l p ks refs, s.gc = .scan l p ks refs → l ≠ core.num.U64.MAX →
    l.val < s.clock.val ∧ ∀ x, LA s x → l.val ≤ (s.tx x).begin.val
  dropped : ∀ k, ∀ v ∈ s.dropped k, ∃ e b, v.end = some (.ts e) ∧ e.val < s.clock.val ∧
    (∀ x, LA s x → e.val ≤ (s.tx x).begin.val) ∧ resolve s v.begin = some b ∧ b.val ≤ e.val

theorem GInv.init : GInv Sys.init where
  il _ _ := rfl
  tsLt _ _ h := by simp [Sys.init] at h
  lwm _ _ _ _ h := by cases h
  dropped _ _ h := by simp [Sys.init] at h

theorem tick_live {s t : Sys} {x : U64} {p : Pc} (h : tick s x p = .go t) (y : U64)
    (hy : t.live y = true) : s.live y = true := by
  cases p <;> simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at h
  all_goals (repeat' split at h)
  all_goals cases h
  all_goals (try (first | contradiction | (injections; done)))
  excl_subst
  all_goals first
    | exact hy
    | (rw [(beginVisible_move ‹_› _).live] at hy; exact hy)
    | (rw [(endVisible_move ‹_› _).1.live] at hy; exact hy)
    | (rw [((endVisible_move ‹_› _).2 _ _ _).live] at hy; exact hy)
    | (by_cases hyx : y = x
       · subst hyx; simp [removeTx] at hy
       · simpa [removeTx, hyx] using hy)

theorem tick_gc {s t : Sys} {x : U64} {p : Pc} (h : tick s x p = .go t) :
    t.gc = s.gc ∧ t.dropped = s.dropped := by
  cases p <;> simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at h
  all_goals (repeat' split at h)
  all_goals cases h
  all_goals (try (first | contradiction | (injections; done)))
  excl_subst
  all_goals first
    | exact ⟨rfl, rfl⟩
    | exact ⟨(beginVisible_move ‹_› _).gc, (beginVisible_move ‹_› _).dropped⟩
    | exact ⟨(endVisible_move ‹_› _).1.gc, (endVisible_move ‹_› _).1.dropped⟩
    | exact ⟨((endVisible_move ‹_› _).2 _ _ _).gc, ((endVisible_move ‹_› _).2 _ _ _).dropped⟩

theorem step_live {ids : List U64} {s t : Sys} (hs : Step ids s t) (y : U64)
    (hy : t.live y = true) :
    s.live y = true ∨ (s.pc y = .init ∧ t.pc y = .idle ∧ (t.tx y).begin = s.clock) := by
  cases hs with
  | begin x next _ hx _ =>
    by_cases hyx : y = x
    · subst hyx; right; simp [beginTx, hx]
    · left; simpa [beginTx, hyx] using hy
  | tick _ x _ ht => exact Or.inl (tick_live ht y hy)
  | insert _ x k _ _ _ _ hi => obtain ⟨j, -, rfl⟩ := insertVer_eq hi; exact Or.inl hy
  | prepare _ x next hx _ _ hp =>
    rcases (prepareTx_go hx hp).2 with ⟨-, -, -, rfl⟩ | ⟨-, hq, -⟩
    · exact Or.inl hy
    · obtain ⟨_, _, _, rfl⟩ := hq.ex; exact Or.inl hy
  | rollback _ x _ _ _ hr => obtain ⟨_, _, _, rfl⟩ := (releaseIfHolder_xeq hr).ex; exact Or.inl hy
  | exclGiveUp _ x _ _ hr => obtain ⟨-, rfl⟩ := releaseExcl_go hr; exact Or.inl hy
  | exclCas x next => left; revert hy; unfold casExcl; split <;> exact id
  | _ => exact Or.inl hy

theorem step_clock {ids : List U64} {s t : Sys} (hs : Step ids s t) :
    s.clock.val ≤ t.clock.val := by
  cases hs with
  | begin x next _ _ hn => show _ ≤ next.val; omega
  | skip next hn => show _ ≤ next.val; omega
  | tick _ x _ ht => exact (tick_frame rfl ht).clock
  | insert _ x k _ _ _ _ hi => obtain ⟨j, -, rfl⟩ := insertVer_eq hi; exact le_refl _
  | prepare _ x next hx _ hn hp =>
    rcases (prepareTx_go hx hp).2 with ⟨-, -, -, rfl⟩ | ⟨-, hq, -⟩
    · show _ ≤ next.val; omega
    · obtain ⟨_, _, _, rfl⟩ := hq.ex; show _ ≤ next.val; omega
  | rollback _ x _ _ _ hr => obtain ⟨_, _, _, rfl⟩ := (releaseIfHolder_xeq hr).ex; exact le_refl _
  | exclGiveUp _ x _ _ hr => obtain ⟨-, rfl⟩ := releaseExcl_go hr; exact le_refl _
  | exclCas x next _ _ _ hn => unfold casExcl; split <;> (show _ ≤ next.val; omega)
  | gcStart next _ _ _ _ hn _ => show _ ≤ next.val; omega
  | _ => exact le_refl _

theorem step_LA {ids : List U64} {s t : Sys} (hi : Inv s)
    (hil : ∀ y, s.pc y = .init → s.live y = false) (hs : Step ids s t) (x : U64) (hx : LA t x) :
    (LA s x ∧ (t.tx x).begin = (s.tx x).begin) ∨ (t.tx x).begin = s.clock := by
  rcases step_live hs x hx.1 with hl | ⟨-, -, hb⟩
  · have hpc : s.pc x ≠ .init := fun h => by rw [hil x h] at hl; cases hl
    have mo := (SM.step hi hs).mo
    refine Or.inl ⟨⟨hl, ?_⟩, mo.begin x hpc⟩
    rcases hst : (s.tx x).state with _ | e | _ | _ | c
    · exact Or.inl rfl
    · exact Or.inr ⟨e, rfl⟩
    · exfalso
      rcases mo.ab x (Or.inl hst) with h | h <;> rcases hx.2 with h' | ⟨_, h'⟩ <;>
        rw [h] at h' <;> cases h'
    · exfalso
      rcases mo.ab x (Or.inr hst) with h | h <;> rcases hx.2 with h' | ⟨_, h'⟩ <;>
        rw [h] at h' <;> cases h'
    · exfalso
      have h := mo.com x c hst
      rcases hx.2 with h' | ⟨_, h'⟩ <;> rw [h] at h' <;> cases h'
  · exact Or.inr hb

/-- A step that keeps the garbage collection and the dropped versions. -/
theorem GInv.keep {ids : List U64} {s t : Sys} (g : GInv s) (hi : Inv s) (hs : Step ids s t)
    (hgc : t.gc = s.gc) (hd : t.dropped = s.dropped)
    (hts : ∀ k, ∀ v ∈ t.chain k, ∀ e, v.end = some (.ts e) → e.val < t.clock.val) : GInv t := by
  have hcl := step_clock hs
  have la : ∀ n : Nat, n < s.clock.val → (∀ x, LA s x → n ≤ (s.tx x).begin.val) →
      ∀ x, LA t x → n ≤ (t.tx x).begin.val := by
    intro n hn h x hx
    rcases step_LA hi g.il hs x hx with ⟨hxs, hb⟩ | hb
    · rw [hb]; exact h x hxs
    · rw [hb]; omega
  refine ⟨fun y hy => ?_, hts, fun l p ks refs h hne => ?_, fun k v hv => ?_⟩
  · cases hl : t.live y
    · rfl
    · exfalso
      rcases step_live hs y hl with hl' | ⟨-, hp, -⟩
      · have : s.pc y ≠ .init := fun h0 => by rw [g.il y h0] at hl'; cases hl'
        exact step_pcI hs y this hy
      · rw [hp] at hy; cases hy
  · rw [hgc] at h
    obtain ⟨h1, h2⟩ := g.lwm l p ks refs h hne
    exact ⟨by omega, la l.val h1 h2⟩
  · rw [hd] at hv
    obtain ⟨e, b, he, hlt, hla, hr, hbe⟩ := g.dropped k v hv
    exact ⟨e, b, he, by omega, la e.val hlt hla, (SM.step hi hs).mo.resSome hr, hbe⟩

theorem tick_tsLt {s t : Sys} {x : U64} (hi : Inv s) (g : GInv s)
    (ht : tick s x (s.pc x) = .go t) :
    ∀ k, ∀ v ∈ t.chain k, ∀ e, v.end = some (.ts e) → e.val < t.clock.val := by
  have hcl := (tick_frame rfl ht).clock
  have old : ∀ k, ∀ v ∈ s.chain k, ∀ e, v.end = some (.ts e) → e.val < t.clock.val :=
    fun k v hv e he => lt_of_lt_of_le (g.tsLt k v hv e he) hcl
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
      simp only [tick, he0, rewriteChain_eq, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht; cases ht
      intro k v hv e he
      simp only [Sys.setPc, Function.update_apply] at hv
      split_ifs at hv with hk
      · subst hk
        obtain ⟨u, hu, rfl⟩ := mem_rwC hv
        simp only at he
        rcases hue : u.end with _ | ⟨e'⟩ | ⟨y⟩ <;> rw [hue] at he <;> simp only [rwF] at he
        · cases he
        · exact old _ u hu e' hue |> fun h => by cases he; exact h
        · split_ifs at he with hyx
          · cases he
            have := (hi.tu.endLt x e0 ((hi.b4 x).2.2 e0 he0)).2
            exact lt_of_lt_of_le this hcl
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
    all_goals (try cases ht)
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
    rw [(tick_same ht (by simp) (by simp) (by simp) (by simp)).2.1]
    exact old

theorem GInv.step {ids : List U64} {s t : Sys} (g : GInv s) (hi : Inv s) (hs : Step ids s t) :
    GInv t := by
  have hcl := step_clock hs
  have same : t.chain = s.chain →
      ∀ k, ∀ v ∈ t.chain k, ∀ e, v.end = some (.ts e) → e.val < t.clock.val := by
    intro hc k v hv e he; rw [hc] at hv; exact lt_of_lt_of_le (g.tsLt k v hv e he) hcl
  cases hs with
  | tick _ x hlk ht =>
    exact g.keep (ids := ids) hi (Step.tick _ _ x hlk ht) (tick_gc ht).1 (tick_gc ht).2 (tick_tsLt hi g ht)
  | insert _ x k h1 h2 h3 h4 hins =>
    refine g.keep (ids := ids) hi (Step.insert _ _ x k h1 h2 h3 h4 hins) ?_ ?_ ?_
    all_goals obtain ⟨j, hj, rfl⟩ := insertVer_eq hins
    · rfl
    · rfl
    · intro k' v hv e he
      simp only [Sys.modTx, Function.update_apply] at hv
      split_ifs at hv with hk
      · subst hk
        rcases (List.mem_insertIdx hj).1 hv with rfl | hv
        · cases he
        · exact g.tsLt _ v hv e he
      · exact g.tsLt k' v hv e he
  | prepare _ x next h1 h2 h3 hp =>
    refine g.keep (ids := ids) hi (Step.prepare _ _ x next h1 h2 h3 hp) ?_ ?_ ?_
    all_goals rcases (prepareTx_go h1 hp).2 with ⟨-, -, -, rfl⟩ | ⟨-, hq, -⟩
    all_goals (try (obtain ⟨_, _, _, rfl⟩ := hq.ex))
    all_goals first | rfl | exact same rfl
  | gcStart next lwm passive ks h1 hn hl =>
    refine ⟨g.il, fun k v hv e he => lt_of_lt_of_le (g.tsLt k v hv e he) hcl, ?_,
      fun k v hv => ?_⟩
    · intro l p ks' refs h hne
      simp only [sampleLwm, GcPc.scan.injEq] at h
      obtain ⟨rfl, -, -, -⟩ := h
      refine ⟨?_, fun x hx => hl.1 x hx⟩
      rcases hl.2 with ⟨x, hx, hb⟩ | ⟨h, -⟩
      · have hpc : s.pc x ≠ .init := fun h0 => by rw [g.il x h0] at hx; cases hx.1
        have := hi.tu.beginLt x hpc
        rw [hb] at this; show _ < next.val; omega
      · exact absurd h hne
    · obtain ⟨e, b, he, hlt, hla, hr, hbe⟩ := g.dropped k v hv
      exact ⟨e, b, he, by omega, hla, hr, hbe⟩
  | gcChain lwm l passive k ks refs kept gone hgc hlf hcl' hg =>
    obtain ⟨hsub, hgone, -⟩ := gcVersionChain_spec hg
    have lwmB : ∀ x, LA s x → l.val ≤ (s.tx x).begin.val := by
      intro x hx
      unfold chainLwm at hcl'
      split_ifs at hcl' with hm
      · exact hcl'.1 x hx
      · subst hcl'; exact (g.lwm _ _ _ _ hgc hm).2 x hx
    refine ⟨g.il, fun k' v hv e he => ?_, ?_, fun k' v hv => ?_⟩
    · simp only [gcKey, Function.update_apply] at hv
      split_ifs at hv with hk
      · subst hk; exact g.tsLt _ v (hsub.subset hv) e he
      · exact g.tsLt k' v hv e he
    · intro l' p ks' refs' h hne
      simp only [gcKey, GcPc.scan.injEq] at h
      obtain ⟨rfl, -, -, -⟩ := h
      exact g.lwm _ _ _ _ hgc hne
    · simp only [gcKey, Function.update_apply] at hv
      split_ifs at hv with hk
      · subst hk
        rcases List.mem_append.1 hv with hv | hv
        · exact g.dropped _ v hv
        · obtain ⟨hvc, hgv⟩ := hgone v hv
          rcases hgv with hb | ⟨e, he, hel⟩
          · exact absurd hb (hi.vb _ v hvc)
          have hre : resolve s v.end = some e := by rw [he]; rfl
          obtain ⟨b, hb⟩ : ∃ b, resolve s v.begin = some b :=
            Option.ne_none_iff_exists'.1 (hi.rinv _ v hvc (by rw [hre]; simp))
          have hbe := hi.cw1 _ v hvc b hb
          have hle : lifeEnd s v = e.val := by unfold lifeEnd; rw [hre]
          exact ⟨e, b, he, g.tsLt _ v hvc e he, fun x hx => le_trans hel (lwmB x hx), hb,
            by omega⟩
      · exact g.dropped k' v hv
  | gcChainPanic => exact ⟨g.il, g.tsLt, (fun _ _ _ _ h => by cases h), g.dropped⟩
  | gcScanEnd => exact ⟨g.il, g.tsLt, (fun _ _ _ _ h => by cases h), g.dropped⟩
  | gcPrune => exact ⟨g.il, g.tsLt, g.lwm, g.dropped⟩
  | gcEnd => exact ⟨g.il, g.tsLt, (fun _ _ _ _ h => by cases h), g.dropped⟩
  | begin x next h1 h2 h3 =>
    exact g.keep (ids := ids) hi (Step.begin _ x next h1 h2 h3) rfl rfl (same rfl)
  | skip next h1 => exact g.keep (ids := ids) hi (Step.skip _ next h1) rfl rfl (same rfl)
  | readStart x k h1 h2 h3 => exact g.keep (ids := ids) hi (Step.readStart _ x k h1 h2 h3) rfl rfl (same rfl)
  | delStart x k h1 h2 h3 => exact g.keep (ids := ids) hi (Step.delStart _ x k h1 h2 h3) rfl rfl (same rfl)
  | insertPanic x k h1 h2 h3 h4 h5 =>
    exact g.keep (ids := ids) hi (Step.insertPanic _ x k h1 h2 h3 h4 h5) rfl rfl (same rfl)
  | preparePanic x next h1 h2 h3 h4 =>
    exact g.keep (ids := ids) hi (Step.preparePanic _ x next h1 h2 h3 h4) rfl rfl (same rfl)
  | commit x e h1 h2 h3 => exact g.keep (ids := ids) hi (Step.commit _ x e h1 h2 h3) rfl rfl (same rfl)
  | rollback _ x h1 h2 h3 hr =>
    obtain ⟨_, _, _, rfl⟩ := (releaseIfHolder_xeq hr).ex
    exact g.keep (ids := ids) hi (Step.rollback _ _ x h1 h2 h3 hr) rfl rfl (same rfl)
  | rollbackPanic x _ _ _ hr => exact (releaseIfHolder_ne_panic hr).elim
  | exclCas x next h1 h2 h3 h4 =>
    exact g.keep (ids := ids) hi (Step.exclCas _ x next h1 h2 h3 h4)
      (by unfold casExcl; split <;> rfl) (by unfold casExcl; split <;> rfl)
      (same (by unfold casExcl; split <;> rfl))
  | exclScan x y rest b h1 h2 h3 =>
    exact g.keep (ids := ids) hi (Step.exclScan _ x y rest b h1 h2 h3) rfl rfl (same rfl)
  | exclGiveUp _ x h1 h2 hr =>
    obtain ⟨-, rfl⟩ := releaseExcl_go hr
    exact g.keep (ids := ids) hi (Step.exclGiveUp _ _ x h1 h2 hr) rfl rfl (same rfl)
  | tickPanic x h1 h2 => exact g.keep (ids := ids) hi (Step.tickPanic _ x h1 h2) rfl rfl (same rfl)

theorem GInv.reach {ids : List U64} {s : Sys} (h : Reach ids s) : GInv s := by
  induction h with
  | refl => exact GInv.init
  | tail hr hs ih => exact ih.step (Inv.reach hr) hs

theorem GInv.dropOld {s : Sys} (g : GInv s) (hi : Inv s) (x e : U64) (hp : s.pc x = .waitDeps)
    (he : (s.tx x).state = .Preparing e) : DropOld s x := by
  intro k v hv c hc
  obtain ⟨e', b, hend, -, hla, hb, hbe⟩ := g.dropped k v hv
  have hx : LA s x := ⟨hi.lv x (by rw [hp]; simp [neutral]), Or.inr ⟨e, he⟩⟩
  have := hla x hx
  rcases hc with hc | hc
  · rw [hb] at hc; cases hc; omega
  · rw [hend] at hc; cases hc; exact this

theorem FInv.reach {ids : List U64} {s : Sys} (h : Reach ids s) : FInv s := by
  induction h with
  | refl => exact FInv.init
  | tail hr hs ih =>
    exact FInv.step (Inv.reach hr) ih
      (fun x e hp he => (GInv.reach hr).dropOld (Inv.reach hr) x e hp he) hs


/-! ## A transaction in the acquire of `exclusive_tx` holds it

After the CAS, the acquire scans the map and can give `Busy`. In these states
the transaction holds `exclusive_tx`, and its ID is not `NO_EXCLUSIVE_TX`. So
the release at `Busy` does not panic. -/


/-- The states of the acquire of `exclusive_tx` after the CAS. -/
def ES : Pc → Prop
  | .exclScan _ => True
  | .exclBusy => True
  | _ => False

/-- Each transaction in the acquire of `exclusive_tx`, after the CAS, holds it. -/
def EInv (s : Sys) : Prop :=
  ∀ y, ES (s.pc y) → s.excl = y ∧ y ≠ mvcc_exclusive.NO_EXCLUSIVE_TX

theorem EInv.init : EInv Sys.init := fun _ h => by simp [Sys.init, ES] at h

theorem EInv.same {s t : Sys} (g : EInv s) (hp : t.pc = s.pc) (he : t.excl = s.excl) :
    EInv t := fun y hy => by rw [hp] at hy; rw [he]; exact g y hy

theorem EInv.upd {s t : Sys} {x : U64} {p : Pc} (g : EInv s)
    (hp : t.pc = Function.update s.pc x p)
    (he : t.excl = s.excl ∨ (s.excl = x ∧ t.excl = mvcc_exclusive.NO_EXCLUSIVE_TX))
    (hnp : ¬ ES p) : EInv t := by
  intro y hy
  rw [hp] at hy
  by_cases hyx : y = x
  · subst hyx; rw [Function.update_self] at hy; exact absurd hy hnp
  · rw [Function.update_of_ne hyx] at hy
    obtain ⟨h1, h2⟩ := g y hy
    rcases he with he | ⟨he1, -⟩
    · exact ⟨he.trans h1, h2⟩
    · exact absurd (h1.symm.trans he1) hyx

theorem chkFrom_nes (s : Sys) (ks : List Nat) : ¬ ES (chkFrom s ks) := by
  cases ks <;> simp [chkFrom, ES]

theorem EInv.ofTick {s t : Sys} {x : U64} (g : EInv s) (h : tick s x (s.pc x) = .go t) :
    EInv t := by
  generalize hq : s.pc x = q at h
  cases q with
  | rewrite ks =>
    cases ks with
    | nil =>
      obtain ⟨e, -, hxe, hex, -, -⟩ := tick_rewriteNil hq (by rw [hq]; exact h)
      intro y hy
      rw [hxe.pc] at hy
      by_cases hyx : y = x
      · subst hyx; simp [Sys.setPc, ES] at hy
      · simp only [Sys.setPc, Function.update_of_ne hyx] at hy
        obtain ⟨h1, h2⟩ := g y hy
        rw [hex, if_neg (by rw [h1]; exact hyx)]
        exact ⟨h1, h2⟩
    | cons k ks =>
      simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at h
      repeat' split at h
      all_goals (try cases h)
      exact g.upd rfl (Or.inl rfl) (by simp [ES])
  | exclBusy =>
    obtain ⟨hsx, rfl⟩ := tick_exclBusy hq (by rw [hq]; exact h)
    exact g.upd rfl (Or.inr ⟨hsx, rfl⟩) (by simp [ES])
  | exclScan r =>
    cases r with
    | nil =>
      rw [tick_exclScanNil (t := t) hq (by rw [hq]; exact h)]
      intro y hy
      by_cases hyx : y = x
      · subst hyx; exact g y (by rw [hq]; trivial)
      · simp only [Sys.setPc, Function.update_of_ne hyx] at hy; exact g y hy
    | cons => simp [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at h
  | _ =>
    simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at h
    repeat' split at h
    all_goals (try cases h)
    all_goals (try (first | contradiction | (injections; done)))
    all_goals first
      | exact g.upd rfl (Or.inl rfl) (by first | (simp [ES]; done) | exact chkFrom_nes _ _)
      | exact g.upd (beginVisible_move ‹_› _).pc (Or.inl (beginVisible_move ‹_› _).excl) (by simp [ES])
      | exact g.upd ((endVisible_move ‹_› _).1).pc (Or.inl ((endVisible_move ‹_› _).1).excl)
          (by simp [ES])
      | exact g.upd ((endVisible_move ‹_› _).2 _ _ _).pc
          (Or.inl ((endVisible_move ‹_› _).2 _ _ _).excl) (by simp [ES])
      | exact g.upd (x := x) (p := .gone) rfl (Or.inl rfl) (by simp [ES])

theorem EInv.step {ids : List U64} {s t : Sys} (g : EInv s) (hs : Step ids s t) : EInv t := by
  cases hs with
  | begin x next _ _ _ => exact g.upd rfl (Or.inl rfl) (by simp [ES])
  | readStart x k _ _ _ => exact g.upd rfl (Or.inl rfl) (by simp [ES])
  | delStart x k _ _ _ => exact g.upd rfl (Or.inl rfl) (by simp [ES])
  | insert _ x k _ _ _ _ hi =>
    obtain ⟨j, -, rfl⟩ := insertVer_eq hi; exact g.same rfl rfl
  | insertPanic x => exact g.upd rfl (Or.inl rfl) (by simp [ES])
  | prepare _ x next hx _ _ hp =>
    rcases (prepareTx_go hx hp).2 with ⟨-, -, -, rfl⟩ | ⟨-, hq, hex, -, -⟩
    · exact g.same rfl rfl
    · obtain ⟨_, _, _, rfl⟩ := hq.ex
      exact g.upd rfl (Or.inl hex) (by split <;> simp [ES])
  | preparePanic x => exact g.upd rfl (Or.inl rfl) (by simp [ES])
  | commit x e => exact g.upd rfl (Or.inl rfl) (by simp [ES])
  | rollback _ x _ _ _ hr =>
    rw [releaseIfHolder_eq] at hr; cases hr
    split
    · exact g.upd rfl (Or.inr ⟨by assumption, rfl⟩) (by simp [ES])
    · exact g.upd rfl (Or.inl rfl) (by simp [ES])
  | rollbackPanic x => exact g.upd rfl (Or.inl rfl) (by simp [ES])
  | exclCas x next _ _ hh _ =>
    unfold casExcl; split
    · rename_i hno
      have hne : s.excl ≠ x := by simpa [mvcc_exclusive.is_holder] using hh
      intro y hy
      by_cases hyx : y = x
      · subst hyx; exact ⟨rfl, fun h0 => hne (hno.trans h0.symm)⟩
      · simp only [Sys.setPc, Function.update_of_ne hyx] at hy
        obtain ⟨h1, h2⟩ := g y hy
        exact absurd (h1.symm.trans hno) h2
    · exact g.same rfl rfl
  | exclScan x y rest b hx _ _ =>
    obtain ⟨h1, h2⟩ := g x (by rw [hx]; trivial)
    intro z hz
    by_cases hzx : z = x
    · subst hzx; exact ⟨h1, h2⟩
    · simp only [Sys.setPc, Function.update_of_ne hzx] at hz; exact g z hz
  | exclGiveUp _ x hx _ hr =>
    obtain ⟨hsx, rfl⟩ := releaseExcl_go hr
    intro y hy
    change ES (s.pc y) at hy
    obtain ⟨h1, -⟩ := g y hy
    have hyx : y = x := h1.symm.trans hsx
    subst hyx; rw [hx] at hy; simp [ES] at hy
  | tick _ x _ ht => exact g.ofTick ht
  | tickPanic x => exact g.upd rfl (Or.inl rfl) (by simp [ES])
  | _ => exact g.same rfl rfl

theorem EInv.reach {ids : List U64} {s : Sys} (h : Reach ids s) : EInv s := by
  induction h with
  | refl => exact EInv.init
  | tail _ hs ih => exact ih.step hs

end TursoProtocols.Proofs.MvccSys
