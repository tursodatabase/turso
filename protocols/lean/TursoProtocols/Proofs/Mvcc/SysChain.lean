import TursoProtocols.Proofs.Mvcc.SysInv

/-! # The chain operations and the core decisions of the scans -/

open Aeneas Aeneas.Std Result
open turso_protocols TursoProtocols.MvccSys TursoProtocols.MvccSysProps

namespace TursoProtocols.Proofs.MvccSys

/-! ## Chain operations -/

theorem insertWalk_eq {s : Sys} {k : Nat} {nv : Ver} {x : U64} (hnv : nv.begin = some (.tx x)) :
    ∀ n c, insertWalk s k nv n = .go c → ∃ j, j ≤ n ∧ c = (s.chain k).insertIdx j nv := by
  intro n
  induction n with
  | zero => intro c h; simp [insertWalk] at h; exact ⟨0, le_refl _, h.symm⟩
  | succ i ih =>
    intro c h
    simp only [insertWalk] at h
    split at h
    · cases h
    · split at h
      · split at h
        · obtain ⟨k, hk, rfl⟩ := ih c h; exact ⟨k, by omega, rfl⟩
        · cases h; exact ⟨i + 1, le_refl _, rfl⟩
        · exfalso
          rename_i heq
          rw [hnv] at heq
          simp only [coreField, mvcc_versions.insert_scan] at heq
          repeat' split at heq
          all_goals simp [Result.match.ok] at heq
        · cases h
      · cases h

theorem insertVer_eq {s s' : Sys} {x : U64} {k : Nat} (h : insertVer s x k = .go s') :
    ∃ j, j ≤ (s.chain k).length ∧
      s' = { (s.modTx x fun t => addKey t k) with
        chain := Function.update s.chain k ((s.chain k).insertIdx j ⟨s.nextVid, some (.tx x), none⟩)
        nextVid := s.nextVid + 1 } := by
  dsimp only [insertVer] at h
  split at h
  · rename_i c hc
    obtain ⟨k, hk, rfl⟩ := insertWalk_eq rfl _ _ hc
    cases h; exact ⟨k, hk, rfl⟩
  · cases h
  · cases h

/-- The field names the transaction `x`. -/
def isTxOf (x : U64) : Option Mvcc.Field → Bool
  | some (.tx y) => decide (y = x)
  | _ => false

theorem isTxOf_iff {x : U64} {f : Option Mvcc.Field} : isTxOf x f = true ↔ f = some (.tx x) := by
  rcases f with _ | ⟨t⟩ | ⟨y⟩ <;> simp [isTxOf]

/-- A version with its end field cleared when the end field names `x`. -/
def clrEnd (x : U64) (v : Ver) : Ver :=
  if isTxOf x v.end then { v with «end» := none } else v

/-- The chain that `rollbackChain x` gives. -/
def rbC (x : U64) (c : List Ver) : List Ver :=
  c.filterMap fun v => if isTxOf x v.begin then none else some (clrEnd x v)

theorem rollbackChain_eq (x : U64) (c : List Ver) : rollbackChain x c = .go (rbC x c) := by
  induction c with
  | nil => simp [rollbackChain, rbC]
  | cons v vs ih =>
    simp only [rollbackChain, ih]
    rcases v with ⟨id, b, e⟩
    rcases b with _ | ⟨t⟩ | ⟨y⟩ <;> rcases e with _ | ⟨t'⟩ | ⟨y'⟩ <;>
      simp [mvcc_versions.rollback_action, mvcc_versions.is_tx, coreField, Result.match.ok, rbC,
        clrEnd, isTxOf] <;> split_ifs <;> simp_all [Result.match.ok]

theorem pairwise_set {R : Ver → Ver → Prop} {l : List Ver} {i : Nat} {v v' : Ver}
    (h : l.Pairwise R) (hv : l[i]? = some v) (h1 : ∀ b, R v b → R v' b) (h2 : ∀ b, R b v → R b v') :
    (l.set i v').Pairwise R := by
  rw [List.pairwise_iff_getElem] at h ⊢
  intro a b ha hb hab
  simp only [List.length_set] at ha hb
  have hi : i < l.length := by
    rcases Nat.lt_or_ge i l.length with h' | h'
    · exact h'
    · simp [List.getElem?_eq_none h'] at hv
  have hvi : l[i] = v := by simp [List.getElem?_eq_getElem hi] at hv; exact hv
  simp only [List.getElem_set]
  split_ifs with h3 h4 h4
  · omega
  · subst h3; exact h1 _ (hvi ▸ h i b ha hb hab)
  · subst h4; exact h2 _ (hvi ▸ h a i ha hb hab)
  · exact h a b ha hb hab

/-! ## The invariant of the chain -/

/-- The version names the transaction `d` in a field. -/
def mentions (v : Ver) (d : U64) : Prop := v.begin = some (.tx d) ∨ v.end = some (.tx d)

def isCommitted (s : Sys) (a : U64) : Prop := ∃ c, (s.tx a).state = .Committed c

/-- A dependency of `w` rolled back, so `w` cannot commit. -/
def blocked (s : Sys) (w : U64) : Prop :=
  ∃ d, s.deps w d = true ∧ ((s.tx d).state = .Aborted ∨ (s.tx d).state = .Terminated)

/-- The begin field `f` was visible to `x`. -/
def BeginVis (s : Sys) (x : U64) (f : Option Mvcc.Field) : Prop :=
  f = some (.tx x) ∨ (∃ t, f = some (.ts t) ∧ t.val < (s.tx x).begin.val) ∨
  ∃ a ea, f = some (.tx a) ∧ a ≠ x ∧ (s.deps x a = true ∨ isCommitted s a) ∧
    (s.tx a).end_ts = some ea ∧ ea.val < (s.tx x).begin.val

/-- The end field `f` takes effect before `w` began. -/
def EndEarly (s : Sys) (w : U64) (f : Option Mvcc.Field) : Prop :=
  (∃ e, f = some (.ts e) ∧ e.val < (s.tx w).begin.val) ∨
  ∃ d ed, f = some (.tx d) ∧ (s.deps w d = true ∨ isCommitted s d) ∧
    (s.tx d).end_ts = some ed ∧ ed.val < (s.tx w).begin.val

/-- The begin field `f` names a transaction that commits after `w`, or not at all. -/
def BeginLater (s : Sys) (w : U64) (f : Option Mvcc.Field) : Prop :=
  ∃ a, f = some (.tx a) ∧ a ≠ w ∧ ((s.tx a).state = .Active ∨ (s.tx a).state = .Aborted ∨
    (s.tx a).state = .Terminated ∨
    ∃ ea ew, (s.tx a).state = .Preparing ea ∧ (s.tx w).end_ts = some ew ∧ ew.val < ea.val)

/-- The conflict check of `w` passed the version `v`. -/
def OK (s : Sys) (w : U64) (v : Ver) : Prop :=
  mentions v w ∨ EndEarly s w v.end ∨ BeginLater s w v.begin ∨ blocked s w

/-- The state of a transaction at each place. -/
def PcSt : Pc → TxState → Prop
  | .read _ _, st | .readEnd _ _, st | .delBegin _ _, st | .delEnd _ _, st
  | .delDecide _ _ _, st => st = .Active
  | .prepared, st | .chk _ _, st | .chkBegin _ _, st | .waitDeps, st => ∃ e, st = .Preparing e
  | .rewrite _, st => ∃ e, st = .Committed e
  | .rbChain _, st | .terminate, st => st = .Aborted
  | _, _ => True

/-- What the delete scan of `x` knows at its place. -/
def DsAt (s : Sys) (x : U64) : Pc → Prop
  | .delEnd k i => ∃ v, (s.chain k)[i]? = some v ∧ BeginVis s x v.begin
  | .delDecide k i true => ∃ v, (s.chain k)[i]? = some v ∧ BeginVis s x v.begin ∧
      ∀ e, v.end = some (.ts e) → (s.tx x).begin.val < e.val
  | _ => True

/-- The conflict check of `w` passed each version of the chain of each key of
its write set that is not in `ks`. -/
def Done (s : Sys) (w : U64) (ks : List Nat) : Prop :=
  ∀ k ∈ (s.tx w).ws, k ∉ ks → ∀ v ∈ s.chain k, OK s w v

/-- What the conflict check of `w` knows at its place. -/
def OkcAt (s : Sys) (w : U64) : Pc → Prop
  | .chk (k :: ks) i => (∀ j ∈ k :: ks, j ∈ (s.tx w).ws) ∧ Done s w (k :: ks) ∧
      ∀ j v, i ≤ j → (s.chain k)[j]? = some v → OK s w v
  | .chkBegin (k :: ks) i => (∀ j ∈ k :: ks, j ∈ (s.tx w).ws) ∧ Done s w (k :: ks) ∧
      ∀ j v, i < j → (s.chain k)[j]? = some v → OK s w v
  | .waitDeps => Done s w []
  | _ => True

def NotAb (s : Sys) (w : U64) : Prop := (s.tx w).state ≠ .Aborted ∧ (s.tx w).state ≠ .Terminated

/-- Two versions that `w` created: one of them `w` deleted. -/
def Uq (s : Sys) (a b : Ver) : Prop :=
  ∀ w, a.begin = some (.tx w) → b.begin = some (.tx w) → NotAb s w →
    a.end = some (.tx w) ∨ b.end = some (.tx w)

/-- Two lifetimes do not overlap. -/
def Disj (s : Sys) (vi vj : Ver) : Prop :=
  ∀ bi bj, resolve s vi.begin = some bi → resolve s vj.begin = some bj →
    bi.val < lifeEnd s vi → bj.val < lifeEnd s vj → lifeEnd s vi ≤ bj.val ∨ lifeEnd s vj ≤ bi.val

/-- A place where a transaction can be named in the chain. -/
def neutral (p : Pc) : Prop := p ≠ .init ∧ p ≠ .terminate ∧ p ≠ .finishing ∧ p ≠ .gone

/-- The rewrite or the rollback at `p` did not do the chain of `k` yet. -/
def keyPend (p : Pc) (k : Nat) : Prop :=
  match p with
  | .rewrite ks | .rbChain ks => k ∈ ks
  | _ => True

structure Inv (s : Sys) : Prop where
  tu : TU s
  initTx : ∀ x, s.pc x = .init → s.tx x = Tx.empty
  fo : ∀ k, ∀ v ∈ s.chain k, ∀ d, mentions v d →
    s.live d = true ∧ k ∈ (s.tx d).ws ∧ neutral (s.pc d) ∧ keyPend (s.pc d) k
  b4 : ∀ x, ((s.tx x).state = .Active → (s.tx x).end_ts = none) ∧
    (∀ e, (s.tx x).state = .Preparing e → (s.tx x).end_ts = some e) ∧
    (∀ e, (s.tx x).state = .Committed e → (s.tx x).end_ts = some e)
  pcst : ∀ x, PcSt (s.pc x) (s.tx x).state
  vb : ∀ k, ∀ v ∈ s.chain k, v.begin ≠ none
  vinv : ∀ k, ∀ v ∈ s.chain k, ∀ d, v.end = some (.tx d) → BeginVis s d v.begin
  rinv : ∀ k, ∀ v ∈ s.chain k, resolve s v.end ≠ none → resolve s v.begin ≠ none
  uniq : ∀ k, (s.chain k).Pairwise (Uq s)
  ownEnd : ∀ x, (s.tx x).state = .Active → ∀ k, ∀ v ∈ s.chain k, v.begin = some (.tx x) →
    v.end = none ∨ v.end = some (.tx x)
  lk : ∀ k y z, y ≠ z → writerAt k (s.pc y) = true →
    readerAt k (s.pc z) = false ∧ writerAt k (s.pc z) = false
  ds : ∀ x, DsAt s x (s.pc x)
  we : ∀ w, ∀ k ∈ (s.tx w).ws,
    ((s.tx w).state = .Active ∨ ∃ e, (s.tx w).state = .Preparing e) →
    ¬ blocked s w → ∃ v ∈ s.chain k, mentions v w
  okc : ∀ w, OkcAt s w (s.pc w)
  cw1 : ∀ k, ∀ v ∈ s.chain k, ∀ b, resolve s v.begin = some b → b.val ≤ lifeEnd s v
  cw2 : ∀ k, (s.chain k).Pairwise (Disj s)
  lv : ∀ y, neutral (s.pc y) → s.live y = true

theorem Inv.init : Inv Sys.init where
  tu := TU.init
  initTx _ _ := rfl
  fo _ _ h := by simp [Sys.init] at h
  b4 _ := ⟨fun _ => rfl, fun _ h => by simp [Sys.init, Tx.empty] at h,
    fun _ h => by simp [Sys.init, Tx.empty] at h⟩
  pcst _ := trivial
  vb _ _ h := by simp [Sys.init] at h
  vinv _ _ h := by simp [Sys.init] at h
  rinv _ _ h := by simp [Sys.init] at h
  uniq _ := List.Pairwise.nil
  ownEnd _ _ _ _ h := by simp [Sys.init] at h
  lk _ _ _ _ h := by simp [Sys.init, writerAt] at h
  ds _ := trivial
  we _ _ h := by simp [Sys.init, Tx.empty] at h
  okc _ := trivial
  cw1 _ _ h := by simp [Sys.init] at h
  cw2 _ := List.Pairwise.nil
  lv _ h := absurd rfl h.1

theorem lifeEnd_lt_max (s : Sys) (v : Ver) : lifeEnd s v ≤ U64.max := by
  unfold lifeEnd; split
  · rename_i e _; have := e.hBounds; simp [U64.max, U64.numBits] at this ⊢; omega
  · exact le_refl _

theorem Disj.symm {s : Sys} {a b : Ver} (h : Disj s a b) : Disj s b a :=
  fun bi bj h1 h2 h3 h4 => (h bj bi h2 h1 h4 h3).symm

theorem Uq.symm {s : Sys} {a b : Ver} (h : Uq s a b) : Uq s b a :=
  fun w h1 h2 h3 => (h w h2 h1 h3).symm

theorem Inv.cwf {s : Sys} (h : Inv s) (k : Nat) : chainWellFormed s (s.chain k) := by
  refine ⟨h.cw1 k, fun i j vi vj bi bj hij hi hj h1 h2 h3 h4 => ?_⟩
  have hp := List.pairwise_iff_getElem.1 (h.cw2 k)
  have hil : i < (s.chain k).length := by
    rcases Nat.lt_or_ge i (s.chain k).length with h' | h'
    · exact h'
    · simp [List.getElem?_eq_none h'] at hi
  have hjl : j < (s.chain k).length := by
    rcases Nat.lt_or_ge j (s.chain k).length with h' | h'
    · exact h'
    · simp [List.getElem?_eq_none h'] at hj
  rw [List.getElem?_eq_getElem hil, Option.some_inj] at hi
  rw [List.getElem?_eq_getElem hjl, Option.some_inj] at hj
  subst hi hj
  rcases Nat.lt_or_gt_of_ne hij with hlt | hlt
  · exact hp i j hil hjl hlt bi bj h1 h2 h3 h4
  · exact (hp j i hjl hil hlt bj bi h2 h1 h4 h3).symm

/-! ## Monotonicity -/

/-- The step keeps the memory of the transactions and the chain, and only adds
dependencies. -/
structure Grow (s t : Sys) : Prop where
  tx : t.tx = s.tx
  chain : t.chain = s.chain
  dg : ∀ y a, s.deps y a = true → t.deps y a = true

theorem Grow.beginVis {s t : Sys} (g : Grow s t) {x : U64} {f : Option Mvcc.Field}
    (h : BeginVis s x f) : BeginVis t x f := by
  unfold BeginVis isCommitted at *; rw [g.tx]
  rcases h with h | h | ⟨a, ea, h1, h2, h3 | h3, h4⟩
  · exact Or.inl h
  · exact Or.inr (Or.inl h)
  · exact Or.inr (Or.inr ⟨a, ea, h1, h2, Or.inl (g.dg _ _ h3), h4⟩)
  · exact Or.inr (Or.inr ⟨a, ea, h1, h2, Or.inr h3, h4⟩)

theorem Grow.blocked {s t : Sys} (g : Grow s t) {w : U64} (h : blocked s w) : blocked t w := by
  obtain ⟨d, h1, h2⟩ := h; exact ⟨d, g.dg _ _ h1, by rw [g.tx]; exact h2⟩

theorem Grow.ok {s t : Sys} (g : Grow s t) {w : U64} {v : Ver} (h : OK s w v) : OK t w v := by
  unfold OK EndEarly BeginLater isCommitted at *; rw [g.tx]
  rcases h with h | h | h | h
  · exact Or.inl h
  · refine Or.inr (Or.inl ?_)
    rcases h with h | ⟨d, ed, h1, h2 | h2, h3⟩
    · exact Or.inl h
    · exact Or.inr ⟨d, ed, h1, Or.inl (g.dg _ _ h2), h3⟩
    · exact Or.inr ⟨d, ed, h1, Or.inr h2, h3⟩
  · exact Or.inr (Or.inr (Or.inl h))
  · exact Or.inr (Or.inr (Or.inr (g.blocked h)))

theorem Grow.dsAt {s t : Sys} (g : Grow s t) {x : U64} {p : Pc} (h : DsAt s x p) : DsAt t x p := by
  cases p with
  | delEnd k i =>
    obtain ⟨v, h1, h2⟩ := h; exact ⟨v, g.chain ▸ h1, g.beginVis h2⟩
  | delDecide k i b =>
    cases b
    · trivial
    · obtain ⟨v, h1, h2, h3⟩ := h
      exact ⟨v, g.chain ▸ h1, g.beginVis h2, by rw [g.tx]; exact h3⟩
  | _ => trivial

theorem Grow.done {s t : Sys} (g : Grow s t) {x : U64} {ks : List Nat} (h : Done s x ks) :
    Done t x ks := by
  intro k hk hn v hv; rw [g.tx] at hk; rw [g.chain] at hv; exact g.ok (h k hk hn v hv)

theorem Grow.okcAt {s t : Sys} (g : Grow s t) {x : U64} {p : Pc} (h : OkcAt s x p) :
    OkcAt t x p := by
  cases p with
  | chk ks i =>
    cases ks with
    | nil => trivial
    | cons k ks =>
      exact ⟨by rw [g.tx]; exact h.1, g.done h.2.1,
        fun j v hj hv => g.ok (h.2.2 j v hj (g.chain ▸ hv))⟩
  | chkBegin ks i =>
    cases ks with
    | nil => trivial
    | cons k ks =>
      exact ⟨by rw [g.tx]; exact h.1, g.done h.2.1,
        fun j v hj hv => g.ok (h.2.2 j v hj (g.chain ▸ hv))⟩
  | waitDeps => exact g.done h
  | _ => trivial

/-- A step of `x` that moves it to `p` and only adds dependencies of `x`. -/
structure Move (s t : Sys) (x : U64) (p : Pc) : Prop where
  clock : t.clock = s.clock
  tx : t.tx = s.tx
  live : t.live = s.live
  chain : t.chain = s.chain
  pc : t.pc = Function.update s.pc x p
  dg : ∀ y a, s.deps y a = true → t.deps y a = true
  dropped : t.dropped = s.dropped
  gc : t.gc = s.gc
  excl : t.excl = s.excl

theorem Move.grow {s t : Sys} {x : U64} {p : Pc} (m : Move s t x p) : Grow s t :=
  ⟨m.tx, m.chain, m.dg⟩

theorem resolve_congr {s t : Sys} (h : t.tx = s.tx) : resolve t = resolve s := by
  funext f; unfold resolve; rw [h]

theorem lifeEnd_congr {s t : Sys} (h : t.tx = s.tx) : lifeEnd t = lifeEnd s := by
  funext v; unfold lifeEnd; rw [resolve_congr h]

theorem Inv.move {s t : Sys} {x : U64} {p : Pc} (h : Inv s) (m : Move s t x p)
    (hx : neutral (s.pc x)) (hp : neutral p) (hpcst : PcSt p (s.tx x).state)
    (hw : ∀ k, writerAt k p = true → writerAt k (s.pc x) = true ∨ lockFree s k)
    (hr : ∀ k, readerAt k p = true → readerAt k (s.pc x) = true ∨ noWriter s k)
    (hds : DsAt t x p) (hokc : OkcAt t x p)
    (hkp : ∀ k, keyPend (s.pc x) k → keyPend p k := by intros; trivial) : Inv t := by
  have g := m.grow
  have hpc : ∀ y, t.pc y = if y = x then p else s.pc y := by
    intro y; rw [m.pc, Function.update_apply]
  have hres := resolve_congr m.tx
  have hle := lifeEnd_congr m.tx
  have hcl : t.clock = s.clock := m.clock
  constructor
  · refine h.tu.frame ⟨by rw [hcl], fun y => by rw [m.tx], fun y => by rw [m.tx], fun y => ?_⟩
    rw [hpc]; split_ifs with hy
    · subst hy; exact ⟨fun e => absurd e hp.1, fun e => absurd e hx.1⟩
    · exact Iff.rfl
  · intro y hy; rw [hpc] at hy; split_ifs at hy with hyx
    · exact absurd hy hp.1
    · rw [m.tx]; exact h.initTx y hy
  · intro k v hv d hd; rw [m.chain] at hv
    obtain ⟨h1, h2, h3, h4⟩ := h.fo k v hv d hd
    refine ⟨by rw [m.live]; exact h1, by rw [m.tx]; exact h2, ?_⟩
    rw [hpc]; split_ifs with hdx
    · subst hdx; exact ⟨hp, hkp k h4⟩
    · exact ⟨h3, h4⟩
  · intro y; rw [m.tx]; exact h.b4 y
  · intro y; rw [hpc, m.tx]; split_ifs with hy
    · subst hy; exact hpcst
    · exact h.pcst y
  · rw [m.chain]; exact h.vb
  · intro k v hv d hd; rw [m.chain] at hv; exact g.beginVis (h.vinv k v hv d hd)
  · rw [m.chain, hres]; exact h.rinv
  · have : Uq t = Uq s := by funext a b; simp only [Uq, NotAb, m.tx]
    rw [m.chain, this]; exact h.uniq
  · rw [m.tx, m.chain]; exact h.ownEnd
  · intro k y z hyz hy; rw [hpc] at hy; rw [hpc]
    by_cases hyx : y = x
    · subst hyx; rw [if_pos rfl] at hy; rw [if_neg (Ne.symm hyz)]
      rcases hw k hy with hw' | hlf
      · exact h.lk k y z hyz hw'
      · exact hlf z
    · rw [if_neg hyx] at hy
      by_cases hzx : z = x
      · subst hzx; rw [if_pos rfl]
        have hl := h.lk k y z hyz hy
        constructor
        · cases hr' : readerAt k p
          · rfl
          · rcases hr k hr' with h1 | h1
            · rw [hl.1] at h1; cases h1
            · have := h1 y; rw [hy] at this; cases this
        · cases hw' : writerAt k p
          · rfl
          · rcases hw k hw' with h1 | h1
            · rw [hl.2] at h1; cases h1
            · have := (h1 y).2; rw [hy] at this; cases this
      · rw [if_neg hzx]; exact h.lk k y z hyz hy
  · intro y; rw [hpc]; split_ifs with hy
    · subst hy; exact hds
    · exact g.dsAt (h.ds y)
  · intro w k hw hst hb; rw [m.tx] at hw hst; rw [m.chain]
    exact h.we w k hw hst (fun hb' => hb (g.blocked hb'))
  · intro w; rw [hpc]; split_ifs with hy
    · subst hy; exact hokc
    · exact g.okcAt (h.okc w)
  · rw [m.chain, hres, hle]; exact h.cw1
  · have : Disj t = Disj s := by funext a b; simp only [Disj, hres, hle]
    rw [m.chain, this]; exact h.cw2
  · intro y hy; rw [m.live]; rw [hpc] at hy; split_ifs at hy with hyx
    · subst hyx; exact h.lv y hx
    · exact h.lv y hy

/-! ## Steps that only move one transaction -/

theorem Move.setPc' (s : Sys) (x : U64) (p : Pc) : Move s (s.setPc x p) x p :=
  ⟨rfl, rfl, rfl, rfl, rfl, fun _ _ h => h, rfl, rfl, rfl⟩

theorem Move.noteSetPc (s : Sys) (x : U64) (p : Pc) (e : Ev) : Move s ((s.note e).setPc x p) x p :=
  ⟨rfl, rfl, rfl, rfl, rfl, fun _ _ h => h, rfl, rfl, rfl⟩

theorem runVerdict_move {s s' : Sys} {x : U64} {vd : mvcc_visibility.Verdict} {b : Bool}
    (h : runVerdict s x vd = .go (s', b)) :
    (∀ p, Move s (s'.setPc x p) x p ∧ Move s ((s'.note (.conflict x)).setPc x p) x p ∧
      ∀ k r w, Move s ((s'.note (.read x k r w)).setPc x p) x p) ∧
    (∀ a, vd = .VisibleWithDependency a → s'.deps x a = true) := by
  have dgu : ∀ (a y a' : U64), s.deps y a' = true →
      Function.update s.deps x (Function.update (s.deps x) a true) y a' = true := by
    intro a y a' hy
    by_cases hyx : y = x
    · subst hyx; simp only [Function.update_self, Function.update_apply]; split_ifs <;> simp_all
    · simp [Function.update_apply, hyx, hy]
  cases vd <;> simp [runVerdict] at h <;> obtain ⟨rfl, -⟩ := h <;>
    first
    | exact ⟨fun p => ⟨⟨rfl, rfl, rfl, rfl, rfl, fun _ _ h => h, rfl, rfl, rfl⟩, ⟨rfl, rfl, rfl, rfl, rfl, fun _ _ h => h, rfl, rfl, rfl⟩,
        fun _ _ _ => ⟨rfl, rfl, rfl, rfl, rfl, fun _ _ h => h, rfl, rfl, rfl⟩⟩, by simp⟩
    | exact ⟨fun p => ⟨⟨rfl, rfl, rfl, rfl, rfl, dgu _, rfl, rfl, rfl⟩, ⟨rfl, rfl, rfl, rfl, rfl, dgu _, rfl, rfl, rfl⟩,
        fun _ _ _ => ⟨rfl, rfl, rfl, rfl, rfl, dgu _, rfl, rfl, rfl⟩⟩, by simp⟩

theorem beginVisible_move {s s' : Sys} {x : U64} {v : Ver} {b : Bool}
    (h : beginVisible s x v = .go (s', b)) (p : Pc) : Move s (s'.setPc x p) x p := by
  unfold beginVisible at h; split at h
  · exact ((runVerdict_move h).1 p).1
  · cases h

theorem endVisible_move {s s' : Sys} {x : U64} {v : Ver} {b : Bool}
    (h : endVisible s x v = .go (s', b)) (p : Pc) :
    Move s (s'.setPc x p) x p ∧ ∀ k r w, Move s ((s'.note (.read x k r w)).setPc x p) x p := by
  unfold endVisible at h; split at h
  · exact ⟨((runVerdict_move h).1 p).1, ((runVerdict_move h).1 p).2.2⟩
  · cases h

theorem bv_true {s s' : Sys} {x : U64} {v : Ver} (hb : beginVisible s x v = .go (s', true))
    (hlive : ∀ d, v.begin = some (.tx d) → s.live d = true)
    (hb4 : ∀ a e, (s.tx a).state = .Preparing e → (s.tx a).end_ts = some e)
    (hb4' : ∀ a e, (s.tx a).state = .Committed e → (s.tx a).end_ts = some e) :
    BeginVis s' x v.begin := by
  have hm := (beginVisible_move hb .idle).grow
  have htx : s'.tx = s.tx := hm.tx
  unfold beginVisible at hb
  rcases hv : v.begin with _ | ⟨t⟩ | ⟨d⟩
  · rw [hv] at hb
    simp [Mvcc.markOf, mvcc_visibility.begin_visible, Result.match.ok, runVerdict] at hb
  · rw [hv] at hb
    simp only [Mvcc.markOf, mvcc_visibility.begin_visible, mvcc_visibility.visible_after] at hb
    split_ifs at hb with h1 h2 <;> simp [Result.match.ok, runVerdict] at hb
    obtain ⟨rfl, -⟩ := hb
    exact Or.inr (Or.inl ⟨t, rfl, h2⟩)
  · rw [hv] at hb
    have hl := hlive d hv
    simp only [Mvcc.markOf, Sys.table, hl, ite_true, mvcc_visibility.begin_visible] at hb
    unfold BeginVis isCommitted; rw [htx]
    cases hst : (s.tx d).state <;> rw [hst] at hb <;> simp only at hb
    · split_ifs at hb with h1 h2 <;> simp [Result.match.ok, runVerdict] at hb
      left; simp [Sys.reader] at h1; rw [h1]
    · rename_i e
      split_ifs at hb with h1 h2 h3 <;> simp [Result.match.ok, runVerdict] at hb
      obtain ⟨rfl, -⟩ := hb
      simp [Sys.reader] at h1
      exact Or.inr (Or.inr ⟨d, e, rfl, (fun e => h1 (by rw [e])), Or.inl (by simp), hb4 d e hst, h3⟩)
    · simp [Result.match.ok, runVerdict] at hb
    · simp [Result.match.ok, runVerdict] at hb
    · rename_i c
      simp only [mvcc_visibility.visible_after] at hb
      split_ifs at hb with h1 h2 <;> simp [Result.match.ok, runVerdict] at hb
      obtain ⟨rfl, -⟩ := hb
      by_cases hdx : d = x
      · left; rw [hdx]
      · exact Or.inr (Or.inr ⟨d, c, rfl, hdx, Or.inr ⟨c, hst⟩, hb4' d c hst, h2⟩)

theorem ev_true {s s' : Sys} {x : U64} {v : Ver} (hb : endVisible s x v = .go (s', true)) :
    ∀ e, v.end = some (.ts e) → (s.tx x).begin.val < e.val := by
  intro e he
  unfold endVisible at hb
  rw [he] at hb
  simp only [Mvcc.markOf, mvcc_visibility.end_visible, mvcc_visibility.hidden_after] at hb
  split_ifs at hb with h1 <;> simp [Result.match.ok, runVerdict] at hb
  exact h1

theorem commitMark_tx {s : Sys} {w d : U64} (hd : d ≠ w) (hl : s.live d = true) :
    commitMark s w (some (.tx d)) = .Tx d (.Live (s.tx d).state) := by
  simp [commitMark, hd, Mvcc.stateOf, Sys.table, hl]

theorem ce_skip {s : Sys} {w : U64} {v : Ver}
    (hce : mvcc_versions.check_end (committer s w) (commitMark s w v.end) v.begin.isNone = ok .Skip)
    (hlive : ∀ d, v.end = some (.tx d) → s.live d = true)
    (hb4' : ∀ a e, (s.tx a).state = .Committed e → (s.tx a).end_ts = some e) :
    mentions v w ∨ EndEarly s w v.end := by
  rcases hv : v.end with _ | ⟨t⟩ | ⟨d⟩ <;> rw [hv] at hce
  · simp [commitMark, mvcc_versions.check_end] at hce
  · simp only [commitMark, mvcc_versions.check_end, mvcc_versions.committed_end] at hce
    split_ifs at hce with h1 h2 <;> simp at hce
    right; left; refine ⟨t, rfl, ?_⟩
    simp [committer] at h1 h2
    omega
  · by_cases hdw : d = w
    · left; right; rw [hv, hdw]
    · rw [commitMark_tx hdw (hlive d hv)] at hce
      simp only [mvcc_versions.check_end] at hce
      rw [if_neg (by simpa [committer] using hdw)] at hce
      cases hst : (s.tx d).state <;> rw [hst] at hce <;> simp only at hce
      · simp at hce
      · split_ifs at hce <;> simp at hce
      · simp at hce
      · simp at hce
      · rename_i c
        simp only [mvcc_versions.committed_end] at hce
        split_ifs at hce with h1 h2 <;> simp at hce
        simp [committer] at h1 h2
        right; right
        exact ⟨d, c, rfl, Or.inr ⟨c, hst⟩, hb4' d c hst, by omega⟩

theorem ce_swd {s : Sys} {w a : U64} {v : Ver}
    (hce : mvcc_versions.check_end (committer s w) (commitMark s w v.end) v.begin.isNone =
      ok (.SkipWithDependency a))
    (hlive : ∀ d, v.end = some (.tx d) → s.live d = true) :
    v.end = some (.tx a) ∧ ∃ e, (s.tx a).state = .Preparing e ∧ e.val < (s.tx w).begin.val := by
  rcases hv : v.end with _ | ⟨t⟩ | ⟨d⟩ <;> rw [hv] at hce
  · simp [commitMark, mvcc_versions.check_end] at hce
  · simp only [commitMark, mvcc_versions.check_end, mvcc_versions.committed_end] at hce
    split_ifs at hce <;> simp at hce
  · by_cases hdw : d = w
    · subst hdw; simp [commitMark, mvcc_versions.check_end, committer] at hce
    · rw [commitMark_tx hdw (hlive d hv)] at hce
      simp only [mvcc_versions.check_end] at hce
      rw [if_neg (by simpa [committer] using hdw)] at hce
      cases hst : (s.tx d).state <;> rw [hst] at hce <;> simp only at hce
      · simp at hce
      · rename_i e
        split_ifs at hce with h1 <;> simp at hce
        subst hce
        exact ⟨rfl, e, hst, by simpa [committer] using h1⟩
      · simp at hce
      · simp at hce
      · simp only [mvcc_versions.committed_end] at hce
        split_ifs at hce <;> simp at hce

theorem cb_ok {s : Sys} {w ew : U64} {v : Ver}
    (hcb : mvcc_versions.check_begin (committer s w) (commitMark s w v.begin) = ok .Ok)
    (hvb : v.begin ≠ none) (hlive : ∀ d, v.begin = some (.tx d) → s.live d = true)
    (hew : (s.tx w).end_ts = some ew)
    (hb4 : ∀ a e, (s.tx a).state = .Preparing e → (s.tx a).end_ts = some e)
    (hne : ∀ x y e, x ≠ y → (s.tx x).end_ts = some e → (s.tx y).end_ts ≠ some e) :
    mentions v w ∨ BeginLater s w v.begin := by
  rcases hv : v.begin with _ | ⟨t⟩ | ⟨d⟩ <;> rw [hv] at hcb
  · exact absurd hv hvb
  · simp [commitMark, mvcc_versions.check_begin] at hcb
  · by_cases hdw : d = w
    · left; left; rw [hv, hdw]
    · right
      rw [commitMark_tx hdw (hlive d hv)] at hcb
      simp only [mvcc_versions.check_begin] at hcb
      rw [if_neg (by simpa [committer] using hdw)] at hcb
      refine ⟨d, rfl, hdw, ?_⟩
      cases hst : (s.tx d).state <;> rw [hst] at hcb <;> simp only at hcb
      · exact Or.inl rfl
      · rename_i ea
        split_ifs at hcb with h1 <;> simp at hcb
        refine Or.inr (Or.inr (Or.inr ⟨ea, ew, rfl, hew, ?_⟩))
        simp [committer, hew] at h1
        have hne' := hne d w ea hdw (hb4 d ea hst)
        have : ew ≠ ea := fun e => hne' (e ▸ hew)
        have := u64_val_ne this; omega
      · exact Or.inr (Or.inl rfl)
      · exact Or.inr (Or.inr (Or.inl rfl))
      · simp at hcb

/-! ## Ticks that only move one transaction -/

theorem match_ok {α : Type} {r : Result α} {a : α} (h : r.match = .ok a) : r = .ok a := by
  cases r with
  | ret b => simp at h; rw [h]
  | vis i k => simp at h
  | div => simp at h

theorem mem_of_get {l : List Ver} {i : Nat} {v : Ver} (h : l[i]? = some v) : v ∈ l :=
  List.mem_iff_getElem?.2 ⟨i, h⟩

theorem Inv.liveB {s : Sys} (h : Inv s) {k : Nat} {v : Ver} (hv : v ∈ s.chain k) :
    ∀ d, v.begin = some (.tx d) → s.live d = true :=
  fun d hd => (h.fo k v hv d (Or.inl hd)).1

theorem Inv.liveE {s : Sys} (h : Inv s) {k : Nat} {v : Ver} (hv : v ∈ s.chain k) :
    ∀ d, v.end = some (.tx d) → s.live d = true :=
  fun d hd => (h.fo k v hv d (Or.inr hd)).1

theorem Inv.tickRead {s t : Sys} {x : U64} {k n : Nat} (h : Inv s) (hp : s.pc x = .read k n)
    (ht : tick s x (.read k n) = .go t) : Inv t := by
  have hst : PcSt (.read k n) (s.tx x).state := hp ▸ h.pcst x
  have hx : neutral (s.pc x) := by rw [hp]; simp [neutral]
  cases n with
  | zero =>
    simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht; cases ht
    exact h.move (Move.noteSetPc _ _ _ _) hx (by simp [neutral]) trivial (by simp [writerAt])
      (by simp [readerAt]) trivial trivial
  | succ i =>
    simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht
    rcases hv : (s.chain k)[i]? with _ | v <;> simp only [hv] at ht
    · cases ht
    rcases hb : beginVisible s x v with ⟨⟨s', _ | _⟩⟩ | _ | _ <;> simp only [hb] at ht <;>
      try cases ht
    · exact h.move (beginVisible_move hb _) hx (by simp [neutral]) hst (by simp [writerAt])
        (fun _ h' => Or.inl (by rw [hp]; exact h')) trivial trivial
    · exact h.move (beginVisible_move hb _) hx (by simp [neutral]) hst (by simp [writerAt])
        (fun _ h' => Or.inl (by rw [hp]; exact h')) trivial trivial

theorem Inv.tickReadEnd {s t : Sys} {x : U64} {k i : Nat} (h : Inv s) (hp : s.pc x = .readEnd k i)
    (ht : tick s x (.readEnd k i) = .go t) : Inv t := by
  have hst : PcSt (.readEnd k i) (s.tx x).state := hp ▸ h.pcst x
  have hx : neutral (s.pc x) := by rw [hp]; simp [neutral]
  simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht
  rcases hv : (s.chain k)[i]? with _ | v <;> simp only [hv] at ht
  · cases ht
  rcases hb : endVisible s x v with ⟨⟨s', _ | _⟩⟩ | _ | _ <;> simp only [hb] at ht <;>
    try cases ht
  · exact h.move (endVisible_move hb _).1 hx (by simp [neutral]) hst (by simp [writerAt])
      (fun _ h' => Or.inl (by rw [hp]; exact h')) trivial trivial
  · exact h.move ((endVisible_move hb _).2 _ _ _) hx (by simp [neutral]) trivial (by simp [writerAt])
      (by simp [readerAt]) trivial trivial

theorem Inv.tickDelBegin {s t : Sys} {x : U64} {k n : Nat} (h : Inv s)
    (hp : s.pc x = .delBegin k n) (ht : tick s x (.delBegin k n) = .go t) : Inv t := by
  have hst : PcSt (.delBegin k n) (s.tx x).state := hp ▸ h.pcst x
  have hx : neutral (s.pc x) := by rw [hp]; simp [neutral]
  cases n with
  | zero =>
    simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht; cases ht
    exact h.move (Move.setPc' _ _ _) hx (by simp [neutral]) trivial (by simp [writerAt])
      (by simp [readerAt]) trivial trivial
  | succ i =>
    simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht
    rcases hv : (s.chain k)[i]? with _ | v <;> simp only [hv] at ht
    · cases ht
    rcases hb : beginVisible s x v with ⟨⟨s', _ | _⟩⟩ | _ | _ <;> simp only [hb] at ht <;>
      try cases ht
    · exact h.move (beginVisible_move hb _) hx (by simp [neutral]) hst
        (fun _ h' => Or.inl (by rw [hp]; exact h')) (by simp [readerAt]) trivial trivial
    · have hm := beginVisible_move hb (.delEnd k i)
      have hm' := mem_of_get hv
      exact h.move hm hx (by simp [neutral]) hst
        (fun _ h' => Or.inl (by rw [hp]; exact h')) (by simp [readerAt])
        ⟨v, by rw [hm.chain]; exact hv,
          bv_true (s' := s') hb (h.liveB hm') (fun a e => (h.b4 a).2.1 e) (fun a e => (h.b4 a).2.2 e)⟩ trivial

theorem Inv.tickDelEnd {s t : Sys} {x : U64} {k i : Nat} (h : Inv s) (hp : s.pc x = .delEnd k i)
    (ht : tick s x (.delEnd k i) = .go t) : Inv t := by
  have hst : PcSt (.delEnd k i) (s.tx x).state := hp ▸ h.pcst x
  have hx : neutral (s.pc x) := by rw [hp]; simp [neutral]
  have hd : DsAt s x (.delEnd k i) := hp ▸ h.ds x
  obtain ⟨v0, hv0, hbv⟩ := hd
  simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht
  rcases hv : (s.chain k)[i]? with _ | v <;> simp only [hv] at ht
  · cases ht
  rw [hv0, Option.some_inj] at hv; subst hv
  rcases hb : endVisible s x v0 with ⟨⟨s', b⟩⟩ | _ | _ <;> simp only [hb] at ht <;>
    try cases ht
  have hm := (endVisible_move hb (.delDecide k i b)).1
  refine h.move hm hx (by simp [neutral]) hst (fun _ h' => Or.inl (by rw [hp]; exact h'))
    (by simp [readerAt]) ?_ trivial
  cases b
  · trivial
  · exact ⟨v0, by rw [hm.chain]; exact hv0, hm.grow.beginVis hbv, by rw [hm.tx]; exact ev_true hb⟩

theorem writerAt_chkFrom (s : Sys) (k : Nat) (ks : List Nat) : writerAt k (chkFrom s ks) = false := by
  cases ks <;> simp [chkFrom, writerAt]

theorem readerAt_chkFrom {s : Sys} {k k' : Nat} {ks : List Nat}
    (h : readerAt k (chkFrom s (k' :: ks)) = true) : k' = k := by
  simp only [chkFrom] at h
  rcases hl : (s.chain k').length with _ | n
  · rw [hl] at h; simp [readerAt] at h
  · rw [hl] at h; simpa [readerAt] using h

theorem readerAt_chkFrom_nil {s : Sys} {k : Nat} : readerAt k (chkFrom s []) = false := rfl

theorem keyPend_chkFrom (s : Sys) (ks : List Nat) (k : Nat) : keyPend (chkFrom s ks) k := by
  cases ks <;> trivial

theorem dsAt_chkFrom (s t : Sys) (x : U64) (ks : List Nat) : DsAt t x (chkFrom s ks) := by
  cases ks <;> trivial

theorem okc_chkFrom {s : Sys} {x : U64} {ks : List Nat} (hsub : ∀ j ∈ ks, j ∈ (s.tx x).ws)
    (hd : Done s x ks) : OkcAt s x (chkFrom s ks) := by
  cases ks with
  | nil => exact hd
  | cons k ks =>
    exact ⟨hsub, hd, fun j v hj hv => by simp [List.getElem?_eq_none hj] at hv⟩

theorem done_tail {s : Sys} {x : U64} {k : Nat} {ks : List Nat} (hd : Done s x (k :: ks))
    (hk : ∀ v ∈ s.chain k, OK s x v) : Done s x ks := by
  intro k' hk' hn v hv
  by_cases hkk : k' = k
  · subst hkk; exact hk v hv
  · exact hd k' hk' (by simp [hkk, hn]) v hv

theorem readerAt_chk_succ {k' k : Nat} {ks : List Nat} {i : Nat}
    (h : readerAt k' (.chk (k :: ks) i) = true) : readerAt k' (.chk (k :: ks) (i + 1)) = true := by
  cases i
  · simp [readerAt] at h
  · exact h

theorem Inv.tickPrepared {s t : Sys} {x : U64} (h : Inv s) (hp : s.pc x = .prepared)
    (hl : lockOk s x .prepared) (ht : tick s x .prepared = .go t) : Inv t := by
  have hst : PcSt .prepared (s.tx x).state := hp ▸ h.pcst x
  have hx : neutral (s.pc x) := by rw [hp]; simp [neutral]
  simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht; cases ht
  refine h.move (Move.setPc' _ _ _) hx (by cases (s.tx x).ws <;> simp [chkFrom, neutral])
    (by cases (s.tx x).ws <;> exact hst) (fun k h' => by rw [writerAt_chkFrom] at h'; cases h') ?_
    (dsAt_chkFrom _ _ _ _) (okc_chkFrom (s := s.setPc x _) (fun _ h => h) (fun _ h1 h2 => absurd h1 h2))
    (fun _ _ => keyPend_chkFrom _ _ _)
  intro k h'
  right
  simp only [lockOk] at hl
  revert h' hl
  rcases (s.tx x).ws with _ | ⟨k', ks⟩
  · intro _ h'; rw [readerAt_chkFrom_nil] at h'; cases h'
  · intro hl h'; rw [← readerAt_chkFrom h']; exact hl

theorem Inv.tickChk {s t : Sys} {x : U64} {ks : List Nat} {n : Nat} (h : Inv s)
    (hp : s.pc x = .chk ks n) (hl : lockOk s x (.chk ks n))
    (ht : tick s x (.chk ks n) = .go t) : Inv t := by
  have hst : PcSt (.chk ks n) (s.tx x).state := hp ▸ h.pcst x
  have hx : neutral (s.pc x) := by rw [hp]; simp [neutral]
  have hok : OkcAt s x (.chk ks n) := hp ▸ h.okc x
  rcases ks with _ | ⟨k, ks⟩
  · cases n <;> simp [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht
  cases n with
  | zero =>
    simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht; cases ht
    have hm := Move.setPc' s x (chkFrom s ks)
    have hall : ∀ v ∈ s.chain k, OK s x v := fun v hv => by
      obtain ⟨j, hj⟩ := List.mem_iff_getElem?.1 hv
      exact hok.2.2 j v (Nat.zero_le _) hj
    refine h.move hm hx (by cases ks <;> simp [chkFrom, neutral]) (by cases ks <;> exact hst)
      (fun k' h' => by rw [writerAt_chkFrom] at h'; cases h') ?_ (dsAt_chkFrom _ _ _ _)
      (okc_chkFrom (s := s.setPc x _) (fun j hj => hok.1 j (List.mem_cons_of_mem _ hj))
        (done_tail hok.2.1 hall)) (fun _ _ => keyPend_chkFrom _ _ _)
    intro k' h'
    right
    rcases ks with _ | ⟨k2, ks⟩
    · rw [readerAt_chkFrom_nil] at h'; cases h'
    · rw [← readerAt_chkFrom h']; exact hl
  | succ i =>
    simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht
    rcases hv : (s.chain k)[i]? with _ | v <;> simp only [hv] at ht
    · cases ht
    have hvm := mem_of_get hv
    rcases hm : (mvcc_versions.check_end (committer s x) (commitMark s x v.end)
      v.begin.isNone).match with r | _ | _ <;> simp only [hm] at ht <;> try cases ht
    have hce := match_ok hm
    cases r <;> simp only at ht <;> try cases ht
    · exact h.move (Move.noteSetPc _ _ _ _) hx (by simp [neutral]) trivial (by simp [writerAt])
        (by simp [readerAt]) trivial trivial
    · have hm' := Move.setPc' s x (.chk (k :: ks) i)
      refine h.move hm' hx (by simp [neutral]) hst (by simp [writerAt])
        (fun _ h' => Or.inl (by rw [hp]; exact readerAt_chk_succ h')) trivial
        ⟨hok.1, hm'.grow.done hok.2.1, ?_⟩
      intro j w hj hw
      rcases Nat.lt_or_eq_of_le hj with hj | hj
      · exact hm'.grow.ok (hok.2.2 j w hj hw)
      · subst hj; rw [hm'.chain, hv, Option.some_inj] at hw; subst hw
        rcases ce_skip hce (h.liveE hvm) (fun a e => (h.b4 a).2.2 e) with h1 | h1
        · exact Or.inl h1
        · exact hm'.grow.ok (Or.inr (Or.inl h1))
    · rename_i a
      obtain ⟨hva, e, hae, hel⟩ := ce_swd hce (h.liveE hvm)
      have hm' : Move s ({ s with deps := (Function.update s.deps x
          (Function.update (s.deps x) a true)) }.setPc x (.chk (k :: ks) i)) x
          (.chk (k :: ks) i) := by
        refine ⟨rfl, rfl, rfl, rfl, rfl, fun y a' hy => ?_, rfl, rfl, rfl⟩
        by_cases hyx : y = x
        · subst hyx; simp only [Sys.setPc, Function.update_self, Function.update_apply]
          split_ifs <;> simp_all
        · simp [Sys.setPc, Function.update_apply, hyx, hy]
      refine h.move hm' hx (by simp [neutral]) hst (by simp [writerAt])
        (fun _ h' => Or.inl (by rw [hp]; exact readerAt_chk_succ h')) trivial
        ⟨hok.1, hm'.grow.done hok.2.1, ?_⟩
      intro j w hj hw
      rcases Nat.lt_or_eq_of_le hj with hj | hj
      · exact hm'.grow.ok (hok.2.2 j w hj hw)
      · subst hj; rw [hm'.chain, hv, Option.some_inj] at hw; subst hw
        refine Or.inr (Or.inl (Or.inr ⟨a, e, hva, Or.inl (by simp [Sys.setPc]), ?_, hel⟩))
        exact (h.b4 a).2.1 e hae
    · have hm' := Move.setPc' s x (.chkBegin (k :: ks) i)
      refine h.move hm' hx (by simp [neutral]) ?_ (by simp [writerAt])
        (fun _ h' => Or.inl (by rw [hp]; exact h')) trivial ?_
      · exact hst
      · refine ⟨hok.1, hm'.grow.done hok.2.1, fun j w hj hw => ?_⟩
        exact hm'.grow.ok (hok.2.2 j w hj hw)

theorem Inv.tickChkBegin {s t : Sys} {x : U64} {ks : List Nat} {i : Nat} (h : Inv s)
    (hp : s.pc x = .chkBegin ks i) (ht : tick s x (.chkBegin ks i) = .go t) : Inv t := by
  have hst : PcSt (.chkBegin ks i) (s.tx x).state := hp ▸ h.pcst x
  have hx : neutral (s.pc x) := by rw [hp]; simp [neutral]
  have hok : OkcAt s x (.chkBegin ks i) := hp ▸ h.okc x
  rcases ks with _ | ⟨k, ks⟩
  · simp [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht
  simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht
  rcases hv : (s.chain k)[i]? with _ | v <;> simp only [hv] at ht
  · cases ht
  have hvm := mem_of_get hv
  rcases hm : (mvcc_versions.check_begin (committer s x) (commitMark s x v.begin)).match
    with r | _ | _ <;> simp only [hm] at ht <;> try cases ht
  have hcb := match_ok hm
  cases r <;> simp only at ht <;> try cases ht
  · exact h.move (Move.noteSetPc _ _ _ _) hx (by simp [neutral]) trivial (by simp [writerAt])
      (by simp [readerAt]) trivial trivial
  · have hm' := Move.setPc' s x (.chk (k :: ks) i)
    obtain ⟨ew, hew⟩ := hst
    refine h.move hm' hx (by simp [neutral]) ⟨ew, hew⟩ (by simp [writerAt])
      (fun _ h' => Or.inl (by
        rw [hp]; cases i
        · simp [readerAt] at h'
        · exact h')) trivial ⟨hok.1, hm'.grow.done hok.2.1, ?_⟩
    intro j w hj hw
    rcases Nat.lt_or_eq_of_le hj with hj | hj
    · exact hm'.grow.ok (hok.2.2 j w hj hw)
    · subst hj; rw [hm'.chain, hv, Option.some_inj] at hw; subst hw
      rcases cb_ok hcb (h.vb _ _ hvm) (h.liveB hvm) ((h.b4 x).2.1 ew hew)
        (fun a e => (h.b4 a).2.1 e) h.tu.endNe with h1 | h1
      · exact Or.inl h1
      · exact hm'.grow.ok (Or.inr (Or.inr (Or.inl h1)))

/-! ## Steps that keep the facts of the checks -/

/-- A step that keeps the begin timestamp of each transaction that began, keeps
each set end timestamp, adds dependencies, and keeps each commit and each
rollback. -/
structure Mono (s t : Sys) : Prop where
  begin : ∀ y, s.pc y ≠ .init → (t.tx y).begin = (s.tx y).begin
  end_ts : ∀ y e, (s.tx y).end_ts = some e → (t.tx y).end_ts = some e
  dg : ∀ y a, s.deps y a = true → t.deps y a = true
  com : ∀ a c, (s.tx a).state = .Committed c → (t.tx a).state = .Committed c
  ab : ∀ a, (s.tx a).state = .Aborted ∨ (s.tx a).state = .Terminated →
    (t.tx a).state = .Aborted ∨ (t.tx a).state = .Terminated

theorem Mono.isC {s t : Sys} (mo : Mono s t) {a : U64} (h : isCommitted s a) : isCommitted t a :=
  let ⟨c, hc⟩ := h; ⟨c, mo.com a c hc⟩

theorem Mono.beginVis {s t : Sys} (mo : Mono s t) {y : U64} {f : Option Mvcc.Field}
    (hy : s.pc y ≠ .init) (h : BeginVis s y f) : BeginVis t y f := by
  unfold BeginVis at *; rw [mo.begin y hy]
  rcases h with h | h | ⟨a, ea, h1, h2, h3, h4, h5⟩
  · exact Or.inl h
  · exact Or.inr (Or.inl h)
  · exact Or.inr (Or.inr ⟨a, ea, h1, h2, h3.imp (mo.dg _ _) mo.isC, mo.end_ts _ _ h4, h5⟩)

theorem Mono.endEarly {s t : Sys} (mo : Mono s t) {w : U64} {f : Option Mvcc.Field}
    (hw : s.pc w ≠ .init) (h : EndEarly s w f) : EndEarly t w f := by
  unfold EndEarly at *; rw [mo.begin w hw]
  rcases h with h | ⟨d, ed, h1, h2, h3, h4⟩
  · exact Or.inl h
  · exact Or.inr ⟨d, ed, h1, h2.imp (mo.dg _ _) mo.isC, mo.end_ts _ _ h3, h4⟩

theorem Mono.blocked {s t : Sys} (mo : Mono s t) {w : U64} (h : blocked s w) : blocked t w :=
  let ⟨d, h1, h2⟩ := h; ⟨d, mo.dg _ _ h1, mo.ab d h2⟩

theorem Mono.notAb {s t : Sys} (mo : Mono s t) {w : U64} (h : NotAb t w) : NotAb s w := by
  refine ⟨fun e => ?_, fun e => ?_⟩
  · rcases mo.ab w (Or.inl e) with e' | e'
    · exact h.1 e'
    · exact h.2 e'
  · rcases mo.ab w (Or.inr e) with e' | e'
    · exact h.1 e'
    · exact h.2 e'

theorem Mono.resSome {s t : Sys} (mo : Mono s t) {f : Option Mvcc.Field} {c : U64}
    (h : resolve s f = some c) : resolve t f = some c := by
  unfold resolve at h ⊢
  split at h
  · exact h
  · rename_i a
    split at h
    · rename_i c' hc; rw [mo.com a c' hc]; exact h
    · cases h
  · cases h

theorem Mono.ok {s t : Sys} (mo : Mono s t) {w : U64} {v : Ver} (hw : s.pc w ≠ .init)
    (hl : BeginLater s w v.begin → OK t w v) (h : OK s w v) : OK t w v := by
  rcases h with h | h | h | h
  · exact Or.inl h
  · exact Or.inr (Or.inl (mo.endEarly hw h))
  · exact hl h
  · exact Or.inr (Or.inr (Or.inr (mo.blocked h)))

theorem Mono.dsAt {s t : Sys} (mo : Mono s t) (hc : t.chain = s.chain) {y : U64} {p : Pc}
    (hy : s.pc y ≠ .init) (h : DsAt s y p) : DsAt t y p := by
  cases p with
  | delEnd k i => obtain ⟨v, h1, h2⟩ := h; exact ⟨v, hc ▸ h1, mo.beginVis hy h2⟩
  | delDecide k i b =>
    cases b
    · trivial
    · obtain ⟨v, h1, h2, h3⟩ := h
      exact ⟨v, hc ▸ h1, mo.beginVis hy h2, by rw [mo.begin y hy]; exact h3⟩
  | _ => trivial

theorem Mono.okcAt {s t : Sys} (hc : t.chain = s.chain) {w : U64} {p : Pc}
    (hws : (t.tx w).ws = (s.tx w).ws)
    (hok : ∀ k ∈ (s.tx w).ws, ∀ v ∈ s.chain k, OK s w v → OK t w v) (h : OkcAt s w p) :
    OkcAt t w p := by
  have hd : ∀ ks, Done s w ks → Done t w ks := fun ks hd k hk hn v hv => by
    rw [hws] at hk; rw [hc] at hv; exact hok k hk v hv (hd k hk hn v hv)
  cases p with
  | chk ks i =>
    cases ks with
    | nil => trivial
    | cons k ks =>
      exact ⟨by rw [hws]; exact h.1, hd _ h.2.1, fun j v hj hv =>
        hok k (h.1 k (List.mem_cons_self ..)) v (mem_of_get (hc ▸ hv)) (h.2.2 j v hj (hc ▸ hv))⟩
  | chkBegin ks i =>
    cases ks with
    | nil => trivial
    | cons k ks =>
      exact ⟨by rw [hws]; exact h.1, hd _ h.2.1, fun j v hj hv =>
        hok k (h.1 k (List.mem_cons_self ..)) v (mem_of_get (hc ▸ hv)) (h.2.2 j v hj (hc ▸ hv))⟩
  | waitDeps => exact hd _ h
  | _ => trivial

theorem Inv.neInit {s : Sys} (h : Inv s) {k : Nat} {v : Ver} (hv : v ∈ s.chain k) {d : U64}
    (hd : mentions v d) : s.pc d ≠ .init := (h.fo k v hv d hd).2.2.1.1

theorem Inv.vinvMono {s t : Sys} (h : Inv s) (mo : Mono s t) (hc : t.chain = s.chain) :
    ∀ k, ∀ v ∈ t.chain k, ∀ d, v.end = some (.tx d) → BeginVis t d v.begin := by
  intro k v hv d hd; rw [hc] at hv
  exact mo.beginVis (h.neInit hv (Or.inr hd)) (h.vinv k v hv d hd)

theorem Inv.uniqMono {s t : Sys} (h : Inv s) (mo : Mono s t) (hc : t.chain = s.chain) :
    ∀ k, (t.chain k).Pairwise (Uq t) := by
  intro k; rw [hc]; exact (h.uniq k).imp fun hu w h1 h2 h3 => hu w h1 h2 (mo.notAb h3)

/-- A step of `x` that keeps the chain and the dependencies, and changes only
the memory of `x`. -/
structure One (s t : Sys) (x : U64) (p : Pc) : Prop where
  chain : t.chain = s.chain
  pc : t.pc = Function.update s.pc x p
  tx : ∀ y, y ≠ x → t.tx y = s.tx y
  live : ∀ y, y ≠ x → t.live y = s.live y
  mo : Mono s t

theorem resolve_eq {s t : Sys}
    (h : ∀ a c, (t.tx a).state = .Committed c ↔ (s.tx a).state = .Committed c) :
    resolve t = resolve s := by
  funext f
  rcases f with _ | ⟨e⟩ | ⟨a⟩
  · rfl
  · rfl
  · simp only [resolve]
    split
    · rename_i c hc; rw [(h a c).1 hc]
    · rename_i hn
      split
      · rename_i c hc; exact absurd ((h a c).2 hc) (hn c)
      · rfl

theorem Inv.one {s t : Sys} {x : U64} {p : Pc} (h : Inv s) (o : One s t x p) (htu : TU t)
    (hp0 : p ≠ .init) (hrp : ∀ k, readerAt k p = false) (hwp : ∀ k, writerAt k p = false)
    (hfo : ∀ k, ∀ v ∈ s.chain k, mentions v x →
      t.live x = true ∧ k ∈ (t.tx x).ws ∧ neutral p ∧ keyPend p k)
    (hb4 : ((t.tx x).state = .Active → (t.tx x).end_ts = none) ∧
      (∀ e, (t.tx x).state = .Preparing e → (t.tx x).end_ts = some e) ∧
      (∀ e, (t.tx x).state = .Committed e → (t.tx x).end_ts = some e))
    (hpcst : PcSt p (t.tx x).state)
    (hown : (t.tx x).state = .Active → ∀ k, ∀ v ∈ s.chain k, v.begin = some (.tx x) →
      v.end = none ∨ v.end = some (.tx x))
    (hds : DsAt t x p)
    (hwe : ∀ k ∈ (t.tx x).ws, ((t.tx x).state = .Active ∨ ∃ e, (t.tx x).state = .Preparing e) →
      ¬ blocked t x → ∃ v ∈ s.chain k, mentions v x)
    (hokc : OkcAt t x p)
    (hbl : ∀ w, w ≠ x → ∀ e, (s.tx w).state = .Preparing e →
      ∀ k ∈ (s.tx w).ws, ∀ v ∈ s.chain k, BeginLater s w v.begin → OK t w v)
    (hlv : neutral p → t.live x = true)
    (hrinv : ∀ k, ∀ v ∈ s.chain k, resolve t v.end ≠ none → resolve t v.begin ≠ none)
    (hcw1 : ∀ k, ∀ v ∈ s.chain k, ∀ b, resolve t v.begin = some b → b.val ≤ lifeEnd t v)
    (hcw2 : ∀ k, (s.chain k).Pairwise (Disj t)) : Inv t := by
  have hpc : ∀ y, t.pc y = if y = x then p else s.pc y := by
    intro y; rw [o.pc, Function.update_apply]
  constructor
  · exact htu
  · intro y hy; rw [hpc] at hy; split_ifs at hy with hyx
    · exact absurd hy hp0
    · rw [o.tx y hyx]; exact h.initTx y hy
  · intro k v hv d hd; rw [o.chain] at hv
    by_cases hdx : d = x
    · subst hdx; rw [hpc, if_pos rfl]; exact hfo k v hv hd
    · obtain ⟨h1, h2, h3⟩ := h.fo k v hv d hd
      exact ⟨by rw [o.live d hdx]; exact h1, by rw [o.tx d hdx]; exact h2,
        by rw [hpc, if_neg hdx]; exact h3⟩
  · intro y; by_cases hyx : y = x
    · subst hyx; exact hb4
    · rw [o.tx y hyx]; exact h.b4 y
  · intro y; rw [hpc]; split_ifs with hyx
    · subst hyx; exact hpcst
    · rw [o.tx y hyx]; exact h.pcst y
  · rw [o.chain]; exact h.vb
  · exact h.vinvMono o.mo o.chain
  · rw [o.chain]; exact hrinv
  · exact h.uniqMono o.mo o.chain
  · intro y hy k v hv hb; rw [o.chain] at hv
    by_cases hyx : y = x
    · subst hyx; exact hown hy k v hv hb
    · rw [o.tx y hyx] at hy; exact h.ownEnd y hy k v hv hb
  · intro k y z hyz hy; rw [hpc] at hy; rw [hpc]
    by_cases hyx : y = x
    · rw [if_pos hyx, hwp] at hy; cases hy
    · rw [if_neg hyx] at hy
      by_cases hzx : z = x
      · rw [if_pos hzx]; exact ⟨hrp k, hwp k⟩
      · rw [if_neg hzx]; exact h.lk k y z hyz hy
  · intro y; rw [hpc]; split_ifs with hyx
    · subst hyx; exact hds
    · by_cases hy0 : s.pc y = .init
      · rw [hy0]; trivial
      · exact o.mo.dsAt o.chain hy0 (h.ds y)
  · intro w k hw hst hb; rw [o.chain]
    by_cases hwx : w = x
    · subst hwx; exact hwe k hw hst hb
    · rw [o.tx w hwx] at hw hst
      exact h.we w k hw hst (fun hb' => hb (o.mo.blocked hb'))
  · intro y; rw [hpc]; split_ifs with hy
    · subst hy; exact hokc
    · by_cases hpre : ∃ e, (s.tx y).state = .Preparing e
      · obtain ⟨e, he⟩ := hpre
        have hy0 : s.pc y ≠ .init := fun e0 => by
          rw [h.initTx y e0] at he; simp [Tx.empty] at he
        exact Mono.okcAt o.chain (by rw [o.tx y hy])
          (fun k hk v hv hok => o.mo.ok hy0 (hbl y hy e he k hk v hv) hok) (h.okc y)
      · have hps := h.pcst y
        cases hq : s.pc y <;> rw [hq] at hps <;> simp only [OkcAt] <;>
          first
          | trivial
          | exact absurd hps hpre
          | (rename_i ks _; cases ks <;> first | trivial | exact absurd hps hpre)
  · rw [o.chain]; exact hcw1
  · rw [o.chain]; exact hcw2
  · intro y hy; rw [hpc] at hy; split_ifs at hy with hyx
    · subst hyx; exact hlv hy
    · rw [o.live y hyx]; exact h.lv y hy

theorem Inv.cwRes {s t : Sys} (h : Inv s) (hr : resolve t = resolve s) :
    (∀ k, ∀ v ∈ s.chain k, resolve t v.end ≠ none → resolve t v.begin ≠ none) ∧
    (∀ k, ∀ v ∈ s.chain k, ∀ b, resolve t v.begin = some b → b.val ≤ lifeEnd t v) ∧
    ∀ k, (s.chain k).Pairwise (Disj t) := by
  have hle : lifeEnd t = lifeEnd s := by funext v; unfold lifeEnd; rw [hr]
  have : Disj t = Disj s := by funext a b; simp only [Disj, hr, hle]
  rw [hr, hle, this]; exact ⟨h.rinv, h.cw1, h.cw2⟩

/-! ## Steps that change the memory of one transaction -/

theorem Inv.begin {s : Sys} {x next : U64} (h : Inv s) (hx : s.pc x = .init)
    (htu : TU (beginTx s x next)) : Inv (beginTx s x next) := by
  have hnm : ∀ k, ∀ v ∈ s.chain k, ¬ mentions v x := fun k v hv hm => (h.fo k v hv x hm).2.2.1.1 hx
  have he := h.initTx x hx
  have htx : ∀ y, y ≠ x → (beginTx s x next).tx y = s.tx y := fun y hy => by
    simp [beginTx, Function.update_apply, hy]
  have hxs : ((beginTx s x next).tx x).state = (s.tx x).state := by
    simp [beginTx, he, Tx.empty]
  have mo : Mono s (beginTx s x next) := by
    refine ⟨fun y hy => ?_, fun y e hy => ?_, fun _ _ h => h, fun a c ha => ?_, fun a ha => ?_⟩
    · have : y ≠ x := fun e => hy (e ▸ hx)
      rw [htx y this]
    · have : y ≠ x := fun e => by subst e; rw [he] at hy; simp [Tx.empty] at hy
      rw [htx y this]; exact hy
    · by_cases hax : a = x
      · subst hax; rw [he] at ha; simp [Tx.empty] at ha
      · rw [htx a hax]; exact ha
    · by_cases hax : a = x
      · subst hax; rw [he] at ha; simp [Tx.empty] at ha
      · rw [htx a hax]; exact ha
  have o : One s (beginTx s x next) x .idle :=
    ⟨rfl, rfl, htx, fun y hy => by simp [beginTx, Function.update_apply, hy], mo⟩
  have hr : resolve (beginTx s x next) = resolve s :=
    resolve_eq fun a c => by
      by_cases hax : a = x
      · subst hax; rw [hxs]
      · rw [htx a hax]
  obtain ⟨r1, r2, r3⟩ := h.cwRes hr
  refine h.one o htu (by simp) (fun _ => rfl) (fun _ => rfl)
    (fun k v hv hm => absurd hm (hnm k v hv))
    ⟨fun _ => by simp [beginTx], ?_, ?_⟩ trivial
    (fun _ k v hv hb => absurd (Or.inl hb) (hnm k v hv)) trivial
    (fun k hk => by simp [beginTx] at hk) trivial ?_ (fun _ => by simp [beginTx]) r1 r2 r3
  · intro e he'; simp [beginTx] at he'
  · intro e he'; simp [beginTx] at he'
  · intro w hw e hwe k _ v hv ⟨a, ha, haw, hst⟩
    have hax : a ≠ x := fun e => hnm k v hv (Or.inl (e ▸ ha))
    refine Or.inr (Or.inr (Or.inl ⟨a, ha, haw, ?_⟩))
    rw [htx a hax, htx w hw]; exact hst

theorem Inv.prepareP {s : Sys} {x next : U64} {p : Pc} (h : Inv s) (hx : s.pc x = .idle)
    (hact : (s.tx x).state = .Active)
    (hp : p = .prepared ∨ (p = .waitDeps ∧ (s.tx x).ws = []))
    (htu : TU ({ (s.modTx x fun t => { t with end_ts := some s.clock, state := .Preparing s.clock })
      with clock := next }.setPc x p)) :
    Inv ({ (s.modTx x fun t => { t with end_ts := some s.clock, state := .Preparing s.clock })
      with clock := next }.setPc x p) := by
  generalize ht : ({ (s.modTx x fun t => { t with end_ts := some s.clock, state := .Preparing s.clock })
      with clock := next }.setPc x p) = t at htu ⊢
  have htx : ∀ y, y ≠ x → t.tx y = s.tx y := fun y hy => by
    subst ht; simp [Sys.setPc, Sys.modTx, Function.update_apply, hy]
  have hxx : t.tx x = { s.tx x with end_ts := some s.clock, state := .Preparing s.clock } := by
    subst ht; simp [Sys.setPc, Sys.modTx]
  have hen := (h.b4 x).1 hact
  have mo : Mono s t := by
    refine ⟨fun y _ => ?_, fun y e hy => ?_, fun _ _ h => by subst ht; exact h, fun a c ha => ?_,
      fun a ha => ?_⟩
    · by_cases hyx : y = x
      · subst hyx; rw [hxx]
      · rw [htx y hyx]
    · have : y ≠ x := fun e => by subst e; rw [hen] at hy; cases hy
      rw [htx y this]; exact hy
    · have : a ≠ x := fun e => by subst e; rw [hact] at ha; cases ha
      rw [htx a this]; exact ha
    · have : a ≠ x := fun e => by subst e; rw [hact] at ha; rcases ha with ha | ha <;> cases ha
      rw [htx a this]; exact ha
  have o : One s t x p := ⟨by subst ht; rfl, by subst ht; rfl, htx, fun _ _ => by subst ht; rfl, mo⟩
  have hr : resolve t = resolve s :=
    resolve_eq fun a c => by
      by_cases hax : a = x
      · subst hax; rw [hxx, hact]; simp
      · rw [htx a hax]
  obtain ⟨r1, r2, r3⟩ := h.cwRes hr
  have hxn : neutral (s.pc x) := by rw [hx]; simp [neutral]
  have hpn : neutral p := by rcases hp with rfl | ⟨rfl, _⟩ <;> simp [neutral]
  refine h.one o htu hpn.1 (by rcases hp with rfl | ⟨rfl, _⟩ <;> intro _ <;> rfl)
    (by rcases hp with rfl | ⟨rfl, _⟩ <;> intro _ <;> rfl) ?_ ?_ ?_ ?_
    (by rcases hp with rfl | ⟨rfl, _⟩ <;> trivial) ?_ ?_ ?_ ?_ r1 r2 r3
  · intro k v hv hm
    obtain ⟨h1, h2, _⟩ := h.fo k v hv x hm
    refine ⟨by (subst ht; simp only [Sys.setPc, Sys.modTx]); exact h1, by rw [hxx]; exact h2, hpn, ?_⟩
    rcases hp with rfl | ⟨rfl, _⟩ <;> trivial
  · rw [hxx]; refine ⟨fun e => ?_, fun e he => ?_, fun e he => ?_⟩
    · simp at e
    · simp at he; subst he; rfl
    · simp at he
  · rw [hxx]; rcases hp with rfl | ⟨rfl, _⟩ <;> exact ⟨s.clock, rfl⟩
  · rw [hxx]; intro e; cases e
  · intro k hk _ hb
    rw [hxx] at hk
    exact h.we x k hk (Or.inl hact) (fun hb' => hb (mo.blocked hb'))
  · rcases hp with rfl | ⟨rfl, hw⟩
    · trivial
    · intro k hk; rw [hxx, hw] at hk; cases hk
  · intro w hw e hwe k _ v hv ⟨a, ha, haw, hst⟩
    refine Or.inr (Or.inr (Or.inl ⟨a, ha, haw, ?_⟩))
    by_cases hax : a = x
    · subst hax
      have hew := (h.b4 w).2.1 e hwe
      refine Or.inr (Or.inr (Or.inr ⟨s.clock, e, by rw [hxx], by rw [htx w hw]; exact hew, ?_⟩))
      exact (h.tu.endLt w e hew).2
    · rw [htx a hax, htx w hw]; exact hst
  · intro _; (subst ht; simp only [Sys.setPc, Sys.modTx]); exact h.lv x hxn

theorem Inv.setSt {s : Sys} {x : U64} {p : Pc} {st : TxState} (h : Inv s)
    (hst : st = .Aborted ∨ st = .Terminated) (hnc : ∀ c, (s.tx x).state ≠ .Committed c)
    (hp0 : p ≠ .init) (hrp : ∀ k, readerAt k p = false) (hwp : ∀ k, writerAt k p = false)
    (hfo : ∀ k, ∀ v ∈ s.chain k, mentions v x → neutral p ∧ keyPend p k) (hpcst : PcSt p st)
    (hds : DsAt ((s.modTx x fun t => { t with state := st }).setPc x p) x p)
    (hokc : OkcAt ((s.modTx x fun t => { t with state := st }).setPc x p) x p)
    (hlv : neutral p → s.live x = true)
    (htu : TU ((s.modTx x fun t => { t with state := st }).setPc x p)) :
    Inv ((s.modTx x fun t => { t with state := st }).setPc x p) := by
  generalize ht : ((s.modTx x fun t => { t with state := st }).setPc x p) = t at htu hds hokc ⊢
  have htx : ∀ y, y ≠ x → t.tx y = s.tx y := fun y hy => by
    subst ht; simp [Sys.setPc, Sys.modTx, hy]
  have hxx : t.tx x = { s.tx x with state := st } := by subst ht; simp [Sys.setPc, Sys.modTx]
  have hlive : t.live = s.live := by subst ht; rfl
  have hab : (t.tx x).state = .Aborted ∨ (t.tx x).state = .Terminated := by rw [hxx]; exact hst
  have mo : Mono s t := by
    refine ⟨fun y _ => ?_, fun y e hy => ?_, fun _ _ h => by subst ht; exact h, fun a c ha => ?_,
      fun a ha => ?_⟩
    · by_cases hyx : y = x
      · subst hyx; rw [hxx]
      · rw [htx y hyx]
    · by_cases hyx : y = x
      · subst hyx; rw [hxx]; exact hy
      · rw [htx y hyx]; exact hy
    · have : a ≠ x := fun e => by subst e; exact hnc c ha
      rw [htx a this]; exact ha
    · by_cases hax : a = x
      · subst hax; exact hab
      · rw [htx a hax]; exact ha
  have o : One s t x p := ⟨by subst ht; rfl, by subst ht; rfl, htx, fun _ _ => by rw [hlive], mo⟩
  have hr : resolve t = resolve s :=
    resolve_eq fun a c => by
      by_cases hax : a = x
      · subst hax; rw [hxx]; constructor
        · intro e; rcases hst with rfl | rfl <;> cases e
        · intro e; exact absurd e (hnc c)
      · rw [htx a hax]
  obtain ⟨r1, r2, r3⟩ := h.cwRes hr
  have hnA : (t.tx x).state ≠ .Active := by rcases hab with e | e <;> rw [e] <;> simp
  have hnP : ∀ e, (t.tx x).state ≠ .Preparing e := by
    intro e; rcases hab with e' | e' <;> rw [e'] <;> simp
  have hnC : ∀ e, (t.tx x).state ≠ .Committed e := by
    intro e; rcases hab with e' | e' <;> rw [e'] <;> simp
  refine h.one o htu hp0 hrp hwp ?_
    ⟨fun e => absurd e hnA, fun e e' => absurd e' (hnP e), fun e e' => absurd e' (hnC e)⟩
    (by rw [hxx]; exact hpcst) (fun e => absurd e hnA) hds ?_ hokc ?_
    (fun hn => by rw [hlive]; exact hlv hn) r1 r2 r3
  · intro k v hv hm
    obtain ⟨h1, h2, _⟩ := h.fo k v hv x hm
    exact ⟨by rw [hlive]; exact h1, by rw [hxx]; exact h2, hfo k v hv hm⟩
  · intro _ _ hs
    rcases hs with e | ⟨e, he⟩
    · exact absurd e hnA
    · exact absurd he (hnP e)
  · intro w hw e hwe k _ v hv ⟨a, ha, haw, hst'⟩
    refine Or.inr (Or.inr (Or.inl ⟨a, ha, haw, ?_⟩))
    by_cases hax : a = x
    · subst hax; rcases hab with e' | e'
      · exact Or.inr (Or.inl e')
      · exact Or.inr (Or.inr (Or.inl e'))
    · rw [htx a hax, htx w hw]; exact hst'

theorem Inv.rollbackP {s : Sys} {x : U64} (h : Inv s)
    (hx : s.pc x = .idle ∨ s.pc x = .waitDeps) (hnc : ∀ c, (s.tx x).state ≠ .Committed c)
    (htu : TU ((s.modTx x fun t => { t with state := .Aborted }).setPc x (.rbChain (s.tx x).ws))) :
    Inv ((s.modTx x fun t => { t with state := .Aborted }).setPc x (.rbChain (s.tx x).ws)) := by
  have hxn : neutral (s.pc x) := by rcases hx with e | e <;> rw [e] <;> simp [neutral]
  refine h.setSt (Or.inl rfl) hnc (by simp) (fun _ => rfl) (fun _ => rfl) ?_ rfl trivial trivial
    (fun _ => h.lv x hxn) htu
  intro k v hv hm
  exact ⟨by simp [neutral], (h.fo k v hv x hm).2.1⟩

theorem Inv.unmentioned {s : Sys} {x : U64} (h : Inv s) (hx : ¬ neutral (s.pc x)) :
    ∀ k, ∀ v ∈ s.chain k, ¬ mentions v x := fun k v hv hm => hx (h.fo k v hv x hm).2.2.1

theorem Inv.terminate {s : Sys} {x : U64} (h : Inv s) (hx : s.pc x = .terminate)
    (htu : TU ((s.modTx x fun t => { t with state := .Terminated }).setPc x .finishing)) :
    Inv ((s.modTx x fun t => { t with state := .Terminated }).setPc x .finishing) := by
  have hnm := h.unmentioned (x := x) (by rw [hx]; simp [neutral])
  have hst : (s.tx x).state = .Aborted := by have := h.pcst x; rw [hx] at this; exact this
  refine h.setSt (Or.inr rfl) (fun c e => by rw [hst] at e; cases e) (by simp) (fun _ => rfl)
    (fun _ => rfl) (fun k v hv hm => absurd hm (hnm k v hv)) trivial trivial trivial
    (fun hn => absurd rfl hn.2.2.1) htu

theorem Inv.finishing {s : Sys} {x : U64} (h : Inv s) (hx : s.pc x = .finishing)
    (htu : TU (removeTx s x)) : Inv (removeTx s x) := by
  have hnm := h.unmentioned (x := x) (by rw [hx]; simp [neutral])
  have htx : (removeTx s x).tx = s.tx := rfl
  have mo : Mono s (removeTx s x) :=
    ⟨fun _ _ => rfl, fun _ _ h => h, fun _ _ h => h, fun _ _ h => h, fun _ h => h⟩
  have o : One s (removeTx s x) x .gone :=
    ⟨rfl, rfl, fun _ _ => rfl, fun y hy => by simp [removeTx, Function.update_apply, hy], mo⟩
  obtain ⟨r1, r2, r3⟩ := h.cwRes (resolve_congr htx)
  refine h.one o htu (by simp) (fun _ => rfl) (fun _ => rfl)
    (fun k v hv hm => absurd hm (hnm k v hv)) (h.b4 x) trivial
    (fun _ k v hv hb => absurd (Or.inl hb) (hnm k v hv)) trivial ?_ trivial ?_
    (fun hn => absurd rfl hn.2.2.2) r1 r2 r3
  · intro k hk hs hb
    obtain ⟨v, hv, hm⟩ := h.we x k hk hs (fun hb' => hb hb')
    exact absurd hm (hnm k v hv)
  · intro w _ _ _ _ _ v _ hb
    exact Or.inr (Or.inr (Or.inl hb))

/-! ## Commit -/

/-- When `x` waits with each dependency committed, a writer `w` that prepared
before `x` is blocked: the conflict check of `x` passed each version of `w`. -/
theorem commit_blocked {s : Sys} {x w e ew : U64} (h : Inv s) (hx : s.pc x = .waitDeps)
    (hxe : (s.tx x).state = .Preparing e)
    (hdeps : ∀ a, s.deps x a = true → ∃ c, (s.tx a).state = .Committed c)
    {k : Nat} (hkx : k ∈ (s.tx x).ws)
    (hwx : w ≠ x) (hwe : (s.tx w).state = .Preparing ew) (hlt : ew.val < e.val)
    (hkw : k ∈ (s.tx w).ws) : blocked s w := by
  by_contra hb
  obtain ⟨u, hu, hmu⟩ := h.we w k hkw (Or.inr ⟨ew, hwe⟩) hb
  have hokx : OkcAt s x .waitDeps := hx ▸ h.okc x
  have hxE := (h.b4 x).2.1 e hxe
  have hwE := (h.b4 w).2.1 ew hwe
  have hbx := (h.tu.endLt x e hxE).1
  have hbw := (h.tu.endLt w ew hwE).1
  -- the begin field of a version that `w` deleted
  have hdel : ∀ a, u.end = some (.tx w) → u.begin = some (.tx a) → a ≠ w →
      ∀ ea, (s.tx a).state = .Preparing ea → e.val < ea.val → False := by
    intro a hue hub haw ea hae hlt'
    rcases h.vinv k u hu w hue with h1 | ⟨t1, h1, _⟩ | ⟨b, eb, h1, _, h3, h4, h5⟩
    · rw [hub] at h1; simp at h1; exact haw h1
    · rw [hub] at h1; simp at h1
    · rw [hub] at h1; simp at h1; subst h1
      rw [(h.b4 a).2.1 ea hae] at h4; simp at h4; subst h4; omega
  have hdelAb : ∀ a, u.end = some (.tx w) → u.begin = some (.tx a) → a ≠ w →
      ((s.tx a).state = .Aborted ∨ (s.tx a).state = .Terminated) → False := by
    intro a hue hub haw hab
    rcases h.vinv k u hu w hue with h1 | ⟨t1, h1, _⟩ | ⟨b, eb, h1, _, h3, h4, h5⟩
    · rw [hub] at h1; simp at h1; exact haw h1
    · rw [hub] at h1; simp at h1
    · rw [hub] at h1; simp at h1; subst h1
      rcases h3 with h3 | ⟨c, hc⟩
      · exact hb ⟨a, h3, hab⟩
      · rcases hab with hab | hab <;> rw [hab] at hc <;> cases hc
  have hdelAc : ∀ a, u.end = some (.tx w) → u.begin = some (.tx a) → a ≠ w →
      (s.tx a).state = .Active → False := by
    intro a hue hub haw hac
    rcases h.vinv k u hu w hue with h1 | ⟨t1, h1, _⟩ | ⟨b, eb, h1, _, h3, h4, h5⟩
    · rw [hub] at h1; simp at h1; exact haw h1
    · rw [hub] at h1; simp at h1
    · rw [hub] at h1; simp at h1; subst h1
      rw [(h.b4 a).1 hac] at h4; cases h4
  rcases hokx k hkx (by simp) u hu with hm | hee | hbl | hbx'
  · rcases hmu with hmw | hmw <;> rcases hm with hmx | hmx
    · rw [hmw] at hmx; simp at hmx; exact hwx hmx
    · rcases h.vinv k u hu x hmx with h1 | ⟨t1, h1, _⟩ | ⟨a, ea, h1, _, h3, _, _⟩
      · rw [hmw] at h1; simp at h1; exact hwx h1
      · rw [hmw] at h1; simp at h1
      · rw [hmw] at h1; simp at h1; subst h1
        rcases h3 with h3 | ⟨c, hc⟩
        · obtain ⟨c, hc⟩ := hdeps _ h3; rw [hwe] at hc; cases hc
        · rw [hwe] at hc; cases hc
    · rcases h.vinv k u hu w hmw with h1 | ⟨t1, h1, _⟩ | ⟨a, ea, h1, _, h3, h4, h5⟩
      · rw [hmx] at h1; simp at h1; exact hwx h1.symm
      · rw [hmx] at h1; simp at h1
      · rw [hmx] at h1; simp at h1; subst h1
        rw [hxE] at h4; simp at h4; subst h4
        omega
    · rw [hmw] at hmx; simp at hmx; exact hwx hmx
  · rcases hee with ⟨c, hc, _⟩ | ⟨d, ed, hd, hd2, hd3, hd4⟩
    · rcases hmu with hmw | hmw
      · have := h.rinv k u hu (by rw [hc]; simp [resolve])
        rw [hmw] at this; simp [resolve, hwe] at this
      · rw [hc] at hmw; simp at hmw
    · have hdc : ∃ c, (s.tx d).state = .Committed c := by
        rcases hd2 with h2 | h2
        · exact hdeps d h2
        · exact h2
      obtain ⟨c, hc⟩ := hdc
      rcases hmu with hmw | hmw
      · have := h.rinv k u hu (by rw [hd]; simp [resolve, hc])
        rw [hmw] at this; simp [resolve, hwe] at this
      · rw [hd] at hmw; simp at hmw; subst hmw; rw [hwe] at hc; cases hc
  · obtain ⟨a, ha, hax, hst⟩ := hbl
    have hwb : ∀ ea ex, (s.tx a).state = .Preparing ea → (s.tx x).end_ts = some ex →
        ex.val < ea.val → e.val < ea.val := by
      intro ea ex _ h2 h3; rw [hxE] at h2; simp at h2; subst h2; exact h3
    rcases hmu with hmw | hmw
    · rw [hmw] at ha; simp at ha; subst ha
      rcases hst with h1 | h1 | h1 | ⟨ea, ex, h1, h2, h3⟩
      · rw [hwe] at h1; cases h1
      · rw [hwe] at h1; cases h1
      · rw [hwe] at h1; cases h1
      · have := hwb ea ex h1 h2 h3
        rw [hwe] at h1; simp at h1; subst h1; omega
    · by_cases haw : a = w
      · subst haw
        rcases hst with h1 | h1 | h1 | ⟨ea, ex, h1, h2, h3⟩
        · rw [hwe] at h1; cases h1
        · rw [hwe] at h1; cases h1
        · rw [hwe] at h1; cases h1
        · have := hwb ea ex h1 h2 h3
          rw [hwe] at h1; simp at h1; subst h1; omega
      · rcases hst with h1 | h1 | h1 | ⟨ea, ex, h1, h2, h3⟩
        · exact hdelAc a hmw ha haw h1
        · exact hdelAb a hmw ha haw (Or.inl h1)
        · exact hdelAb a hmw ha haw (Or.inr h1)
        · exact hdel a hmw ha haw ea h1 (hwb ea ex h1 h2 h3)
  · obtain ⟨d, hd, hab⟩ := hbx'
    obtain ⟨c, hc⟩ := hdeps d hd
    rcases hab with hab | hab <;> rw [hab] at hc <;> cases hc

theorem u64_le_max (e : U64) : e.val ≤ U64.max := by
  have := e.hBounds; simp [U64.max, U64.numBits] at this ⊢; omega

theorem Inv.commitP {s : Sys} {x e : U64} (h : Inv s) (hx : s.pc x = .waitDeps)
    (hxe : (s.tx x).state = .Preparing e)
    (hdeps : ∀ a, s.deps x a = true → ∃ c, (s.tx a).state = .Committed c)
    (htu : TU ((s.modTx x fun t => { t with state := .Committed e }).setPc x
      (.rewrite (s.tx x).ws))) :
    Inv ((s.modTx x fun t => { t with state := .Committed e }).setPc x (.rewrite (s.tx x).ws)) := by
  generalize hp : (Pc.rewrite (s.tx x).ws) = p at htu ⊢
  generalize ht : ((s.modTx x fun t => { t with state := .Committed e }).setPc x p) = t at htu ⊢
  have htx : ∀ y, y ≠ x → t.tx y = s.tx y := fun y hy => by
    subst ht; simp [Sys.setPc, Sys.modTx, hy]
  have hxx : t.tx x = { s.tx x with state := .Committed e } := by
    subst ht; simp [Sys.setPc, Sys.modTx]
  have hlive : t.live = s.live := by subst ht; rfl
  have hxE := (h.b4 x).2.1 e hxe
  have hbx := (h.tu.endLt x e hxE).1
  have hxn : neutral (s.pc x) := by rw [hx]; simp [neutral]
  have mo : Mono s t := by
    refine ⟨fun y _ => ?_, fun y e' hy => ?_, fun _ _ h => by subst ht; exact h, fun a c ha => ?_,
      fun a ha => ?_⟩
    · by_cases hyx : y = x
      · subst hyx; rw [hxx]
      · rw [htx y hyx]
    · by_cases hyx : y = x
      · subst hyx; rw [hxx]; exact hy
      · rw [htx y hyx]; exact hy
    · have : a ≠ x := fun h' => by subst h'; rw [hxe] at ha; cases ha
      rw [htx a this]; exact ha
    · have : a ≠ x := fun h' => by subst h'; rw [hxe] at ha; rcases ha with ha | ha <;> cases ha
      rw [htx a this]; exact ha
  have o : One s t x p := ⟨by subst ht; rfl, by subst ht; rfl, htx, fun _ _ => by rw [hlive], mo⟩
  have hc : t.chain = s.chain := o.chain
  -- how the resolution of a field changes
  have rT : ∀ f, f ≠ some (.tx x) → resolve t f = resolve s f := by
    intro f hf
    rcases f with _ | ⟨c⟩ | ⟨a⟩
    · rfl
    · rfl
    · have : a ≠ x := fun h' => hf (by rw [h'])
      simp only [resolve, htx a this]
  have rX : resolve t (some (.tx x)) = some e := by simp [resolve, hxx]
  have rSX : resolve s (some (.tx x)) = none := by simp [resolve, hxe]
  have leT : ∀ v : Ver, v.end ≠ some (.tx x) → lifeEnd t v = lifeEnd s v := by
    intro v hv; unfold lifeEnd; rw [rT _ hv]
  have leX : ∀ v : Ver, v.end = some (.tx x) → lifeEnd t v = e.val ∧ lifeEnd s v = U64.max := by
    intro v hv; unfold lifeEnd; rw [hv, rX, rSX]; exact ⟨rfl, rfl⟩
  -- a version that `x` created and did not delete has no resolved end
  have bEnd : ∀ k, ∀ v ∈ s.chain k, v.begin = some (.tx x) → v.end ≠ some (.tx x) →
      lifeEnd t v = U64.max := by
    intro k v hv hb he
    have h1 : resolve s v.end = none := by
      by_contra hn; have := h.rinv k v hv hn; rw [hb, rSX] at this; exact this rfl
    unfold lifeEnd; rw [rT _ he, h1]
  -- a version that `x` deleted began before `x` began
  have dBeg : ∀ k, ∀ v ∈ s.chain k, v.end = some (.tx x) → ∀ b, resolve s v.begin = some b →
      b.val < e.val := by
    intro k v hv he b hb
    rcases h.vinv k v hv x he with h1 | ⟨c, h1, h2⟩ | ⟨a, ea, h1, _, h3, h4, h5⟩
    · rw [h1, rSX] at hb; cases hb
    · rw [h1] at hb; simp only [resolve, Option.some_inj] at hb; subst hb; omega
    · have hac : ∃ c, (s.tx a).state = .Committed c := by
        rcases h3 with h3 | h3
        · exact hdeps a h3
        · exact h3
      obtain ⟨c, hcm⟩ := hac
      rw [(h.b4 a).2.2 c hcm, Option.some_inj] at h4; subst h4
      rw [h1] at hb; simp only [resolve, hcm, Option.some_inj] at hb; subst hb; omega
  have bvRes : ∀ k, ∀ v ∈ s.chain k, v.end = some (.tx x) → resolve t v.begin ≠ none := by
    intro k v hv he
    rcases h.vinv k v hv x he with h1 | ⟨c, h1, _⟩ | ⟨a, ea, h1, _, h3, _, _⟩
    · rw [h1, rX]; simp
    · rw [h1]; simp [resolve]
    · have hac : ∃ c, (s.tx a).state = .Committed c := by
        rcases h3 with h3 | h3
        · exact hdeps a h3
        · exact h3
      obtain ⟨c, hcm⟩ := hac
      rw [mo.resSome (show resolve s v.begin = some c by rw [h1]; simp [resolve, hcm])]; simp
  have hwrx : ∀ k, ∀ v ∈ s.chain k, mentions v x → k ∈ (s.tx x).ws :=
    fun k v hv hm => (h.fo k v hv x hm).2.1
  -- a version that `x` created and did not delete does not overlap a version that `x` passed
  have bSide : ∀ k, ∀ vi ∈ s.chain k, vi.begin = some (.tx x) → vi.end ≠ some (.tx x) →
      ∀ vj ∈ s.chain k, ¬ (vj.begin = some (.tx x) ∧ vj.end ≠ some (.tx x)) →
      ∀ bj, resolve t vj.begin = some bj → lifeEnd t vj ≤ e.val := by
    intro k vi hvi hbi _ vj hvj hnb bj hbj
    have hokx : OkcAt s x .waitDeps := hx ▸ h.okc x
    rcases hokx k (hwrx k vi hvi (Or.inl hbi)) (by simp) vj hvj with hm | hee | hbl | hbx'
    · rcases hm with hm | hm
      · have : vj.end = some (.tx x) := by by_contra hne; exact hnb ⟨hm, hne⟩
        rw [(leX vj this).1]
      · rw [(leX vj hm).1]
    · rcases hee with ⟨c, hc', hlt⟩ | ⟨d, ed, hd, hd2, hd3, hd4⟩
      · rw [leT vj (by rw [hc']; simp)]; unfold lifeEnd; rw [hc']; simp only [resolve]; omega
      · have hdc : ∃ c, (s.tx d).state = .Committed c := by
          rcases hd2 with h2 | h2
          · exact hdeps d h2
          · exact h2
        obtain ⟨c, hcm⟩ := hdc
        have hdx : d ≠ x := fun h' => by subst h'; rw [hxe] at hcm; cases hcm
        rw [(h.b4 d).2.2 c hcm, Option.some_inj] at hd3; subst hd3
        rw [leT vj (by rw [hd]; simpa using hdx)]; unfold lifeEnd; rw [hd]
        simp only [resolve, hcm]; omega
    · obtain ⟨a, ha, hax, hst⟩ := hbl
      have hnc : ∀ c, (s.tx a).state ≠ .Committed c := by
        intro c hcm
        rcases hst with h1 | h1 | h1 | ⟨ea, _, h1, _, _⟩ <;> rw [hcm] at h1 <;> cases h1
      rw [ha, rT _ (by simpa using hax)] at hbj
      revert hbj; simp only [resolve]
      intro hbj; cases hbj
    · obtain ⟨d, hd, hab⟩ := hbx'
      obtain ⟨c, hcm⟩ := hdeps d hd
      rcases hab with hab | hab <;> rw [hab] at hcm <;> cases hcm
  -- a version that is not of that kind keeps its begin and loses part of its lifetime
  have shrink : ∀ k, ∀ v ∈ s.chain k, ¬ (v.begin = some (.tx x) ∧ v.end ≠ some (.tx x)) →
      ∀ b, resolve t v.begin = some b → b.val < lifeEnd t v →
      resolve s v.begin = some b ∧ lifeEnd t v ≤ lifeEnd s v := by
    intro k v _ hnb b hb hlt
    by_cases hbx' : v.begin = some (.tx x)
    · have he : v.end = some (.tx x) := by by_contra hne; exact hnb ⟨hbx', hne⟩
      rw [hbx', rX, Option.some_inj] at hb; subst hb
      rw [(leX v he).1] at hlt; omega
    · rw [rT _ hbx'] at hb
      refine ⟨hb, ?_⟩
      by_cases he : v.end = some (.tx x)
      · rw [(leX v he).1, (leX v he).2]; exact u64_le_max e
      · rw [leT v he]
  subst hp
  refine h.one o htu ?_ ?_ ?_ ?_ ?_ ?_ ?_ ?_ ?_ ?_ ?_ ?_ ?_ ?_ ?_
  · simp
  · intro _; rfl
  · intro _; rfl
  · intro k v hv hm
    obtain ⟨h1, h2, _⟩ := h.fo k v hv x hm
    exact ⟨by rw [hlive]; exact h1, by rw [hxx]; exact h2, by simp [neutral], h2⟩
  · rw [hxx]; refine ⟨fun h' => ?_, fun _ h' => ?_, fun e' h' => ?_⟩
    · simp at h'
    · simp at h'
    · simp at h'; subst h'; exact hxE
  · rw [hxx]; exact ⟨e, rfl⟩
  · rw [hxx]; intro h'; simp at h'
  · trivial
  · rw [hxx]; intro _ _ h'; rcases h' with h' | ⟨_, h'⟩ <;> simp at h'
  · trivial
  · intro w hw ew hwe k hk v hv ⟨a, ha, haw, hst⟩
    by_cases hax : a = x
    · subst hax
      rcases hst with h1 | h1 | h1 | ⟨ea, ew', h1, h2, h3⟩
      · rw [hxe] at h1; cases h1
      · rw [hxe] at h1; cases h1
      · rw [hxe] at h1; cases h1
      · rw [hxe] at h1; simp at h1; subst h1
        rw [(h.b4 w).2.1 ew hwe, Option.some_inj] at h2; subst h2
        exact Or.inr (Or.inr (Or.inr (mo.blocked (commit_blocked h hx hxe hdeps
          (hwrx k v hv (Or.inl ha)) hw hwe h3 hk))))
    · refine Or.inr (Or.inr (Or.inl ⟨a, ha, haw, ?_⟩))
      rw [htx a hax, htx w hw]; exact hst
  · intro hn; rw [hlive]; exact h.lv x hxn
  · intro k v hv hn
    by_cases he : v.end = some (.tx x)
    · exact bvRes k v hv he
    · rw [rT _ he] at hn
      obtain ⟨c, hcb⟩ := Option.ne_none_iff_exists'.1 (h.rinv k v hv hn)
      rw [mo.resSome hcb]; simp
  · intro k v hv b hb
    by_cases hbx' : v.begin = some (.tx x)
    · rw [hbx', rX, Option.some_inj] at hb; subst hb
      by_cases he : v.end = some (.tx x)
      · rw [(leX v he).1]
      · rw [bEnd k v hv hbx' he]; exact u64_le_max _
    · rw [rT _ hbx'] at hb
      by_cases he : v.end = some (.tx x)
      · rw [(leX v he).1]; exact le_of_lt (dBeg k v hv he b hb)
      · rw [leT v he]; exact h.cw1 k v hv b hb
  · intro k; refine ((h.cw2 k).and (h.uniq k)).imp_of_mem ?_
    intro a b ha hb ⟨hd, hu⟩ bi bj h1 h2 h3 h4
    by_cases hBa : a.begin = some (.tx x) ∧ a.end ≠ some (.tx x)
    · by_cases hBb : b.begin = some (.tx x) ∧ b.end ≠ some (.tx x)
      · rcases hu x hBa.1 hBb.1 ⟨by rw [hxe]; simp, by rw [hxe]; simp⟩ with h' | h'
        · exact absurd h' hBa.2
        · exact absurd h' hBb.2
      · right; rw [hBa.1, rX, Option.some_inj] at h1; subst h1
        exact bSide k a ha hBa.1 hBa.2 b hb hBb bj h2
    · by_cases hBb : b.begin = some (.tx x) ∧ b.end ≠ some (.tx x)
      · left; rw [hBb.1, rX, Option.some_inj] at h2; subst h2
        exact bSide k b hb hBb.1 hBb.2 a ha hBa bi h1
      · obtain ⟨s1, l1⟩ := shrink k a ha hBa bi h1 h3
        obtain ⟨s2, l2⟩ := shrink k b hb hBb bj h2 h4
        rcases hd bi bj s1 s2 (by omega) (by omega) with h' | h'
        · left; omega
        · right; omega

/-! ## Steps that change the chain -/

theorem rwF_tx {x e d : U64} {f : Option Mvcc.Field} (h : rwF x e f = some (.tx d)) :
    f = some (.tx d) ∧ d ≠ x := by
  rcases f with _ | ⟨c⟩ | ⟨y⟩
  · cases h
  · cases h
  · simp only [rwF] at h; split_ifs at h with hy
    · cases h
    · cases h; exact ⟨rfl, hy⟩

theorem rwF_tx' {x e d : U64} {f : Option Mvcc.Field} (h : f = some (.tx d)) (hd : d ≠ x) :
    rwF x e f = some (.tx d) := by
  subst h; simp [rwF, hd]

theorem rwF_ne {x e : U64} {f : Option Mvcc.Field} (h : f ≠ some (.tx x)) : rwF x e f = f := by
  rcases f with _ | ⟨c⟩ | ⟨y⟩
  · rfl
  · rfl
  · have hy : y ≠ x := fun hy => h (by rw [hy])
    simp only [rwF, hy, if_false]

theorem rwF_none {x e : U64} {f : Option Mvcc.Field} : rwF x e f = none ↔ f = none := by
  rcases f with _ | ⟨c⟩ | ⟨y⟩
  · simp [rwF]
  · simp [rwF]
  · simp only [rwF]; split_ifs <;> simp

theorem res_rwF {s : Sys} {x e : U64} (hst : (s.tx x).state = .Committed e)
    (f : Option Mvcc.Field) : resolve s (rwF x e f) = resolve s f := by
  rcases f with _ | ⟨c⟩ | ⟨y⟩
  · rfl
  · rfl
  · by_cases hy : y = x
    · subst hy; simp [rwF, resolve, hst]
    · simp [rwF, hy]

theorem mem_rwC {x e : U64} {c : List Ver} {v' : Ver} (h : v' ∈ rwC x e c) :
    ∃ v ∈ c, v' = ⟨v.id, rwF x e v.begin, rwF x e v.end⟩ := by
  unfold rwC at h; obtain ⟨v, hv, rfl⟩ := List.mem_map.1 h; exact ⟨v, hv, rfl⟩

theorem Inv.rewrite {s : Sys} {x e : U64} {k0 : Nat} {ks : List Nat} (h : Inv s)
    (hx : s.pc x = .rewrite (k0 :: ks))
    (hst : (s.tx x).state = .Committed e) (hl : lockFree s k0)
    (htu : TU ({ s with chain := Function.update s.chain k0 (rwC x e (s.chain k0)) }.setPc x
      (.rewrite ks))) :
    Inv ({ s with chain := Function.update s.chain k0 (rwC x e (s.chain k0)) }.setPc x
      (.rewrite ks)) := by
  generalize ht : ({ s with chain := Function.update s.chain k0 (rwC x e (s.chain k0)) }.setPc x
      (.rewrite ks)) = t at htu ⊢
  have htx : t.tx = s.tx := by subst ht; rfl
  have hlive : t.live = s.live := by subst ht; rfl
  have hdeps : t.deps = s.deps := by subst ht; rfl
  have hc0 : t.chain k0 = rwC x e (s.chain k0) := by subst ht; simp [Sys.setPc]
  have hck : ∀ k, k ≠ k0 → t.chain k = s.chain k := fun k hk => by
    subst ht; simp [Sys.setPc, Function.update_apply, hk]
  have hpc : ∀ y, t.pc y = if y = x then .rewrite ks else s.pc y := by
    intro y; subst ht; simp [Sys.setPc, Function.update_apply]
  have hres : resolve t = resolve s := resolve_congr htx
  have hleT : lifeEnd t = lifeEnd s := lifeEnd_congr htx
  have hBV : BeginVis t = BeginVis s := by subst ht; rfl
  have hUq : Uq t = Uq s := by subst ht; rfl
  have hDisj : Disj t = Disj s := by subst ht; rfl
  have hOK : OK t = OK s := by subst ht; rfl
  have hle : ∀ v : Ver, lifeEnd t ⟨v.id, rwF x e v.begin, rwF x e v.end⟩ = lifeEnd s v := by
    intro v; unfold lifeEnd; rw [hres]; simp only; rw [res_rwF hst]
  have hxE := (h.b4 x).2.2 e hst
  have hmen : ∀ v : Ver, ∀ d, mentions ⟨v.id, rwF x e v.begin, rwF x e v.end⟩ d →
      d ≠ x ∧ mentions v d := by
    intro v d hm
    rcases hm with hm | hm
    · obtain ⟨h1, h2⟩ := rwF_tx hm; exact ⟨h2, Or.inl h1⟩
    · obtain ⟨h1, h2⟩ := rwF_tx hm; exact ⟨h2, Or.inr h1⟩
  have hmen' : ∀ v : Ver, ∀ d, d ≠ x → mentions v d →
      mentions ⟨v.id, rwF x e v.begin, rwF x e v.end⟩ d := by
    intro v d hd hm
    rcases hm with hm | hm
    · exact Or.inl (rwF_tx' hm hd)
    · exact Or.inr (rwF_tx' hm hd)
  have hpcd : ∀ d, d ≠ x → t.pc d = s.pc d := fun d hd => by rw [hpc, if_neg hd]
  have hxk : ∀ k, k ≠ k0 → ∀ v ∈ s.chain k, mentions v x → k ∈ ks := fun k hk v hv hm => by
    have := (h.fo k v hv x hm).2.2.2; rw [hx] at this
    simp only [keyPend, List.mem_cons] at this
    exact this.resolve_left hk
  have okMap : ∀ y, y ≠ x → ∀ v, OK s y v → OK t y ⟨v.id, rwF x e v.begin, rwF x e v.end⟩ := by
    intro y hyx' v hk
    unfold OK EndEarly BeginLater blocked isCommitted
    rw [hdeps, htx]
    rcases hk with hm | (⟨c, hc', hlt⟩ | ⟨d, ed, hd, hd2, hd3, hd4⟩) | hbl | hbk
    · exact Or.inl (hmen' v y hyx' hm)
    · exact Or.inr (Or.inl (Or.inl ⟨c, by simp only; rw [rwF_ne (by rw [hc']; simp), hc'], hlt⟩))
    · by_cases hdx : d = x
      · subst hdx; rw [hxE, Option.some_inj] at hd3; subst hd3
        exact Or.inr (Or.inl (Or.inl ⟨e, by simp only; rw [hd]; simp [rwF], hd4⟩))
      · exact Or.inr (Or.inl (Or.inr ⟨d, ed, rwF_tx' hd hdx, hd2, hd3, hd4⟩))
    · obtain ⟨a, ha, hay, hst'⟩ := hbl
      have hax : a ≠ x := by
        intro hax; subst hax
        rcases hst' with h1 | h1 | h1 | ⟨_, _, h1, _⟩ <;> rw [hst] at h1 <;> cases h1
      exact Or.inr (Or.inr (Or.inl ⟨a, rwF_tx' ha hax, hay, hst'⟩))
    · exact Or.inr (Or.inr (Or.inr hbk))
  have hget : ∀ y, y ≠ x → ∀ (k j : Nat) (v' : Ver), (t.chain k)[j]? = some v' →
      ∃ v, (s.chain k)[j]? = some v ∧ (OK s y v → OK t y v') := by
    intro y hy k j v' hv'
    by_cases hk : k = k0
    · subst hk; rw [hc0] at hv'; unfold rwC at hv'; rw [List.getElem?_map] at hv'
      obtain ⟨v, hv, rfl⟩ := Option.map_eq_some_iff.1 hv'
      exact ⟨v, hv, okMap y hy v⟩
    · rw [hck k hk] at hv'; exact ⟨v', hv', by rw [hOK]; exact id⟩
  have hdone : ∀ y, y ≠ x → ∀ l, Done s y l → Done t y l := by
    intro y hy l hd k hk hn v' hv'
    rw [htx] at hk
    obtain ⟨j, hj⟩ := List.mem_iff_getElem?.1 hv'
    obtain ⟨v, hv, hf⟩ := hget y hy k j v' hj
    exact hf (hd k hk hn v (mem_of_get hv))
  constructor
  · exact htu
  · intro y hy; rw [hpc] at hy
    by_cases hyx : y = x
    · rw [if_pos hyx] at hy; cases hy
    · rw [if_neg hyx] at hy; rw [htx]; exact h.initTx y hy
  · intro k v' hv' d hd
    by_cases hk : k = k0
    · subst hk; rw [hc0] at hv'
      obtain ⟨v, hv, rfl⟩ := mem_rwC hv'
      obtain ⟨hdx, hm⟩ := hmen v d hd
      obtain ⟨h1, h2, h3⟩ := h.fo k v hv d hm
      exact ⟨by rw [hlive]; exact h1, by rw [htx]; exact h2, by rw [hpcd d hdx]; exact h3⟩
    · rw [hck k hk] at hv'
      obtain ⟨h1, h2, h3⟩ := h.fo k v' hv' d hd
      refine ⟨by rw [hlive]; exact h1, by rw [htx]; exact h2, ?_⟩
      by_cases hdx : d = x
      · subst hdx; rw [hpc, if_pos rfl]; exact ⟨by simp [neutral], hxk k hk v' hv' hd⟩
      · rw [hpcd d hdx]; exact h3
  · intro y; rw [htx]; exact h.b4 y
  · intro y; rw [hpc, htx]; split_ifs with hy
    · rw [hy]; exact ⟨e, hst⟩
    · exact h.pcst y
  · intro k v' hv'
    by_cases hk : k = k0
    · subst hk; rw [hc0] at hv'
      obtain ⟨v, hv, rfl⟩ := mem_rwC hv'
      intro h0; exact h.vb k v hv (rwF_none.1 h0)
    · rw [hck k hk] at hv'; exact h.vb k v' hv'
  · intro k v' hv' d hd
    by_cases hk : k = k0
    · subst hk; rw [hc0] at hv'
      obtain ⟨v, hv, rfl⟩ := mem_rwC hv'
      obtain ⟨hd1, hdx⟩ := rwF_tx hd
      have hbv := h.vinv k v hv d hd1
      unfold BeginVis isCommitted at hbv ⊢; rw [hdeps, htx]
      by_cases hbx : v.begin = some (.tx x)
      · rw [hbx]
        rcases hbv with h1 | ⟨c, h1, _⟩ | ⟨a, ea, h1, _, _, h4, h5⟩
        · rw [hbx] at h1; simp at h1; exact absurd h1.symm hdx
        · rw [hbx] at h1; simp at h1
        · rw [hbx] at h1; simp at h1; subst h1
          rw [hxE, Option.some_inj] at h4; subst h4
          exact Or.inr (Or.inl ⟨e, by simp [rwF], h5⟩)
      · simp only; rw [rwF_ne hbx]; exact hbv
    · rw [hck k hk] at hv'; rw [hBV]; exact h.vinv k v' hv' d hd
  · intro k v' hv'
    by_cases hk : k = k0
    · subst hk; rw [hc0] at hv'
      obtain ⟨v, hv, rfl⟩ := mem_rwC hv'
      rw [hres]; try simp only
      rw [res_rwF hst, res_rwF hst]; exact h.rinv k v hv
    · rw [hck k hk] at hv'; rw [hres]; exact h.rinv k v' hv'
  · intro k
    by_cases hk : k = k0
    · subst hk; rw [hc0]; unfold rwC; rw [List.pairwise_map]
      refine (h.uniq k).imp fun {a b} hu w h1 h2 h3 => ?_
      obtain ⟨h1, hwx⟩ := rwF_tx h1
      obtain ⟨h2, _⟩ := rwF_tx h2
      unfold NotAb at h3; rw [htx] at h3
      rcases hu w h1 h2 h3 with h' | h'
      · exact Or.inl (rwF_tx' h' hwx)
      · exact Or.inr (rwF_tx' h' hwx)
    · rw [hck k hk, hUq]; exact h.uniq k
  · intro y hy k v' hv' hb; rw [htx] at hy
    by_cases hk : k = k0
    · subst hk; rw [hc0] at hv'
      obtain ⟨v, hv, rfl⟩ := mem_rwC hv'
      obtain ⟨hb1, hyx⟩ := rwF_tx hb
      rcases h.ownEnd y hy k v hv hb1 with h' | h'
      · left; simp only; rw [h']; rfl
      · right; exact rwF_tx' h' hyx
    · rw [hck k hk] at hv'; exact h.ownEnd y hy k v' hv' hb
  · intro k y z hyz hy; rw [hpc] at hy; rw [hpc]
    by_cases hyx : y = x
    · rw [if_pos hyx] at hy; cases hy
    · rw [if_neg hyx] at hy
      by_cases hzx : z = x
      · rw [if_pos hzx]; exact ⟨rfl, rfl⟩
      · rw [if_neg hzx]; exact h.lk k y z hyz hy
  · intro y; rw [hpc]; split_ifs with hyx
    · trivial
    · have hd := h.ds y
      have hw := (hl y).2
      cases hq : s.pc y <;> rw [hq] at hd hw <;> try trivial
      case delEnd k i =>
        by_cases hk : k = k0
        · subst hk; simp [writerAt] at hw
        · obtain ⟨v, h1, h2⟩ := hd
          exact ⟨v, by rw [hck k hk]; exact h1, by rw [hBV]; exact h2⟩
      case delDecide k i b =>
        cases b
        · trivial
        · by_cases hk : k = k0
          · subst hk; simp [writerAt] at hw
          · obtain ⟨v, h1, h2, h3⟩ := hd
            exact ⟨v, by rw [hck k hk]; exact h1, by rw [hBV]; exact h2, by rw [htx]; exact h3⟩
  · intro w k hw hs hb; rw [htx] at hw hs
    have hwx : w ≠ x := by
      intro hwx; subst hwx; rw [hst] at hs; rcases hs with hs | ⟨_, hs⟩ <;> cases hs
    have hb' : ¬ blocked s w := by unfold blocked at hb ⊢; rw [hdeps, htx] at hb; exact hb
    obtain ⟨v, hv, hm⟩ := h.we w k hw hs hb'
    by_cases hk : k = k0
    · subst hk; exact ⟨_, by rw [hc0]; unfold rwC; exact List.mem_map_of_mem hv, hmen' v w hwx hm⟩
    · exact ⟨v, by rw [hck k hk]; exact hv, hm⟩
  · intro y; rw [hpc]; split_ifs with hyx
    · trivial
    · have hk := h.okc y
      cases hq : s.pc y <;> rw [hq] at hk <;> try trivial
      case chk l i =>
        cases l with
        | nil => trivial
        | cons k l =>
          obtain ⟨h1, h2, h3⟩ := hk
          refine ⟨by rw [htx]; exact h1, hdone y hyx _ h2, fun j v' hj hv' => ?_⟩
          obtain ⟨v, hv, hf⟩ := hget y hyx k j v' hv'
          exact hf (h3 j v hj hv)
      case chkBegin l i =>
        cases l with
        | nil => trivial
        | cons k l =>
          obtain ⟨h1, h2, h3⟩ := hk
          refine ⟨by rw [htx]; exact h1, hdone y hyx _ h2, fun j v' hj hv' => ?_⟩
          obtain ⟨v, hv, hf⟩ := hget y hyx k j v' hv'
          exact hf (h3 j v hj hv)
      case waitDeps => exact hdone y hyx _ hk
  · intro k v' hv' b hb
    by_cases hk : k = k0
    · subst hk; rw [hc0] at hv'
      obtain ⟨v, hv, rfl⟩ := mem_rwC hv'
      rw [hle]; rw [hres] at hb; try simp only at hb
      rw [res_rwF hst] at hb
      exact h.cw1 k v hv b hb
    · rw [hck k hk] at hv'; rw [hleT]; rw [hres] at hb; exact h.cw1 k v' hv' b hb
  · intro k
    by_cases hk : k = k0
    · subst hk; rw [hc0]; unfold rwC; rw [List.pairwise_map]
      refine (h.cw2 k).imp fun {a b} hd bi bj h1 h2 h3 h4 => ?_
      rw [hle, hle]; rw [hle] at h3; rw [hle] at h4
      rw [hres] at h1 h2; try simp only at h1 h2
      rw [res_rwF hst] at h1 h2
      exact hd bi bj h1 h2 h3 h4
    · rw [hck k hk, hDisj]; exact h.cw2 k
  · intro y hy; rw [hpc] at hy
    by_cases hyx : y = x
    · subst hyx; rw [hlive]; exact h.lv y (by rw [hx]; simp [neutral])
    · rw [if_neg hyx] at hy; rw [hlive]; exact h.lv y hy

/-- The rewrite of `x` did each key: `x` goes to `finishing`. -/
theorem Inv.rewriteNil {s : Sys} {x : U64} (h : Inv s) (hx : s.pc x = .rewrite [])
    (htu : TU (s.setPc x .finishing)) : Inv (s.setPc x .finishing) := by
  have hnm : ∀ k, ∀ v ∈ s.chain k, ¬ mentions v x := fun k v hv hm => by
    have := (h.fo k v hv x hm).2.2.2; rw [hx] at this; simp [keyPend] at this
  have mo : Mono s (s.setPc x .finishing) :=
    ⟨fun _ _ => rfl, fun _ _ h => h, fun _ _ h => h, fun _ _ h => h, fun _ h => h⟩
  have o : One s (s.setPc x .finishing) x .finishing :=
    ⟨rfl, rfl, fun _ _ => rfl, fun _ _ => rfl, mo⟩
  obtain ⟨r1, r2, r3⟩ := h.cwRes (resolve_congr (s := s) (t := s.setPc x .finishing) rfl)
  have hst := h.pcst x; rw [hx] at hst; obtain ⟨e, he⟩ := hst
  refine h.one o htu (by simp) (fun _ => rfl) (fun _ => rfl)
    (fun k v hv hm => absurd hm (hnm k v hv)) (h.b4 x) trivial
    (fun _ k v hv hb => absurd (Or.inl hb) (hnm k v hv)) trivial ?_ trivial ?_
    (fun hn => absurd rfl hn.2.2.1) r1 r2 r3
  · intro k _ hs _
    exfalso
    have he' : ((s.setPc x .finishing).tx x).state = .Committed e := he
    rw [he'] at hs; rcases hs with hs | ⟨_, hs⟩ <;> cases hs
  · intro w _ _ _ _ _ v _ hb
    exact Or.inr (Or.inr (Or.inl hb))

theorem conflict_false {s : Sys} {x : U64} {v : Ver}
    (hc : Mvcc.conflict s.table (s.reader x) v.rv = .ok false)
    (hlive : ∀ d, v.end = some (.tx d) → s.live d = true)
    (hts : ∀ e, v.end = some (.ts e) → (s.tx x).begin.val < e.val) :
    v.end = none ∨ v.end = some (.tx x) ∨
    ∃ d, v.end = some (.tx d) ∧ d ≠ x ∧
      ((s.tx d).state = .Aborted ∨ (s.tx d).state = .Terminated) := by
  unfold Mvcc.conflict Ver.rv at hc
  rcases hE : v.end with _ | ⟨e⟩ | ⟨d⟩ <;> simp only [hE] at hc
  · exact Or.inl rfl
  · exfalso; have := hts e hE
    simp [Mvcc.wwMarkOf, mvcc_visibility.write_write_conflict, Sys.reader] at hc
    omega
  · by_cases hdx : d = x
    · exact Or.inr (Or.inl (by rw [hdx]))
    · right; right; refine ⟨d, rfl, hdx, ?_⟩
      simp [Mvcc.wwMarkOf, Sys.table, hlive d hE, mvcc_visibility.write_write_conflict,
        Sys.reader, hdx] at hc
      cases hst : (s.tx d).state <;> simp [hst] at hc ⊢

theorem mem_set_or {l : List Ver} {i : Nat} {v a u : Ver} (hv : l[i]? = some v) (hu : u ∈ l) :
    u ∈ l.set i a ∨ u = v := by
  obtain ⟨j, hj, rfl⟩ := List.getElem_of_mem hu
  by_cases hji : i = j
  · subst hji; right; rw [List.getElem?_eq_getElem hj] at hv; exact Option.some_inj.1 hv
  · left
    have hj' : j < (l.set i a).length := by simpa using hj
    have := List.getElem_mem hj'
    rwa [List.getElem_set_ne hji] at this

theorem Inv.mark {s t : Sys} {x : U64} {k0 i : Nat} {v : Ver} (h : Inv s)
    (hp : s.pc x = .delDecide k0 i true) (hv : (s.chain k0)[i]? = some v)
    (hc : Mvcc.conflict s.table (s.reader x) v.rv = .ok false) (htu : TU t)
    (ht : (({ s with
        chain := Function.update s.chain k0 ((s.chain k0).set i { v with «end» := some (.tx x) }) }.modTx x
      fun t => addKey t k0).setPc x .idle) = t) : Inv t := by
  have hvm := mem_of_get hv
  have hx0 : neutral (s.pc x) := by rw [hp]; simp [neutral]
  have hact : (s.tx x).state = .Active := by have := h.pcst x; rw [hp] at this; exact this
  have hds : DsAt s x (.delDecide k0 i true) := hp ▸ h.ds x
  obtain ⟨w0, hv0, hbv, hts⟩ := hds
  rw [hv, Option.some_inj] at hv0; subst hv0
  have hcf := conflict_false hc (fun d hd => (h.fo k0 v hvm d (Or.inr hd)).1) hts
  have htx : ∀ y, y ≠ x → t.tx y = s.tx y := fun y hy => by
    subst ht; simp [Sys.setPc, Sys.modTx, hy]
  have htxx : t.tx x = addKey (s.tx x) k0 := by subst ht; simp [Sys.setPc, Sys.modTx]
  have hst : ∀ y, (t.tx y).state = (s.tx y).state := fun y => by
    by_cases hy : y = x
    · subst hy; rw [htxx]; simp
    · rw [htx y hy]
  have hbeg : ∀ y, (t.tx y).begin = (s.tx y).begin := fun y => by
    by_cases hy : y = x
    · subst hy; rw [htxx]; simp
    · rw [htx y hy]
  have hend : ∀ y, (t.tx y).end_ts = (s.tx y).end_ts := fun y => by
    by_cases hy : y = x
    · subst hy; rw [htxx]; simp
    · rw [htx y hy]
  have hws : ∀ y j, j ∈ (s.tx y).ws → j ∈ (t.tx y).ws := fun y j hj => by
    by_cases hyx : y = x
    · subst hyx; rw [htxx, addKey_ws]; exact Or.inl hj
    · rw [htx y hyx]; exact hj
  have hlive : t.live = s.live := by subst ht; rfl
  have hdeps : t.deps = s.deps := by subst ht; rfl
  have hc0 : t.chain k0 = (s.chain k0).set i { v with «end» := some (.tx x) } := by
    subst ht; simp [Sys.setPc, Sys.modTx]
  have hck : ∀ k, k ≠ k0 → t.chain k = s.chain k := fun k hk => by
    subst ht; simp [Sys.setPc, Sys.modTx, Function.update_apply, hk]
  have hpc : ∀ y, t.pc y = if y = x then .idle else s.pc y := by
    intro y; subst ht; simp [Sys.setPc, Sys.modTx, Function.update_apply]
  have hres : resolve t = resolve s := resolve_eq fun a c => by rw [hst]
  have hle : lifeEnd t = lifeEnd s := by funext w; unfold lifeEnd; rw [hres]
  have mo : Mono s t := ⟨fun y _ => hbeg y, fun y e hy => by rw [hend]; exact hy,
    fun _ _ h => by rw [hdeps]; exact h, fun a c ha => by rw [hst]; exact ha,
    fun a ha => by rw [hst a]; exact ha⟩
  have hi : i < (s.chain k0).length := by
    rcases Nat.lt_or_ge i (s.chain k0).length with h' | h'
    · exact h'
    · simp [List.getElem?_eq_none h'] at hv
  have hmem : ∀ k, ∀ w ∈ t.chain k, w ∈ s.chain k ∨
      (k = k0 ∧ w = { v with «end» := some (.tx x) }) := fun k w hw => by
    by_cases hk : k = k0
    · subst hk; rw [hc0] at hw
      rcases List.mem_or_eq_of_mem_set hw with h' | h'
      · exact Or.inl h'
      · exact Or.inr ⟨rfl, h'⟩
    · rw [hck k hk] at hw; exact Or.inl hw
  have hnvm : { v with «end» := some (.tx x) } ∈ t.chain k0 := by
    rw [hc0]; apply List.mem_of_getElem? (i := i); simp [List.getElem?_set, hi]
  have hkeep : ∀ k, ∀ u ∈ s.chain k, u ∈ t.chain k ∨ (k = k0 ∧ u = v) := fun k u hu => by
    by_cases hk : k = k0
    · subst hk; rw [hc0]
      rcases mem_set_or hv hu with h' | h'
      · exact Or.inl h'
      · exact Or.inr ⟨rfl, h'⟩
    · rw [hck k hk]; exact Or.inl hu
  have hrnv : resolve s (some (.tx x)) = none := by simp [resolve, hact]
  have hrv : resolve s v.end = none := by
    rcases hcf with h0 | h0 | ⟨d, h0, _, h1 | h1⟩
    · rw [h0]; simp [resolve]
    · rw [h0]; simp [resolve, hact]
    · rw [h0]; simp [resolve, h1]
    · rw [h0]; simp [resolve, h1]
  have hlnv : lifeEnd s { v with «end» := some (.tx x) } = lifeEnd s v := by
    unfold lifeEnd; simp only; rw [hrnv, hrv]
  have hxfo : t.live x = true ∧ k0 ∈ (t.tx x).ws ∧ neutral (t.pc x) ∧ keyPend (t.pc x) k0 :=
    ⟨by rw [hlive]; exact h.lv x hx0, by rw [htxx, addKey_ws]; exact Or.inr rfl,
      by rw [hpc, if_pos rfl]; simp [neutral], by rw [hpc, if_pos rfl]; trivial⟩
  have hfoT : ∀ k d, s.live d = true ∧ k ∈ (s.tx d).ws ∧ neutral (s.pc d) ∧ keyPend (s.pc d) k →
      t.live d = true ∧ k ∈ (t.tx d).ws ∧ neutral (t.pc d) ∧ keyPend (t.pc d) k := by
    intro k d ⟨h1, h2, h3, h4⟩
    refine ⟨by rw [hlive]; exact h1, hws d k h2, ?_⟩
    by_cases hdx : d = x
    · subst hdx; rw [hpc, if_pos rfl]; exact ⟨by simp [neutral], trivial⟩
    · rw [hpc, if_neg hdx]; exact ⟨h3, h4⟩
  -- the old end of `v` names `x` or a transaction that rolled back
  have hend' : ∀ w, v.end = some (.tx w) → w ≠ x →
      (s.tx w).state = .Aborted ∨ (s.tx w).state = .Terminated := by
    intro w hw hwx
    rcases hcf with h0 | h0 | ⟨d, h0, _, h1⟩
    · rw [hw] at h0; cases h0
    · rw [hw] at h0; simp at h0; exact absurd h0 hwx
    · rw [hw] at h0; simp at h0; subst h0; exact h1
  have hok : ∀ y u, s.pc y ≠ .init → OK s y u → OK t y u := fun y u hy hu =>
    mo.ok hy (fun hb => Or.inr (Or.inr (Or.inl (by
      unfold BeginLater at hb ⊢; simp only [hst, hend]; exact hb)))) hu
  -- a writer that prepared keeps each version that it passed
  have hnv : ∀ y, y ≠ x → ∀ ey, (s.tx y).state = .Preparing ey → OK s y v →
      OK t y { v with «end» := some (.tx x) } := by
    intro y hyx ey hey hokv
    have hy0 : s.pc y ≠ .init := fun e0 => by
      rw [h.initTx y e0] at hey; simp [Tx.empty] at hey
    by_cases hvx : v.end = some (.tx x)
    · have : { v with «end» := some (.tx x) } = v := by
        cases v; simp only at hvx ⊢; rw [hvx]
      rw [this]; exact hok y v hy0 hokv
    · rcases hokv with hm | hee | hbl | hbk
      · rcases hm with hm | hm
        · exact Or.inl (Or.inl hm)
        · exfalso; rcases hend' y hm hyx with e | e <;> rw [e] at hey <;> cases hey
      · rcases hee with ⟨e, he, _⟩ | ⟨d, ed, hd, hd2, _, _⟩
        · rcases hcf with h0 | h0 | ⟨_, h0, _⟩ <;> rw [h0] at he <;> cases he
        · have hdx : d ≠ x := fun e => hvx (e ▸ hd)
          have hab := hend' d hd hdx
          rcases hd2 with hd2 | ⟨c, hc2⟩
          · exact Or.inr (Or.inr (Or.inr (mo.blocked ⟨d, hd2, hab⟩)))
          · exfalso; rcases hab with e | e <;> rw [e] at hc2 <;> cases hc2
      · exact Or.inr (Or.inr (Or.inl (by
          unfold BeginLater at hbl ⊢; simp only [hst, hend]; exact hbl)))
      · exact Or.inr (Or.inr (Or.inr (mo.blocked hbk)))
  have hget : ∀ y, y ≠ x → ∀ ey, (s.tx y).state = .Preparing ey →
      ∀ (k j : Nat) (u' : Ver), (t.chain k)[j]? = some u' →
      ∃ u, (s.chain k)[j]? = some u ∧ (OK s y u → OK t y u') := by
    intro y hyx ey hey k j u' hu'
    have hy0 : s.pc y ≠ .init := fun e0 => by
      rw [h.initTx y e0] at hey; simp [Tx.empty] at hey
    by_cases hk : k = k0
    · subst hk; rw [hc0] at hu'
      by_cases hji : i = j
      · subst hji; rw [List.getElem?_set_self hi, Option.some_inj] at hu'; subst hu'
        exact ⟨v, hv, hnv y hyx ey hey⟩
      · rw [List.getElem?_set_ne hji] at hu'; exact ⟨u', hu', hok y u' hy0⟩
    · rw [hck k hk] at hu'; exact ⟨u', hu', hok y u' hy0⟩
  have hdone : ∀ y, y ≠ x → ∀ ey, (s.tx y).state = .Preparing ey →
      ∀ l, Done s y l → Done t y l := by
    intro y hy ey hey l hd k hk hn u' hu'
    rw [htx y hy] at hk
    obtain ⟨j, hj⟩ := List.mem_iff_getElem?.1 hu'
    obtain ⟨u, hu, hf⟩ := hget y hy ey hey k j u' hj
    exact hf (hd k hk hn u (mem_of_get hu))
  constructor
  · exact htu
  · intro y hy; rw [hpc] at hy
    by_cases hyx : y = x
    · rw [if_pos hyx] at hy; cases hy
    · rw [if_neg hyx] at hy; rw [htx y hyx]; exact h.initTx y hy
  · intro k w hw d hd
    rcases hmem k w hw with hw | ⟨hk, rfl⟩
    · exact hfoT k d (h.fo k w hw d hd)
    · subst hk
      rcases hd with hd | hd
      · exact hfoT k d (h.fo k v hvm d (Or.inl hd))
      · simp at hd; subst hd; exact hxfo
  · intro y; rw [hst, hend]; exact h.b4 y
  · intro y; rw [hpc]; split_ifs with hy
    · trivial
    · rw [hst]; exact h.pcst y
  · intro k w hw
    rcases hmem k w hw with hw | ⟨hk, rfl⟩
    · exact h.vb k w hw
    · subst hk; exact h.vb k v hvm
  · intro k w hw d hd
    rcases hmem k w hw with hw | ⟨hk, rfl⟩
    · exact mo.beginVis (h.neInit hw (Or.inr hd)) (h.vinv k w hw d hd)
    · simp at hd; subst hd; exact mo.beginVis (by rw [hp]; simp) hbv
  · intro k w hw; rw [hres]
    rcases hmem k w hw with hw | ⟨hk, rfl⟩
    · exact h.rinv k w hw
    · intro h0; exact absurd hrnv h0
  · intro k
    have hU : Uq t = Uq s := by funext a b; simp only [Uq, NotAb, hst]
    by_cases hk : k = k0
    · subst hk
      rw [hc0, hU]
      have h1 : ∀ b, Uq s v b → Uq s { v with «end» := some (.tx x) } b := by
        intro b hu w hw1 hw2 hna
        rcases hu w hw1 hw2 hna with h' | h'
        · by_cases hwx : w = x
          · left; rw [hwx]
          · rcases hend' w h' hwx with e | e
            · exact absurd e hna.1
            · exact absurd e hna.2
        · exact Or.inr h'
      exact pairwise_set (h.uniq k) hv h1 (fun b hu => (h1 b hu.symm).symm)
    · rw [hck k hk, hU]; exact h.uniq k
  · intro y hy k w hw hb; rw [hst] at hy
    rcases hmem k w hw with hw | ⟨hk, rfl⟩
    · exact h.ownEnd y hy k w hw hb
    · right; show some (Mvcc.Field.tx x) = some (.tx y)
      by_cases hyx : y = x
      · rw [hyx]
      · exfalso
        have hb' : v.begin = some (.tx y) := hb
        rw [hb'] at hbv
        rcases hbv with e | ⟨_, e, _⟩ | ⟨a, ea, e, _, _, h4, _⟩
        · simp at e; exact hyx e
        · cases e
        · simp at e; rw [← e, (h.b4 y).1 hy] at h4; cases h4
  · intro k y z hyz hy; rw [hpc] at hy; rw [hpc]
    by_cases hyx : y = x
    · rw [if_pos hyx] at hy; cases hy
    · rw [if_neg hyx] at hy
      by_cases hzx : z = x
      · rw [if_pos hzx]; exact ⟨rfl, rfl⟩
      · rw [if_neg hzx]; exact h.lk k y z hyz hy
  · intro y; rw [hpc]; split_ifs with hyx
    · trivial
    · have hxw : writerAt k0 (s.pc x) = true := by rw [hp]; simp [writerAt]
      have hk := h.lk k0 x y (Ne.symm hyx) hxw
      have hd := h.ds y
      cases hq : s.pc y <;> rw [hq] at hk hd <;> try trivial
      case delEnd k i' =>
        have hk0 : k ≠ k0 := by rintro rfl; simp [writerAt] at hk
        obtain ⟨u, h1, h2⟩ := hd
        exact ⟨u, by rw [hck k hk0]; exact h1, mo.beginVis (by rw [hq]; simp) h2⟩
      case delDecide k i' b =>
        cases b
        · trivial
        · have hk0 : k ≠ k0 := by rintro rfl; simp [writerAt] at hk
          obtain ⟨u, h1, h2, h3⟩ := hd
          exact ⟨u, by rw [hck k hk0]; exact h1, mo.beginVis (by rw [hq]; simp) h2,
            by rw [hbeg]; exact h3⟩
  · intro w k hw hs hb; rw [hst] at hs
    by_cases hwx : w = x
    · subst hwx
      rw [htxx, addKey_ws] at hw
      by_cases hk : k = k0
      · subst hk; exact ⟨_, hnvm, Or.inr rfl⟩
      · rcases hw with hw | hw
        · obtain ⟨u, hu, hm⟩ := h.we w k hw hs (fun hb' => hb (mo.blocked hb'))
          exact ⟨u, by rw [hck k hk]; exact hu, hm⟩
        · exact absurd hw hk
    · rw [htx w hwx] at hw
      obtain ⟨u, hu, hm⟩ := h.we w k hw hs (fun hb' => hb (mo.blocked hb'))
      rcases hkeep k u hu with hu' | ⟨hk, rfl⟩
      · exact ⟨u, hu', hm⟩
      · subst hk
        refine ⟨_, hnvm, ?_⟩
        rcases hm with hm | hm
        · exact Or.inl hm
        · exfalso
          rcases hend' w hm hwx with e | e <;> rw [e] at hs <;>
            rcases hs with hs | ⟨_, hs⟩ <;> cases hs
  · intro y; rw [hpc]; split_ifs with hyx
    · trivial
    · have hok' := h.okc y
      have hps := h.pcst y
      cases hq : s.pc y <;> rw [hq] at hok' hps <;> try trivial
      case chk l i' =>
        obtain ⟨ey, hey⟩ := hps
        cases l with
        | nil => trivial
        | cons k l =>
          obtain ⟨h1, h2, h3⟩ := hok'
          refine ⟨by rw [htx y hyx]; exact h1, hdone y hyx ey hey _ h2, fun j u' hj hu' => ?_⟩
          obtain ⟨u, hu, hf⟩ := hget y hyx ey hey k j u' hu'
          exact hf (h3 j u hj hu)
      case chkBegin l i' =>
        obtain ⟨ey, hey⟩ := hps
        cases l with
        | nil => trivial
        | cons k l =>
          obtain ⟨h1, h2, h3⟩ := hok'
          refine ⟨by rw [htx y hyx]; exact h1, hdone y hyx ey hey _ h2, fun j u' hj hu' => ?_⟩
          obtain ⟨u, hu, hf⟩ := hget y hyx ey hey k j u' hu'
          exact hf (h3 j u hj hu)
      case waitDeps =>
        obtain ⟨ey, hey⟩ := hps
        exact hdone y hyx ey hey _ hok'
  · intro k w hw b hb; rw [hres] at hb; rw [hle]
    rcases hmem k w hw with hw | ⟨hk, rfl⟩
    · exact h.cw1 k w hw b hb
    · subst hk; rw [hlnv]; exact h.cw1 k v hvm b hb
  · intro k
    have hD : Disj t = Disj s := by funext a b; simp only [Disj, hres, hle]
    by_cases hk : k = k0
    · subst hk
      rw [hc0, hD]
      have h1 : ∀ b, Disj s v b → Disj s { v with «end» := some (.tx x) } b := by
        intro b hd; unfold Disj at hd ⊢; rw [hlnv]; exact hd
      exact pairwise_set (h.cw2 k) hv h1 (fun b hd => (h1 b hd.symm).symm)
    · rw [hck k hk, hD]; exact h.cw2 k
  · intro y hy; rw [hpc] at hy; rw [hlive]
    by_cases hyx : y = x
    · subst hyx; exact h.lv y hx0
    · rw [if_neg hyx] at hy; exact h.lv y hy

theorem Inv.tickDelDecide {s t : Sys} {x : U64} {k i : Nat} {vis : Bool} (h : Inv s)
    (hp : s.pc x = .delDecide k i vis) (ht : tick s x (.delDecide k i vis) = .go t) (htu : TU t) :
    Inv t := by
  have hst : (s.tx x).state = .Active := by have := h.pcst x; rw [hp] at this; exact this
  have hx : neutral (s.pc x) := by rw [hp]; simp [neutral]
  simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht
  rcases hv : (s.chain k)[i]? with _ | v <;> simp only [hv] at ht
  · cases ht
  split at ht
  · rename_i c hc
    have hc' := match_ok hc
    split at ht
    · cases ht
      exact h.move (Move.setPc' s x .idle) hx (by simp [neutral]) trivial
        (by simp [writerAt]) (by simp [readerAt]) trivial trivial
    · rename_i hm
      have hm' := match_ok hm
      cases vis
      · simp [mvcc_versions.delete_step, mvcc_versions.delete_checks_conflict] at hm'
        split_ifs at hm' <;> simp at hm'
      · cases c
        · simp [mvcc_versions.delete_checks_conflict] at hc'
          exact h.mark hp hv hc' htu (by cases ht; rfl)
        · simp [mvcc_versions.delete_step, mvcc_versions.delete_checks_conflict] at hm'
    · cases ht
      refine h.move (Move.setPc' s x (.delBegin k i)) hx (by simp [neutral]) hst ?_
        (by simp [readerAt]) trivial trivial
      intro k' h'; left; rw [hp]; simpa [writerAt] using h'
    · cases ht
  · cases ht

theorem mem_rbC {x : U64} {c : List Ver} {w : Ver} (h : w ∈ rbC x c) :
    ∃ u ∈ c, isTxOf x u.begin = false ∧ w = clrEnd x u := by
  unfold rbC at h; rw [List.mem_filterMap] at h
  obtain ⟨u, hu, hf⟩ := h
  refine ⟨u, hu, ?_⟩
  split at hf
  · cases hf
  · rename_i hb; exact ⟨by simpa using hb, (Option.some.inj hf).symm⟩

theorem mem_rbC' {x : U64} {c : List Ver} {u : Ver} (hu : u ∈ c) (hb : isTxOf x u.begin = false) :
    clrEnd x u ∈ rbC x c := by
  unfold rbC; rw [List.mem_filterMap]; exact ⟨u, hu, by simp [hb]⟩

theorem clrEnd_begin (x : U64) (u : Ver) : (clrEnd x u).begin = u.begin := by
  unfold clrEnd; split <;> rfl

theorem clrEnd_end {x : U64} {u : Ver} :
    (clrEnd x u).end = u.end ∨ ((clrEnd x u).end = none ∧ u.end = some (.tx x)) := by
  unfold clrEnd; split
  · rename_i hh; right; exact ⟨rfl, isTxOf_iff.1 hh⟩
  · left; rfl

theorem clrEnd_ne {x : U64} {u : Ver} : (clrEnd x u).end ≠ some (.tx x) := by
  unfold clrEnd; split
  · simp
  · rename_i hh; intro e; exact hh (isTxOf_iff.2 e)

theorem clrEnd_tx {x d : U64} {u : Ver} (hd : d ≠ x) :
    (clrEnd x u).end = some (.tx d) ↔ u.end = some (.tx d) := by
  rcases clrEnd_end (x := x) (u := u) with h | ⟨h1, h2⟩
  · rw [h]
  · rw [h1, h2]; constructor
    · intro e; cases e
    · intro e; simp at e; exact absurd e.symm hd

theorem Inv.rbChain {s : Sys} {x : U64} {k0 : Nat} {ks : List Nat} (h : Inv s)
    (hx : s.pc x = .rbChain (k0 :: ks)) (hl : lockFree s k0)
    (htu : TU ({ s with chain := Function.update s.chain k0 (rbC x (s.chain k0)) }.setPc x
      (.rbChain ks))) :
    Inv ({ s with chain := Function.update s.chain k0 (rbC x (s.chain k0)) }.setPc x
      (.rbChain ks)) := by
  generalize ht : ({ s with chain := Function.update s.chain k0 (rbC x (s.chain k0)) }.setPc x
      (.rbChain ks)) = t at htu ⊢
  have htx : t.tx = s.tx := by subst ht; rfl
  have hlive : t.live = s.live := by subst ht; rfl
  have hdeps : t.deps = s.deps := by subst ht; rfl
  have hc0 : t.chain k0 = rbC x (s.chain k0) := by subst ht; simp [Sys.setPc]
  have hck : ∀ k, k ≠ k0 → t.chain k = s.chain k := fun k hk => by
    subst ht; simp [Sys.setPc, Function.update_apply, hk]
  have hpc : ∀ y, t.pc y = if y = x then .rbChain ks else s.pc y := by
    intro y; subst ht; simp [Sys.setPc, Function.update_apply]
  have hres : resolve t = resolve s := resolve_congr htx
  have hleT : lifeEnd t = lifeEnd s := lifeEnd_congr htx
  have hBV : BeginVis t = BeginVis s := by subst ht; rfl
  have hUq : Uq t = Uq s := by subst ht; rfl
  have hDisj : Disj t = Disj s := by subst ht; rfl
  have hOK : OK t = OK s := by subst ht; rfl
  have hst : (s.tx x).state = .Aborted := by have := h.pcst x; rw [hx] at this; exact this
  have hrx : resolve s (some (.tx x)) = none := by simp [resolve, hst]
  have hresE : ∀ u : Ver, resolve s (clrEnd x u).end = resolve s u.end := by
    intro u; rcases clrEnd_end (x := x) (u := u) with h1 | ⟨h1, h2⟩
    · rw [h1]
    · rw [h1, h2, hrx]; rfl
  have hle : ∀ u : Ver, lifeEnd t (clrEnd x u) = lifeEnd s u := by
    intro u; unfold lifeEnd; rw [hres, hresE]
  have hmen : ∀ u d, mentions (clrEnd x u) d → isTxOf x u.begin = false →
      d ≠ x ∧ mentions u d := by
    intro u d hm hb
    rcases hm with hm | hm
    · rw [clrEnd_begin] at hm
      refine ⟨fun e => ?_, Or.inl hm⟩
      subst e; rw [hm] at hb; simp [isTxOf] at hb
    · have hdx : d ≠ x := fun e => by subst e; exact clrEnd_ne hm
      exact ⟨hdx, Or.inr ((clrEnd_tx hdx).1 hm)⟩
  have hmen' : ∀ u d, d ≠ x → mentions u d → mentions (clrEnd x u) d := by
    intro u d hd hm
    rcases hm with hm | hm
    · left; rw [clrEnd_begin]; exact hm
    · right; exact (clrEnd_tx hd).2 hm
  have hpcd : ∀ d, d ≠ x → t.pc d = s.pc d := fun d hd => by rw [hpc, if_neg hd]
  have hxk : ∀ k, k ≠ k0 → ∀ v ∈ s.chain k, mentions v x → k ∈ ks := fun k hk v hv hm => by
    have := (h.fo k v hv x hm).2.2.2; rw [hx] at this
    simp only [keyPend, List.mem_cons] at this
    exact this.resolve_left hk
  have okMap : ∀ y, y ≠ x → ∀ u, OK s y u → OK t y (clrEnd x u) := by
    intro y hyx u hk
    unfold OK EndEarly BeginLater blocked isCommitted
    rw [hdeps, htx, clrEnd_begin]
    rcases hk with hm | (⟨c, hc', hlt⟩ | ⟨d, ed, hd, hd2, hd3, hd4⟩) | hbl | hbk
    · exact Or.inl (hmen' u y hyx hm)
    · refine Or.inr (Or.inl (Or.inl ⟨c, ?_, hlt⟩))
      rcases clrEnd_end (x := x) (u := u) with h1 | ⟨_, h1⟩
      · rw [h1, hc']
      · rw [hc'] at h1; simp at h1
    · by_cases hdx : d = x
      · subst hdx
        rcases hd2 with hd2 | ⟨c, hd2⟩
        · exact Or.inr (Or.inr (Or.inr ⟨_, hd2, Or.inl hst⟩))
        · rw [hst] at hd2; cases hd2
      · exact Or.inr (Or.inl (Or.inr ⟨d, ed, (clrEnd_tx hdx).2 hd, hd2, hd3, hd4⟩))
    · exact Or.inr (Or.inr (Or.inl hbl))
    · exact Or.inr (Or.inr (Or.inr hbk))
  have hmemOK : ∀ y, y ≠ x → ∀ k, ∀ v' ∈ t.chain k, ∃ u ∈ s.chain k, (OK s y u → OK t y v') := by
    intro y hy k v' hv'
    by_cases hk : k = k0
    · subst hk; rw [hc0] at hv'
      obtain ⟨u, hu, _, rfl⟩ := mem_rbC hv'
      exact ⟨u, hu, okMap y hy u⟩
    · rw [hck k hk] at hv'; exact ⟨v', hv', by rw [hOK]; exact id⟩
  have hdone : ∀ y, y ≠ x → ∀ l, Done s y l → Done t y l := by
    intro y hy l hd k hk hn v' hv'
    rw [htx] at hk
    obtain ⟨u, hu, hf⟩ := hmemOK y hy k v' hv'
    exact hf (hd k hk hn u hu)
  constructor
  · exact htu
  · intro y hy; rw [hpc] at hy
    by_cases hyx : y = x
    · rw [if_pos hyx] at hy; cases hy
    · rw [if_neg hyx] at hy; rw [htx]; exact h.initTx y hy
  · intro k w hw d hd
    by_cases hk : k = k0
    · subst hk; rw [hc0] at hw
      obtain ⟨u, hu, hb, rfl⟩ := mem_rbC hw
      obtain ⟨hdx, hm⟩ := hmen u d hd hb
      obtain ⟨h1, h2, h3⟩ := h.fo k u hu d hm
      exact ⟨by rw [hlive]; exact h1, by rw [htx]; exact h2, by rw [hpcd d hdx]; exact h3⟩
    · rw [hck k hk] at hw
      obtain ⟨h1, h2, h3⟩ := h.fo k w hw d hd
      refine ⟨by rw [hlive]; exact h1, by rw [htx]; exact h2, ?_⟩
      by_cases hdx : d = x
      · subst hdx; rw [hpc, if_pos rfl]; exact ⟨by simp [neutral], hxk k hk w hw hd⟩
      · rw [hpcd d hdx]; exact h3
  · intro y; rw [htx]; exact h.b4 y
  · intro y; rw [hpc, htx]; split_ifs with hy
    · rw [hy]; exact hst
    · exact h.pcst y
  · intro k w hw
    by_cases hk : k = k0
    · subst hk; rw [hc0] at hw
      obtain ⟨u, hu, _, rfl⟩ := mem_rbC hw
      rw [clrEnd_begin]; exact h.vb k u hu
    · rw [hck k hk] at hw; exact h.vb k w hw
  · intro k w hw d hd
    by_cases hk : k = k0
    · subst hk; rw [hc0] at hw
      obtain ⟨u, hu, _, rfl⟩ := mem_rbC hw
      have hdx : d ≠ x := fun e => by subst e; exact clrEnd_ne hd
      have hbv := h.vinv k u hu d ((clrEnd_tx hdx).1 hd)
      rw [clrEnd_begin]; rw [hBV]; exact hbv
    · rw [hck k hk] at hw; rw [hBV]; exact h.vinv k w hw d hd
  · intro k w hw
    by_cases hk : k = k0
    · subst hk; rw [hc0] at hw
      obtain ⟨u, hu, _, rfl⟩ := mem_rbC hw
      rw [hres, hresE, clrEnd_begin]; exact h.rinv k u hu
    · rw [hck k hk] at hw; rw [hres]; exact h.rinv k w hw
  · intro k
    by_cases hk : k = k0
    · subst hk; rw [hc0]; unfold rbC; rw [List.pairwise_filterMap]
      refine (h.uniq k).imp fun {a b} hu => ?_
      intro a' ha' b' hb'
      try simp only [Option.mem_def] at ha' hb'
      split at ha'
      · cases ha'
      rename_i hax
      split at hb'
      · cases hb'
      obtain rfl := Option.some.inj ha'
      obtain rfl := Option.some.inj hb'
      intro w h1 h2 h3
      rw [clrEnd_begin] at h1 h2
      have hwx : w ≠ x := fun e => by subst e; exact hax (isTxOf_iff.2 h1)
      unfold NotAb at h3; rw [htx] at h3
      rcases hu w h1 h2 h3 with h' | h'
      · exact Or.inl ((clrEnd_tx hwx).2 h')
      · exact Or.inr ((clrEnd_tx hwx).2 h')
    · rw [hck k hk, hUq]; exact h.uniq k
  · intro y hy k w hw hb; rw [htx] at hy
    by_cases hk : k = k0
    · subst hk; rw [hc0] at hw
      obtain ⟨u, hu, _, rfl⟩ := mem_rbC hw
      rw [clrEnd_begin] at hb
      have hyx : y ≠ x := fun e => by subst e; rw [hst] at hy; cases hy
      rcases h.ownEnd y hy k u hu hb with h' | h'
      · left; rcases clrEnd_end (x := x) (u := u) with h1 | ⟨h1, _⟩
        · rw [h1, h']
        · exact h1
      · right; exact (clrEnd_tx hyx).2 h'
    · rw [hck k hk] at hw; exact h.ownEnd y hy k w hw hb
  · intro k y z hyz hy; rw [hpc] at hy; rw [hpc]
    by_cases hyx : y = x
    · rw [if_pos hyx] at hy; cases hy
    · rw [if_neg hyx] at hy
      by_cases hzx : z = x
      · rw [if_pos hzx]; exact ⟨rfl, rfl⟩
      · rw [if_neg hzx]; exact h.lk k y z hyz hy
  · intro y; rw [hpc]; split_ifs with hyx
    · trivial
    · have hd := h.ds y
      have hw := (hl y).2
      cases hq : s.pc y <;> rw [hq] at hd hw <;> try trivial
      case delEnd k i =>
        by_cases hk : k = k0
        · subst hk; simp [writerAt] at hw
        · obtain ⟨v, h1, h2⟩ := hd
          exact ⟨v, by rw [hck k hk]; exact h1, by rw [hBV]; exact h2⟩
      case delDecide k i b =>
        cases b
        · trivial
        · by_cases hk : k = k0
          · subst hk; simp [writerAt] at hw
          · obtain ⟨v, h1, h2, h3⟩ := hd
            exact ⟨v, by rw [hck k hk]; exact h1, by rw [hBV]; exact h2, by rw [htx]; exact h3⟩
  · intro w k hw hs hb; rw [htx] at hw hs
    have hwx : w ≠ x := by
      intro hwx; subst hwx; rw [hst] at hs; rcases hs with hs | ⟨_, hs⟩ <;> cases hs
    have hb' : ¬ blocked s w := by unfold blocked at hb ⊢; rw [hdeps, htx] at hb; exact hb
    obtain ⟨u, hu, hm⟩ := h.we w k hw hs hb'
    by_cases hk : k = k0
    · subst hk
      by_cases hbx : isTxOf x u.begin = true
      · exfalso
        have hbx' := isTxOf_iff.1 hbx
        have hend : u.end = some (.tx w) := by
          rcases hm with hm | hm
          · rw [hbx'] at hm; simp at hm; exact absurd hm.symm hwx
          · exact hm
        rcases h.vinv k u hu w hend with h1 | ⟨c, h1, _⟩ | ⟨a, ea, h1, _, h3, _, _⟩
        · rw [hbx'] at h1; simp at h1; exact hwx h1.symm
        · rw [hbx'] at h1; simp at h1
        · rw [hbx'] at h1; simp at h1; subst h1
          rcases h3 with h3 | ⟨c, h3⟩
          · exact hb' (by unfold blocked; exact ⟨_, h3, Or.inl hst⟩)
          · rw [hst] at h3; cases h3
      · exact ⟨_, by rw [hc0]; exact mem_rbC' hu (by simpa using hbx), hmen' u w hwx hm⟩
    · exact ⟨u, by rw [hck k hk]; exact hu, hm⟩
  · intro y; rw [hpc]; split_ifs with hyx
    · trivial
    · have hk := h.okc y
      have hr := (hl y).1
      cases hq : s.pc y <;> rw [hq] at hk hr <;> try trivial
      case chk l i =>
        cases l with
        | nil => trivial
        | cons k1 l =>
          obtain ⟨h1, h2, h3⟩ := hk
          refine ⟨by rw [htx]; exact h1, hdone y hyx _ h2, fun j v' hj hv' => ?_⟩
          by_cases hk1 : k1 = k0
          · subst hk1
            cases i with
            | succ i => simp [readerAt] at hr
            | zero =>
              rw [hc0] at hv'
              obtain ⟨u, hu, _, rfl⟩ := mem_rbC (mem_of_get hv')
              obtain ⟨j', hj'⟩ := List.mem_iff_getElem?.1 hu
              exact okMap y hyx u (h3 j' u (Nat.zero_le _) hj')
          · rw [hck k1 hk1] at hv'; rw [hOK]; exact h3 j v' hj hv'
      case chkBegin l i =>
        cases l with
        | nil => trivial
        | cons k1 l =>
          obtain ⟨h1, h2, h3⟩ := hk
          refine ⟨by rw [htx]; exact h1, hdone y hyx _ h2, fun j v' hj hv' => ?_⟩
          by_cases hk1 : k1 = k0
          · subst hk1; simp [readerAt] at hr
          · rw [hck k1 hk1] at hv'; rw [hOK]; exact h3 j v' hj hv'
      case waitDeps => exact hdone y hyx _ hk
  · intro k w hw b hb
    by_cases hk : k = k0
    · subst hk; rw [hc0] at hw
      obtain ⟨u, hu, _, rfl⟩ := mem_rbC hw
      rw [hle]; rw [hres, clrEnd_begin] at hb
      exact h.cw1 k u hu b hb
    · rw [hck k hk] at hw; rw [hleT]; rw [hres] at hb; exact h.cw1 k w hw b hb
  · intro k
    by_cases hk : k = k0
    · subst hk; rw [hc0]; unfold rbC; rw [List.pairwise_filterMap]
      refine (h.cw2 k).imp fun {a b} hd => ?_
      intro a' ha' b' hb'
      try simp only [Option.mem_def] at ha' hb'
      split at ha'
      · cases ha'
      split at hb'
      · cases hb'
      obtain rfl := Option.some.inj ha'
      obtain rfl := Option.some.inj hb'
      intro bi bj h1 h2 h3 h4
      rw [hle, hle]; rw [hle] at h3 h4
      rw [hres, clrEnd_begin] at h1 h2
      exact hd bi bj h1 h2 h3 h4
    · rw [hck k hk, hDisj]; exact h.cw2 k
  · intro y hy; rw [hpc] at hy
    by_cases hyx : y = x
    · subst hyx; rw [hlive]; exact h.lv y (by rw [hx]; simp [neutral])
    · rw [if_neg hyx] at hy; rw [hlive]; exact h.lv y hy

/-- The rollback of `x` did each key: `x` goes to `terminate`. -/
theorem Inv.rbNil {s : Sys} {x : U64} (h : Inv s) (hx : s.pc x = .rbChain [])
    (htu : TU (s.setPc x .terminate)) : Inv (s.setPc x .terminate) := by
  have hnm : ∀ k, ∀ v ∈ s.chain k, ¬ mentions v x := fun k v hv hm => by
    have := (h.fo k v hv x hm).2.2.2; rw [hx] at this; simp [keyPend] at this
  have mo : Mono s (s.setPc x .terminate) :=
    ⟨fun _ _ => rfl, fun _ _ h => h, fun _ _ h => h, fun _ _ h => h, fun _ h => h⟩
  have o : One s (s.setPc x .terminate) x .terminate :=
    ⟨rfl, rfl, fun _ _ => rfl, fun _ _ => rfl, mo⟩
  obtain ⟨r1, r2, r3⟩ := h.cwRes (resolve_congr (s := s) (t := s.setPc x .terminate) rfl)
  have hst : (s.tx x).state = .Aborted := by have := h.pcst x; rw [hx] at this; exact this
  refine h.one o htu (by simp) (fun _ => rfl) (fun _ => rfl)
    (fun k v hv hm => absurd hm (hnm k v hv)) (h.b4 x) hst
    (fun _ k v hv hb => absurd (Or.inl hb) (hnm k v hv)) trivial ?_ trivial ?_
    (fun hn => absurd rfl hn.2.1) r1 r2 r3
  · intro k _ hs _
    exfalso
    have he' : ((s.setPc x .terminate).tx x).state = .Aborted := hst
    rw [he'] at hs; rcases hs with hs | ⟨_, hs⟩ <;> cases hs
  · intro w _ _ _ _ _ v _ hb
    exact Or.inr (Or.inr (Or.inl hb))

theorem Inv.insert {s t : Sys} {x : U64} {k : Nat} (h : Inv s) (hx : s.pc x = .idle)
    (hact : (s.tx x).state = .Active) (hl : lockFree s k)
    (hne : ∀ v ∈ s.chain k, v.begin = some (.tx x) → v.end ≠ none)
    (hi : insertVer s x k = .go t) (htu : TU t) : Inv t := by
  obtain ⟨j0, hj0, ht⟩ := insertVer_eq hi
  obtain ⟨nv, hnv⟩ : ∃ nv : Ver, nv = ⟨s.nextVid, some (.tx x), none⟩ := ⟨_, rfl⟩
  rw [← hnv] at ht
  have hnb : nv.begin = some (.tx x) := by rw [hnv]
  have hne' : nv.end = none := by rw [hnv]
  have htx : ∀ y, y ≠ x → t.tx y = s.tx y := fun y hy => by subst ht; simp [Sys.modTx, hy]
  have htxx : t.tx x = addKey (s.tx x) k := by subst ht; simp [Sys.modTx]
  have hst : ∀ y, (t.tx y).state = (s.tx y).state := fun y => by
    by_cases hy : y = x
    · subst hy; rw [htxx]; simp
    · rw [htx y hy]
  have hbeg : ∀ y, (t.tx y).begin = (s.tx y).begin := fun y => by
    by_cases hy : y = x
    · subst hy; rw [htxx]; simp
    · rw [htx y hy]
  have hend : ∀ y, (t.tx y).end_ts = (s.tx y).end_ts := fun y => by
    by_cases hy : y = x
    · subst hy; rw [htxx]; simp
    · rw [htx y hy]
  have hws : ∀ y j, j ∈ (s.tx y).ws → j ∈ (t.tx y).ws := fun y j hj => by
    by_cases hyx : y = x
    · subst hyx; rw [htxx, addKey_ws]; exact Or.inl hj
    · rw [htx y hyx]; exact hj
  have hlive : t.live = s.live := by subst ht; rfl
  have hdeps : t.deps = s.deps := by subst ht; rfl
  have hpc : t.pc = s.pc := by subst ht; rfl
  have hc0 : t.chain k = (s.chain k).insertIdx j0 nv := by subst ht; simp
  have hck : ∀ k', k' ≠ k → t.chain k' = s.chain k' := fun k' hk => by
    subst ht; simp [Function.update_apply, hk]
  have hres : resolve t = resolve s := resolve_eq fun a c => by rw [hst]
  have hle : lifeEnd t = lifeEnd s := by funext w; unfold lifeEnd; rw [hres]
  have mo : Mono s t := ⟨fun y _ => hbeg y, fun y e hy => by rw [hend]; exact hy,
    fun _ _ h => by rw [hdeps]; exact h, fun a c ha => by rw [hst]; exact ha,
    fun a ha => by rw [hst a]; exact ha⟩
  have hmem0 : ∀ w, w ∈ t.chain k ↔ w = nv ∨ w ∈ s.chain k := by
    intro w; rw [hc0]; exact List.mem_insertIdx hj0
  have hmem : ∀ k' w, w ∈ t.chain k' → (k' = k ∧ w = nv) ∨ w ∈ s.chain k' := by
    intro k' w hw
    by_cases hk : k' = k
    · subst hk; rcases (hmem0 w).1 hw with h' | h'
      · exact Or.inl ⟨rfl, h'⟩
      · exact Or.inr h'
    · rw [hck k' hk] at hw; exact Or.inr hw
  have hkeep : ∀ k' w, w ∈ s.chain k' → w ∈ t.chain k' := by
    intro k' w hw
    by_cases hk : k' = k
    · subst hk; exact (hmem0 w).2 (Or.inr hw)
    · rw [hck k' hk]; exact hw
  have hperm : (t.chain k).Perm (nv :: s.chain k) := by
    rw [hc0]; exact List.perm_insertIdx _ _ hj0
  have hrnv : resolve s (some (.tx x)) = none := by simp [resolve, hact]
  have hx0 : neutral (s.pc x) := by rw [hx]; simp [neutral]
  have hOKm : ∀ y, y ≠ x → s.pc y ≠ .init → ∀ k', ∀ v ∈ t.chain k',
      (v ∈ s.chain k' → OK s y v) → OK t y v := by
    intro y hyx hy0 k' v hv hk
    rcases hmem k' v hv with ⟨_, rfl⟩ | hv
    · refine Or.inr (Or.inr (Or.inl ?_))
      unfold BeginLater
      exact ⟨x, hnb, fun e => hyx e.symm, Or.inl (by rw [hst]; exact hact)⟩
    · exact mo.ok hy0 (fun hbl => Or.inr (Or.inr (Or.inl (by
        unfold BeginLater at hbl ⊢; simp only [hst, hend]; exact hbl)))) (hk hv)
  have hdone : ∀ y, y ≠ x → s.pc y ≠ .init → ∀ l, Done s y l → Done t y l := by
    intro y hyx hy0 l hd k' hk hn v hv
    rw [htx y hyx] at hk
    exact hOKm y hyx hy0 k' v hv (hd k' hk hn v)
  constructor
  · exact htu
  · intro y hy; rw [hpc] at hy
    have hyx : y ≠ x := fun e => by rw [e, hx] at hy; cases hy
    rw [htx y hyx]; exact h.initTx y hy
  · intro k' w hw d hd
    rcases hmem k' w hw with ⟨rfl, rfl⟩ | hw
    · have hdx : d = x := by
        rcases hd with hd | hd
        · rw [hnb] at hd; simp at hd; exact hd.symm
        · rw [hne'] at hd; cases hd
      rw [hdx]
      exact ⟨by rw [hlive]; exact h.lv _ hx0, by rw [htxx, addKey_ws]; exact Or.inr rfl,
        by rw [hpc, hx]; exact ⟨by simp [neutral], trivial⟩⟩
    · obtain ⟨h1, h2, h3⟩ := h.fo k' w hw d hd
      exact ⟨by rw [hlive]; exact h1, hws d k' h2, by rw [hpc]; exact h3⟩
  · intro y; rw [hst y, hend y]; exact h.b4 y
  · intro y; rw [hpc, hst]; exact h.pcst y
  · intro k' w hw; rcases hmem k' w hw with ⟨_, rfl⟩ | hw
    · rw [hnb]; simp
    · exact h.vb k' w hw
  · intro k' w hw d hd; rcases hmem k' w hw with ⟨_, rfl⟩ | hw
    · rw [hne'] at hd; cases hd
    · exact mo.beginVis (h.neInit hw (Or.inr hd)) (h.vinv k' w hw d hd)
  · intro k' w hw; rw [hres]; rcases hmem k' w hw with ⟨_, rfl⟩ | hw
    · rw [hne']; simp [resolve]
    · exact h.rinv k' w hw
  · intro k'
    have hU : Uq t = Uq s := by funext a b; simp only [Uq, NotAb, hst]
    by_cases hk : k' = k
    · subst hk
      rw [hU, List.Perm.pairwise_iff Uq.symm hperm, List.pairwise_cons]
      refine ⟨fun b hb w h1 h2 _ => ?_, h.uniq k'⟩
      rw [hnb] at h1; simp at h1
      rw [← h1] at h2 ⊢
      right
      rcases h.ownEnd x hact k' b hb h2 with h' | h'
      · exact absurd h' (hne b hb h2)
      · exact h'
    · rw [hck k' hk, hU]; exact h.uniq k'
  · intro y hy k' w hw hb; rw [hst] at hy; rcases hmem k' w hw with ⟨_, rfl⟩ | hw
    · exact Or.inl hne'
    · exact h.ownEnd y hy k' w hw hb
  · intro k' y z hyz hy; rw [hpc] at hy ⊢; exact h.lk k' y z hyz hy
  · intro y; rw [hpc]
    have hd := h.ds y
    have hw := (hl y).2
    cases hq : s.pc y <;> rw [hq] at hd hw <;> try trivial
    case delEnd k' i =>
      have hk : k' ≠ k := by rintro rfl; simp [writerAt] at hw
      obtain ⟨v, h1, h2⟩ := hd
      exact ⟨v, by rw [hck k' hk]; exact h1, mo.beginVis (by rw [hq]; simp) h2⟩
    case delDecide k' i b =>
      cases b
      · trivial
      · have hk : k' ≠ k := by rintro rfl; simp [writerAt] at hw
        obtain ⟨v, h1, h2, h3⟩ := hd
        exact ⟨v, by rw [hck k' hk]; exact h1, mo.beginVis (by rw [hq]; simp) h2,
          by rw [hbeg]; exact h3⟩
  · intro w k' hw hs hb
    rw [hst] at hs
    by_cases hwx : w = x
    · subst hwx
      rw [htxx, addKey_ws] at hw
      by_cases hk : k' = k
      · subst hk; exact ⟨nv, (hmem0 nv).2 (Or.inl rfl), Or.inl hnb⟩
      · rcases hw with hw | hw
        · obtain ⟨v, hv, hm⟩ := h.we w k' hw hs (fun hb' => hb (mo.blocked hb'))
          exact ⟨v, hkeep k' v hv, hm⟩
        · exact absurd hw hk
    · rw [htx w hwx] at hw
      obtain ⟨v, hv, hm⟩ := h.we w k' hw hs (fun hb' => hb (mo.blocked hb'))
      exact ⟨v, hkeep k' v hv, hm⟩
  · intro y; rw [hpc]
    have hk := h.okc y
    have hps := h.pcst y
    cases hq : s.pc y <;> rw [hq] at hk hps <;> try trivial
    case chk l i =>
      have hyx : y ≠ x := fun e => by rw [e, hx] at hq; cases hq
      have hy0 : s.pc y ≠ .init := by rw [hq]; simp
      cases l with
      | nil => trivial
      | cons k1 l =>
        obtain ⟨h1, h2, h3⟩ := hk
        refine ⟨by rw [htx y hyx]; exact h1, hdone y hyx hy0 _ h2, fun j v' hj hv' => ?_⟩
        by_cases hk1 : k1 = k
        · subst hk1
          cases i with
          | succ i => have := (hl y).1; rw [hq] at this; simp [readerAt] at this
          | zero =>
            exact hOKm y hyx hy0 k1 v' (mem_of_get hv') (fun hv => by
              obtain ⟨j', hj'⟩ := List.mem_iff_getElem?.1 hv
              exact h3 j' v' (Nat.zero_le _) hj')
        · rw [hck k1 hk1] at hv'
          exact hOKm y hyx hy0 k1 v' (by rw [hck k1 hk1]; exact mem_of_get hv')
            (fun _ => h3 j v' hj hv')
    case chkBegin l i =>
      have hyx : y ≠ x := fun e => by rw [e, hx] at hq; cases hq
      have hy0 : s.pc y ≠ .init := by rw [hq]; simp
      cases l with
      | nil => trivial
      | cons k1 l =>
        obtain ⟨h1, h2, h3⟩ := hk
        refine ⟨by rw [htx y hyx]; exact h1, hdone y hyx hy0 _ h2, fun j v' hj hv' => ?_⟩
        have hk1 : k1 ≠ k := by
          rintro rfl; have := (hl y).1; rw [hq] at this; simp [readerAt] at this
        rw [hck k1 hk1] at hv'
        exact hOKm y hyx hy0 k1 v' (by rw [hck k1 hk1]; exact mem_of_get hv')
          (fun _ => h3 j v' hj hv')
    case waitDeps =>
      have hyx : y ≠ x := fun e => by rw [e, hx] at hq; cases hq
      exact hdone y hyx (by rw [hq]; simp) _ hk
  · intro k' w hw b hb; rw [hres] at hb; rw [hle]
    rcases hmem k' w hw with ⟨_, rfl⟩ | hw
    · rw [hnb, hrnv] at hb; cases hb
    · exact h.cw1 k' w hw b hb
  · intro k'
    have hD : Disj t = Disj s := by funext a b; simp only [Disj, hres, hle]
    by_cases hk : k' = k
    · subst hk
      rw [hD, List.Perm.pairwise_iff Disj.symm hperm, List.pairwise_cons]
      refine ⟨fun b _ bi bj h1 => ?_, h.cw2 k'⟩
      rw [hnb, hrnv] at h1; cases h1
    · rw [hck k' hk, hD]; exact h.cw2 k'
  · intro y hy; rw [hpc] at hy; rw [hlive]; exact h.lv y hy

/-! ## Garbage collection -/

/-- The collection with the mark `l` can drop `v`: `v` has no begin, or `v`
ended at or before `l`. -/
def GcGone (l : U64) (v : Ver) : Prop :=
  v.begin = none ∨ ∃ e, v.end = some (.ts e) ∧ e.val ≤ l.val

theorem gc_keep_false {l : U64} {p hc : Bool} {v : Ver}
    (h : mvcc_versions.gc_keep l 0#u64 p (coreField v.begin) (coreField v.end) false false hc =
      .ok false) : GcGone l v := by
  unfold GcGone
  rcases he : v.end with _ | ⟨t⟩ | ⟨d⟩ <;> rcases hb : v.begin with _ | ⟨b⟩ | ⟨b⟩ <;>
    simp [he, hb, mvcc_versions.gc_keep, coreField] at h ⊢
  all_goals (split_ifs at h with h1 <;> first | (simp at h; done) | omega)

/-- With no materialized version, the rule 3 never drops the last version. -/
theorem gc_drop_last_false (l c : U64) (p : Bool) (b e : mvcc_versions.Field) :
    mvcc_versions.gc_drop_last l c p b e false = .ok false := by
  cases e <;> cases b <;> simp [mvcc_versions.gc_drop_last]

theorem gcRetain_spec {l : U64} {p hc : Bool} : ∀ {vs kept gone : List Ver},
    gcRetain l p hc vs = .go (kept, gone) →
    kept.Sublist vs ∧ (∀ v ∈ gone, v ∈ vs ∧ GcGone l v) ∧ ∀ v ∈ vs, v ∈ kept ∨ v ∈ gone
  | [], kept, gone, h => by
    simp [gcRetain] at h; obtain ⟨rfl, rfl⟩ := h; simp
  | v :: vs, kept, gone, h => by
    unfold gcRetain at h
    split at h <;> simp at h <;> obtain ⟨rfl, rfl⟩ := h <;> rename_i hk hr
    · obtain ⟨h1, h2, h3⟩ := gcRetain_spec hr
      refine ⟨h1.cons_cons _, fun w hw => ⟨List.mem_cons_of_mem _ (h2 w hw).1, (h2 w hw).2⟩, ?_⟩
      intro w hw; rcases List.mem_cons.1 hw with rfl | hw
      · exact Or.inl List.mem_cons_self
      · rcases h3 w hw with h | h
        · exact Or.inl (List.mem_cons_of_mem _ h)
        · exact Or.inr h
    · obtain ⟨h1, h2, h3⟩ := gcRetain_spec hr
      refine ⟨h1.cons _, fun w hw => ?_, fun w hw => ?_⟩
      · rcases List.mem_cons.1 hw with rfl | hw
        · exact ⟨List.mem_cons_self, gc_keep_false (match_ok hk)⟩
        · exact ⟨List.mem_cons_of_mem _ (h2 w hw).1, (h2 w hw).2⟩
      · rcases List.mem_cons.1 hw with rfl | hw
        · exact Or.inr List.mem_cons_self
        · rcases h3 w hw with h | h
          · exact Or.inl h
          · exact Or.inr (List.mem_cons_of_mem _ h)

/-- The collection of a chain keeps a sublist of it, drops versions that
`GcGone` allows, and each version of the chain stays or leaves. -/
theorem gcVersionChain_spec {l : U64} {p : Bool} {vs kept gone : List Ver}
    (h : gcVersionChain l p vs = .go (kept, gone)) :
    kept.Sublist vs ∧ (∀ v ∈ gone, v ∈ vs ∧ GcGone l v) ∧ ∀ v ∈ vs, v ∈ kept ∨ v ∈ gone := by
  unfold gcVersionChain at h
  simp only [gc_drop_last_false, Result.match.ok] at h
  have h' : gcRetain l p (hasCurrent vs) vs = .go (kept, gone) := by
    rw [← h]; split <;> simp_all
  exact gcRetain_spec h'

theorem Inv.gcChain {s : Sys} {l : U64} {k : Nat} {kept gone : List Ver} {dr : Nat → List Ver}
    {g : GcPc} (h : Inv s) (hlf : lockFree s k)
    (hsub : kept.Sublist (s.chain k)) (hgone : ∀ v ∈ gone, v ∈ s.chain k ∧ GcGone l v)
    (hall : ∀ v ∈ s.chain k, v ∈ kept ∨ v ∈ gone)
    (htu : TU { s with chain := Function.update s.chain k kept, dropped := dr, gc := g }) :
    Inv { s with chain := Function.update s.chain k kept, dropped := dr, gc := g } := by
  have hmem : ∀ k' v, v ∈ Function.update s.chain k kept k' → v ∈ s.chain k' := by
    intro k' v hv
    by_cases hk : k' = k
    · subst hk; rw [Function.update_self] at hv; exact hsub.subset hv
    · rwa [Function.update_of_ne hk] at hv
  have hdone : ∀ w ks, Done s w ks →
      Done { s with chain := Function.update s.chain k kept, dropped := dr, gc := g } w ks :=
    fun w ks hd k' hk hn v hv => hd k' hk hn v (hmem k' v hv)
  refine
    { tu := htu
      initTx := h.initTx
      fo := fun k' v hv => h.fo k' v (hmem k' v hv)
      b4 := h.b4
      pcst := h.pcst
      vb := fun k' v hv => h.vb k' v (hmem k' v hv)
      vinv := fun k' v hv => h.vinv k' v (hmem k' v hv)
      rinv := fun k' v hv => h.rinv k' v (hmem k' v hv)
      uniq := fun k' => ?_
      ownEnd := fun x hx k' v hv => h.ownEnd x hx k' v (hmem k' v hv)
      lk := h.lk
      ds := fun x => ?_
      we := fun w k' hk hst hnb => ?_
      okc := fun w => ?_
      cw1 := fun k' v hv => h.cw1 k' v (hmem k' v hv)
      cw2 := fun k' => ?_
      lv := h.lv }
  · show (Function.update s.chain k kept k').Pairwise (Uq s)
    by_cases hk : k' = k
    · subst hk; rw [Function.update_self]; exact (h.uniq k').sublist hsub
    · rw [Function.update_of_ne hk]; exact h.uniq k'
  · have hd := h.ds x
    show DsAt _ x (s.pc x)
    generalize hp : s.pc x = p at hd
    cases p with
    | delEnd k' i =>
      by_cases hk : k' = k
      · subst hk; have := (hlf x).2; rw [hp] at this; simp [writerAt] at this
      · obtain ⟨v, h1, h2⟩ := hd
        exact ⟨v, by show (Function.update s.chain k kept k')[i]? = _
                     rw [Function.update_of_ne hk]; exact h1, h2⟩
    | delDecide k' i b =>
      cases b
      · trivial
      · by_cases hk : k' = k
        · subst hk; have := (hlf x).2; rw [hp] at this; simp [writerAt] at this
        · obtain ⟨v, h1, h2, h3⟩ := hd
          exact ⟨v, by show (Function.update s.chain k kept k')[i]? = _
                       rw [Function.update_of_ne hk]; exact h1, h2, h3⟩
    | _ => trivial
  · obtain ⟨v, hv, hm⟩ := h.we w k' hk hst hnb
    refine ⟨v, ?_, hm⟩
    show v ∈ Function.update s.chain k kept k'
    by_cases hkk : k' = k
    · subst hkk
      rw [Function.update_self]
      rcases hall v hv with hk' | hg
      · exact hk'
      · exfalso
        rcases (hgone v hg).2 with hb | ⟨e, he, -⟩
        · exact h.vb k' v hv hb
        · rcases hm with hm | hm
          · have := h.rinv k' v hv (by rw [he]; simp [resolve])
            rw [hm] at this
            rcases hst with hst | ⟨e', hst⟩ <;> change (s.tx w).state = _ at hst <;>
              simp [resolve, hst] at this
          · rw [hm] at he; cases he
    · rw [Function.update_of_ne hkk]; exact hv
  · have hd := h.okc w
    show OkcAt _ w (s.pc w)
    generalize hp : s.pc w = p at hd
    cases p with
    | chk ks' i =>
      cases ks' with
      | nil => trivial
      | cons k' ks' =>
        refine ⟨hd.1, hdone w _ hd.2.1, fun j v hj hv => ?_⟩
        change (Function.update s.chain k kept k')[j]? = some v at hv
        by_cases hk : k' = k
        · subst hk
          rw [Function.update_self] at hv
          cases i with
          | zero =>
            obtain ⟨j', hj'⟩ := List.mem_iff_getElem?.1 (hsub.subset (mem_of_get hv))
            exact hd.2.2 j' v (Nat.zero_le _) hj'
          | succ n => have := (hlf w).1; rw [hp] at this; simp [readerAt] at this
        · rw [Function.update_of_ne hk] at hv; exact hd.2.2 j v hj hv
    | chkBegin ks' i =>
      cases ks' with
      | nil => trivial
      | cons k' ks' =>
        refine ⟨hd.1, hdone w _ hd.2.1, fun j v hj hv => ?_⟩
        change (Function.update s.chain k kept k')[j]? = some v at hv
        by_cases hk : k' = k
        · subst hk; have := (hlf w).1; rw [hp] at this; simp [readerAt] at this
        · rw [Function.update_of_ne hk] at hv; exact hd.2.2 j v hj hv
    | waitDeps => exact hdone w _ hd
    | _ => trivial
  · show (Function.update s.chain k kept k').Pairwise (Disj s)
    by_cases hk : k' = k
    · subst hk; rw [Function.update_self]; exact (h.cw2 k').sublist hsub
    · rw [Function.update_of_ne hk]; exact h.cw2 k'

theorem tick_panic_neutral {s : Sys} {x : U64} (h : tick s x (s.pc x) = .panic) :
    neutral (s.pc x) := by
  generalize s.pc x = p at h
  refine ⟨?_, ?_, ?_, ?_⟩ <;> rintro rfl <;> simp [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at h

theorem Inv.panic {s : Sys} {x : U64} (h : Inv s) (hx : neutral (s.pc x)) :
    Inv (s.setPc x .panicked) :=
  h.move (Move.setPc' s x .panicked) hx (by simp [neutral]) trivial (by simp [writerAt])
    (by simp [readerAt]) trivial trivial

theorem Inv.xeq {s t : Sys} (h : Inv s) (e : XEq s t) : Inv t := by
  have htu := h.tu.xeq e
  rw [e] at htu ⊢
  exact { h with tu := htu }

theorem Inv.skip {s : Sys} {next : U64} (h : Inv s) (hn : s.clock.val + 1 = next.val) :
    Inv (skipTs s next) :=
  { h with tu := h.tu.frame ⟨by simp [skipTs]; omega, fun _ => rfl, fun _ => rfl, fun _ => Iff.rfl⟩ }

theorem Inv.step {ids : List U64} {s s' : Sys} (h : Inv s) (hs : Step ids s s') : Inv s' := by
  have htu := h.tu.step hs
  cases hs with
  | begin x next _ hx _ => exact h.begin hx htu
  | skip next _ => exact { h with tu := htu }
  | readStart x k hx hact hnw =>
    exact h.move (Move.setPc' s x _) (by rw [hx]; simp [neutral]) (by simp [neutral]) hact
      (by simp [writerAt])
      (fun k' h' => Or.inr (by simp [readerAt] at h'; subst h'; exact hnw)) trivial trivial
  | delStart x k hx hact hl =>
    exact h.move (Move.setPc' s x _) (by rw [hx]; simp [neutral]) (by simp [neutral]) hact
      (fun k' h' => Or.inr (by simp [writerAt] at h'; subst h'; exact hl)) (by simp [readerAt])
      trivial trivial
  | insert _ x k hx hact hl hne hi => exact h.insert hx hact hl hne hi htu
  | insertPanic x k hx => exact h.panic (by rw [hx]; simp [neutral])
  | prepare _ x next hx hact hn hp =>
    obtain ⟨hb, ⟨-, -, -, rfl⟩ | ⟨-, hq, -⟩⟩ := prepareTx_go hx hp
    · exact h.skip hn
    refine Inv.xeq ?_ hq
    have htu := h.tu.prepare hx hn hb
    unfold prepOld at htu ⊢
    by_cases hw : (s.tx x).ws = []
    · rw [if_pos hw] at htu ⊢; exact h.prepareP hx hact (Or.inr ⟨rfl, hw⟩) htu
    · rw [if_neg hw] at htu ⊢; exact h.prepareP hx hact (Or.inl rfl) htu
  | preparePanic x _ hx => exact h.panic (by rw [hx]; simp [neutral])
  | commit x e hx hxe hdeps => exact h.commitP hx hxe hdeps htu
  | rollback _ x hx _ hnc hr =>
    have hq := releaseIfHolder_xeq hr
    exact (h.rollbackP hx hnc (htu.xeq hq.symm)).xeq hq
  | rollbackPanic x _ _ _ hr => exact (releaseIfHolder_ne_panic hr).elim
  | exclCas x next hx hact _ hn =>
    rcases casExcl_cases ids s x next with ⟨-, hq, -⟩ | ⟨-, hq⟩
    · refine Inv.xeq ?_ hq
      have h1 := h.skip hn
      exact h1.move (Move.setPc' _ x _) (by show neutral (s.pc x); simp [hx, neutral]) (by simp [neutral])
        (by simp [PcSt]) (by simp [writerAt]) (by simp [readerAt]) trivial trivial
    · rw [hq]; exact h.skip hn
  | exclScan x y rest b hx =>
    exact h.move (Move.setPc' _ x _) (by simp [hx, neutral]) (by split <;> simp [neutral])
      (by split <;> simp [PcSt]) (by split <;> simp [writerAt]) (by split <;> simp [readerAt])
      (by split <;> trivial) (by split <;> trivial) (fun _ _ => by split <;> trivial)
  | exclGiveUp _ x _ _ hr => exact h.xeq (releaseExcl_xeq hr)
  | tick _ x hlk ht =>
    generalize hq : s.pc x = q at hlk ht
    cases q with
    | read k n => exact h.tickRead hq ht
    | readEnd k i => exact h.tickReadEnd hq ht
    | delBegin k n => exact h.tickDelBegin hq ht
    | delEnd k i => exact h.tickDelEnd hq ht
    | delDecide k i vis => exact h.tickDelDecide hq ht htu
    | prepared => exact h.tickPrepared hq hlk ht
    | chk ks n => exact h.tickChk hq hlk ht
    | chkBegin ks i => exact h.tickChkBegin hq ht
    | rewrite ks =>
      cases ks with
      | nil =>
        obtain ⟨e, -, he, -⟩ := tick_rewriteNil hq (by rw [hq]; exact ht)
        exact (h.rewriteNil hq (htu.xeq he.symm)).xeq he
      | cons k0 ks =>
        have hst := h.pcst x; rw [hq] at hst
        obtain ⟨e, he⟩ := hst
        simp only [tick, he, rewriteChain_eq, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht
        cases ht; exact h.rewrite hq he hlk htu
    | rbChain ks =>
      cases ks with
      | nil => simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht; cases ht; exact h.rbNil hq htu
      | cons k0 ks =>
        simp only [tick, rollbackChain_eq, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht
        cases ht; exact h.rbChain hq hlk htu
    | terminate => simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht; cases ht; exact h.terminate hq htu
    | finishing => simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht; cases ht; exact h.finishing hq htu
    | exclBusy =>
      obtain ⟨-, rfl⟩ := tick_exclBusy hq (by rw [hq]; exact ht)
      have h1 : Inv { s with excl := mvcc_exclusive.NO_EXCLUSIVE_TX } := h.xeq rfl
      exact h1.move (Move.setPc' _ x _) (by simp [hq, neutral]) (by simp [neutral])
        (by simp [PcSt]) (by simp [writerAt]) (by simp [readerAt]) trivial trivial
    | exclScan r =>
      cases r with
      | nil =>
        rw [tick_exclScanNil (t := s') hq (by rw [hq]; exact ht)]
        exact h.move (Move.setPc' _ x _) (by simp [hq, neutral]) (by split <;> simp [neutral])
          (by split <;> simp [PcSt]) (by split <;> simp [writerAt]) (by split <;> simp [readerAt])
          (by split <;> trivial) (by split <;> trivial) (fun _ _ => by split <;> trivial)
      | cons => simp [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht
    | _ => simp [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht
  | tickPanic x _ ht => exact h.panic (tick_panic_neutral ht)
  | gcStart => exact { h with tu := htu }
  | gcChain _ l _ k _ _ kept gone _ hlf _ hg =>
    obtain ⟨hsub, hgone, hall⟩ := gcVersionChain_spec hg
    exact h.gcChain (l := l) hlf hsub hgone hall htu
  | gcChainPanic => exact { h with tu := htu }
  | gcScanEnd => exact { h with tu := htu }
  | gcPrune => exact { h with tu := htu }
  | gcEnd => exact { h with tu := htu }

theorem Inv.reach {ids : List U64} {s : Sys} (h : Reach ids s) : Inv s := by
  induction h with
  | refl => exact Inv.init
  | tail _ hs ih => exact ih.step hs

end TursoProtocols.Proofs.MvccSys
