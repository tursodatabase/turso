import TursoProtocols.Proofs.Mvcc.DurWords

/-! # The invariants of the durability model -/

open Aeneas Aeneas.Std Result
open turso_protocols TursoProtocols.MvccDur

namespace TursoProtocols.Proofs.MvccDur

/-- The commit timestamp of a transaction, from `Preparing` on. -/
def tsOf : TPc → Option U64
  | .preparing _ e | .locked e | .appended e | .logged e | .committed e | .done e => some e
  | _ => none

/-- The commit timestamp of a transaction whose record is in the log. -/
def recOf : TPc → Option U64
  | .appended e | .logged e | .committed e | .done e => some e
  | _ => none

/-- The checkpoint wrote the database file. -/
def wrote : CkPc → Bool
  | .written _ | .truncated => true
  | _ => false

/-- `r` is in the current log or in a log of before a truncate. -/
def InL (s : Sys) (r : Rec) : Prop := r ∈ s.log ∨ ∃ old ∈ s.olds, r ∈ old

theorem tsOf_of_recOf {p : TPc} {e : U64} (h : recOf p = some e) : tsOf p = some e := by
  cases p <;> simp_all [recOf, tsOf]

theorem holdsRead_of_recOf {p : TPc} {e : U64} (h : recOf p = some e) (hr : holdsRead p = false) :
    p = .done e := by
  cases p <;> simp_all [recOf, holdsRead]

theorem holdsRead_of_preparingAt {p : TPc} {e : U64} (h : preparingAt p = some e) :
    holdsRead p = true := by
  cases p <;> simp_all [preparingAt, holdsRead]

/-- The invariant that needs no bound on the number of transactions. -/
structure CInv (s : Sys) : Prop where
  cm : CmOk s.pc s.cmLock
  oldsDur : s.olds ≠ [] → s.durable = 0

/-- A transaction whose commit timestamp is at or below `b` is `Committed`. -/
def CommittedTo (pc : U64 → TPc) (b : U64) : Prop :=
  ∀ x e, tsOf (pc x) = some e → e.val ≤ b.val → pc x = .committed e ∨ pc x = .done e

/-- The invariant. `pv` is `passive`: the lock word and the exclusion of the
transactions by the checkpoint hold only without it. -/
structure Inv (ids : List U64) (syncMode pv : Bool) (s : Sys) : Prop where
  dom : ∀ x, x ∉ ids → s.pc x = .init
  ckw : pv = false → CkOk ids s.pc s.ck s.ckLock
  excl : pv = false → s.ck ≠ .idle → ∀ x, holdsRead (s.pc x) = false
  clk : ∀ x, s.pc x ≠ .init → 0 < s.clock.val
  lcClk : s.lastCommitted.val = 0 ∨ s.lastCommitted.val < s.clock.val
  tsClk : ∀ x e, tsOf (s.pc x) = some e → e.val < s.clock.val
  tsUniq : ∀ x y e, tsOf (s.pc x) = some e → tsOf (s.pc y) = some e → x = y
  tsMeta : CommittedTo s.pc s.metaTs
  lcDone : ∀ x e, (s.pc x = .committed e ∨ s.pc x = .done e) → e.val ≤ s.lastCommitted.val
  metaLc : s.metaTs.val ≤ s.lastCommitted.val
  snapOk : ∀ t snap, s.ck = .locked t snap → snap.val ≤ s.lastCommitted.val ∧
    (pv = false → snap = s.lastCommitted) ∧ CommittedTo s.pc snap
  ckDone : pv = false → ∀ x e, wrote s.ck = true → s.pc x = .done e → (x, e) ∈ s.ckpt
  recs : ∀ r, (r ∈ s.ckpt ∨ InL s r) → recOf (s.pc r.1) = some r.2
  ckptMeta : ∀ r ∈ s.ckpt, r.2.val ≤ s.metaTs.val
  logMeta : ∀ r, InL s r → r.2.val ≤ s.metaTs.val → r ∈ s.ckpt
  sync : syncMode = true → ∀ x e, (s.pc x = .logged e ∨ s.pc x = .committed e ∨ s.pc x = .done e) →
    (x, e) ∈ s.log.take s.durable ∨ (x, e) ∈ s.ckpt
  maxLog : ∀ r ∈ s.log, r.2.val ≤ s.maxAppended.val

set_option hygiene false in
/-- Split a goal `∀ y, P (Function.update pc x p y)` on `y = x`. -/
macro "upd_split " x:term : tactic =>
  `(tactic| (intro y; by_cases hy : y = $x <;>
    [rw [hy, Function.update_self]; rw [Function.update_of_ne hy]]))

theorem uniq_same {pc : U64 → TPc} {x : U64} {p : TPc}
    (h : ∀ x y e, tsOf (pc x) = some e → tsOf (pc y) = some e → x = y)
    (hp : tsOf p = tsOf (pc x) ∨ tsOf p = none) :
    ∀ x' y e, tsOf (Function.update pc x p x') = some e →
      tsOf (Function.update pc x p y) = some e → x' = y := by
  intro a b e ha hb
  by_cases hax : a = x <;> by_cases hbx : b = x
  · rw [hax, hbx]
  · rw [hax, Function.update_self] at ha; rw [Function.update_of_ne hbx] at hb
    rcases hp with hp | hp
    · rw [hp] at ha; exact hax ▸ h x b e ha hb
    · simp [hp] at ha
  · rw [hbx, Function.update_self] at hb; rw [Function.update_of_ne hax] at ha
    rcases hp with hp | hp
    · rw [hp] at hb; exact hbx ▸ h a x e ha hb
    · simp [hp] at hb
  · rw [Function.update_of_ne hax] at ha; rw [Function.update_of_ne hbx] at hb
    exact h a b e ha hb

theorem recs_upd {pc : U64 → TPc} {x : U64} {p : TPc} {M : Rec → Prop}
    (h : ∀ r, M r → recOf (pc r.1) = some r.2) (hp : ∀ e, recOf (pc x) = some e → recOf p = some e) :
    ∀ r, M r → recOf (Function.update pc x p r.1) = some r.2 := by
  intro r hr
  by_cases hrx : r.1 = x
  · rw [hrx, Function.update_self]; exact hp _ (hrx ▸ h r hr)
  · rw [Function.update_of_ne hrx]; exact h r hr

theorem readers_none {ids : List U64} {pc : U64 → TPc} (h : ∀ x, holdsRead (pc x) = false) :
    readers ids pc = 0 := by
  unfold readers
  rw [Finset.card_eq_zero, Finset.filter_eq_empty_iff]
  intro x _; simp [h x]

theorem mem_collect {ids : List U64} {s : Sys} {snap : U64} {r : Rec} (h : r ∈ collect ids s snap) :
    (s.pc r.1 = .committed r.2 ∨ s.pc r.1 = .done r.2) ∧ r.2.val ≤ snap.val := by
  unfold collect at h
  obtain ⟨x, -, hx⟩ := List.mem_filterMap.1 h
  revert hx
  cases hpx : s.pc x <;> simp
  all_goals
    rename_i e
    intro he hr
    subst hr
    simp [hpx, he]

theorem collect_of {ids : List U64} {s : Sys} {snap x e : U64} (hx : x ∈ ids)
    (hpc : s.pc x = .committed e ∨ s.pc x = .done e) (he : e.val ≤ snap.val) :
    (x, e) ∈ collect ids s snap := by
  unfold collect
  rcases hpc with hpc | hpc <;> exact List.mem_filterMap.2 ⟨x, hx, by simp [hpc, he]⟩

theorem tsOf_cases {p : TPc} {e : U64} (h : tsOf p = some e) :
    p = .committed e ∨ p = .done e ∨ preparingAt p = some e := by
  cases p <;> simp_all [tsOf, preparingAt]

theorem mem_ids {ids : List U64} {sm pv : Bool} {s : Sys} (I : Inv ids sm pv s) {x : U64}
    (h : s.pc x ≠ .init) : x ∈ ids := by
  by_contra hx; exact h (I.dom x hx)

theorem idle_of {ids : List U64} {sm pv : Bool} {s : Sys} (I : Inv ids sm pv s) (hpv : pv = false)
    {x : U64} (h : holdsRead (s.pc x) = true) : s.ck = .idle := by
  by_contra hc; have := I.excl hpv hc x; simp_all

theorem satsub_val (f : U64) : (core.num.U64.saturating_sub f 1#u64).val = f.val - 1 := by
  have hf := f.hBounds
  simp only [UScalarTy.U64_numBits_eq] at hf
  simp only [core.num.U64.saturating_sub, UScalar.saturating_sub]
  show (BitVec.ofNat _ (max 0 (f.val - 1))).toNat = _
  rw [BitVec.toNat_ofNat]
  simp only [Nat.zero_max]
  exact Nat.mod_eq_of_lt (by simp; omega)

/-- The snapshot is at or below `last_committed_tx_ts` and below the floor. -/
theorem snap_le {lc f snap : U64} (h : mvcc_durability.checkpoint_snapshot_ts lc f = ok snap) :
    snap.val ≤ lc.val ∧ (snap.val < f.val ∨ snap.val = 0) := by
  unfold mvcc_durability.checkpoint_snapshot_ts at h
  have hb := satsub_val f
  simp only [lift, bind_ok] at h
  split_ifs at h with hlt
  · simp only [Result.ok.injEq] at h; subst h
    have : lc.val < (core.num.U64.saturating_sub f 1#u64).val := hlt
    omega
  · simp only [Result.ok.injEq] at h; subst h
    have : ¬ lc.val < (core.num.U64.saturating_sub f 1#u64).val := hlt
    omega

theorem snap_of_max {lc f snap : U64} (hf : f.val = U64.max) (hl : lc.val < U64.max)
    (h : mvcc_durability.checkpoint_snapshot_ts lc f = ok snap) : snap = lc := by
  unfold mvcc_durability.checkpoint_snapshot_ts at h
  have hb : (core.num.U64.saturating_sub f 1#u64).val = U64.max - 1 := by
    rw [U64.max_eq] at hf ⊢
    simp only [core.num.U64.saturating_sub, UScalar.saturating_sub]
    show (BitVec.ofNat _ (max 0 (f.val - 1))).toNat = _
    rw [BitVec.toNat_ofNat, hf]
    simp
  simp only [lift, bind_ok] at h
  split_ifs at h with hlt
  · simp only [Result.ok.injEq] at h; exact h.symm
  · simp only [Result.ok.injEq] at h
    subst h
    apply UScalar.val_eq_imp
    have : ¬ lc.val < (core.num.U64.saturating_sub f 1#u64).val := hlt
    omega

end TursoProtocols.Proofs.MvccDur
