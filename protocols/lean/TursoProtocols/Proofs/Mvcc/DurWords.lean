import TursoProtocols.Proofs.Mvcc.DurLock

/-! # The lock words of the durability model match the lock holders -/

open Aeneas Aeneas.Std Result
open turso_protocols TursoProtocols.MvccDur

namespace TursoProtocols.Proofs.MvccDur

/-- `pager_commit_lock` is `WRITER` when exactly one transaction holds it, and
0 when no transaction holds it. -/
def CmOk (pc : U64 → TPc) (w : U64) : Prop :=
  (∃ x, holdsCommit (pc x) = true ∧ (∀ y, holdsCommit (pc y) = true → y = x) ∧ w = 1#u64) ∨
  ((∀ x, holdsCommit (pc x) = false) ∧ w = 0#u64)

theorem cm_same {pc : U64 → TPc} {w : U64} {x : U64} {p : TPc} (h : CmOk pc w)
    (hp : holdsCommit p = holdsCommit (pc x)) : CmOk (Function.update pc x p) w := by
  rcases h with ⟨z, hz, hu, hw⟩ | ⟨hn, hw⟩
  · refine Or.inl ⟨z, ?_, ?_, hw⟩
    · by_cases hzx : z = x
      · subst hzx; simpa [hp] using hz
      · simpa [Function.update_apply, hzx] using hz
    · intro y hy
      by_cases hyx : y = x
      · subst hyx; simp at hy; exact hu y (hp ▸ hy)
      · simp [Function.update_apply, hyx] at hy; exact hu y hy
  · refine Or.inr ⟨?_, hw⟩
    intro y
    by_cases hyx : y = x
    · subst hyx; simpa [hp] using hn y
    · simpa [Function.update_apply, hyx] using hn y

theorem cm_acq {pc : U64 → TPc} {w w' : U64} {x : U64} {p : TPc} (h : CmOk pc w)
    (ht : rw_lock.try_write w = ok (some w')) (hp : holdsCommit p = true) :
    (∀ y, holdsCommit (pc y) = false) ∧ CmOk (Function.update pc x p) w' := by
  rcases h with ⟨z, hz, hu, rfl⟩ | ⟨hn, rfl⟩
  · have := try_write_some (c := 0) (b := 1) rfl (by norm_num) (by norm_num) ht
    omega
  · obtain ⟨-, -, rfl⟩ := try_write_some (c := 0) (b := 0) rfl (by norm_num) (by norm_num) ht
    refine ⟨hn, Or.inl ⟨x, by simp [hp], ?_, rfl⟩⟩
    intro y hy
    by_cases hyx : y = x
    · exact hyx
    · simp [Function.update_apply, hyx, hn y] at hy

theorem cm_rel {pc : U64 → TPc} {w w' : U64} {x : U64} {p : TPc} (h : CmOk pc w)
    (hx : holdsCommit (pc x) = true) (hu : rw_lock.unlock w = ok w') (hp : holdsCommit p = false) :
    CmOk (Function.update pc x p) w' := by
  rcases h with ⟨z, hz, huq, rfl⟩ | ⟨hn, rfl⟩
  · have hzx := huq x hx
    subst hzx
    have hv := unlock_val hu (Or.inl rfl)
    have : w' = 0#u64 := UScalar.val_eq_imp _ _ (by rw [hv]; rfl)
    refine Or.inr ⟨?_, this⟩
    intro y
    by_cases hyx : y = x
    · subst hyx; simp [hp]
    · rw [Function.update_of_ne hyx]
      cases hy : holdsCommit (pc y)
      · rfl
      · exact absurd (huq y hy) hyx
  · simp [hn x] at hx

theorem cm_holder {pc : U64 → TPc} {w : U64} {x y : U64} (h : CmOk pc w)
    (hx : holdsCommit (pc x) = true) (hy : holdsCommit (pc y) = true) : x = y := by
  rcases h with ⟨z, -, hu, -⟩ | ⟨hn, -⟩
  · rw [hu x hx, hu y hy]
  · simp [hn x] at hx

/-- The number of transactions that hold the read lock of
`blocking_checkpoint_lock`. -/
def readers (ids : List U64) (pc : U64 → TPc) : Nat :=
  (ids.toFinset.filter fun x => holdsRead (pc x) = true).card

/-- The writer bit of `blocking_checkpoint_lock`. -/
def ckBit : CkPc → Nat
  | .idle => 0
  | _ => 1

/-- `blocking_checkpoint_lock` counts the readers, and its writer bit is set
while a checkpoint runs. `try_read` refuses a reader when the count is full,
so the count stays in its 31 bits. -/
def CkOk (ids : List U64) (pc : U64 → TPc) (ck : CkPc) (w : U64) : Prop :=
  w.val = 2 * readers ids pc + ckBit ck ∧ readers ids pc < 2 ^ 31

theorem ckBit_lt (ck : CkPc) : ckBit ck < 2 := by cases ck <;> simp [ckBit]

theorem ckBit_idle {ck : CkPc} (h : ckBit ck = 0) : ck = .idle := by
  cases ck <;> simp_all [ckBit]

theorem ckBit_ne {ck : CkPc} (h : ck ≠ .idle) : ckBit ck = 1 := by
  cases ck <;> simp_all [ckBit]

theorem readers_le (ids : List U64) (pc : U64 → TPc) : readers ids pc ≤ ids.length :=
  (Finset.card_filter_le _ _).trans (List.toFinset_card_le ids)

theorem readers_zero {ids : List U64} {pc : U64 → TPc} (h : readers ids pc = 0) :
    ∀ x ∈ ids, holdsRead (pc x) = false := by
  intro x hx
  unfold readers at h
  rw [Finset.card_eq_zero, Finset.filter_eq_empty_iff] at h
  simpa using h (List.mem_toFinset.2 hx)

theorem readers_pos {ids : List U64} {pc : U64 → TPc} {x : U64} (hx : x ∈ ids)
    (hr : holdsRead (pc x) = true) : 0 < readers ids pc := by
  unfold readers
  apply Finset.card_pos.2
  exact ⟨x, Finset.mem_filter.2 ⟨List.mem_toFinset.2 hx, hr⟩⟩

theorem readers_same {ids : List U64} {pc : U64 → TPc} {x : U64} {p : TPc}
    (hp : holdsRead p = holdsRead (pc x)) : readers ids (Function.update pc x p) = readers ids pc := by
  unfold readers
  congr 1
  apply Finset.filter_congr
  intro y _
  by_cases hyx : y = x
  · subst hyx; simp [hp]
  · simp [Function.update_apply, hyx]

theorem readers_add {ids : List U64} {pc : U64 → TPc} {x : U64} {p : TPc} (hx : x ∈ ids)
    (hpx : holdsRead (pc x) = false) (hp : holdsRead p = true) :
    readers ids (Function.update pc x p) = readers ids pc + 1 := by
  unfold readers
  have : (ids.toFinset.filter fun y => holdsRead (Function.update pc x p y) = true) =
      insert x (ids.toFinset.filter fun y => holdsRead (pc y) = true) := by
    ext y
    by_cases hyx : y = x
    · subst hyx; simp [hp, hx]
    · simp [Function.update_apply, hyx]
  rw [this, Finset.card_insert_of_notMem]
  simp [hpx]

theorem readers_sub {ids : List U64} {pc : U64 → TPc} {x : U64} {p : TPc} (hx : x ∈ ids)
    (hpx : holdsRead (pc x) = true) (hp : holdsRead p = false) :
    readers ids (Function.update pc x p) + 1 = readers ids pc := by
  have h := readers_add (ids := ids) (pc := Function.update pc x p) (x := x) (p := pc x) hx
    (by simp [hp]) hpx
  rw [Function.update_idem, Function.update_eq_self] at h
  exact h.symm

theorem ck_read {ids : List U64} {pc : U64 → TPc} {ck : CkPc} {w w' x : U64} {p : TPc}
    (h : CkOk ids pc ck w) (ht : rw_lock.try_read w = ok (some w'))
    (hx : x ∈ ids) (hpx : holdsRead (pc x) = false) (hp : holdsRead p = true) :
    ck = .idle ∧ CkOk ids (Function.update pc x p) ck w' := by
  obtain ⟨hw, hc⟩ := h
  obtain ⟨h1, h2, h3⟩ := try_read_some ht hw hc (ckBit_lt ck)
  have hck : ck = .idle := ckBit_idle h1
  refine ⟨hck, ?_⟩
  unfold CkOk
  rw [readers_add hx hpx hp]
  omega

theorem ck_unlockR {ids : List U64} {pc : U64 → TPc} {ck : CkPc} {w w' x : U64} {p : TPc}
    (h : CkOk ids pc ck w) (hck : ck = .idle) (hu : rw_lock.unlock w = ok w')
    (hx : x ∈ ids) (hpx : holdsRead (pc x) = true) (hp : holdsRead p = false) :
    CkOk ids (Function.update pc x p) ck w' := by
  have h0 := readers_pos hx hpx
  have h1 := readers_sub (p := p) hx hpx hp
  subst hck
  unfold CkOk at *
  simp only [ckBit] at *
  have hv := unlock_val hu (Or.inr (by omega))
  rw [hv]
  split_ifs <;> omega

theorem ck_same {ids : List U64} {pc : U64 → TPc} {ck : CkPc} {w x : U64} {p : TPc}
    (h : CkOk ids pc ck w) (hp : holdsRead p = holdsRead (pc x)) :
    CkOk ids (Function.update pc x p) ck w := by
  unfold CkOk at *; rw [readers_same hp]; exact h

theorem ck_write {ids : List U64} {pc : U64 → TPc} {ck ck' : CkPc} {w w' : U64}
    (h : CkOk ids pc ck w) (ht : rw_lock.try_write w = ok (some w'))
    (hck' : ck' ≠ .idle) : readers ids pc = 0 ∧ CkOk ids pc ck' w' := by
  obtain ⟨hw, hc⟩ := h
  obtain ⟨h1, -, rfl⟩ := try_write_some hw hc (ckBit_lt ck) ht
  refine ⟨h1, ?_, by omega⟩
  rw [h1, ckBit_ne hck']; rfl

theorem ck_unlockW {ids : List U64} {pc : U64 → TPc} {ck : CkPc} {w w' : U64}
    (h : CkOk ids pc ck w) (hck : ck ≠ .idle) (h0 : readers ids pc = 0)
    (hu : rw_lock.unlock w = ok w') : CkOk ids pc .idle w' := by
  obtain ⟨hw, -⟩ := h
  rw [ckBit_ne hck, h0] at hw
  have hv := unlock_val hu (Or.inl (by omega))
  refine ⟨?_, by omega⟩
  rw [hv, h0]; simp [ckBit, hw]

theorem ck_move {ids : List U64} {pc : U64 → TPc} {ck ck' : CkPc} {w : U64}
    (h : CkOk ids pc ck w) (hck : ck ≠ .idle) (hck' : ck' ≠ .idle) : CkOk ids pc ck' w := by
  obtain ⟨hw, hc⟩ := h
  refine ⟨?_, hc⟩
  rw [ckBit_ne hck']; rw [ckBit_ne hck] at hw; exact hw

end TursoProtocols.Proofs.MvccDur
