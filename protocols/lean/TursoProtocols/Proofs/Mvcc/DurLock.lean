import TursoProtocols.Trusted.MvccDurProps

open Aeneas Aeneas.Std Result
open turso_protocols

namespace TursoProtocols.Proofs.MvccDur

theorem land_mask (c b : Nat) (hc : c < 2 ^ 31) (hb : b < 2) :
    (2 * c + b) &&& 4294967294 = 2 * c := by
  have h1 : (2 * c + b) = Nat.bit (decide (b = 1)) c := by
    rcases (by omega : b = 0 ∨ b = 1) with rfl | rfl <;> simp [Nat.bit]
  have h2 : (4294967294 : Nat) = Nat.bit false (2 ^ 31 - 1) := by simp [Nat.bit]
  rw [h1, h2, Nat.land_bit, Nat.and_two_pow_sub_one_eq_mod, Nat.mod_eq_of_lt hc]
  simp [Nat.bit]

theorem size64 : UScalar.size .U64 = 2 ^ 64 := by simp [UScalar.size_def]

theorem has_writer_eq (w : U64) : rw_lock.has_writer w = ok (decide (w.val % 2 = 1)) := by
  simp only [rw_lock.has_writer, rw_lock.WRITER, lift, bind_ok, Result.ok.injEq]
  rw [Bool.eq_iff_iff]
  simp only [bne_iff_ne, ne_eq, decide_eq_true_eq, UScalar.eq_equiv, UScalar.val_and]
  simp [Nat.and_one_is_mod]

theorem mask_eq : (2147483647#u64 <<< 1#i32 : Result U64) = ok 4294967294#u64 := by
  simp only [HShiftLeft.hShiftLeft, UScalar.shiftLeft_IScalar, UScalar.shiftLeft]
  rfl

theorem has_readers_eq (w : U64) (c b : Nat) (hw : w.val = 2 * c + b) (hc : c < 2 ^ 31) (hb : b < 2) :
    rw_lock.has_readers w = ok (decide (c ≠ 0)) := by
  simp only [rw_lock.has_readers, rw_lock.READER_COUNT_MASK, mask_eq, lift, bind_ok, Result.ok.injEq]
  rw [Bool.eq_iff_iff]
  simp only [bne_iff_ne, ne_eq, decide_eq_true_eq, UScalar.eq_equiv, UScalar.val_and, hw]
  have : (4294967294#u64 : U64).val = 4294967294 := rfl
  rw [this, land_mask c b hc hb]
  simp

theorem land_full (w : U64) (hw : w.val < 2 ^ 32) :
    (w &&& 4294967294#u64 = 4294967294#u64) ↔ w.val / 2 = 2 ^ 31 - 1 := by
  have hm : (w &&& 4294967294#u64).val = 2 * (w.val / 2) := by
    simp only [UScalar.val_and]
    have : (4294967294#u64 : U64).val = 4294967294 := rfl
    rw [this]
    have h := land_mask (w.val / 2) (w.val % 2) (by omega) (by omega)
    rw [← h]; congr 1; omega
  rw [UScalar.eq_equiv, hm]
  have : (4294967294#u64 : U64).val = 4294967294 := rfl
  rw [this]
  omega

/-- A reader gets the lock when no writer holds it and the reader count is not
full. -/
theorem try_read_eq (w : U64) (hw : w.val < 2 ^ 32) : rw_lock.try_read w =
    ok (if w.val % 2 = 1 ∨ w.val / 2 = 2 ^ 31 - 1 then none
      else some (core.num.U64.wrapping_add w 2#u64)) := by
  simp only [rw_lock.try_read, has_writer_eq, rw_lock.READER_COUNT_MASK, mask_eq, bind_ok, lift,
    rw_lock.READER_INC]
  by_cases h : w.val % 2 = 1
  · simp [h]
  · by_cases hf : w.val / 2 = 2 ^ 31 - 1
    · simp [h, hf, (land_full w hw).2 hf]
    · have : ¬ (w &&& 4294967294#u64 = 4294967294#u64) := fun h' => hf ((land_full w hw).1 h')
      simp [h, this]; omega

theorem try_read_some {w w' : U64} {c b : Nat} (h : rw_lock.try_read w = ok (some w'))
    (hw : w.val = 2 * c + b) (hc : c < 2 ^ 31) (hb : b < 2) :
    b = 0 ∧ c + 1 < 2 ^ 31 ∧ w'.val = w.val + 2 := by
  rw [try_read_eq w (by omega), Result.ok.injEq] at h
  split_ifs at h with h1 <;> simp only [Option.some.injEq] at h
  subst h
  refine ⟨by omega, by omega, ?_⟩
  simp only [core.num.U64.wrapping_add_val_eq]
  have : (2#u64 : U64).val = 2 := rfl
  rw [this, size64]
  omega

theorem try_write_eq (w : U64) (c b : Nat) (hw : w.val = 2 * c + b) (hc : c < 2 ^ 31) (hb : b < 2) :
    rw_lock.try_write w = ok (if b = 1 ∨ c ≠ 0 then none else some 1#u64) := by
  simp only [rw_lock.try_write, has_writer_eq, has_readers_eq w c b hw hc hb, bind_ok, lift,
    rw_lock.WRITER]
  by_cases h1 : b = 1
  · have : w.val % 2 = 1 := by omega
    simp [this, h1]
  · have : ¬ w.val % 2 = 1 := by omega
    by_cases h2 : c = 0
    · have hb0 : b = 0 := by omega
      have hw0 : w = 0#u64 := by
        apply UScalar.val_eq_imp; rw [hw, h2, hb0]; rfl
      subst hw0; simp [h1, h2]
    · simp [this, h1, h2]

theorem try_write_some {w w' : U64} {c b : Nat} (hw : w.val = 2 * c + b) (hc : c < 2 ^ 31) (hb : b < 2)
    (h : rw_lock.try_write w = ok (some w')) : c = 0 ∧ b = 0 ∧ w' = 1#u64 := by
  rw [try_write_eq w c b hw hc hb, Result.ok.injEq] at h
  split_ifs at h with h1 <;> simp only [Option.some.injEq] at h
  subst h; exact ⟨by omega, by omega, rfl⟩

theorem unlock_eq (w : U64) : rw_lock.unlock w =
    ok (if w.val % 2 = 1 then w &&& ~~~1#u64 else core.num.U64.wrapping_sub w 2#u64) := by
  simp only [rw_lock.unlock, has_writer_eq, bind_ok, lift, rw_lock.WRITER, rw_lock.READER_INC]
  by_cases h : w.val % 2 = 1 <;> simp [h]

theorem unlock_val {w w' : U64} (h : rw_lock.unlock w = ok w') (h2 : w.val % 2 = 1 ∨ 2 ≤ w.val) :
    w'.val = if w.val % 2 = 1 then w.val - 1 else w.val - 2 := by
  rw [unlock_eq, Result.ok.injEq] at h
  subst h
  split_ifs with h1
  · simp only [UScalar.val_and]
    have hm : (~~~1#u64 : U64).val = 2 * (2 ^ 63 - 1) := rfl
    have hlt : w.val < 2 ^ 64 := w.hBounds
    have h3 : w.val = Nat.bit true (w.val / 2) := by simp [Nat.bit]; omega
    have h4 : 2 * (2 ^ 63 - 1) = Nat.bit false (2 ^ 63 - 1) := by simp [Nat.bit]
    rw [hm, h4, h3, Nat.land_bit, Nat.and_two_pow_sub_one_eq_mod]
    simp [Nat.bit]
    omega
  · simp only [core.num.U64.wrapping_sub_val_eq]
    have : (2#u64 : U64).val = 2 := rfl
    rw [this, size64]
    have hlt : w.val < 2 ^ 64 := w.hBounds
    omega

end TursoProtocols.Proofs.MvccDur
