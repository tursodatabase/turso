import TursoProtocols.Proofs.System.EndToEnd.CkLoops

/-! # `claim_read_slot` does not fail when the max frame fits in a `u32` -/

open Aeneas Aeneas.Std Result
open turso_protocols

namespace TursoProtocols.System.CkLoops

theorem crs_tail_ok (u : Bool) (sh : CkSh) (f : Bool) (bi : Usize) (bm : Std.U32) :
    ∃ r, (if f then do
            let (b1, sh4) ← (readSlotsInst u).try_read_slot sh bi
            if b1 then do
              let (i1, sh5) ← (readSlotsInst u).slot_mark sh4 bi
              if i1 != bm then do
                let sh6 ← (readSlotsInst u).unlock_slot sh5 bi
                ok (none, sh6)
              else do
                let (b2, sh6) ← (readSlotsInst u).snapshot_unchanged sh5
                if b2 then do
                  let (b3, sh7) ← (readSlotsInst u).register_reader sh6 bi
                  if b3 then ok (some (wal_read.ReadSlot.Mark bi), sh7) else ok (none, sh7)
                else do
                  let sh7 ← (readSlotsInst u).unlock_slot sh6 bi
                  ok (none, sh7)
            else ok (none, sh4)
          else ok (none, sh)) = ok r := by
  cases f
  · exact ⟨_, rfl⟩
  · simp only [ite_true, readSlotsInst, slotsInst]
    split_ifs <;> simp; split_ifs <;> simp

theorem crs_ok (u : Bool) (s : CkSh) (mf nb : Std.U64) (hWL : s.slotW.length = 5)
    (hle : mf.val ≤ 4294967295) :
    ∃ r, wal_read.claim_read_slot (readSlotsInst u) s mf nb = ok r := by
  have hc : mf ≤ (UScalar.cast .U64 core.num.U32.MAX : Std.U64) := by
    rw [UScalar.le_equiv, U32.cast_U64_val_eq]; simp [U32.rMax]; omega
  unfold wal_read.claim_read_slot
  simp only [lift, bind_ok, massert, hc, ite_true]
  obtain ⟨f0, bi0, bm0, hs0, -⟩ := scan_loop0 s (UScalar.cast .U32 mf)
  obtain ⟨f3, bi3, bm3, hs3, -⟩ := scan_loop3 s (UScalar.cast .U32 mf)
  obtain ⟨⟨a1, b1, c1, d1⟩, hw1, -⟩ := write_loop' s (UScalar.cast .U32 mf) f0 bi0 bm0 hWL
  obtain ⟨⟨a2, b2, c2, d2⟩, hw2, -⟩ := write_loop2 s (UScalar.cast .U32 mf) f0 bi0 bm0 hWL
  obtain ⟨⟨a4, b4, c4, d4⟩, hw4, -⟩ := write_loop4 s (UScalar.cast .U32 mf) f3 bi3 bm3 hWL
  obtain ⟨⟨a5, b5, c5, d5⟩, hw5, -⟩ := write_loop5 s (UScalar.cast .U32 mf) f3 bi3 bm3 hWL
  replace hs0 := (rsi_loop0 u _ _ _ _ _ _).trans hs0
  replace hs3 := (rsi_loop3 u _ _ _ _ _ _).trans hs3
  replace hw1 := (rsi_loop1 u _ _ _ _ _ _).trans hw1
  replace hw2 := (rsi_loop2 u _ _ _ _ _ _).trans hw2
  replace hw4 := (rsi_loop4 u _ _ _ _ _ _).trans hw4
  replace hw5 := (rsi_loop5 u _ _ _ _ _ _).trans hw5
  by_cases heq : mf = nb
  · subst heq
    simp only [ite_true]
    have htr : (readSlotsInst u).try_read_slot s 0#usize =
        if s.slotW.getD 0 false || (true && s.ckptLock) then ok (false, s)
        else ok (true, { s with slotR := s.slotR.modify 0 (· + 1) }) := by
      simp [readSlotsInst, slotsInst]
    by_cases hcond : (s.slotW.getD 0 false || (true && s.ckptLock)) = true
    · simp only [htr, hcond, ite_true, bind_ok, Bool.false_eq_true, ite_false]
      try simp only [Aeneas.Std.uncurry_apply_pair]
      simp only [hs0, bind_ok]
      try simp only [Aeneas.Std.uncurry_apply_pair]
      by_cases hf : f0 = true
      · simp only [hf, ite_true]
        by_cases hl : bm0 < UScalar.cast .U32 mf
        · simp only [hl, ite_true]
          subst hf
          simp only [hw1, bind_ok]; try simp only [Aeneas.Std.uncurry_apply_pair]
          exact crs_tail_ok u a1 b1 c1 d1
        · simp only [hl, ite_false, ite_true]; exact crs_tail_ok u s true bi0 bm0
      · simp only [Bool.not_eq_true] at hf; subst hf
        simp only [Bool.false_eq_true, ite_false, hw2, bind_ok]; try simp only [Aeneas.Std.uncurry_apply_pair]
        exact crs_tail_ok u a2 b2 c2 d2
    · simp only [htr, hcond, Bool.false_eq_true, ite_false, bind_ok, ite_true]
      try simp only [Aeneas.Std.uncurry_apply_pair]
      rw [if_pos trivial]
      simp only [readSlotsInst, slotsInst, bind_ok]
      cases u <;> simp <;> split <;> simp
  · simp only [heq, ite_false, hs3, bind_ok]
    try simp only [Aeneas.Std.uncurry_apply_pair]
    by_cases hf : f3 = true
    · simp only [hf, ite_true]
      by_cases hl : bm3 < UScalar.cast .U32 mf
      · simp only [hl, ite_true]
        subst hf
        simp only [hw4, bind_ok]; try simp only [Aeneas.Std.uncurry_apply_pair]
        exact crs_tail_ok u a4 b4 c4 d4
      · simp only [hl, ite_false, ite_true]; exact crs_tail_ok u s true bi3 bm3
    · simp only [Bool.not_eq_true] at hf; subst hf
      simp only [Bool.false_eq_true, ite_false, hw5, bind_ok]; try simp only [Aeneas.Std.uncurry_apply_pair]
      exact crs_tail_ok u a5 b5 c5 d5

end TursoProtocols.System.CkLoops
