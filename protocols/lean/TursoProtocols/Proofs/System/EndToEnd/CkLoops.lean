import TursoProtocols.Trusted.Model

/-! # The read-slot loops of the WAL checkpoint core on `CkSh`

`max_safe_frame` and `lock_restart` (protocols/src/wal_checkpoint.rs) loop over
read slots 1..4. These lemmas give their exact result on the shared state `CkSh`
of the system model. -/

open Aeneas Aeneas.Std Result
open turso_protocols

namespace TursoProtocols.System.CkLoops

theorem usize_add_lit {x y z : Usize} (h : x.val + y.val = z.val) (hz : z.val < 2^32) :
    x + y = ok z := by
  have hb := UScalar.add_equiv x y
  have hn : 2^32 ≤ 2^UScalarTy.Usize.numBits := by
    simp [UScalarTy.numBits]; rcases System.Platform.numBits_eq with h | h <;> simp [h]
  have hn' : 2^32 ≤ 2^System.Platform.numBits := by
    rcases System.Platform.numBits_eq with h | h <;> simp [h]
  split at hb
  · rename_i r heq
    rw [Result.match.isOk] at heq
    rw [heq]; congr 1; apply UScalar.eq_of_val_eq; omega
  · simp at hb; omega
  · exact hb.elim

theorem add_1_1 : (1#usize + 1#usize) = ok 2#usize := usize_add_lit (by simp) (by simp)
theorem add_2_1 : (2#usize + 1#usize) = ok 3#usize := usize_add_lit (by simp) (by simp)
theorem add_3_1 : (3#usize + 1#usize) = ok 4#usize := usize_add_lit (by simp) (by simp)
theorem add_4_1 : (4#usize + 1#usize) = ok 5#usize := usize_add_lit (by simp) (by simp)

/-- The state after `lock_restart` takes read slots 1..4: the slots are
write-held and, because `restart_clears_marks` is true, their marks are unused. -/
def lockRestartSh (s : CkSh) : CkSh :=
  { s with slotW := s.slotW.mapIdx fun i b => if i == 0 then b else true,
           marks := s.marks.mapIdx fun i k => if i == 0 then k else wal_read.READMARK_NOT_USED }

theorem lock_restart_free (sh : CkSh) (hW : sh.slotW.length = 5) (hM : sh.marks.length = 5)
    (hfree : ∀ i, 1 ≤ i → i < 5 → sh.slotW.getD i false = false)
    (hR : sh.slotR = List.replicate 5 0) :
    wal_checkpoint.lock_restart ckSlotsInst sh = ok (true, lockRestartSh sh) := by
  obtain ⟨mf, nb, w, cl, cw, ks, ws, rs, ca, ch, gn⟩ := sh
  subst hR
  match ws, hW, ks, hM with
  | [w0, w1, w2, w3, w4], _, [k0, k1, k2, k3, k4], _ =>
  have h1 := hfree 1 (by omega) (by omega)
  have h2 := hfree 2 (by omega) (by omega)
  have h3 := hfree 3 (by omega) (by omega)
  have h4 := hfree 4 (by omega) (by omega)
  simp at h1 h2 h3 h4
  subst h1 h2 h3 h4
  simp [wal_checkpoint.lock_restart, wal_checkpoint.lock_restart_loop0, ckSlotsInst]
  iterate 5
    rw [loop]
    simp [wal_checkpoint.lock_restart_loop0.body, slotsInst, wal_read.READ_SLOTS,
      add_1_1, add_2_1, add_3_1, add_4_1]
  simp [lockRestartSh]

/-- Unfolds every `lock_restart` loop until the result is a value. -/
local macro "lr_unroll" : tactic => `(tactic| (
  simp [wal_checkpoint.lock_restart, wal_checkpoint.lock_restart_loop0, ckSlotsInst]
  repeat
    rw [loop]
    simp [wal_checkpoint.lock_restart_loop0.body, wal_checkpoint.lock_restart_loop0_loop0,
      wal_checkpoint.lock_restart_loop0_loop0.body, slotsInst, wal_read.READ_SLOTS,
      add_1_1, add_2_1, add_3_1, add_4_1]))

/-- When slot `j` is the first of slots 1..4 that is write-held, `lock_restart`
fails. It unlocks the slots 1..j-1 that it took, so `slotW` does not change, but
it does not restore their marks: they stay unused. -/
theorem lock_restart_busy (sh : CkSh) (j : Nat) (hW : sh.slotW.length = 5)
    (hM : sh.marks.length = 5) (hj1 : 1 ≤ j) (hj5 : j < 5)
    (hbusy : sh.slotW.getD j false = true)
    (hfree : ∀ i, 1 ≤ i → i < j → sh.slotW.getD i false = false)
    (hR : sh.slotR = List.replicate 5 0) :
    wal_checkpoint.lock_restart ckSlotsInst sh =
      ok (false, { sh with marks := sh.marks.mapIdx fun i k =>
        if 1 ≤ i && i < j then wal_read.READMARK_NOT_USED else k }) := by
  obtain ⟨mf, nb, w, cl, cw, ks, ws, rs, ca, ch, gn⟩ := sh
  subst hR
  match ws, hW, ks, hM with
  | [w0, w1, w2, w3, w4], _, [k0, k1, k2, k3, k4], _ =>
  simp at hbusy hfree
  obtain rfl | rfl | rfl | rfl : j = 1 ∨ j = 2 ∨ j = 3 ∨ j = 4 := by omega
  · simp at hbusy; subst hbusy; lr_unroll
  · have h1 := hfree 1 (by omega) (by omega)
    simp at hbusy h1; subst hbusy h1; lr_unroll
  · have h1 := hfree 1 (by omega) (by omega)
    have h2 := hfree 2 (by omega) (by omega)
    simp at hbusy h1 h2; subst hbusy h1 h2; lr_unroll
  · have h1 := hfree 1 (by omega) (by omega)
    have h2 := hfree 2 (by omega) (by omega)
    have h3 := hfree 3 (by omega) (by omega)
    simp at hbusy h1 h2 h3; subst hbusy h1 h2 h3; lr_unroll

theorem set_getD_self {α} (l : List α) (i : Nat) (d : α) : l.set i (l.getD i d) = l := by
  induction l generalizing i with
  | nil => simp
  | cons b l ih => cases i <;> simp_all

theorem set_getD_false {l : List Bool} {i : Nat} (h : l.getD i false = false) :
    l.set i false = l := by
  conv => lhs; rw [← h]
  exact set_getD_self l i false

/-- The new mark of read slot `i` after `max_safe_frame` with limit `m` when the
checkpointer gets the slot: a mark below `m` becomes `m` in slot 1 and unused in
the other slots. -/
def msfMark (m : Std.U64) (i : Nat) (k : Std.U32) : Std.U32 :=
  if k.val < m.val then (if i = 1 then UScalar.cast .U32 m else wal_read.READMARK_NOT_USED)
  else k

/-- The marks after `max_safe_frame` with limit `m` when slots 1..4 are free. -/
def msfMarks (m : Std.U64) (l : List Std.U32) : List Std.U32 :=
  l.mapIdx fun i k => if i == 0 then k else msfMark m i k

/-- `max_safe_frame` updates the mark of read slot `i`. -/
def msfSet (m : Std.U64) (i : Nat) (l : List Std.U32) : List Std.U32 :=
  l.set i (msfMark m i (l.getD i wal_read.READMARK_NOT_USED))

theorem msf_body_free (sh : CkSh) (m : Std.U64) (idx : Usize) (hidx : idx.val < 5)
    (hfree : sh.slotW.getD idx.val false = false) (hR : sh.slotR.getD idx.val 0 = 0)
    (hlen : idx.val < sh.slotW.length) :
    wal_checkpoint.max_safe_frame_loop.body ckSlotsInst sh m idx =
      (do let idx1 ← idx + 1#usize
          ok (.cont ({ sh with marks := msfSet m idx.val sh.marks }, m, idx1))) := by
  have hlt : idx < wal_read.READ_SLOTS := by simp [wal_read.READ_SLOTS]; scalar_tac
  have hc : ∀ k : Std.U32, (UScalar.cast .U64 k < m) ↔ k.val < m.val := by
    intro k; rw [UScalar.lt_equiv, U32.cast_U64_val_eq]
  have h1 : (idx = 1#usize) ↔ idx.val = 1 := by
    constructor
    · rintro rfl; rfl
    · intro h; apply UScalar.eq_of_val_eq; simp [h]
  simp only [wal_checkpoint.max_safe_frame_loop.body, hlt, ite_true, ckSlotsInst, slotsInst]
  simp only [lift, bind_ok, hc, h1, msfSet, msfMark]
  have hm := set_getD_self sh.marks idx.val wal_read.READMARK_NOT_USED
  generalize sh.marks.getD idx.val wal_read.READMARK_NOT_USED = k at hm
  have hs := set_getD_false hfree
  have hset : (sh.slotW.set idx.val true).getD idx.val false = true := by
    simp [List.getD_eq_getElem?_getD, hlen]
  generalize idx + 1#usize = r
  simp only [List.getD_eq_getElem?_getD] at hfree hR hset
  by_cases hk : k.val < m.val
  · by_cases hi : idx.val = 1
    · simp only [hi] at hs hfree hR hset ⊢
      simp [hk, hfree, hR, hset, hs]
    · simp [hk, hi, hfree, hR, hset, hs]
  · simp [hk, hm]

theorem msf_loop_step {mf nb w cl cw ks ws rs ca ch gn} (m : Std.U64) (idx idx' : Usize) (hidx : idx.val < 5)
    (hfree : ws.getD idx.val false = false) (hR : rs.getD idx.val 0 = 0) (hlen : idx.val < ws.length)
    (hadd : idx + 1#usize = ok idx') :
    loop (fun x => wal_checkpoint.max_safe_frame_loop.body ckSlotsInst x.1 x.2.1 x.2.2)
        (⟨mf, nb, w, cl, cw, ks, ws, rs, ca, ch, gn⟩, m, idx) =
      loop (fun x => wal_checkpoint.max_safe_frame_loop.body ckSlotsInst x.1 x.2.1 x.2.2)
        (⟨mf, nb, w, cl, cw, msfSet m idx.val ks, ws, rs, ca, ch, gn⟩, m, idx') := by
  rw [loop]
  simp only [msf_body_free ⟨mf, nb, w, cl, cw, ks, ws, rs, ca, ch, gn⟩ m idx hidx hfree hR hlen, hadd, bind_ok]

theorem max_safe_frame_free (sh : CkSh) (m : Std.U64) (hm : m.val ≤ 4294967295)
    (hM : sh.marks.length = 5)
    (hfree : ∀ i, 1 ≤ i → i < 5 → sh.slotW.getD i false = false)
    (hR : ∀ i, 1 ≤ i → i < 5 → sh.slotR.getD i 0 = 0) (hW : sh.slotW.length = 5) :
    wal_checkpoint.max_safe_frame ckSlotsInst sh m =
      ok (m, { sh with marks := msfMarks m sh.marks }) := by
  have hmax : m ≤ UScalar.cast .U64 core.num.U32.MAX := by
    rw [UScalar.le_equiv, U32.cast_U64_val_eq]; simp [U32.rMax]; omega
  obtain ⟨mf, nb, w, cl, cw, ks, ws, rs, ca, ch, gn⟩ := sh
  simp only at hW
  simp only [wal_checkpoint.max_safe_frame, wal_checkpoint.max_safe_frame_loop, lift, bind_ok,
    massert, hmax, ite_true]
  rw [msf_loop_step _ 1#usize 2#usize (by simp) (hfree 1 (by omega) (by omega))
      (hR 1 (by omega) (by omega)) (by simp; omega) add_1_1,
    msf_loop_step _ 2#usize 3#usize (by simp) (hfree 2 (by omega) (by omega))
      (hR 2 (by omega) (by omega)) (by simp; omega) add_2_1,
    msf_loop_step _ 3#usize 4#usize (by simp) (hfree 3 (by omega) (by omega))
      (hR 3 (by omega) (by omega)) (by simp; omega) add_3_1,
    msf_loop_step _ 4#usize 5#usize (by simp) (hfree 4 (by omega) (by omega))
      (hR 4 (by omega) (by omega)) (by simp; omega) add_4_1]
  rw [loop]
  simp [wal_checkpoint.max_safe_frame_loop.body, wal_read.READ_SLOTS, ckSlotsInst]
  match ks, hM with
  | [k0, k1, k2, k3, k4], _ => simp [msfSet, msfMarks]

theorem usize_add_ok_val {x y z : Usize} (h : x + y = ok z) : z.val = x.val + y.val := by
  have hb := UScalar.add_equiv x y
  rw [h, Result.match.ok] at hb
  exact hb.2.1

theorem msf_body_cont {sh sh' : CkSh} {ms ms' : Std.U64} {idx idx' : Usize}
    (h : wal_checkpoint.max_safe_frame_loop.body ckSlotsInst sh ms idx = ok (.cont (sh', ms', idx'))) :
    ms'.val ≤ ms.val ∧ idx'.val = idx.val + 1 ∧ idx.val < 5 := by
  have hlt : idx.val < 5 := by
    by_contra hn
    simp only [wal_checkpoint.max_safe_frame_loop.body, wal_read.READ_SLOTS] at h
    simp [hn] at h
  cases hadd : idx + 1#usize with
  | ret r =>
    have hr := usize_add_ok_val hadd
    simp [wal_checkpoint.max_safe_frame_loop.body, ckSlotsInst, slotsInst, lift, hadd,
      wal_read.READ_SLOTS, hlt] at h
    repeat' (split at h <;> simp at h)
    all_goals
      obtain ⟨_, rfl, rfl⟩ := h
      refine ⟨?_, by simp [hr], hlt⟩
      simp at * <;> omega
  | vis i k =>
    simp [wal_checkpoint.max_safe_frame_loop.body, ckSlotsInst, slotsInst, lift, hadd,
      wal_read.READ_SLOTS, hlt] at h
    repeat' (split at h <;> simp at h)
  | div =>
    simp [wal_checkpoint.max_safe_frame_loop.body, ckSlotsInst, slotsInst, lift, hadd,
      wal_read.READ_SLOTS, hlt] at h
    repeat' (split at h <;> simp at h)

theorem msf_body_done {sh sh' : CkSh} {ms ms' : Std.U64} {idx : Usize}
    (h : wal_checkpoint.max_safe_frame_loop.body ckSlotsInst sh ms idx = ok (.done (sh', ms'))) :
    ms' = ms := by
  cases hadd : idx + 1#usize with
  | ret r =>
    simp [wal_checkpoint.max_safe_frame_loop.body, ckSlotsInst, slotsInst, lift, hadd] at h
    repeat' (split at h <;> try simp at h)
    exact h.2.symm
  | vis i k =>
    simp [wal_checkpoint.max_safe_frame_loop.body, ckSlotsInst, slotsInst, lift, hadd] at h
    repeat' (split at h <;> try simp at h)
    exact h.2.symm
  | div =>
    simp [wal_checkpoint.max_safe_frame_loop.body, ckSlotsInst, slotsInst, lift, hadd] at h
    repeat' (split at h <;> try simp at h)
    exact h.2.symm

theorem msf_loop_le (n : Nat) : ∀ (sh sh' : CkSh) (ms r : Std.U64) (idx : Usize),
    5 - idx.val ≤ n →
    loop (fun x => wal_checkpoint.max_safe_frame_loop.body ckSlotsInst x.1 x.2.1 x.2.2)
      (sh, ms, idx) = ok (sh', r) → r.val ≤ ms.val := by
  induction n with
  | zero =>
    intro sh sh' ms r idx hn h
    rw [loop] at h
    cases hb : wal_checkpoint.max_safe_frame_loop.body ckSlotsInst sh ms idx with
    | ret v =>
      simp only [hb, bind_ok] at h
      cases v with
      | cont p =>
        have := (msf_body_cont hb).2.2
        omega
      | done p =>
        obtain ⟨s2, m2⟩ := p
        have := msf_body_done hb
        simp at h
        obtain ⟨_, rfl⟩ := h
        simp [this]
    | vis i k => simp [hb] at h
    | div => simp [hb] at h
  | succ n ih =>
    intro sh sh' ms r idx hn h
    rw [loop] at h
    cases hb : wal_checkpoint.max_safe_frame_loop.body ckSlotsInst sh ms idx with
    | ret v =>
      simp only [hb, bind_ok] at h
      cases v with
      | cont p =>
        obtain ⟨s2, m2, i2⟩ := p
        obtain ⟨hm, hi, hl⟩ := msf_body_cont hb
        have := ih s2 sh' m2 r i2 (by omega) h
        omega
      | done p =>
        obtain ⟨s2, m2⟩ := p
        have := msf_body_done hb
        simp at h
        obtain ⟨_, rfl⟩ := h
        simp [this]
    | vis i k => simp [hb] at h
    | div => simp [hb] at h

/-- The safe frame is never above the limit `m`. -/
theorem max_safe_frame_le {sh sh' : CkSh} {m r : Std.U64}
    (h : wal_checkpoint.max_safe_frame ckSlotsInst sh m = ok (r, sh')) : r.val ≤ m.val := by
  simp only [wal_checkpoint.max_safe_frame, wal_checkpoint.max_safe_frame_loop, lift, bind_ok,
    massert] at h
  split at h
  · simp only [bind_ok] at h
    generalize hl : loop (fun x => wal_checkpoint.max_safe_frame_loop.body ckSlotsInst x.1 x.2.1 x.2.2)
        (sh, m, 1#usize) = res at h
    cases res with
    | ret v =>
      obtain ⟨s1, ms⟩ := v
      have := msf_loop_le 5 sh s1 m ms 1#usize (by omega) hl
      simp [ckSlotsInst] at h
      obtain ⟨rfl, _⟩ := h
      exact this
    | vis i k => simp at h
    | div => simp at h
  · simp at h

theorem usize_add_small (x y : Usize) (h : x.val + y.val < 2^32) :
    ∃ z, x + y = ok z ∧ z.val = x.val + y.val := by
  have hb := UScalar.add_equiv x y
  have hn : 2^32 ≤ 2^UScalarTy.Usize.numBits := by
    simp [UScalarTy.numBits]; rcases System.Platform.numBits_eq with h | h <;> simp [h]
  have hn' : 2^32 ≤ 2^System.Platform.numBits := by
    rcases System.Platform.numBits_eq with h | h <;> simp [h]
  split at hb
  · rename_i r heq
    rw [Result.match.isOk] at heq
    exact ⟨r, heq, hb.2.1⟩
  · simp at hb; omega
  · exact hb.elim

theorem msf_body_held (sh : CkSh) (m : Std.U64) (idx : Usize) (hidx : idx.val < 5)
    (hfree : sh.slotW.getD idx.val false = false) (hR : sh.slotR.getD idx.val 0 ≠ 0) :
    wal_checkpoint.max_safe_frame_loop.body ckSlotsInst sh m idx =
      (do let idx1 ← idx + 1#usize
          ok (.cont (sh, (if (sh.marks.getD idx.val wal_read.READMARK_NOT_USED).val < m.val then
            UScalar.cast .U64 (sh.marks.getD idx.val wal_read.READMARK_NOT_USED) else m), idx1))) := by
  have hlt : idx < wal_read.READ_SLOTS := by simp [wal_read.READ_SLOTS]; scalar_tac
  have hc : ∀ k : Std.U32, (UScalar.cast .U64 k < m) ↔ k.val < m.val := by
    intro k; rw [UScalar.lt_equiv, U32.cast_U64_val_eq]
  simp only [wal_checkpoint.max_safe_frame_loop.body, hlt, ite_true, ckSlotsInst, slotsInst]
  simp only [lift, bind_ok, hc]
  generalize sh.marks.getD idx.val wal_read.READMARK_NOT_USED = k
  generalize idx + 1#usize = r
  simp only [List.getD_eq_getElem?_getD] at hfree hR
  by_cases hk : k.val < m.val
  · simp [hk, hfree, hR]
  · simp [hk]

/-- The loop invariant of `max_safe_frame` from state `sh0` with limit `m`, at
slot `idx` with the current safe frame `ms`. -/
structure MsfInv (sh0 : CkSh) (m : Nat) (sh : CkSh) (ms : Nat) (idx : Nat) : Prop where
  frame : sh = { sh0 with marks := sh.marks }
  len : sh.marks.length = sh0.marks.length
  rest : ∀ j, (j = 0 ∨ idx ≤ j) →
    sh.marks.getD j wal_read.READMARK_NOT_USED = sh0.marks.getD j wal_read.READMARK_NOT_USED
  held : ∀ j, sh0.slotR.getD j 0 ≠ 0 →
    sh.marks.getD j wal_read.READMARK_NOT_USED = sh0.marks.getD j wal_read.READMARK_NOT_USED
  le : ∀ j, 1 ≤ j → j < idx → ms ≤ (sh.marks.getD j wal_read.READMARK_NOT_USED).val
  lem : ms ≤ m
  geb : ∀ b, b ≤ m → (∀ j, 1 ≤ j → j < 5 → sh0.slotR.getD j 0 ≠ 0 →
    b ≤ (sh0.marks.getD j wal_read.READMARK_NOT_USED).val) → b ≤ ms

theorem NU_val : wal_read.READMARK_NOT_USED.val = 4294967295 := by
  simp [wal_read.READMARK_NOT_USED]

theorem getD_set_ne {α} (l : List α) (i j : Nat) (a d : α) (h : j ≠ i) :
    (l.set i a).getD j d = l.getD j d := by
  simp [List.getD_eq_getElem?_getD, Ne.symm h]

theorem getD_set_eq {α} (l : List α) (i : Nat) (a d : α) (h : i < l.length) :
    (l.set i a).getD i d = a := by
  simp [List.getD_eq_getElem?_getD, h]

theorem msf_inv_step (sh0 sh : CkSh) (m : Nat) (ms : Std.U64) (idx : Usize)
    (hm : m ≤ 4294967295) (hI : MsfInv sh0 m sh ms.val idx.val) (hidx : idx.val < 5)
    (h1 : 1 ≤ idx.val) (hfree : ∀ i, 1 ≤ i → i < 5 → sh0.slotW.getD i false = false)
    (hML : sh0.marks.length = 5) (hWL : sh0.slotW.length = 5) :
    ∃ sh' ms' idx', wal_checkpoint.max_safe_frame_loop.body ckSlotsInst sh ms idx =
      ok (.cont (sh', ms', idx')) ∧ idx'.val = idx.val + 1 ∧ MsfInv sh0 m sh' ms'.val idx'.val := by
  obtain ⟨idx', hadd, hv⟩ := usize_add_small idx 1#usize (by simp; omega)
  replace hv : idx'.val = idx.val + 1 := by simpa using hv
  have hW : sh.slotW.getD idx.val false = false := by
    rw [hI.frame]; exact hfree _ h1 hidx
  have hk0 := hI.rest idx.val (Or.inr (le_refl _))
  have hmsm := hI.lem
  by_cases hR : sh.slotR.getD idx.val 0 = 0
  · have hb := msf_body_free sh ms idx hidx hW hR (by rw [hI.frame]; simp; omega)
    rw [hadd] at hb; simp only [bind_ok] at hb
    refine ⟨_, _, idx', hb, hv, ?_⟩
    have hR0 : sh0.slotR.getD idx.val 0 = 0 := by rw [hI.frame] at hR; exact hR
    have hlen : idx.val < sh.marks.length := by rw [hI.len]; omega
    refine ⟨?_, ?_, ?_, ?_, ?_, hI.lem, hI.geb⟩
    · conv => lhs; rw [hI.frame]
    · simp [msfSet, hI.len]
    · intro j hj
      rw [msfSet, getD_set_ne _ _ _ _ _ (by omega)]
      exact hI.rest j (by omega)
    · intro j hj
      have : j ≠ idx.val := by rintro rfl; exact hj hR0
      rw [msfSet, getD_set_ne _ _ _ _ _ this]; exact hI.held j hj
    · intro j hj1 hj2
      rw [hv] at hj2
      by_cases he : j = idx.val
      · subst he
        rw [msfSet, getD_set_eq _ _ _ _ hlen, msfMark]
        split
        · split
          · scalar_tac
          · rw [NU_val]; omega
        · omega
      · rw [msfSet, getD_set_ne _ _ _ _ _ he]; exact hI.le j hj1 (by omega)
  · have hb := msf_body_held sh ms idx hidx hW hR
    rw [hadd] at hb; simp only [bind_ok] at hb
    refine ⟨_, _, idx', hb, hv, ?_⟩
    refine ⟨hI.frame, hI.len, ?_, hI.held, ?_, ?_, ?_⟩
    · intro j hj; exact hI.rest j (by omega)
    · intro j hj1 hj2
      rw [hv] at hj2
      split
      · rw [U32.cast_U64_val_eq]
        by_cases he : j = idx.val
        · subst he; exact le_refl _
        · have := hI.le j hj1 (by omega); omega
      · by_cases he : j = idx.val
        · subst he; omega
        · exact hI.le j hj1 (by omega)
    · split
      · rw [U32.cast_U64_val_eq]; omega
      · exact hmsm
    · intro b hb hbm
      split
      · rw [U32.cast_U64_val_eq, hk0]
        exact hbm _ h1 hidx (by rw [hI.frame] at hR; exact hR)
      · exact hI.geb b hb hbm

theorem msf_loop_inv (sh0 : CkSh) (m : Nat) (hm : m ≤ 4294967295)
    (hfree : ∀ i, 1 ≤ i → i < 5 → sh0.slotW.getD i false = false)
    (hML : sh0.marks.length = 5) (hWL : sh0.slotW.length = 5) (n : Nat) :
    ∀ (sh : CkSh) (ms : Std.U64) (idx : Usize), 5 - idx.val ≤ n → 1 ≤ idx.val → idx.val ≤ 5 →
    MsfInv sh0 m sh ms.val idx.val →
    ∃ sh' r, loop (fun x => wal_checkpoint.max_safe_frame_loop.body ckSlotsInst x.1 x.2.1 x.2.2)
      (sh, ms, idx) = ok (sh', r) ∧ MsfInv sh0 m sh' r.val 5 := by
  induction n with
  | zero =>
    intro sh ms idx hn h1 h5 hI
    have he : idx.val = 5 := by omega
    have hlt : ¬ idx < wal_read.READ_SLOTS := by simp [wal_read.READ_SLOTS]; scalar_tac
    refine ⟨sh, ms, ?_, he ▸ hI⟩
    rw [loop]
    simp [wal_checkpoint.max_safe_frame_loop.body, hlt]
  | succ n ih =>
    intro sh ms idx hn h1 h5 hI
    by_cases hl : idx.val < 5
    · obtain ⟨sh2, ms2, idx2, hb, hv, hI2⟩ := msf_inv_step sh0 sh m ms idx hm hI hl h1 hfree hML hWL
      rw [loop]
      simp only [hb, bind_ok]
      exact ih sh2 ms2 idx2 (by omega) (by omega) (by omega) hI2
    · have he : idx.val = 5 := by omega
      have hlt : ¬ idx < wal_read.READ_SLOTS := by simp [wal_read.READ_SLOTS]; scalar_tac
      refine ⟨sh, ms, ?_, he ▸ hI⟩
      rw [loop]
      simp [wal_checkpoint.max_safe_frame_loop.body, hlt]

/-- `max_safe_frame` when no other process holds slots 1..4 exclusively, with
readers on any slot. The result `r` is at most each mark of slots 1..4 after the
call, the marks of slots that readers hold do not change, and `r` is at least each
bound below `m` and below the marks of slots 1..4 before the call. -/
theorem max_safe_frame_readers (sh : CkSh) (m : Std.U64) (hm : m.val ≤ 4294967295)
    (hML : sh.marks.length = 5) (hWL : sh.slotW.length = 5)
    (hfree : ∀ i, 1 ≤ i → i < 5 → sh.slotW.getD i false = false) :
    ∃ r sh', wal_checkpoint.max_safe_frame ckSlotsInst sh m = ok (r, sh') ∧
      MsfInv sh m.val sh' r.val 5 := by
  have hmax : m ≤ UScalar.cast .U64 core.num.U32.MAX := by
    rw [UScalar.le_equiv, U32.cast_U64_val_eq]; simp [U32.rMax]; omega
  have hI0 : MsfInv sh m.val sh m.val (1#usize).val :=
    ⟨rfl, rfl, fun _ _ => rfl, fun _ _ => rfl, fun j h1 h2 => by simp at h2; omega, le_refl _,
      fun _ hb _ => hb⟩
  obtain ⟨sh', r, hl, hI⟩ := msf_loop_inv sh m.val hm hfree hML hWL 5 sh m 1#usize
    (by simp) (by simp) (by simp) hI0
  refine ⟨r, sh', ?_, hI⟩
  simp only [wal_checkpoint.max_safe_frame, wal_checkpoint.max_safe_frame_loop, lift, bind_ok,
    massert, hmax, ite_true]
  rw [hl]
  simp [ckSlotsInst]

/-- When slot `j` is the first of slots 1..4 that a reader holds or that is
write-held, `lock_restart` fails. It unlocks the slots 1..j-1 that it took, so
`slotW` and `slotR` do not change, but their marks stay unused. -/
theorem lock_restart_held (sh : CkSh) (j : Nat) (hW : sh.slotW.length = 5)
    (hM : sh.marks.length = 5) (hRl : sh.slotR.length = 5) (hj1 : 1 ≤ j) (hj5 : j < 5)
    (hbusy : sh.slotW.getD j false = true ∨ sh.slotR.getD j 0 ≠ 0)
    (hfree : ∀ i, 1 ≤ i → i < j → sh.slotW.getD i false = false ∧ sh.slotR.getD i 0 = 0) :
    wal_checkpoint.lock_restart ckSlotsInst sh =
      ok (false, { sh with marks := sh.marks.mapIdx fun i k =>
        if 1 ≤ i && i < j then wal_read.READMARK_NOT_USED else k }) := by
  obtain ⟨mf, nb, w, cl, cw, ks, ws, rs, ca, ch, gn⟩ := sh
  match ws, hW, ks, hM, rs, hRl with
  | [w0, w1, w2, w3, w4], _, [k0, k1, k2, k3, k4], _, [r0, r1, r2, r3, r4], _ =>
  simp at hbusy hfree
  obtain rfl | rfl | rfl | rfl : j = 1 ∨ j = 2 ∨ j = 3 ∨ j = 4 := by omega
  · rcases hbusy with h | h
    · simp at h; subst h; lr_unroll
    · obtain ⟨n, rfl⟩ := Nat.exists_eq_succ_of_ne_zero (by simpa using h); lr_unroll
  · obtain ⟨h1, h1'⟩ := hfree 1 (by omega) (by omega)
    simp at h1 h1'; subst h1 h1'
    rcases hbusy with h | h
    · simp at h; subst h; lr_unroll
    · obtain ⟨n, rfl⟩ := Nat.exists_eq_succ_of_ne_zero (by simpa using h); lr_unroll
  · obtain ⟨h1, h1'⟩ := hfree 1 (by omega) (by omega)
    obtain ⟨h2, h2'⟩ := hfree 2 (by omega) (by omega)
    simp at h1 h1' h2 h2'; subst h1 h1' h2 h2'
    rcases hbusy with h | h
    · simp at h; subst h; lr_unroll
    · obtain ⟨n, rfl⟩ := Nat.exists_eq_succ_of_ne_zero (by simpa using h); lr_unroll
  · obtain ⟨h1, h1'⟩ := hfree 1 (by omega) (by omega)
    obtain ⟨h2, h2'⟩ := hfree 2 (by omega) (by omega)
    obtain ⟨h3, h3'⟩ := hfree 3 (by omega) (by omega)
    simp at h1 h1' h2 h2' h3 h3'; subst h1 h1' h2 h2' h3 h3'
    rcases hbusy with h | h
    · simp at h; subst h; lr_unroll
    · obtain ⟨n, rfl⟩ := Nat.exists_eq_succ_of_ne_zero (by simpa using h); lr_unroll

/-- The candidate of the scan in `claim_read_slot`: a used mark of slots 1..4 at
or below `mx`. -/
def ScanOk (sh : CkSh) (mx : Std.U32) (f : Bool) (bi : Usize) (bm : Std.U32) : Prop :=
  f = true → 1 ≤ bi.val ∧ bi.val < 5 ∧ bm = sh.marks.getD bi.val wal_read.READMARK_NOT_USED ∧
    bm ≠ wal_read.READMARK_NOT_USED ∧ bm.val ≤ mx.val


/-- `lock_restart` succeeds when nobody holds any of the slots 1..4, whatever
slot 0 holds. -/
theorem lock_restart_free_rd (sh : CkSh) (hW : sh.slotW.length = 5) (hM : sh.marks.length = 5)
    (hRl : sh.slotR.length = 5)
    (hfree : ∀ i, 1 ≤ i → i < 5 → sh.slotW.getD i false = false ∧ sh.slotR.getD i 0 = 0) :
    wal_checkpoint.lock_restart ckSlotsInst sh = ok (true, lockRestartSh sh) := by
  obtain ⟨mf, nb, w, cl, cw, ks, ws, rs, ca, ch, gn⟩ := sh
  match ws, hW, ks, hM, rs, hRl with
  | [w0, w1, w2, w3, w4], _, [k0, k1, k2, k3, k4], _, [r0, r1, r2, r3, r4], _ =>
  obtain ⟨h1, h1'⟩ := hfree 1 (by omega) (by omega)
  obtain ⟨h2, h2'⟩ := hfree 2 (by omega) (by omega)
  obtain ⟨h3, h3'⟩ := hfree 3 (by omega) (by omega)
  obtain ⟨h4, h4'⟩ := hfree 4 (by omega) (by omega)
  simp at h1 h1' h2 h2' h3 h3' h4 h4'
  subst h1 h1' h2 h2' h3 h3' h4 h4'
  lr_unroll
  all_goals simp [lockRestartSh]
theorem scan_loop (sh : CkSh) (mx : Std.U32) (n : Nat) :
    ∀ (f : Bool) (bi : Usize) (bm : Std.U32) (idx : Usize), 5 - idx.val ≤ n → 1 ≤ idx.val →
    idx.val ≤ 5 → ScanOk sh mx f bi bm →
    ∃ f' bi' bm', loop (fun x => wal_read.claim_read_slot_loop0.body slotsInst mx x.1 x.2.1
        x.2.2.1 x.2.2.2.1 x.2.2.2.2) (sh, f, bi, bm, idx) = ok (sh, f', bi', bm') ∧
      ScanOk sh mx f' bi' bm' := by
  induction n with
  | zero =>
    intro f bi bm idx hn h1 h5 hI
    have hlt : ¬ idx < wal_read.READ_SLOTS := by simp [wal_read.READ_SLOTS]; scalar_tac
    refine ⟨f, bi, bm, ?_, hI⟩
    rw [loop]; simp [wal_read.claim_read_slot_loop0.body, hlt]
  | succ n ih =>
    intro f bi bm idx hn h1 h5 hI
    by_cases hl : idx.val < 5
    · have hlt : idx < wal_read.READ_SLOTS := by simp [wal_read.READ_SLOTS]; scalar_tac
      obtain ⟨idx', hadd, hv⟩ := usize_add_small idx 1#usize (by simp; omega)
      replace hv : idx'.val = idx.val + 1 := by simpa using hv
      have keep : ∀ f2 bi2 bm2, ScanOk sh mx f2 bi2 bm2 →
          wal_read.claim_read_slot_loop0.body slotsInst mx sh f bi bm idx =
            ok (.cont (sh, f2, bi2, bm2, idx')) →
          ∃ f' bi' bm', loop (fun x => wal_read.claim_read_slot_loop0.body slotsInst mx x.1 x.2.1
            x.2.2.1 x.2.2.2.1 x.2.2.2.2) (sh, f, bi, bm, idx) = ok (sh, f', bi', bm') ∧
            ScanOk sh mx f' bi' bm' := by
        intro f2 bi2 bm2 hI2 hb
        rw [loop]; simp only [hb, bind_ok]
        exact ih f2 bi2 bm2 idx' (by omega) (by omega) (by omega) hI2
      generalize hk : sh.marks.getD idx.val wal_read.READMARK_NOT_USED = k
      have hnew : k ≠ wal_read.READMARK_NOT_USED → k.val ≤ mx.val → ScanOk sh mx true idx k :=
        fun h1' h2' _ => ⟨h1, hl, hk.symm, h1', h2'⟩
      simp only [List.getD_eq_getElem?_getD] at hk
      by_cases hA : k = wal_read.READMARK_NOT_USED
      · exact keep f bi bm hI (by simp [wal_read.claim_read_slot_loop0.body, hlt, slotsInst, hadd, hk, hA])
      have hA' : k.val ≠ wal_read.READMARK_NOT_USED.val := fun h => hA (UScalar.eq_of_val_eq h)
      by_cases hB : k.val ≤ mx.val
      · cases f
        · exact keep true idx k (hnew hA hB)
            (by simp [wal_read.claim_read_slot_loop0.body, hlt, slotsInst, hadd, hk, hA', hB])
        · by_cases hC : bm.val < k.val
          · exact keep true idx k (hnew hA hB)
              (by simp [wal_read.claim_read_slot_loop0.body, hlt, slotsInst, hadd, hk, hA', hB, hC])
          · exact keep true bi bm hI
              (by simp [wal_read.claim_read_slot_loop0.body, hlt, slotsInst, hadd, hk, hA', hB, hC])
      · exact keep f bi bm hI
          (by simp [wal_read.claim_read_slot_loop0.body, hlt, slotsInst, hadd, hk, hA', hB])
    · have hlt : ¬ idx < wal_read.READ_SLOTS := by simp [wal_read.READ_SLOTS]; scalar_tac
      refine ⟨f, bi, bm, ?_, hI⟩
      rw [loop]; simp [wal_read.claim_read_slot_loop0.body, hlt]

/-- The result of the slot-claim loop in `claim_read_slot`: no free slot, or the
first free slot `bi'` of slots 1..4 now has mark `mx`. -/
def WOk (sh : CkSh) (mx : Std.U32) (f : Bool) (bi : Usize) (bm : Std.U32)
    (r : CkSh × Bool × Usize × Std.U32) : Prop :=
  (r = (sh, f, bi, bm) ∧
    ∀ i, 1 ≤ i → i < 5 → sh.slotW.getD i false = true ∨ sh.slotR.getD i 0 ≠ 0) ∨
    (r.2.1 = true ∧ 1 ≤ r.2.2.1.val ∧ r.2.2.1.val < 5 ∧ r.2.2.2 = mx ∧
      sh.slotW.getD r.2.2.1.val false = false ∧ sh.slotR.getD r.2.2.1.val 0 = 0 ∧
      r.1 = { sh with marks := sh.marks.set r.2.2.1.val mx })

theorem write_loop (sh : CkSh) (mx : Std.U32) (f : Bool) (bi : Usize) (bm : Std.U32)
    (hWL : sh.slotW.length = 5) (n : Nat) :
    ∀ (idx : Usize), 5 - idx.val ≤ n → 1 ≤ idx.val → idx.val ≤ 5 →
    (∀ i, 1 ≤ i → i < idx.val → sh.slotW.getD i false = true ∨ sh.slotR.getD i 0 ≠ 0) →
    ∃ r, loop (fun x => wal_read.claim_read_slot_loop1.body slotsInst mx f bi bm x.1 x.2)
        (sh, idx) = ok r ∧ WOk sh mx f bi bm r := by
  induction n with
  | zero =>
    intro idx hn h1 h5 hB
    have hlt : ¬ idx < wal_read.READ_SLOTS := by simp [wal_read.READ_SLOTS]; scalar_tac
    refine ⟨_, ?_, Or.inl ⟨rfl, fun i a b => hB i a (by omega)⟩⟩
    rw [loop]; simp [wal_read.claim_read_slot_loop1.body, hlt]
  | succ n ih =>
    intro idx hn h1 h5 hB
    by_cases hl : idx.val < 5
    · have hlt : idx < wal_read.READ_SLOTS := by simp [wal_read.READ_SLOTS]; scalar_tac
      obtain ⟨idx', hadd, hv⟩ := usize_add_small idx 1#usize (by simp; omega)
      replace hv : idx'.val = idx.val + 1 := by simpa using hv
      by_cases c : sh.slotW.getD idx.val false = false ∧ sh.slotR.getD idx.val 0 = 0
      · have hset : (sh.slotW.set idx.val true).getD idx.val false = true :=
          getD_set_eq _ _ _ _ (by omega)
        have hb : wal_read.claim_read_slot_loop1.body slotsInst mx f bi bm sh idx =
            ok (.done ({ sh with marks := sh.marks.set idx.val mx }, true, idx, mx)) := by
          have c1 := c.1; have c2 := c.2
          simp only [List.getD_eq_getElem?_getD] at c1 c2 hset
          simp [wal_read.claim_read_slot_loop1.body, hlt, slotsInst, c1, c2, hset, List.set_set,
            set_getD_false c.1]
        refine ⟨({ sh with marks := sh.marks.set idx.val mx }, true, idx, mx), by rw [loop]; simp [hb],
          Or.inr ⟨rfl, h1, hl, rfl, c.1, c.2, rfl⟩⟩
      · have hb : wal_read.claim_read_slot_loop1.body slotsInst mx f bi bm sh idx =
            ok (.cont (sh, idx')) := by
          simp only [List.getD_eq_getElem?_getD] at c
          by_cases c1 : (sh.slotW[idx.val]?.getD false) = false
          · have c2 : ¬ (sh.slotR[idx.val]?.getD 0 = 0) := fun h => c ⟨c1, h⟩
            simp [wal_read.claim_read_slot_loop1.body, hlt, slotsInst, hadd, c1, c2]
          · simp at c1
            simp [wal_read.claim_read_slot_loop1.body, hlt, slotsInst, hadd, c1]
        rw [loop]; simp only [hb, bind_ok]
        refine ih idx' (by omega) (by omega) (by omega) fun i a b => ?_
        by_cases hi : i = idx.val
        · subst hi
          by_cases w : sh.slotW.getD idx.val false = true
          · exact .inl w
          · exact .inr fun r0 => c ⟨by simpa using w, r0⟩
        · exact hB i a (by omega)
    · have hlt : ¬ idx < wal_read.READ_SLOTS := by simp [wal_read.READ_SLOTS]; scalar_tac
      refine ⟨_, ?_, Or.inl ⟨rfl, fun i a b => hB i a (by omega)⟩⟩
      rw [loop]; simp [wal_read.claim_read_slot_loop1.body, hlt]


/-- The result of `claim_read_slot` on the shared state `s` with snapshot `mf`
and backfill count `nb`. Only the marks and the shared holders can change. A
mark changes only on a slot of 1..4 that nobody holds, to the snapshot. The
claimed slot gets one more shared holder and its mark is at most the snapshot.
Slot 0 is claimed only when the WAL is fully backfilled and no checkpoint holds
the guard. -/
def CrsPost (u : Bool) (s : CkSh) (mf nb : Std.U64) (res : Option wal_read.ReadSlot) (s' : CkSh) : Prop :=
  s'.maxFrame = s.maxFrame ∧ s'.nbackfill = s.nbackfill ∧ s'.writer = s.writer ∧
  s'.ckptLock = s.ckptLock ∧ s'.ckW = s.ckW ∧ s'.slotW = s.slotW ∧
  (s'.marks = s.marks ∨ ∃ i, 1 ≤ i ∧ i < 5 ∧ s.slotW.getD i false = false ∧
    s.slotR.getD i 0 = 0 ∧ s'.marks = s.marks.set i (UScalar.cast .U32 mf)) ∧
  (match res with
   | none => s'.slotR = s.slotR
   | some .DbFile => mf = nb ∧ s.ckptLock = false ∧ s.slotW.getD 0 false = false ∧
       s'.slotR = s.slotR.modify 0 (· + 1) ∧ u = true
   | some (.Mark i) => 1 ≤ i.val ∧ i.val < 5 ∧ s.slotW.getD i.val false = false ∧
       s'.slotR = s.slotR.modify i.val (· + 1) ∧
       (s'.marks.getD i.val wal_read.READMARK_NOT_USED).val ≤ mf.val ∧
       ((s'.marks.getD i.val wal_read.READMARK_NOT_USED).val = mf.val ∨ s.slotR.getD i.val 0 ≠ 0) ∧
       u = true) ∧
  s'.cache = s.cache ∧ s'.cacheHw = s.cacheHw ∧ s'.gen = s.gen

/-- The state and candidate before the last part of `claim_read_slot`. -/
def TPre (s : CkSh) (mx : Std.U32) (sh : CkSh) (f : Bool) (bi : Usize) (bm : Std.U32) : Prop :=
  (sh = s ∨ ∃ i, 1 ≤ i ∧ i < 5 ∧ s.slotW.getD i false = false ∧ s.slotR.getD i 0 = 0 ∧
    sh = { s with marks := s.marks.set i mx }) ∧
  (f = true → 1 ≤ bi.val ∧ bi.val < 5 ∧ sh.marks.getD bi.val wal_read.READMARK_NOT_USED = bm ∧
    bm.val ≤ mx.val ∧
    (bm = mx ∨ s.slotR.getD bi.val 0 ≠ 0 ∨ s.slotW.getD bi.val false = true))

theorem modify_add_sub (l : List Nat) (i : Nat) : (l.modify i (· + 1)).modify i (· - 1) = l := by
  apply List.ext_getElem?; intro n
  simp only [List.getElem?_modify]
  split <;> (try split) <;> cases l[n]? <;> simp_all

theorem crs_tail (u : Bool) (s : CkSh) (mf nb : Std.U64) (hmx : (UScalar.cast .U32 mf).val = mf.val)
    (sh : CkSh) (f : Bool) (bi : Usize) (bm : Std.U32) (res : Option wal_read.ReadSlot) (s' : CkSh)
    (hP : TPre s (UScalar.cast .U32 mf) sh f bi bm)
    (h : (if f then do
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
          else ok (none, sh)) = ok (res, s')) :
    CrsPost u s mf nb res s' := by
  obtain ⟨hsh, hf⟩ := hP
  have base : s' = sh → res = none → CrsPost u s mf nb res s' := by
    rintro rfl rfl
    rcases hsh with rfl | ⟨i, h1, h5, hw, hr, rfl⟩
    · exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, Or.inl rfl, rfl, rfl, rfl, rfl⟩
    · exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, Or.inr ⟨i, h1, h5, hw, hr, rfl⟩, rfl, rfl, rfl, rfl⟩
  cases f
  · simp at h; exact base h.2.symm h.1.symm
  obtain ⟨hb1, hb5, hbm, hle, hmk⟩ := hf rfl
  have hbi0 : (bi.val == 0) = false := by simp; omega
  simp only [ite_true, readSlotsInst, slotsInst, hbi0, Bool.false_and, Bool.or_false] at h
  have hbm' := hbm
  simp only [List.getD_eq_getElem?_getD] at hbm'
  have hwS : sh.slotW = s.slotW ∧ sh.slotR = s.slotR := by
    rcases hsh with rfl | ⟨i, _, _, _, _, rfl⟩ <;> exact ⟨rfl, rfl⟩
  by_cases hw : sh.slotW.getD bi.val false = true
  · have hw' := hw
    simp only [List.getD_eq_getElem?_getD] at hw'
    simp [hw'] at h; exact base h.2.symm h.1.symm
  · have hw' := hw
    simp only [List.getD_eq_getElem?_getD] at hw'
    cases u
    · simp [hw', hbm'] at h
      obtain ⟨rfl, rfl⟩ := h
      apply base _ rfl
      rw [modify_add_sub]
    simp [hw', hbm'] at h
    obtain ⟨rfl, rfl⟩ := h
    have h6 : (sh.marks.getD bi.val wal_read.READMARK_NOT_USED).val = mf.val ∨
        s.slotR.getD bi.val 0 ≠ 0 := by
      rcases hmk with e | e | e
      · left; rw [hbm, e, hmx]
      · exact .inr e
      · rw [← hwS.1] at e; exact absurd e hw
    rcases hsh with rfl | ⟨i, h1, h5, hwi, hri, rfl⟩
    · refine ⟨rfl, rfl, rfl, rfl, rfl, rfl, Or.inl rfl, ⟨hb1, hb5, by simpa using hw, rfl, ?_, h6, rfl⟩, rfl, rfl, rfl⟩
      simp only at hbm ⊢; rw [hbm]; omega
    · refine ⟨rfl, rfl, rfl, rfl, rfl, rfl, Or.inr ⟨i, h1, h5, hwi, hri, rfl⟩, ⟨hb1, hb5,
        by simpa using hw, rfl, ?_, h6, rfl⟩, rfl, rfl, rfl⟩
      simp only at hbm ⊢; rw [hbm]; omega

theorem scan_loop0 (sh : CkSh) (mx : Std.U32) :
    ∃ f bi bm, wal_read.claim_read_slot_loop0 slotsInst sh mx false 0#usize 0#u32 1#usize =
      ok (sh, f, bi, bm) ∧ ScanOk sh mx f bi bm := by
  obtain ⟨f, bi, bm, h, hS⟩ := scan_loop sh mx 5 false 0#usize 0#u32 1#usize (by simp) (by simp)
    (by simp) (by simp [ScanOk])
  exact ⟨f, bi, bm, by simpa [wal_read.claim_read_slot_loop0] using h, hS⟩

theorem scan_loop3 (sh : CkSh) (mx : Std.U32) :
    ∃ f bi bm, wal_read.claim_read_slot_loop3 slotsInst sh mx false 0#usize 0#u32 1#usize =
      ok (sh, f, bi, bm) ∧ ScanOk sh mx f bi bm := by
  obtain ⟨f, bi, bm, h, hS⟩ := scan_loop sh mx 5 false 0#usize 0#u32 1#usize (by simp) (by simp)
    (by simp) (by simp [ScanOk])
  refine ⟨f, bi, bm, ?_, hS⟩
  simp only [wal_read.claim_read_slot_loop3]
  exact h

theorem write_loop' (sh : CkSh) (mx : Std.U32) (f : Bool) (bi : Usize) (bm : Std.U32)
    (hWL : sh.slotW.length = 5) :
    ∃ r, wal_read.claim_read_slot_loop1 slotsInst sh mx f bi bm 1#usize = ok r ∧
      WOk sh mx f bi bm r := by
  obtain ⟨r, h, hW⟩ := write_loop sh mx f bi bm hWL 5 1#usize (by simp) (by simp) (by simp)
    (fun i a b => by simp at b; omega)
  exact ⟨r, by simpa [wal_read.claim_read_slot_loop1] using h, hW⟩

theorem write_loop2 (sh : CkSh) (mx : Std.U32) (f : Bool) (bi : Usize) (bm : Std.U32)
    (hWL : sh.slotW.length = 5) :
    ∃ r, wal_read.claim_read_slot_loop2 slotsInst sh mx f bi bm 1#usize = ok r ∧
      WOk sh mx f bi bm r := by
  obtain ⟨r, h, hW⟩ := write_loop sh mx f bi bm hWL 5 1#usize (by simp) (by simp) (by simp)
    (fun i a b => by simp at b; omega)
  refine ⟨r, ?_, hW⟩
  simp only [wal_read.claim_read_slot_loop2]
  exact h

theorem write_loop4 (sh : CkSh) (mx : Std.U32) (f : Bool) (bi : Usize) (bm : Std.U32)
    (hWL : sh.slotW.length = 5) :
    ∃ r, wal_read.claim_read_slot_loop4 slotsInst sh mx f bi bm 1#usize = ok r ∧
      WOk sh mx f bi bm r := by
  obtain ⟨r, h, hW⟩ := write_loop sh mx f bi bm hWL 5 1#usize (by simp) (by simp) (by simp)
    (fun i a b => by simp at b; omega)
  refine ⟨r, ?_, hW⟩
  simp only [wal_read.claim_read_slot_loop4]
  exact h

theorem write_loop5 (sh : CkSh) (mx : Std.U32) (f : Bool) (bi : Usize) (bm : Std.U32)
    (hWL : sh.slotW.length = 5) :
    ∃ r, wal_read.claim_read_slot_loop5 slotsInst sh mx f bi bm 1#usize = ok r ∧
      WOk sh mx f bi bm r := by
  obtain ⟨r, h, hW⟩ := write_loop sh mx f bi bm hWL 5 1#usize (by simp) (by simp) (by simp)
    (fun i a b => by simp at b; omega)
  refine ⟨r, ?_, hW⟩
  simp only [wal_read.claim_read_slot_loop5]
  exact h

theorem rsi_loop0 (u : Bool) (sh mx f bi bm idx) :
    wal_read.claim_read_slot_loop0 (readSlotsInst u) sh mx f bi bm idx =
      wal_read.claim_read_slot_loop0 slotsInst sh mx f bi bm idx := rfl
theorem rsi_loop1 (u : Bool) (sh mx f bi bm idx) :
    wal_read.claim_read_slot_loop1 (readSlotsInst u) sh mx f bi bm idx =
      wal_read.claim_read_slot_loop1 slotsInst sh mx f bi bm idx := rfl
theorem rsi_loop2 (u : Bool) (sh mx f bi bm idx) :
    wal_read.claim_read_slot_loop2 (readSlotsInst u) sh mx f bi bm idx =
      wal_read.claim_read_slot_loop2 slotsInst sh mx f bi bm idx := rfl
theorem rsi_loop3 (u : Bool) (sh mx f bi bm idx) :
    wal_read.claim_read_slot_loop3 (readSlotsInst u) sh mx f bi bm idx =
      wal_read.claim_read_slot_loop3 slotsInst sh mx f bi bm idx := rfl
theorem rsi_loop4 (u : Bool) (sh mx f bi bm idx) :
    wal_read.claim_read_slot_loop4 (readSlotsInst u) sh mx f bi bm idx =
      wal_read.claim_read_slot_loop4 slotsInst sh mx f bi bm idx := rfl
theorem rsi_loop5 (u : Bool) (sh mx f bi bm idx) :
    wal_read.claim_read_slot_loop5 (readSlotsInst u) sh mx f bi bm idx =
      wal_read.claim_read_slot_loop5 slotsInst sh mx f bi bm idx := rfl

theorem tpre_of_w (s : CkSh) (mx : Std.U32) (f : Bool) (bi : Usize) (bm : Std.U32)
    (hML : s.marks.length = 5) (hS : ScanOk s mx f bi bm) (r : CkSh × Bool × Usize × Std.U32)
    (hW : WOk s mx f bi bm r) : TPre s mx r.1 r.2.1 r.2.2.1 r.2.2.2 := by
  rcases hW with ⟨rfl, hB⟩ | ⟨hf, h1, h5, hbm, hsw, hsr, hr1⟩
  · refine ⟨Or.inl rfl, fun hf => ?_⟩
    obtain ⟨a, b, c, _, d⟩ := hS hf
    refine ⟨a, b, c.symm, d, ?_⟩
    rcases hB _ a b with w | r
    · exact .inr (.inr w)
    · exact .inr (.inl r)
  · refine ⟨Or.inr ⟨_, h1, h5, hsw, hsr, hr1⟩, fun _ => ⟨h1, h5, ?_, by rw [hbm], .inl hbm⟩⟩
    rw [hr1, hbm]; exact getD_set_eq _ _ _ _ (by omega)

theorem crs_spec_eq (u : Bool) (s s' : CkSh) (mf nb : Std.U64) (res : Option wal_read.ReadSlot)
    (hWL : s.slotW.length = 5) (hML : s.marks.length = 5)
    (heq : mf = nb)
    (h : wal_read.claim_read_slot (readSlotsInst u) s mf nb = ok (res, s')) :
    CrsPost u s mf nb res s' := by
  subst heq
  unfold wal_read.claim_read_slot at h
  simp only [lift, bind_ok, massert, rsi_loop0, rsi_loop1, rsi_loop2, rsi_loop3, rsi_loop4,
    rsi_loop5] at h
  split at h
  case isFalse => simp at h
  rename_i hle
  have hmx : (UScalar.cast .U32 mf).val = mf.val := by
    rw [UScalar.le_equiv, U32.cast_U64_val_eq] at hle; simp [U32.rMax] at hle; scalar_tac
  simp only [bind_ok] at h
  obtain ⟨f0, bi0, bm0, hs0, hS0⟩ := scan_loop0 s (UScalar.cast .U32 mf)
  obtain ⟨f3, bi3, bm3, hs3, hS3⟩ := scan_loop3 s (UScalar.cast .U32 mf)
  have hpre : ∀ f bi bm, ScanOk s (UScalar.cast .U32 mf) f bi bm →
      ¬ bm < UScalar.cast .U32 mf →
      TPre s (UScalar.cast .U32 mf) s f bi bm := fun f bi bm hS hnl => ⟨Or.inl rfl, fun hf => by
    obtain ⟨a, b, c, _, d⟩ := hS hf
    refine ⟨a, b, c.symm, d, .inl (UScalar.eq_of_val_eq ?_)⟩
    rw [UScalar.lt_equiv] at hnl; omega⟩
  simp only [if_true] at h
  have htr : (readSlotsInst u).try_read_slot s 0#usize =
      if s.slotW.getD 0 false || (true && s.ckptLock) then ok (false, s)
      else ok (true, { s with slotR := s.slotR.modify 0 (· + 1) }) := by
    simp [readSlotsInst, slotsInst]
  rw [htr] at h
  split at h
  · rename_i hc
    try simp only [bind_ok] at h
    try simp only [Aeneas.Std.uncurry_apply_pair] at h
    try simp only [Bool.false_eq_true, ite_false] at h
    simp only [hs0, bind_ok] at h
    try simp only [Aeneas.Std.uncurry_apply_pair] at h
    split at h
    · split at h
      · obtain ⟨⟨r1, rf, rbi, rbm⟩, hw, hW⟩ := write_loop' s (UScalar.cast .U32 mf) f0 bi0 bm0 hWL
        simp only [hw, bind_ok] at h; try simp only [Aeneas.Std.uncurry_apply_pair] at h
        exact crs_tail u s mf mf hmx r1 rf rbi rbm res s' (tpre_of_w _ _ _ _ _ hML hS0 _ hW) h
      · exact crs_tail u s mf mf hmx s f0 bi0 bm0 res s' (hpre _ _ _ hS0 (by assumption))
          (by rw [show f0 = true from by assumption]; exact h)
    · obtain ⟨⟨r1, rf, rbi, rbm⟩, hw, hW⟩ := write_loop2 s (UScalar.cast .U32 mf) f0 bi0 bm0 hWL
      simp only [hw, bind_ok] at h; try simp only [Aeneas.Std.uncurry_apply_pair] at h
      exact crs_tail u s mf mf hmx r1 rf rbi rbm res s' (tpre_of_w _ _ _ _ _ hML hS0 _ hW) h
  · rename_i hc
    simp at hc
    cases u
    · simp [readSlotsInst, slotsInst, hc.1] at h
      obtain ⟨rfl, rfl⟩ := h
      exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, Or.inl rfl, modify_add_sub _ _, rfl, rfl, rfl⟩
    · simp [readSlotsInst, slotsInst] at h
      obtain ⟨rfl, rfl⟩ := h
      exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, Or.inl rfl, ⟨rfl, by simpa using hc.2,
        by simpa [List.getD_eq_getElem?_getD] using hc.1, rfl, rfl⟩, rfl, rfl, rfl⟩

theorem crs_spec_ne (u : Bool) (s s' : CkSh) (mf nb : Std.U64) (res : Option wal_read.ReadSlot)
    (hWL : s.slotW.length = 5) (hML : s.marks.length = 5)
    (heq : ¬ mf = nb)
    (h : wal_read.claim_read_slot (readSlotsInst u) s mf nb = ok (res, s')) :
    CrsPost u s mf nb res s' := by
  unfold wal_read.claim_read_slot at h
  simp only [lift, bind_ok, massert, heq, ite_false, rsi_loop0, rsi_loop1, rsi_loop2, rsi_loop3, rsi_loop4,
    rsi_loop5] at h
  split at h
  case isFalse => simp at h
  rename_i hle
  have hmx : (UScalar.cast .U32 mf).val = mf.val := by
    rw [UScalar.le_equiv, U32.cast_U64_val_eq] at hle; simp [U32.rMax] at hle; scalar_tac
  simp only [bind_ok] at h
  obtain ⟨f0, bi0, bm0, hs0, hS0⟩ := scan_loop0 s (UScalar.cast .U32 mf)
  obtain ⟨f3, bi3, bm3, hs3, hS3⟩ := scan_loop3 s (UScalar.cast .U32 mf)
  have hpre : ∀ f bi bm, ScanOk s (UScalar.cast .U32 mf) f bi bm →
      ¬ bm < UScalar.cast .U32 mf →
      TPre s (UScalar.cast .U32 mf) s f bi bm := fun f bi bm hS hnl => ⟨Or.inl rfl, fun hf => by
    obtain ⟨a, b, c, _, d⟩ := hS hf
    refine ⟨a, b, c.symm, d, .inl (UScalar.eq_of_val_eq ?_)⟩
    rw [UScalar.lt_equiv] at hnl; omega⟩
  simp only [hs3, bind_ok] at h
  try simp only [Aeneas.Std.uncurry_apply_pair] at h
  split at h
  · split at h
    · obtain ⟨⟨r1, rf, rbi, rbm⟩, hw, hW⟩ := write_loop4 s (UScalar.cast .U32 mf) f3 bi3 bm3 hWL
      simp only [hw, bind_ok] at h; try simp only [Aeneas.Std.uncurry_apply_pair] at h
      exact crs_tail u s mf nb hmx r1 rf rbi rbm res s' (tpre_of_w _ _ _ _ _ hML hS3 _ hW) h
    · exact crs_tail u s mf nb hmx s f3 bi3 bm3 res s' (hpre _ _ _ hS3 (by assumption))
          (by rw [show f3 = true from by assumption]; exact h)
  · obtain ⟨⟨r1, rf, rbi, rbm⟩, hw, hW⟩ := write_loop5 s (UScalar.cast .U32 mf) f3 bi3 bm3 hWL
    simp only [hw, bind_ok] at h
    exact crs_tail u s mf nb hmx r1 rf rbi rbm res s' (tpre_of_w _ _ _ _ _ hML hS3 _ hW) h


theorem claim_read_slot_spec (u : Bool) (s s' : CkSh) (mf nb : Std.U64) (res : Option wal_read.ReadSlot)
    (hWL : s.slotW.length = 5) (hML : s.marks.length = 5)
    (h : wal_read.claim_read_slot (readSlotsInst u) s mf nb = ok (res, s')) :
    CrsPost u s mf nb res s' := by
  by_cases heq : mf = nb
  · exact crs_spec_eq u s s' mf nb res hWL hML heq h
  · exact crs_spec_ne u s s' mf nb res hWL hML heq h

/-- `claim_read_slot` asserts that the max frame fits in a read mark, so a mark
that it moves to the max frame holds its value. -/
theorem claim_read_slot_cast {I : wal_read.ReadSlotsShared CkSh} (s s' : CkSh) (mf nb : Std.U64)
    (res : Option wal_read.ReadSlot)
    (h : wal_read.claim_read_slot I s mf nb = ok (res, s')) :
    (UScalar.cast .U32 mf).val = mf.val := by
  unfold wal_read.claim_read_slot at h
  simp only [lift, bind_ok, massert] at h
  split at h
  case isFalse => simp at h
  rename_i hle
  rw [UScalar.le_equiv, U32.cast_U64_val_eq] at hle; simp [U32.rMax] at hle; scalar_tac

end TursoProtocols.System.CkLoops
