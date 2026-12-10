import TursoProtocols.Extracted.Funs

/-! # The frame scan of the WAL recovery core on a list of verdicts

`scan_val`: on a list of fewer than 2^32 frame verdicts, the Aeneas translation of
`wal_recovery::scan` (protocols/src/wal_recovery.rs) does not fail, and it returns
`scanNat vs 1 0`: the number of the last commit frame before the first frame that
`FrameScan::frame` stops at, or 0. -/

open Aeneas Aeneas.Std Result
open turso_protocols

namespace TursoProtocols.System.RecoveryScan

/-- The scan of `vs` that starts at frame number `n` with the last commit frame `c`. -/
def scanNat : List wal_recovery.FrameVerdict → Nat → Nat → Nat
  | [], _, c => c
  | v :: vs, n, c =>
    if v.page = 0#u32 then c
    else if v.checksum_ok then scanNat vs (n + 1) (if v.db_size > 0#u32 then n else c)
    else c

theorem uadd_ok {ty} (x y : UScalar ty) (h : x.val + y.val < 2^ty.numBits) :
    ∃ z, x + y = ok z ∧ z.val = x.val + y.val := by
  have hb := UScalar.add_equiv x y
  split at hb
  · rename_i r heq
    rw [Result.match.isOk] at heq
    exact ⟨r, heq, hb.2.1⟩
  · simp at hb; omega
  · exact hb.elim

theorem usize_big : 2^32 ≤ 2^UScalarTy.Usize.numBits := by
  simp [UScalarTy.numBits]; rcases System.Platform.numBits_eq with h | h <;> simp [h]

theorem loop_cont (fr : Slice wal_recovery.FrameVerdict) s i s1 i2
    (h : wal_recovery.scan_loop.body fr s i = ok (.cont (s1, i2))) :
    wal_recovery.scan_loop fr s i = wal_recovery.scan_loop fr s1 i2 := by
  conv_lhs => rw [wal_recovery.scan_loop, loop]
  simp only [h, bind_ok]
  rfl

theorem loop_done (fr : Slice wal_recovery.FrameVerdict) s i s1
    (h : wal_recovery.scan_loop.body fr s i = ok (.done s1)) :
    wal_recovery.scan_loop fr s i = ok s1 := by
  rw [wal_recovery.scan_loop, loop]
  simp only [h, bind_ok]

theorem scan_loop_val (fr : Slice wal_recovery.FrameVerdict) (hlen : fr.length < 2^32) :
    ∀ (rest : List wal_recovery.FrameVerdict) (i : Usize) (s : wal_recovery.FrameScan),
      fr.val.drop i.val = rest → s.next_frame.val = i.val + 1 →
      ∃ s', wal_recovery.scan_loop fr s i = ok s' ∧
        s'.last_commit.val = scanNat rest (i.val + 1) s.last_commit.val := by
  intro rest
  induction rest with
  | nil =>
    intro i s hd _
    have hi : ¬ i < Slice.len fr := by
      rw [UScalar.lt_equiv, Slice.len_val]; simp at hd; simp [Slice.length]; omega
    exact ⟨s, loop_done _ _ _ _ (by simp [wal_recovery.scan_loop.body, hi]), rfl⟩
  | cons v rest ih =>
    intro i s hd hn
    have hlt : i.val < fr.length := by
      have := congrArg List.length hd; simp at this; simp [Slice.length]; omega
    have hi : i < Slice.len fr := by rw [UScalar.lt_equiv, Slice.len_val]; exact hlt
    have hv : fr.index_usize i = ok v := by
      have : fr.val[i.val]? = some v := by
        rw [← List.head?_drop, hd]; rfl
      simp [Slice.index_usize, this]
    have hn' : 2^32 ≤ 2^System.Platform.numBits := by
      rcases System.Platform.numBits_eq with h | h <;> simp [h]
    obtain ⟨i2, hi2, hi2v⟩ := uadd_ok i 1#usize (by
      have := usize_big; simp [Slice.length] at hlt hlen; simp; omega)
    obtain ⟨n2, hn2, hn2v⟩ := uadd_ok s.next_frame 1#u64 (by
      simp [Slice.length] at hlt hlen; simp [UScalarTy.numBits]; omega)
    have ei : i2.val = i.val + 1 := by simpa using hi2v
    have en : n2.val = s.next_frame.val + 1 := by simpa using hn2v
    have hd2 : fr.val.drop i2.val = rest := by
      rw [ei, ← List.drop_drop, hd]; rfl
    by_cases hp : v.page = 0#u32
    · refine ⟨s, loop_done _ _ _ _ ?_, by simp [scanNat, hp]⟩
      simp [wal_recovery.scan_loop.body, hi, hv, wal_recovery.FrameScan.frame, hp]
    by_cases hc : v.checksum_ok
    · by_cases hz : v.db_size > 0#u32
      · have step := loop_cont fr s i ⟨n2, s.next_frame⟩ i2 (by
          simp only [wal_recovery.scan_loop.body, hi, ite_true, hv, bind_ok,
            wal_recovery.FrameScan.frame, hp, ite_false, hc, hn2, hz, hi2]; rfl)
        obtain ⟨s', h1, h2⟩ := ih i2 ⟨n2, s.next_frame⟩ hd2 (by simp [en, ei, hn])
        refine ⟨s', step ▸ h1, ?_⟩
        rw [h2]; simp only [scanNat, hp, hc, hz, ite_true, ite_false, ei, hn]
      · have step := loop_cont fr s i { s with next_frame := n2 } i2 (by
          simp only [wal_recovery.scan_loop.body, hi, ite_true, hv, bind_ok,
            wal_recovery.FrameScan.frame, hp, ite_false, hc, hn2, hz, hi2]; rfl)
        obtain ⟨s', h1, h2⟩ := ih i2 { s with next_frame := n2 } hd2 (by simp [en, ei, hn])
        refine ⟨s', step ▸ h1, ?_⟩
        rw [h2]; simp only [scanNat, hp, hc, hz, ite_true, ite_false, ei]
    · refine ⟨s, loop_done _ _ _ _ ?_, by simp [scanNat, hp, hc]⟩
      simp [wal_recovery.scan_loop.body, hi, hv, wal_recovery.FrameScan.frame, hp, hc]

/-- On fewer than 2^32 verdicts, `wal_recovery.scan` returns `scanNat vs 1 0`. -/
theorem scan_val (vs : List wal_recovery.FrameVerdict) (h : vs.length ≤ Usize.max)
    (hlen : vs.length < 2^32) :
    ∃ m : Std.U64, wal_recovery.scan (Slice.from vs h) = ok m ∧ m.val = scanNat vs 1 0 := by
  obtain ⟨s', h1, h2⟩ := scan_loop_val (Slice.from vs h) (by simpa [Slice.length] using hlen) vs
    0#usize ⟨1#u64, 0#u64⟩ (by simp) (by simp)
  refine ⟨s'.last_commit, ?_, by simpa using h2⟩
  simp [wal_recovery.scan, wal_recovery.FrameScan.new, h1]

end TursoProtocols.System.RecoveryScan
