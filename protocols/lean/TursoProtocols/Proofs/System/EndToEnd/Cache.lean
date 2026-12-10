import TursoProtocols.Proofs.System.EndToEnd.RestartComplete

/-! # The frame cache agrees with the WAL

`CacheOk` says that the frame cache holds exactly the frames `1 .. cacheHw` of
the WAL, with their pages, and that `cacheHw` is the end of the frames of the
writer, or the max frame when no connection writes. -/

open Aeneas Aeneas.Std Result
open turso_protocols turso_protocols.wal_commit

namespace TursoProtocols.System.EndToEnd

open TursoProtocols.System TursoProtocols.System.Durability

/-- The cache entries of the frames `1 .. k` of a WAL with the pages `w`. -/
def canon (w : List Nat) (k : Nat) : List (Nat × Nat) :=
  (List.range k).map fun n => (w.getD n 0, n + 1)

/-- The frame cache invariant. -/
structure CacheOk (s : Sys) : Prop where
  eq : s.cache = canon (s.wal.map (·.page)) s.cacheHw
  ge : mf s ≤ s.cacheHw
  top : ∀ w, s.writer = some w → s.cacheHw = wtop (s.conn w)
  none : s.writer = none → s.cacheHw = mf s

theorem canon_succ (w : List Nat) (k : Nat) :
    canon w (k + 1) = canon w k ++ [(w.getD k 0, k + 1)] := by
  simp [canon, List.range_succ]

theorem canon_congr {w w' : List Nat} {k : Nat} (h : ∀ n < k, w.getD n 0 = w'.getD n 0) :
    canon w k = canon w' k := by
  unfold canon
  apply List.map_congr_left
  intro n hn
  rw [h n (List.mem_range.1 hn)]

theorem canon_filter_le (w : List Nat) (m : Nat) :
    ∀ k, m ≤ k → (canon w k).filter (fun e => decide (e.2 ≤ m)) = canon w m := by
  intro k hk
  induction k with
  | zero => have : m = 0 := by omega
            subst this; rfl
  | succ k ih =>
    rcases Nat.eq_or_lt_of_le hk with rfl | hk'
    · rw [List.filter_eq_self.2]; intro e he
      simp only [canon, List.mem_map, List.mem_range] at he
      obtain ⟨n, hn, rfl⟩ := he; simp; omega
    · rw [canon_succ, List.filter_append, ih (by omega)]
      simp; omega

theorem canon_filter_lt (w : List Nat) (f k : Nat) (h1 : 1 ≤ f) (hf : f ≤ k + 1) :
    (canon w k).filter (fun e => decide (e.2 < f)) = canon w (f - 1) := by
  rw [← canon_filter_le w (f - 1) k (by omega)]
  congr 1; funext e; simp only [decide_eq_decide]; omega

theorem rollbackCache_ok (s : Sys) (m : Nat) (hc : s.cache = canon (s.wal.map (·.page)) s.cacheHw)
    (hm : m ≤ s.cacheHw) :
    (rollbackCache s m).cache = canon (s.wal.map (·.page)) m ∧ (rollbackCache s m).cacheHw = m := by
  unfold rollbackCache
  split
  · have : s.cacheHw = m := by omega
    exact ⟨by rw [hc, this], this⟩
  · exact ⟨by simp only [hc]; exact canon_filter_le _ _ _ hm, rfl⟩

/-- One `cacheFrame` that adds frame `f` of the WAL `w'`, which agrees with `w`
below `f - 1`, keeps the cache canonical. -/
theorem cacheFrame_canon (s : Sys) (w w' : List Nat) (f : Nat)
    (hc : s.cache = canon w s.cacheHw) (h1 : 1 ≤ f) (hf : f ≤ s.cacheHw + 1)
    (hw : ∀ n < f - 1, w.getD n 0 = w'.getD n 0) :
    (cacheFrame s (w'.getD (f - 1) 0) f).cache = canon w' f ∧
      (cacheFrame s (w'.getD (f - 1) 0) f).cacheHw = f := by
  unfold cacheFrame
  refine ⟨?_, rfl⟩
  have e : f = (f - 1) + 1 := by omega
  dsimp only
  split
  · rw [hc, canon_filter_lt w f _ h1 hf, canon_congr hw, e, canon_succ]; simp
  · have : f = s.cacheHw + 1 := by omega
    rw [hc, this, canon_succ, Nat.add_sub_cancel, canon_congr (k := s.cacheHw) (by
      intro n hn; exact hw n (by omega))]

/-- The frames `a + 1 .. a + ps.length` that `effect` adds to the cache, when the
new WAL `w'` holds `ps` at `a ..` and agrees with `w` below `a`. -/
theorem cacheFold_canon (w w' : List Nat) (a : Nat) (ps : List Nat)
    (hp : ∀ j < ps.length, w'.getD (a + j) 0 = ps.getD j 0)
    (hw : ∀ n < a, w.getD n 0 = w'.getD n 0) :
    ∀ m, 1 ≤ m → m ≤ ps.length → ∀ s : Sys, s.cache = canon w s.cacheHw → a ≤ s.cacheHw →
      ((List.range m).foldl (fun s j => cacheFrame s (ps.getD j 0) (a + 1 + j)) s).cache =
        canon w' (a + m) ∧
      ((List.range m).foldl (fun s j => cacheFrame s (ps.getD j 0) (a + 1 + j)) s).cacheHw = a + m := by
  intro m h1 hm s hc ha
  induction m with
  | zero => omega
  | succ m ih =>
    simp only [List.range_succ, List.foldl_append, List.foldl_cons, List.foldl_nil]
    rcases Nat.eq_zero_or_pos m with rfl | hm0
    · simp only [List.range_zero, List.foldl_nil]
      have := cacheFrame_canon s w w' (a + 1 + 0) hc (by omega) (by omega)
        (by intro n hn; exact hw n (by omega))
      rw [show a + 1 + 0 - 1 = a + 0 by omega, hp 0 (by omega)] at this
      simpa using this
    · obtain ⟨ihc, ihh⟩ := ih hm0 (by omega)
      have := cacheFrame_canon ((List.range m).foldl (fun s j => cacheFrame s (ps.getD j 0) (a + 1 + j)) s)
        w' w' (a + 1 + m) (by rw [ihh]; exact ihc) (by omega) (by omega) (fun _ _ => rfl)
      rw [show a + 1 + m - 1 = a + m by omega, hp m (by omega)] at this
      exact ⟨by rw [this.1]; congr 1; omega, by rw [this.2]; omega⟩

end TursoProtocols.System.EndToEnd
