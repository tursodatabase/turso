import TursoProtocols.Proofs.System.EndToEnd.CacheCore

/-! # `find_frame` gives the frame that the WAL gives -/

open Aeneas Aeneas.Std Result
open turso_protocols turso_protocols.wal_commit

namespace TursoProtocols.System.EndToEnd
open TursoProtocols.System TursoProtocols.System.Durability

theorem canon_filter (wal : List Frame) (p hi H : Nat) (hH : hi ≤ H) (hle : hi ≤ wal.length) :
    (canon (wal.map (·.page)) H).filter (fun e => e.1 == p && e.2 ≤ hi) =
      ((List.range hi).filter fun n => wal[n]?.map (·.page) == some p).map
        fun n => ((wal.map (·.page)).getD n 0, n + 1) := by
  obtain ⟨d, rfl⟩ : ∃ d, H = hi + d := ⟨H - hi, by omega⟩
  unfold canon
  have h2 : (((List.range d).map (hi + ·)).map fun n => ((wal.map (·.page)).getD n 0, n + 1)).filter
      (fun e => e.1 == p && e.2 ≤ hi) = [] := by
    rw [List.filter_eq_nil_iff]
    intro a ha
    simp only [List.map_map, List.mem_map, List.mem_range, Function.comp_def] at ha
    obtain ⟨k, -, rfl⟩ := ha
    simp
  rw [List.range_add, List.map_append, List.filter_append, h2, List.append_nil, List.filter_map]
  congr 1
  apply List.filter_congr
  intro n hn
  have hn' : n < wal.length := by have := List.mem_range.1 hn; omega
  have hn2 : n + 1 ≤ hi := List.mem_range.1 hn
  simp [List.getD_eq_getElem?_getD, hn', hn2]

/-- For a reachable state and a range that ends at or below `maxFrame`,
`cacheFind` gives `walFind`. -/
theorem cache_find_wal {scripts : List (List Tx)} {pages errs ckpts : Nat} {reads : List Nat} {s : Sys}
    {p lo hi : Nat} (hgd : GoodScripts scripts) (h : Reach scripts pages errs ckpts reads s)
    (hhi : hi ≤ s.maxFrame.val) : cacheFind s p lo hi = walFind s p lo hi := by
  obtain ⟨hc, B, g, P, hG⟩ := cache_reach hgd h
  have hle : hi ≤ s.wal.length := hhi.trans hG.leM
  have hH : hi ≤ s.cacheHw := hhi.trans hc.ge
  unfold cacheFind walFind
  rw [hc.eq, canon_filter s.wal p hi s.cacheHw hH hle, List.getLast?_map, Option.map_map]
  rfl

end TursoProtocols.System.EndToEnd
