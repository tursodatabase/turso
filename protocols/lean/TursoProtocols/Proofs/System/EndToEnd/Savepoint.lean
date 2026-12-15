import TursoProtocols.Proofs.System.EndToEnd.Rollback
import TursoProtocols.Proofs.System.EndToEnd.NoPanicCk

/-! # A rollback to a savepoint hides the dropped pages

The committed frames below `maxFrame` are `flat P`. `flat P` holds the segments
`segs t` of each committed transaction `t`, and `segs t` has the pages
`spill ++ pages`. The ids of `P` are distinct (`NP`), so the frames of one
transaction are its segments. -/

namespace TursoProtocols.System.EndToEnd
open TursoProtocols.System TursoProtocols.System.Durability

theorem segs_val {t : Tx} {x : Cnt} (hx : x ∈ segs t) : x.2.1 = t.id := by
  simp only [segs, segS, segC, seg, List.mem_append, List.mem_map] at hx
  rcases hx with ⟨j, -, rfl⟩ | ⟨j, -, rfl⟩ <;> rfl

theorem seg_pages (ps : List Nat) (v : Nat) (c : Bool) : (seg ps v c).map (·.1) = ps := by
  apply List.ext_getElem <;> simp [seg]
  intro i h; simp [List.getElem?_eq_getElem h]

theorem flat_filter {P : List Tx} (hP : (ids P).Nodup) (a : Nat) :
    (flat P).filter (fun x => x.2.1 == a) = [] ∨
      ∃ t ∈ P, t.id = a ∧ (flat P).filter (fun x => x.2.1 == a) = segs t := by
  induction P with
  | nil => exact .inl rfl
  | cons u P ih =>
    simp only [ids, List.map_cons, List.nodup_cons] at hP
    have hf : flat (u :: P) = segs u ++ flat P := by simp [flat]
    rw [hf, List.filter_append]
    by_cases hu : u.id = a
    · subst hu
      have h1 : (segs u).filter (fun x => x.2.1 == u.id) = segs u :=
        List.filter_eq_self.2 fun x hx => by simp [segs_val hx]
      have h2 : (flat P).filter (fun x => x.2.1 == u.id) = [] :=
        List.filter_eq_nil_iff.2 fun x hx he => hP.1 (by
          have := flat_val hx; simp only [beq_iff_eq] at he; rw [he] at this; exact this)
      exact .inr ⟨u, List.mem_cons_self .., rfl, by rw [h1, h2, List.append_nil]⟩
    · have h1 : (segs u).filter (fun x => x.2.1 == a) = [] :=
        List.filter_eq_nil_iff.2 fun x hx he => hu (by
          simp only [beq_iff_eq] at he; rw [← segs_val hx, he])
      rw [h1, List.nil_append]
      rcases ih hP.2 with h | ⟨t, ht, he, h⟩
      · exact .inl h
      · exact .inr ⟨t, List.mem_cons_of_mem _ ht, he, h⟩

theorem filter_cnt (l : List Frame) (a : Nat) :
    (l.filter (fun f => f.val == a)).map cnt = (l.map cnt).filter (fun x => x.2.1 == a) := by
  induction l with
  | nil => rfl
  | cons f l ih => by_cases h : f.val = a <;> simp [h, cnt, ih]

theorem savepoint_committed_holds : TursoProtocols.Props.SavepointCommitted := by
  intro sc pages errs ckpts reads s t hgd hb hr ht _
  obtain ⟨B, g, P, hG⟩ := G_reach (step_keeps hgd) hr
  have hN := NP_reach hgd
    (step_keeps_np_of hgd hb (core_keeps_np hgd) wck_keeps_np pck_keeps_np) hr
  have hids : (ids (B ++ P)).Nodup := hN.nd.sublist hG.wr.sublist
  have hP : (ids P).Nodup := by
    simp only [ids, List.map_append] at hids; exact (List.nodup_append.1 hids).2.1
  have hc := filter_cnt (s.wal.take s.maxFrame.val) t.id
  have hsh : (s.wal.take s.maxFrame.val).map cnt = flat P := hG.shape
  rw [hsh] at hc
  refine ⟨?_, fun hl => ?_⟩
  · rcases flat_filter hP t.id with h | ⟨u, hu, he, h⟩
    · exact .inl (List.map_eq_nil_iff.1 (hc.trans h))
    · obtain rfl : u = t := InS_inj hgd.2.1 (hG.pin u (List.mem_append_right _ hu)) ht he
      refine .inr ?_
      have : ((s.wal.take s.maxFrame.val).filter (fun f => f.val == u.id)).map (·.page) =
          (((s.wal.take s.maxFrame.val).filter (fun f => f.val == u.id)).map cnt).map (·.1) := by
        simp [List.map_map, Function.comp_def, cnt]
      rw [this, hc, h]
      simp only [segs, segS, segC, List.map_append, seg_pages]
  · obtain ⟨S, hrc, -, hS, hack⟩ := recover_of_G hgd hG hl
    refine ⟨S, hrc, fun ha => ?_⟩
    obtain ⟨u, hu, he⟩ := List.mem_map.1 (hack _ ha)
    obtain rfl : u = t := InS_inj hgd.2.1 (hS u hu) ht he
    exact hu

end TursoProtocols.System.EndToEnd
