import TursoProtocols.Proofs.System.EndToEnd.Main

/-! # A rollback after a spill hides the transaction

`G.wok` keeps the id of a transaction that rolls back after its spill out of
`written`. The committed frames, the acked ids and the recovered transactions
all have their ids in `written`. -/

namespace TursoProtocols.System.EndToEnd
open TursoProtocols.System TursoProtocols.System.Durability

theorem flatMap_ids (sc : List (List Tx)) : sc.flatMap ids = (sc.flatMap id).map (·.id) := by
  induction sc with
  | nil => rfl
  | cons a l ih => rw [List.flatMap_cons, List.flatMap_cons, ih, List.map_append]; rfl

theorem InS_inj {sc : List (List Tx)} (hnd : (sc.flatMap ids).Nodup) {t t' : Tx}
    (ht : InS sc t) (ht' : InS sc t') (h : t.id = t'.id) : t = t' := by
  rw [flatMap_ids] at hnd
  obtain ⟨l, hl, htl⟩ := ht
  obtain ⟨l', hl', htl'⟩ := ht'
  exact List.inj_on_of_nodup_map hnd (List.mem_flatMap.2 ⟨l, hl, htl⟩)
    (List.mem_flatMap.2 ⟨l', hl', htl'⟩) h

theorem flat_val {P : List Tx} {x : Cnt} (hx : x ∈ flat P) : x.2.1 ∈ ids P := by
  obtain ⟨t, ht, hx⟩ := List.mem_flatMap.1 hx
  have : x.2.1 = t.id := by
    simp only [segs, segS, segC, seg, List.mem_append, List.mem_map] at hx
    rcases hx with ⟨j, -, rfl⟩ | ⟨j, -, rfl⟩ <;> rfl
  rw [this]; exact List.mem_map_of_mem ht

theorem rollback_hidden {sc : List (List Tx)} {pages errs ckpts : Nat} {reads : List Nat}
    {s : Sys} {t : Tx} (hgd : GoodScripts sc)
    (h : Relation.ReflTransGen (Step gateOpts) (init sc pages errs ckpts reads) s)
    (ht : InS sc t) (hs : t.spill ≠ []) (hu : t.undo = true) :
    t.id ∉ s.written ∧ t.id ∉ s.acked ∧
      (∀ (n : Nat) (hn : n < s.wal.length), n < s.maxFrame.val → s.wal[n].val ≠ t.id) ∧
      (s.wal.length < 2^32 → ∃ S : List Tx, recover s = dbAfter pages S ∧ t ∉ S) := by
  obtain ⟨B, g, P, hG⟩ := G_reach (step_keeps hgd) h
  have hw : t.id ∉ s.written := fun hm => by
    obtain ⟨t', ht', he, hok⟩ := hG.wok _ hm
    obtain rfl := InS_inj hgd.2.1 ht' ht he
    rcases hok with h0 | h0
    · exact hs h0
    · rw [hu] at h0; exact Bool.noConfusion h0
  have hP : ∀ a ∈ ids (B ++ P), a ∈ s.written := fun a ha => hG.wr.sublist.subset ha
  refine ⟨hw, fun ha => hw (hP _ (hG.ack _ ha)), fun n hn hm he => hw ?_, fun hb => ?_⟩
  · have hx : cnt s.wal[n] ∈ flat P := by
      have hmf : mf s = s.maxFrame.val := rfl
      rw [← hG.shape]
      exact List.mem_map_of_mem (List.mem_iff_getElem.2 ⟨n, by simp; omega, by simp⟩)
    have := flat_val hx
    simp only [cnt] at this
    rw [he] at this
    exact hP _ (by simp only [ids, List.map_append, List.mem_append] at this ⊢; exact .inr this)
  · obtain ⟨S, hr, hwS, -, -⟩ := recover_of_G hgd hG hb
    exact ⟨S, hr, fun hS => hw (hwS.sublist.subset (List.mem_map_of_mem hS))⟩

end TursoProtocols.System.EndToEnd
