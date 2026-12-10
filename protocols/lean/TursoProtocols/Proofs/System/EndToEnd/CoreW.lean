import TursoProtocols.Proofs.System.EndToEnd.CoreG

/-! # One step of the core of the writer keeps `G` -/

open Aeneas Aeneas.Std Result
open turso_protocols turso_protocols.wal_commit

namespace TursoProtocols.System.EndToEnd
open TursoProtocols.System TursoProtocols.System.Durability

theorem gs_of {sc} (hgd : GoodScripts sc) {t : Tx} (h : InS sc t) :
    t.pages ≠ [] ∧ t.spill.length < 2 ^ 32 ∧ t.pages.length < 2 ^ 32 ∧ t.undone.length < 2 ^ 32 :=
  let ⟨l, hl, ht⟩ := h; hgd.1 l hl t ht

theorem Run.q {s : Sys} {i tx Q L X0} (h : Run s i tx Q L X0) : runQ s i tx = Q := by
  rcases h with ⟨a, b, -, -⟩ | ⟨m, a, -, -, -, b, -, -⟩ <;> simp [runQ, a, b]

theorem Run.qlen {sc} (hgd : GoodScripts sc) {s : Sys} {i tx Q L X0} (hin : InS sc tx)
    (h : Run s i tx Q L X0) : Q.length < 2 ^ 32 := by
  have hb := gs_of hgd hin
  rcases h with ⟨-, rfl, -, -⟩ | ⟨-, -, -, -, -, rfl, -, -⟩
  · exact hb.2.1
  · exact hb.2.2.2

theorem Run.base {sc z} {s : Sys} {B g P} {i tx Q L X0} (hG : G sc z s B g P) (h : Run s i tx Q L X0) :
    mf s ≤ L ∧ L ≤ s.wal.length ∧ (flat P ++ X0).length = L := by
  rcases h with ⟨-, -, rfl, rfl⟩ | ⟨-, -, -, rfl, hl, -, rfl, -⟩
  · exact ⟨le_refl _, hG.leM, by simp [hG.lenP]⟩
  · exact ⟨Nat.le_add_right _ _, hl, by simp [segS, seg_length, hG.lenP]⟩

theorem lmx_upd (u : Sys) (i : Nat) (f : Conn → Conn) (hi : i < u.conns.length)
    (h : ∀ k, (f k).localMax = k.localMax) : lmx (u.updConn i f) i = lmx u i := by
  simp only [lmx, conn_upd_self u i f hi, h]

theorem lmx_set (u : Sys) (i : Nat) (v : U64) (hi : i < u.conns.length) :
    lmx (u.updConn i fun k => { k with localMax := v }) i = v.val := by
  simp only [lmx, conn_upd_self _ i _ hi]

theorem G_set {sc z} {u : Sys} {B g P} {i tx sp c sp' c' b'} (hG : G sc z u B g P)
    (hw : u.writer = some i) (hj : (u.conn i).job = .core tx sp c false) (hin : InS sc tx)
    (hwn : wtop { u.conn i with job := .core tx sp' c' b' } ≤ wtop (u.conn i))
    (hW : WSt (setJ u i tx sp' c' b') B g P i tx sp' c' b') : G sc z (setJ u i tx sp' c' b') B g P :=
  G_wjob hG (hG.wtr i hw).1 hw (hG.ops.not_owner (by simp [hj]) (by simp [hj])) (fun _ ht => ht) hwn
    ⟨tx, sp', c', b', rfl, hin, hW⟩

theorem G_setg {sc z} {u : Sys} {B g P} {i tx sp c sp' c' b'} {f : Conn → Conn} (hG : G sc z u B g P)
    (hw : u.writer = some i) (hj : (u.conn i).job = .core tx sp c false) (hin : InS sc tx)
    (hgs : ∀ k, (f k).script = k.script)
    (hwn : wtop { f (u.conn i) with job := .core tx sp' c' b' } ≤ wtop (u.conn i))
    (hW : WSt (setJ (u.updConn i f) i tx sp' c' b') B g P i tx sp' c' b') :
    G sc z (setJ (u.updConn i f) i tx sp' c' b') B g P := by
  have e := upd_upd u i f (fun k => { k with job := .core tx sp' c' b' })
  rw [show setJ (u.updConn i f) i tx sp' c' b' = _ from e] at hW ⊢
  exact G_wjob hG (hG.wtr i hw).1 hw (hG.ops.not_owner (by simp [hj]) (by simp [hj]))
    (fun t ht => by rw [← hgs (u.conn i)]; exact ht) hwn ⟨tx, sp', c', b', rfl, hin, hW⟩

/-! ## The write of frames -/

theorem e_ws (s : Sys) (i : Nat) (tx : Tx) (c : CommitCore) (r : FrameRange) d (hc : c.result = none)
    {Q : List Nat} (hQ : runQ s i tx = Q) :
    effect s i tx true c (.WriteFrames r d) =
      setJ (({ writeFrames s r.first.bv.toNat Q tx.id false with
          cache := (cacheFrames (writeFrames s r.first.bv.toNat Q tx.id false) r.first.bv.toNat Q).cache,
          cacheHw := (cacheFrames (writeFrames s r.first.bv.toNat Q tx.id false) r.first.bv.toNat
            Q).cacheHw }).updConn i fun k => { k with dirty := true })
        i tx true { c with result := some .Ok } false := by
  subst hQ
  have e := cacheFrames_eq (writeFrames s r.first.bv.toNat (runQ s i tx) tx.id false) r.first.bv.toNat
    (runQ s i tx)
  unfold cacheFrames at e
  simp only [effect, complete_none _ hc, if_true, if_false, Bool.not_true, Bool.not_false,
    Bool.false_eq_true]
  rw [e]; rfl

theorem e_wc (s : Sys) (i : Nat) (tx : Tx) (c : CommitCore) (r : FrameRange) d (hc : c.result = none) :
    effect s i tx false c (.WriteFrames r d) =
      setJ ({ writeFrames s r.first.bv.toNat tx.pages tx.id true with
          written := (writeFrames s r.first.bv.toNat tx.pages tx.id true).written ++ [tx.id],
          cache := (cacheFrames (writeFrames s r.first.bv.toNat tx.pages tx.id true) r.first.bv.toNat tx.pages).cache,
          cacheHw := (cacheFrames (writeFrames s r.first.bv.toNat tx.pages tx.id true) r.first.bv.toNat
            tx.pages).cacheHw }.updConn i
          fun k => { k with dirty := true }) i tx false { c with result := some .Ok } false := by
  have e := cacheFrames_eq (writeFrames s r.first.bv.toNat tx.pages tx.id true) r.first.bv.toNat tx.pages
  unfold cacheFrames at e
  simp only [effect, complete_none _ hc, if_true, if_false, Bool.not_true, Bool.not_false,
    Bool.false_eq_true]
  rw [e]; rfl

theorem mem_getLast?_append {α} {l l' : List α} {q : α} (h : q ∈ (l ++ l').getLast?) :
    q ∈ l.getLast? ∨ q ∈ l' := by
  rcases List.eq_nil_or_concat l' with rfl | ⟨L, b, rfl⟩
  · exact .inl (by simpa using h)
  · rw [List.concat_eq_append] at h ⊢; rw [← List.append_assoc, List.getLast?_concat] at h
    simp at h; subst h; exact .inr (by simp)

theorem norm_write {s U : Sys} {B g P X W W'} {nf : List Frame} {a : Nat} {sg : List Cnt}
    (hN : Norm s B g P X W) (hla : (flat P ++ X).length = a)
    (hU : U.wal = s.wal.take a ++ nf ++ s.wal.drop (a + nf.length)) (hnc : nf.map cnt = sg)
    (hnk : linked 0 (s.wal.take a) → linked 0 (s.wal.take a ++ nf)) (hng : ∀ f ∈ nf, g < f.seq)
    (hnew : ∀ f ∈ s.wal, ∀ x ∈ nf, f.seq < x.seq)
    (hwt : U.written = s.written ++ W') :
    Norm U B g P (X ++ sg) (W ++ W') := by
  obtain ⟨A, J, he, hc, hk, hA, hJ, hw⟩ := hN
  have hAl : A.length = a := by rw [← hla, ← hc, List.length_map]
  have eA : s.wal.take a = A := by rw [he, ← hAl]; simp
  have eD : s.wal.drop (a + nf.length) = J.drop nf.length := by rw [he, ← hAl]; simp
  have hPA : (flat P).length ≤ A.length := by rw [hAl, ← hla, List.length_append]; omega
  refine ⟨A ++ nf, J.drop nf.length, by rw [hU, eA, eD, List.append_assoc],
    by rw [List.map_append, hc, hnc, List.append_assoc], by rw [← eA]; exact hnk (by rw [eA]; exact hk),
    fun f hf => (List.mem_append.1 hf).elim (hA f) (hng f), fun f hf => ?_,
    by rw [hwt, hw, List.append_assoc]⟩
  have hfJ := List.mem_of_mem_drop hf
  have hfw : f ∈ s.wal := by rw [he]; exact List.mem_append_right _ hfJ
  rcases hJ f hfJ with h1 | ⟨h1, h2⟩
  · exact .inl h1
  · refine .inr ⟨h1, fun q hq hqc => ?_⟩
    rw [List.drop_append_of_le_length hPA, List.map_append] at hq
    rcases mem_getLast?_append hq with hq | hq
    · exact h2 q hq hqc
    · obtain ⟨x, hx, rfl⟩ := List.mem_map.1 hq
      exact hnew f hfw x hx

theorem G_s4 {sc z} {s : Sys} {B g P} {i tx Q L X0} (hgd : GoodScripts sc) (hG : G sc z s B g P)
    (hw : s.writer = some i) (hown : ∀ op ∈ s.ops, op.owner ≠ i) (hin : InS sc tx)
    (h1 : Q ≠ []) (h2 : lmx s i = L) (h3 : NormIf s B g P X0 []) (hR : Run s i tx Q L X0) :
    G sc z (coreStep gateOpts s i tx true
      ⟨.ReserveRange 0#u32 (u32 Q.length), appendCfg, none, u32 Q.length, none⟩).2 B g P := by
  have hi := (hG.wtr i hw).1
  have hpg : ∀ t, InS sc t → t.pages ≠ [] := fun t h => (gs_of hgd h).1
  have hb := hR.qlen hgd hin
  obtain ⟨hL1, hL2, hL3⟩ := hR.base hG
  rcases so_rr appendCfg 0#u32 (u32 Q.length) (u32 Q.length) { s with cur := i } with
    ⟨r, hr1, hr2, hso⟩ | hf
  · have hq : runQ { s with cur := i } i tx = Q := hR.q
    rw [coreStep_emit _ _ _ _ _ _ _ _ _ hso, e_ws _ _ _ _ _ _ rfl hq]
    have hf1 : r.first.bv.toNat = lmx s i + 1 := hr1
    have hr2' : r.last.val = L + Q.length := by
      rw [hr2]; show lmx s i + (u32 Q.length).val = _; rw [u32_val hb, h2]
    have hle : lmx s i ≤ s.wal.length := by rw [h2]; exact hL2
    obtain ⟨nf, hwf, hnl, hnc, hnk, hnv, hns⟩ :=
      writeFrames_eq { s with cur := i } (lmx s i) Q tx.id false hle
    rw [hf1, hwf]
    have hns' := hns (fun f hf => (hG.seqs.1 f hf).2)
    have hn : nf ≠ [] := by
      intro e; rw [e] at hnl; exact h1 (List.length_eq_zero_iff.1 hnl.symm)
    have hlen := len_write (nf := nf) hle
    refine G_wf hG hpg hi hw hown (a := lmx s i) (by rw [h2]; exact hL1) hle (lmx_le_wtop _) hn hnv hns'
      (Nat.le_add_right _ _) rfl (by show _ = _ ++ s.wal.drop (lmx s i + nf.length); rw [hnl])
      rfl rfl rfl rfl rfl rfl rfl (List.prefix_refl _) hG.wok rfl rfl rfl (fun _ => rfl) hin
      (by simp [wtop, hr2', hnl, h2]) (.s5 (X0 := X0) r h1 ?_ hr2' ?_ ?_ ?_)
    · refine Eq.trans (lmx_upd _ i _ ?_ (fun _ => rfl)) (Eq.trans (lmx_upd _ i _ ?_ (fun _ => rfl)) h2)
      · rw [length_upd]; exact hi
      · exact hi
    · show L + Q.length ≤ (s.wal.take (lmx s i) ++ nf ++ s.wal.drop (lmx s i + Q.length)).length
      rw [← hnl]; omega
    · intro hsf
      exact norm_write (W' := []) (h3 hsf) (by rw [hL3, h2])
        (by show _ = _ ++ s.wal.drop (lmx s i + nf.length); rw [hnl]; rfl) hnc hnk
        (fun f hf => lt_of_le_of_lt hG.seqs.2 (hns' f hf).2.1)
        (fun f hf x hx => lt_of_le_of_lt (hG.seqs.1 f hf).2 (hns' x hx).2.1) (List.append_nil _).symm
    · refine hR.congr ?_ rfl rfl ?_
      · simp only [setJ]; rw [conn_upd_self, conn_upd_self]
        all_goals first | rfl | exact hi | (rw [length_upd]; exact hi)
      · show s.wal.length ≤ (s.wal.take (lmx s i) ++ nf ++ s.wal.drop (lmx s i + Q.length)).length
        simp; omega
  · rw [coreStep_fail _ _ _ _ _ _ hf]; exact hG

theorem G_c5 {sc z} {s : Sys} {B g P} {i tx} (hgd : GoodScripts sc) (hG : G sc z s B g P)
    (hw : s.writer = some i) (hown : ∀ op ∈ s.ops, op.owner ≠ i) (hin : InS sc tx)
    (h1 : lmx s i = mf s + tx.spill.length) (h2 : mf s + tx.spill.length ≤ s.wal.length)
    (h3 : NormIf s B g P (segS tx) []) (h4 : tx.spill = [] ∨ tx.undo = false) :
    G sc z (coreStep gateOpts s i tx false
      ⟨.ReserveRange (u32 1) (u32 tx.pages.length), commitCfg, none, 0#u32, none⟩).2 B g P := by
  have hi := (hG.wtr i hw).1
  have hpg : ∀ t, InS sc t → t.pages ≠ [] := fun t h => (gs_of hgd h).1
  have hb := (gs_of hgd hin).2.2.1
  rcases so_rr commitCfg (u32 1) (u32 tx.pages.length) 0#u32 { s with cur := i } with
    ⟨r, hr1, hr2, hso⟩ | hf
  · rw [coreStep_emit _ _ _ _ _ _ _ _ _ hso, e_wc _ _ _ _ _ _ rfl]
    have hf1 : r.first.bv.toNat = lmx s i + 1 := hr1
    have hr2' : r.last.val = mf s + tx.spill.length + tx.pages.length := by
      rw [hr2]; show lmx s i + (u32 tx.pages.length).val = _; rw [u32_val hb, h1]
    have hle : lmx s i ≤ s.wal.length := by rw [h1]; exact h2
    obtain ⟨nf, hwf, hnl, hnc, hnk, hnv, hns⟩ :=
      writeFrames_eq { s with cur := i } (lmx s i) tx.pages tx.id true hle
    rw [hf1, hwf]
    have hns' := hns (fun f hf => (hG.seqs.1 f hf).2)
    have hn : nf ≠ [] := by
      intro e; rw [e] at hnl; exact hpg tx hin (List.length_eq_zero_iff.1 hnl.symm)
    have hlen := len_write (nf := nf) hle
    refine G_wf hG hpg hi hw hown (a := lmx s i) (by rw [h1]; omega) hle (lmx_le_wtop _) hn hnv hns'
      (Nat.le_add_right _ _) rfl (by show _ = _ ++ s.wal.drop (lmx s i + nf.length); rw [hnl])
      rfl rfl rfl rfl rfl rfl rfl (List.prefix_append _ _) (fun a ha => by
        rcases List.mem_append.1 ha with ha | ha
        · exact hG.wok a ha
        · exact ⟨tx, hin, (List.mem_singleton.1 ha).symm, h4⟩) rfl rfl rfl (fun _ => rfl) hin
      (by simp [wtop, hr2', hnl, h1]) (.c6 r ?_ hr2' ?_ ?_)
    · refine Eq.trans (lmx_upd _ i _ ?_ (fun _ => rfl)) (Eq.trans (lmx_upd _ i _ ?_ (fun _ => rfl)) h1)
      · rw [length_upd]; exact hi
      · exact hi
    · show mf s + tx.spill.length + tx.pages.length ≤
        (s.wal.take (lmx s i) ++ nf ++ s.wal.drop (lmx s i + tx.pages.length)).length
      rw [← hnl]; omega
    · intro hsf
      exact norm_write (W' := [tx.id]) (h3 hsf)
        (by rw [List.length_append, hG.lenP, h1]; simp [segS, seg_length])
        (by show _ = _ ++ s.wal.drop (lmx s i + nf.length); rw [hnl]; rfl) hnc hnk
        (fun f hf => lt_of_le_of_lt hG.seqs.2 (hns' f hf).2.1)
        (fun f hf x hx => lt_of_le_of_lt (hG.seqs.1 f hf).2 (hns' x hx).2.1) rfl
  · rw [coreStep_fail _ _ _ _ _ _ hf]; exact hG

end TursoProtocols.System.EndToEnd
