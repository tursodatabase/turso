import TursoProtocols.Proofs.System.EndToEnd.CoreW

/-! # Each stage of a commit core keeps `G` -/

open Aeneas Aeneas.Std Result
open turso_protocols turso_protocols.wal_commit

namespace TursoProtocols.System.EndToEnd
open TursoProtocols.System TursoProtocols.System.Durability

theorem lmx_setJ (s : Sys) (i : Nat) (tx : Tx) (sp : Bool) (c : CommitCore) (b : Bool)
    (hi : i < s.conns.length) : lmx (setJ s i tx sp c b) i = lmx s i :=
  lmx_upd s i _ hi fun _ => rfl

theorem conn_setJ (s : Sys) (i : Nat) (tx : Tx) (sp : Bool) (c : CommitCore) (b : Bool)
    (hi : i < s.conns.length) : (setJ s i tx sp c b).conn i = { s.conn i with job := .core tx sp c b } :=
  conn_upd_self s i _ hi

/-- `G` after a step that changes only the stage of the writer. -/
theorem Run.cur {s : Sys} {i tx Q L X0} (h : Run s i tx Q L X0) (hi : i < s.conns.length) {sp c b} :
    Run (setJ { s with cur := i } i tx sp c b) i tx Q L X0 :=
  h.congr (by simp [setJ, conn_upd_self, hi]; rfl) rfl rfl (le_refl _)

theorem Run.curU {s : Sys} {i tx Q L X0} (h : Run s i tx Q L X0) (hi : i < s.conns.length)
    {f : Conn → Conn} (hf : ∀ k, (f k).svp = k.svp) {sp c b} :
    Run (setJ ({ s with cur := i }.updConn i f) i tx sp c b) i tx Q L X0 :=
  h.congr (by simp [setJ, conn_upd_self, length_upd, hi, hf]; rfl) rfl rfl (le_refl _)

theorem G_stage {sc z} {s : Sys} {B g P} {i tx sp c sp' c' b'} (hG : G sc z s B g P)
    (hw : s.writer = some i) (hj : (s.conn i).job = .core tx sp c false) (hin : InS sc tx)
    (hwn : wtop { s.conn i with job := .core tx sp' c' b' } ≤ wtop (s.conn i))
    (hW : WSt (setJ { s with cur := i } i tx sp' c' b') B g P i tx sp' c' b') :
    G sc z (setJ { s with cur := i } i tx sp' c' b') B g P :=
  G_set (u := { s with cur := i }) (G_frame hG rfl) hw hj hin hwn hW

/-- The checkpoint facts stay when `max_frame` grows while no checkpoint
blocks writers. -/
theorem CkJ.grow {s s' : Sys} {k j : Nat} {J : Job} (h : CkJ s k j J)
    (hnb : s'.nbackfill = s.nbackfill) (hm : mf s ≤ mf s') (hck : s.ckW = false)
    (hmk : s'.marks = s.marks := by rfl) (hsr : s'.slotR = s.slotR := by rfl) :
    CkJ s' k j J := by
  cases J with
  | wck c w ret =>
    unfold CkJ at h ⊢; unfold WckInv at h ⊢
    obtain ⟨a1, a2, a3, a4, a5, a6, a7, a8⟩ := h
    refine ⟨a1, a2, a3, a4, a5, a6, a7, fun hp => ?_⟩
    obtain ⟨b1, b2, b3, b4, b5, b6⟩ := a8 hp
    refine ⟨b1, by rw [hnb]; exact b2, by rw [hnb]; exact b3, b4.grow hm hmk hsr, fun hr => ?_, by rw [hnb]; exact b6⟩
    have := (b5 hr).1; rw [hck] at this; cases this
  | pck c ret =>
    unfold CkJ at h ⊢; unfold PckInv at h ⊢
    obtain ⟨a1, a2, a3, a4, a5, a6⟩ := h
    refine ⟨a1, a2, a3, a4, a5, fun hg => ?_⟩
    obtain ⟨b1, b2, b3, b4, b5, b6, b7, b8, b9⟩ := a6 hg
    refine ⟨b1, b2, b3, fun hr hp => ?_, b5, b6, b7, b8, b9⟩
    have := (b4 hr hp).2.1; rw [hck] at this; cases this
  | idle => trivial
  | core => trivial

theorem ckW_false {sc z} {s : Sys} {B g P} {i : Nat} (hG : G sc z s B g P) (hw : s.writer = some i) :
    s.ckW = false := by
  cases h : s.ckW
  · rfl
  · have := (hG.guard.ckw h).2; rw [hw] at this; cases this

/-- `G` after the writer publishes its commit: `tx` joins the published transactions. -/
theorem G_publish {sc z} {s : Sys} {B g P} {i tx r} (hG : G sc z s B g P) (hw : s.writer = some i)
    (hown : ∀ op ∈ s.ops, op.owner ≠ i) (hin : InS sc tx) (hpg : tx.pages ≠ [])
    (hj : (s.conn i).job = .core tx false ⟨.PublishCommit, commitCfg, some r, 0#u32, none⟩ false)
    (h1 : lmx s i = mf s + tx.spill.length + tx.pages.length) (h2 : Norm s B g P (segs tx) [tx.id])
    (h3 : allDur s) :
    G sc z (setJ { s with cur := i, maxFrame := (s.conn i).localMax } i tx false
      ⟨.ReleaseLocks, commitCfg, some r, 0#u32, some .Ok⟩ false) B g (P ++ [tx]) := by
  set u := setJ { s with cur := i, maxFrame := (s.conn i).localMax } i tx false
    ⟨.ReleaseLocks, commitCfg, some r, 0#u32, some .Ok⟩ false with hu
  have hi := (hG.wtr i hw).1
  have hi' : i < ({ s with cur := i, maxFrame := (s.conn i).localMax } : Sys).conns.length := hi
  have hl : u.conns.length = s.conns.length := length_upd _ _ _
  have hcj : ∀ j, j ≠ i → u.conn j = s.conn j := fun j hj => conn_upd_ne _ _ _ _ hj
  have hci : u.conn i =
      { s.conn i with job := .core tx false ⟨.ReleaseLocks, commitCfg, some r, 0#u32, some .Ok⟩ false } :=
    conn_upd_self _ _ _ hi'
  have hsg : (segs tx).length = tx.spill.length + tx.pages.length := by
    simp only [segs, segS, segC, List.length_append, seg_length]
  obtain ⟨A, J, he, hc, hk, hA, hJ, hwr⟩ := h2
  have hAl : A.length = lmx s i := by
    have := congrArg List.length hc
    simp only [List.length_map, List.length_append, hsg, hG.lenP] at this
    omega
  have eA : s.wal.take (lmx s i) = A := by rw [he, ← hAl]; simp
  have hAd : A.drop (flat (P ++ [tx])).length = [] := by
    apply List.drop_eq_nil_of_le
    have := congrArg List.length hc
    rw [flat_snoc]; simp only [List.length_map, List.length_append] at this ⊢; omega
  have hN : Norm u B g (P ++ [tx]) [] [] :=
    ⟨A, J, he, by rw [flat_snoc, List.append_nil]; exact hc, hk, hA,
      fun f hf => by rw [hAd]; exact (hJ f hf).imp_right fun h => ⟨h.1, fun _ hq => by simp at hq⟩,
      by show s.written = _; rw [hwr]; simp [ids]⟩
  have hck := ckW_false hG hw
  have hgj : ∀ j, guardOf (u.conn j).job = guardOf (s.conn j).job := fun j => by
    by_cases hji : j = i
    · rw [hji, hci, hj]; rfl
    · rw [hcj j hji]
  have hrj : ∀ j, restartOf (u.conn j).job = restartOf (s.conn j).job := fun j => by
    by_cases hji : j = i
    · rw [hji, hci, hj]; rfl
    · rw [hcj j hji]
  have htk : ∀ n ≤ mf s, (flat (P ++ [tx])).take n = (flat P).take n := by
    intro n hn; rw [flat_snoc, List.take_append_of_le_length (by rw [hG.lenP]; exact hn)]
  have hwt : wtop (u.conn i) = wtop (s.conn i) := by rw [hci]; simp [wtop, hj]
  obtain ⟨k, j, d1, d2, d3, d4, d5, d6⟩ := hG.db
  refine {
    pin := fun t ht => by
      rw [← List.append_assoc] at ht
      rcases List.mem_append.1 ht with h | h
      · exact hG.pin t h
      · rw [List.mem_singleton.1 h]; exact hin
    lenP := by
      show (flat (P ++ [tx])).length = lmx s i
      rw [flat_snoc, List.length_append, hG.lenP, hsg]; omega
    leM := by show lmx s i ≤ s.wal.length; rw [← hAl, he]; simp
    shape := by show (s.wal.take (lmx s i)).map cnt = _; rw [eA, flat_snoc]; exact hc
    link := by show linked 0 (s.wal.take (lmx s i)); rw [eA]; exact hk
    dur := fun f hf => h3 f (List.mem_of_mem_take hf)
    seqs := hG.seqs
    gen := by show ∀ f ∈ s.wal.take (lmx s i), _; rw [eA]; exact hA
    wnew := fun w hw' x hx => by
      have hw'' : s.writer = some w := hw'
      have hwi : w = i := by rw [hw] at hw''; exact (Option.some.inj hw'').symm
      rw [hwi, hwt] at hx
      exact hG.wnew i hw x hx
    wr := by show ids (B ++ (P ++ [tx])) <+: s.written; rw [hwr]; simp [ids]
    wok := hG.wok
    vlen := hG.vlen
    db := ⟨k, j, d1, d2, d3.grow (by show mf s ≤ lmx s i; omega),
      fun p => by
        obtain ⟨kp, jp, e1, e2, e3, e4, e5⟩ := d4 p
        exact ⟨kp, jp, e1, e2, e3, by rw [htk kp (by have := d3.1; omega)]; exact e4,
          by rw [htk jp (by have := d3.1; omega)]; exact e5⟩,
      fun n hn hp => by
        rw [htk j d3.1]
        rw [hl] at hn
        by_cases hni : n = i
        · rw [hni, hci] at hp; exact hp.elim
        · rw [hcj n hni] at hp; exact d5 n hn hp, fun n hn => ?_⟩
    ack := fun a ha => by
      have := hG.ack a ha
      simp only [ids, List.map_append, List.mem_append] at this ⊢
      tauto
    tail := TI_norm hN
      (by
        intro e
        have := congrArg List.length e
        rw [flat_snoc, List.append_nil, List.length_append, hsg, List.length_nil] at this
        exact hpg (List.length_eq_zero_iff.1 (by omega)))
      (fun f hf => (hG.seqs.1 f hf).1) (fun f hf => h3 f (List.mem_of_mem_take hf)) (.inl (by simp))
    scr := ?_
    idle := fun h => by rw [show u.writer = some i from hw] at h; cases h
    wtr := fun w hw' => by
      have hw'' : s.writer = some w := hw'
      have hwi : w = i := by rw [hw] at hw''; exact (Option.some.inj hw'').symm
      rw [hwi]
      exact ⟨hl ▸ hi, tx, false, _, false, by rw [hci], hin,
        .c14 r (List.mem_append_right _ (List.mem_singleton_self _)) hN⟩
    oth := ?_
    ops := hG.ops.congr rfl rfl (fun op hop => by rw [hcj _ (hown op hop)]) hl rfl id
    guard := hG.guard.congr hl hgj hrj rfl rfl (fun _ => rfl) rfl
    rd := hG.rd }
  · rw [hl] at hn
    by_cases hni : n = i
    · rw [hni]; show CkJ u k j (u.conn i).job; rw [hci]; trivial
    · show CkJ u k j (u.conn n).job; rw [hcj n hni]
      exact (d6 n hn).grow rfl (by show mf s ≤ lmx s i; omega) hck
  · intro j hj t ht
    rw [hl] at hj
    by_cases hji : j = i
    · rw [hji, hci] at ht; rw [hji] at hj; exact hG.scr i hj t ht
    · rw [hcj j hji] at ht; exact hG.scr j hj t ht
  · intro j hj hwj
    rw [hl] at hj
    have hji : j ≠ i := by rintro rfl; exact hwj hw
    show NJ B (P ++ [tx]) (u.conn j).job; rw [hcj j hji]
    exact (hG.oth j hj (by rw [hw]; exact fun h => hji (Option.some.inj h).symm)).congr
      (fun t ht => by rw [← List.append_assoc]; exact List.mem_append_left _ ht)

/-- One step of the core of the writer keeps `G`. -/
theorem G_wcore {sc z} {s : Sys} {B g P} {i tx sp c} (hgd : GoodScripts sc) (hG : G sc z s B g P)
    (hw : s.writer = some i) (hj : (s.conn i).job = .core tx sp c false) :
    ∃ P', P <+: P' ∧ G sc z (coreStep gateOpts s i tx sp c).2 B g P' := by
  obtain ⟨hi, tx', sp', c', b', hj', hin, hst⟩ := hG.wtr i hw
  rw [hj] at hj'
  injection hj' with e1 e2 e3 e4
  subst e1 e2 e3 e4
  have hown : ∀ op ∈ s.ops, op.owner ≠ i := hG.ops.not_owner (by simp [hj]) (by simp [hj])
  have hb := gs_of hgd hin
  have hG1 : G sc z { s with cur := i } B g P := G_frame hG rfl
  have hl : ∀ {sp' c' b'}, lmx (setJ { s with cur := i } i tx sp' c' b') i = lmx s i :=
    fun {_ _ _} => lmx_setJ _ i tx _ _ _ hi
  have hl2 : ∀ {g : Conn → Conn} {sp' c' b'}, (∀ k, (g k).localMax = k.localMax) →
      lmx (setJ ({ s with cur := i }.updConn i g) i tx sp' c' b') i = lmx s i := fun hg =>
    Eq.trans (lmx_setJ _ i tx _ _ _ (by rw [length_upd]; exact hi)) (lmx_upd _ i _ hi hg)
  have hl3 : ∀ {v : U64} {sp' c' b'},
      lmx (setJ ({ s with cur := i }.updConn i fun k => { k with localMax := v }) i tx sp' c' b') i = v.val :=
    Eq.trans (lmx_setJ _ i tx _ _ _ (by rw [length_upd]; exact hi)) (lmx_set _ i _ hi)
  cases hst with
  | s1 h1 h2 h3 hR =>
    exact ⟨P, List.prefix_refl _, by
      rw [e_s1 _ _ _ hR.q]
      exact G_stage hG hw hj hin (by simp [wtop, hj]) (.s2 h1 (hl.trans h2) h3 (hR.cur hi))⟩
  | s2 h1 h2 h3 hR =>
    refine ⟨P, List.prefix_refl _, ?_⟩
    rw [e_s2 _ _ _ (u32_ne0 (fun e => h1 (List.length_eq_zero_iff.1 e)) (hR.qlen hgd hin))]
    exact G_stage hG hw hj hin (by simp [wtop, hj]) (.s3 h1 (hl.trans h2) h3 (hR.cur hi))
  | s3 h1 h2 h3 hR =>
    exact ⟨P, List.prefix_refl _, by
      rw [e_s3]; exact G_stage hG hw hj hin (by simp [wtop, hj]) (.s4 h1 (hl.trans h2) h3 (hR.cur hi))⟩
  | s4 h1 h2 h3 hR => exact ⟨P, List.prefix_refl _, G_s4 hgd hG hw hown hin h1 h2 h3 hR⟩
  | s5 r h1 h2 h3 h4 h5 hR =>
    exact ⟨P, List.prefix_refl _, by
      rw [e_s5]
      exact G_stage hG hw hj hin (by simp [wtop, hj]) (.s6 r h1 (hl.trans h2) h3 h4 h5 (hR.cur hi))⟩
  | s6 r h1 h2 h3 h4 h5 hR =>
    exact ⟨P, List.prefix_refl _, by
      rw [e_s6]
      exact G_setg hG1 hw hj hin (fun _ => rfl) (by show wtop _ ≤ wtop (s.conn i); simp [wtop, hj])
        (.s7 r h1 (hl3.trans h3) h4 h5 (hR.curU hi (f := fun k => { k with localMax := r.last }) fun _ => rfl))⟩
  | s7 r h1 h2 h3 h4 hR =>
    exact ⟨P, List.prefix_refl _, by
      rw [e_s7]
      exact G_stage hG hw hj hin (by simp [wtop, hj]) (.s8 r h1 (hl.trans h2) h3 h4 (hR.cur hi))⟩
  | s8 r h1 h2 h3 h4 hR =>
    refine ⟨P, List.prefix_refl _, ?_⟩
    have hnc := hR.nc
    rcases hR with ⟨hsv, rfl, rfl, rfl⟩ | ⟨m, hsv, hmL, hL, hLw, rfl, rfl, hsu⟩
    · rw [List.nil_append] at h4 hnc
      cases hu : tx.undo
      · by_cases hd : tx.undone = []
        · rw [e_s8 _ _ _ _ _ hsv hu hd]
          exact G_stage hG hw hj hin (by simp [wtop, hj]) (.c1 (hl.trans h2) h3 h4 (.inr hu))
        · rw [e_s8v _ _ _ _ _ hsv hu hd]
          exact G_setg hG1 hw hj hin (fun _ => rfl)
            (by show wtop _ ≤ wtop (s.conn i); simp [wtop, hj]; exact .inl (le_refl _))
            (.s1 (Q := tx.undone) (L := mf s + tx.spill.length) (X0 := segS tx) hd
              ((hl2 (g := fun k => { k with svp := some (k.localMax, u32 s.gen) }) fun _ => rfl).trans h2) h4
              (.inr ⟨(s.conn i).localMax, by simp [setJ, conn_upd_self, length_upd, hi]; exact ⟨rfl, rfl⟩, h2, rfl, h3,
                rfl, rfl, .inr hu⟩))
      · rw [e_s8u _ _ _ _ _ hsv hu]
        exact G_release
          (s := { s with cur := i, cache := (rollbackCache s s.maxFrame.val).cache,
                         cacheHw := (rollbackCache s s.maxFrame.val).cacheHw }) (G_frame hG1 rfl) hi hw hown
          (fun hs => (h4 hs).drop_x hnc) (fun _ h => List.mem_of_mem_drop h) trivial
          (fun _ _ => trivial) rfl rfl
    · have hml : m.val ≤ (s.conn i).localMax.val := by show m.val ≤ lmx s i; omega
      have hmm : s.maxFrame.val ≤ m.val := by show mf s ≤ m.val; omega
      rw [e_s8r _ _ _ _ _ m hsv hmm hml]
      exact G_setg (G_frame hG1 rfl) hw hj hin (fun _ => rfl)
        (by show wtop _ ≤ wtop (s.conn i); simp [wtop, hj]; omega)
        (.c1 (by show _ = mf s + tx.spill.length; rw [← hL, ← hmL]; simp [lmx, setJ, conn_upd_self, length_upd, hi])
          (show mf s + tx.spill.length ≤ s.wal.length by omega)
          (fun hs => (h4 hs).drop_x2 (seg_nocommit _ _) (seg_nocommit _ _)) hsu)
  | c1 h1 h2 h3 h4 =>
    exact ⟨P, List.prefix_refl _, by rw [e_c1]; exact G_stage hG hw hj hin (by simp [wtop, hj]) (.c2 (hl.trans h1) h2 h3 h4)⟩
  | c2 h1 h2 h3 h4 =>
    exact ⟨P, List.prefix_refl _, by rw [e_c2]; exact G_stage hG hw hj hin (by simp [wtop, hj]) (.c3 (hl.trans h1) h2 h3 h4)⟩
  | c3 h1 h2 h3 h4 =>
    exact ⟨P, List.prefix_refl _, by rw [e_c3]; exact G_stage hG hw hj hin (by simp [wtop, hj]) (.c4 (hl.trans h1) h2 h3 h4)⟩
  | c4 h1 h2 h3 h4 =>
    refine ⟨P, List.prefix_refl _, ?_⟩
    rw [e_c4 _ _ _ (u32_ne0 (fun e => hb.1 (List.length_eq_zero_iff.1 e)) hb.2.2.1)]
    exact G_stage hG hw hj hin (by simp [wtop, hj]) (.c5 (hl.trans h1) h2 h3 h4)
  | c5 h1 h2 h3 h4 => exact ⟨P, List.prefix_refl _, G_c5 hgd hG hw hown hin h1 h2 h3 h4⟩
  | c6 r h1 h2 h3 h4 =>
    exact ⟨P, List.prefix_refl _, by rw [e_c6]; exact G_stage hG hw hj hin (by simp [wtop, hj]) (.c7 r (hl.trans h1) h2 h3 h4)⟩
  | c7 r h1 h2 h3 h4 =>
    refine ⟨P, List.prefix_refl _, ?_⟩
    cases hsf : s.syncFailed
    · rw [e_c7 _ _ _ _ hsf]
      have hA := G_stage hG hw hj hin (by simp [wtop, hj]) (.c8 r (hl.trans h1) h2 (h4 hsf))
      refine G_ops hA id rfl ?_
      exact hA.ops.push hown rfl rfl (by rw [length_upd]; exact hi) rfl (fun _ _ => rfl) rfl
        (.inl ⟨hw, tx, _, (congrArg Conn.job (conn_setJ _ i tx false _ true hi)).trans rfl⟩)
    · rw [e_c7f _ _ _ _ hsf]
      exact G_stage hG hw hj hin (by simp [wtop, hj]) (.c13 r _ hsf)
  | c9 r h1 h2 h3 h4 =>
    refine ⟨P, List.prefix_refl _, ?_⟩
    rw [e_c9]
    have hcu : ({ s with cur := i } : Sys).conn i = s.conn i := rfl
    exact G_setg hG1 hw hj hin (fun _ => rfl) (by simp [wtop, hj, hcu])
      (.c11 r ((hl2 (g := fun k => { k with dirty := false }) fun _ => rfl).trans h1) h2 h3 h4)
  | c10 r e h1 =>
    refine ⟨P, List.prefix_refl _, ?_⟩
    rw [e_c10]
    have hG2 : G sc z { s with cur := i, syncFailed := true } B g P :=
      G_ops hG (fun _ => rfl) rfl (hG.ops.congr rfl rfl (fun _ _ => rfl) rfl rfl id)
    have hcu : ({ s with cur := i, syncFailed := true } : Sys).conn i = s.conn i := rfl
    exact G_set hG2 hw hj hin (by simp [wtop, hj, hcu]) (.c13 r _ rfl)
  | c11 r h1 h2 h3 h4 =>
    exact ⟨P, List.prefix_refl _, by
      rw [e_c11]
      exact G_setg hG1 hw hj hin (fun _ => rfl) (by show wtop _ ≤ wtop (s.conn i); simp [wtop, hj])
        (.c12 r (hl3.trans h2) h3 h4)⟩
  | c12 r h1 h2 h3 => exact ⟨_, List.prefix_append _ _, by rw [e_c12]; exact G_publish hG hw hown hin hb.1 hj h1 h2 h3⟩
  | c13 r e h1 =>
    refine ⟨P, List.prefix_refl _, ?_⟩
    rw [e_c13]
    exact G_release
      (s := { s with cur := i, cache := (rollbackCache s s.maxFrame.val).cache,
                     cacheHw := (rollbackCache s s.maxFrame.val).cacheHw }) (G_frame hG1 rfl) hi hw hown
      (fun h => absurd (h1.symm.trans h) (by decide)) (fun _ h => List.mem_of_mem_drop h) trivial
      (fun _ _ => trivial) rfl rfl
  | c14 r h1 h2 =>
    refine ⟨P, List.prefix_refl _, ?_⟩
    rw [e_c14]
    exact G_release (s := { s with cur := i }) hG1 hi hw hown (fun _ => h2) (fun _ h => h)
      ⟨List.mem_append_right _ h1, rfl, rfl, .d1 _ _⟩ (fun _ _ => trivial) rfl rfl

/-- `G` after an acknowledgement of a transaction. -/
theorem G_ack {sc z} {s : Sys} {B g P} {i a} (hG : G sc z s B g P) (ha : a ∈ ids (B ++ P)) :
    G sc z { s with cur := i, acked := s.acked ++ [a] } B g P :=
  { hG with
    ack := fun b hb => by
      rcases List.mem_append.1 hb with h | h
      · exact hG.ack b h
      · rw [List.mem_singleton.1 h]; exact ha
    wtr := fun w hw' => by
      obtain ⟨a, tx, sp, c, b, h1, h2, h3⟩ := hG.wtr w hw'
      exact ⟨a, tx, sp, c, b, h1, h2, h3.congr rfl rfl (sameF_refl _) id rfl id rfl rfl⟩
    guard := hG.guard.congr rfl (fun _ => rfl) (fun _ => rfl) rfl rfl (fun _ => rfl) rfl }

/-- One step of a commit core that does not hold the write lock keeps `G`. -/
theorem G_ncore {sc z} {s : Sys} {B g P} {i tx sp c} (hG : G sc z s B g P) (hi : i < s.conns.length)
    (hw : s.writer ≠ some i) (hj : (s.conn i).job = .core tx sp c false) :
    G sc z (coreStep gateOpts s i tx sp c).2 B g P := by
  have hN : NJ B P (s.conn i).job := hG.oth i hi hw
  rw [hj] at hN
  obtain ⟨htx, rfl, -, hpost⟩ := hN
  have hown : ∀ op ∈ s.ops, op.owner ≠ i := hG.ops.not_owner (by simp [hj]) (by simp [hj])
  have hG1 : G sc z { s with cur := i } B g P := G_frame hG rfl
  have hj1 : (Sys.conn { s with cur := i } i).job = .core tx false c false := hj
  cases hpost with
  | d1 rg pg =>
    rcases e_d1 s i tx rg pg with e | e <;> rw [e]
    · exact G_ckptStart hG1 hi hw hown (by simp [ckModes]) (.inr ⟨tx, rg, pg, htx, rfl⟩)
        (by rw [hj1]; rfl) (by rw [hj1]; rfl)
    · exact G_upd hG1 hi hw hown (fun _ h => h) ⟨htx, rfl, rfl, .d3 _ _ _ _⟩ (fun _ _ _ => trivial)
        (by rw [hj1]; rfl) (by rw [hj1]; rfl)
  | d2 rg pg r =>
    rcases e_d2 s i tx rg pg r with e | ⟨o, e⟩ <;> rw [e]
    · exact hG
    · exact G_upd hG1 hi hw hown (fun _ h => h) ⟨htx, rfl, rfl, .d3 _ _ _ _⟩ (fun _ _ _ => trivial)
        (by rw [hj1]; rfl) (by rw [hj1]; rfl)
  | d3 o rg pg r =>
    rw [e_d3]
    have ha : tx.id ∈ ids (B ++ P) := by simp only [ids]; exact List.mem_map_of_mem htx
    have hj2 : (Sys.conn { s with cur := i, acked := s.acked ++ [tx.id] } i).job = .core tx false _ false := hj
    exact G_upd (s := { s with cur := i, acked := s.acked ++ [tx.id] }) (G_ack hG ha) hi hw hown
      (fun _ h => List.mem_of_mem_drop h) trivial (fun _ _ _ => trivial) (by rw [hj2]; rfl) (by rw [hj2]; rfl)

end TursoProtocols.System.EndToEnd
