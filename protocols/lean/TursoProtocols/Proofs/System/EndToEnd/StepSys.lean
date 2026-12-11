import TursoProtocols.Proofs.System.EndToEnd.Frame

/-! # Steps of the system that do not run a core

The kernel steps of an in-flight fsync, the delivery of its result, the start
and the phases of a checkpoint, and the start of a transaction keep `G`. -/

open Aeneas Aeneas.Std Result
open turso_protocols turso_protocols.wal_commit

namespace TursoProtocols.System.EndToEnd
open TursoProtocols.System TursoProtocols.System.Durability
open turso_protocols.wal_checkpoint (WalCkptCore PagerCkptCore CkptMode)

theorem complete_none {c : CommitCore} (r : EffectResult) (h : c.result = none) :
    complete c r = { c with result := some r } := by
  rcases c with ⟨ph, cfg, rg, pg, res⟩
  simp only at h
  subst h
  simp [complete, CommitCore.complete, massert, core.option.Option.is_none]

theorem completeW_none {c : WalCkptCore} (r : wal_checkpoint.WalCkptEffectResult) (h : c.result = none) :
    completeW c r = { c with result := some r } := by
  cases c
  simp only at h
  subst h
  simp [completeW, wal_checkpoint.WalCkptCore.complete, massert, core.option.Option.is_none]

theorem sameF_dropVolatile (w : List Frame) : List.Forall₂ SameF w (dropVolatile w) := by
  rw [dropVolatile, List.forall₂_map_right_iff, List.forall₂_same]
  intro f _
  rcases f with ⟨a, b, c, d, e, st⟩
  cases st <;> simp [SameF]

theorem sameF_makeDurable (w : List Frame) (u : Nat) : List.Forall₂ SameF w (makeDurable w u) := by
  rw [List.forall₂_iff_get]
  refine ⟨by simp [makeDurable], fun i h1 h2 => ?_⟩
  simp only [List.get_eq_getElem, makeDurable, List.getElem_mapIdx]
  generalize w[i] = f
  rcases f with ⟨a, b, c, d, e, st⟩
  cases st <;> split <;> simp_all [SameF]

theorem sameF_get {w w' : List Frame} (h : List.Forall₂ SameF w w') (i : Nat) (h1 : i < w.length)
    (h2 : i < w'.length) : SameF w[i] w'[i] := by
  have := (List.forall₂_iff_get.1 h).2 i h1 h2
  simpa using this

theorem lastSeq_sameF {w w' : List Frame} (h : List.Forall₂ SameF w w') :
    ∀ {p : Nat}, Durability.lastSeq p w' = Durability.lastSeq p w := by
  induction h with
  | nil => intro p; rfl
  | cons hf _ ih => intro p; rw [lastSeq_cons, lastSeq_cons, hf.seq, ih]

theorem lastSeq_mem {p : Nat} {l : List Frame} (h : l ≠ []) : ∃ f ∈ l, Durability.lastSeq p l = f.seq := by
  have hl : 0 < l.length := List.length_pos_iff.2 h
  exact ⟨_, List.getElem_mem _, lastSeq_eq p l hl⟩

/-- `G` holds after a change of the states of the frames, of the in-flight
fsyncs and of the parts that `G` does not read, when the tail and the
in-flight fsyncs are still good. -/
theorem G_wal {sc z} {s s' : Sys} {B g P} (hG : G sc z s B g P) (hw : List.Forall₂ SameF s.wal s'.wal)
    (hsf : s.syncFailed = true → s'.syncFailed = true)
    (h : { s' with wal := s.wal, ops := s.ops, syncFailed := s.syncFailed, errPending := s.errPending,
                   errs := s.errs, ckpts := s.ckpts, cur := s.cur, cache := s.cache, cacheHw := s.cacheHw } = s)
    (htail : TI sc s' B g P) (hops : OpsOk s') : G sc z s' B g P := by
  cases s; cases s'
  simp only [Sys.mk.injEq] at h
  obtain ⟨rfl, -, rfl, -, -, -, rfl, rfl, rfl, rfl, -, rfl, rfl, rfl, rfl, rfl, -, -, rfl, rfl, rfl, rfl, -, -, rfl⟩ := h
  exact { hG with
    leM := hw.length_eq ▸ hG.leM
    shape := (cnt_sameF (List.forall₂_take _ hw)).trans hG.shape
    link := linked_sameF (List.forall₂_take _ hw) hG.link
    dur := dur_sameF (List.forall₂_take _ hw) hG.dur
    seqs := ⟨seq_sameF hw (p := fun a b => a < b ∧ b ≤ _) hG.seqs.1, hG.seqs.2⟩
    gen := seq_sameF (List.forall₂_take _ hw) (p := fun _ b => _ < b) hG.gen
    wnew := fun w hw' => seq_sameF (List.forall₂_take _ hw) (p := fun _ b => _ < b) (hG.wnew w hw')
    tail := htail
    idle := fun h => (hG.idle h).congr hw rfl hsf
    wtr := fun w hw' => by
      obtain ⟨a, tx, sp, c, b, h1, h2, h3⟩ := hG.wtr w hw'
      exact ⟨a, tx, sp, c, b, h1, h2, h3.congr rfl rfl hw (dur_sameF hw) rfl hsf rfl rfl⟩
    ops := hops
    guard := hG.guard.congr rfl (fun _ => rfl) (fun _ => rfl) rfl rfl (fun _ => rfl) rfl }

/-- `G` holds after a change of the in-flight fsyncs and of the parts that `G`
does not read. -/
theorem G_ops {sc z} {s s' : Sys} {B g P} (hG : G sc z s B g P)
    (hsf : s.syncFailed = true → s'.syncFailed = true)
    (h : { s' with ops := s.ops, syncFailed := s.syncFailed, errPending := s.errPending,
                   errs := s.errs, ckpts := s.ckpts, cur := s.cur } = s)
    (hops : OpsOk s') : G sc z s' B g P := by
  have hw : s'.wal = s.wal := by have := congrArg Sys.wal h; exact this
  have hwr : s'.written = s.written := by have := congrArg Sys.written h; exact this
  have hc : s'.cache = s.cache := by have := congrArg Sys.cache h; exact this
  have hh : s'.cacheHw = s.cacheHw := by have := congrArg Sys.cacheHw h; exact this
  exact G_wal hG (hw ▸ sameF_refl _) hsf (by rw [← hw, ← hc, ← hh]; exact h)
    (hG.tail.congr hw ⟨[], by rw [List.append_nil, hwr]⟩) hops

/-! ## The tail when no fsync failed -/

theorem Norm.written {s : Sys} {B g P X W} (h : Norm s B g P X W) : s.written = ids (B ++ P) ++ W := by
  obtain ⟨_, _, _, _, _, _, _, h⟩ := h; exact h

/-- The longest prefix of `J` whose frames continue the links of `A`. -/
theorem link_ext (J : List Frame) : ∀ (A : List Frame), linked 0 A →
    ∃ k ≤ J.length, linked 0 (A ++ J.take k) ∧
      ∀ h : k < J.length, J[k].prev ≠ Durability.lastSeq 0 (A ++ J.take k) := by
  induction J with
  | nil => intro A hA; exact ⟨0, le_rfl, by simpa using hA, fun h => absurd h (by simp)⟩
  | cons f J ih =>
    intro A hA
    by_cases hf : f.prev = Durability.lastSeq 0 A
    · have hA' : linked 0 (A ++ [f]) := (linked_append 0 A [f]).2 ⟨hA, hf, trivial⟩
      obtain ⟨k, hk, h1, h2⟩ := ih (A ++ [f]) hA'
      refine ⟨k + 1, by simp; omega, by simpa using h1, fun h => ?_⟩
      have := h2 (by simp at h; omega)
      simpa using this
    · exact ⟨0, by simp, by simpa using hA, fun _ => by simpa using hf⟩

/-- In a linked chain, each frame links to a frame at or after `p`. -/
theorem linked_ge : ∀ {p : Nat} {T : List Frame}, linked p T → (∀ f ∈ T, f.prev < f.seq) →
    ∀ f ∈ T, p ≤ f.prev
  | _, [], _, _ => by simp
  | p, x :: T, hl, hs => by
    intro f hf
    rcases List.mem_cons.1 hf with rfl | hf
    · exact le_of_eq hl.1.symm
    · have h1 := linked_ge hl.2 (fun y hy => hs y (List.mem_cons_of_mem _ hy)) f hf
      have h2 := hs x List.mem_cons_self
      have h3 := hl.1
      omega

theorem lastSeq_drop {p n : Nat} {l : List Frame} (h : n < l.length) :
    Durability.lastSeq p l ∈ (l.drop n).map (·.seq) := by
  rw [lastSeq_eq p l (by omega)]
  refine List.mem_map.2 ⟨_, ?_, rfl⟩
  rw [List.mem_drop_iff_getElem]
  exact ⟨l.length - 1 - n, by omega, by congr 1; omega⟩

/-- The frames of this generation and then stale frames: recovery reads the
frames of `A` and maybe some stale frames that link to them. Those are not
commit frames, and they link only when no frame of `X` is in `A`. -/
theorem TI_norm {sc} {s : Sys} {B g P X W} (h : Norm s B g P X W) (hne : flat P ++ X ≠ [])
    (hseq : ∀ f ∈ s.wal, f.prev < f.seq)
    (hdur : ∀ f ∈ s.wal.take (flat P).length, f.st = .durable)
    (hX : (∀ x ∈ X, x.2.2 = false) ∨ ∃ F, X = segs F ∧ InS sc F ∧ ids (B ++ P) ++ [F.id] <+: s.written) :
    TI sc s B g P := by
  obtain ⟨A, J, he, hc, hk, hA, hJ, -⟩ := h
  have hAne : A ≠ [] := by rintro rfl; exact hne hc.symm
  have hAl : A.length = (flat P).length + X.length := by
    have := congrArg List.length hc; simpa using this
  obtain ⟨k, hkJ, hlk, hstop⟩ := link_ext J A hk
  have eT : s.wal.take (A.length + k) = A ++ J.take k := by
    rw [he, List.take_append]; simp
  have hT : ∀ f ∈ J.take k, Durability.lastSeq 0 A ≤ f.prev :=
    linked_ge ((linked_append 0 A _).1 hlk).2
      (fun f hf => hseq f (by rw [he]; exact List.mem_append_right _ (List.mem_of_mem_take hf)))
  obtain ⟨fl, hfl, hls⟩ := lastSeq_mem (p := 0) hAne
  have hTc : ∀ f ∈ J.take k,
      f.commit = false ∧ ∀ q ∈ ((A.drop (flat P).length).map fun f => (f.seq, f.commit)).getLast?,
        q.2 = true → f.seq < q.1 := by
    intro f hf
    have h1 := hT f hf
    have h2 := hseq f (by rw [he]; exact List.mem_append_right _ (List.mem_of_mem_take hf))
    have h3 := hA fl hfl
    rcases hJ f (List.mem_of_mem_take hf) with h4 | h4
    · omega
    · exact h4
  refine ⟨A.length + k, X ++ (J.take k).map cnt, B, P, rfl, ?_, ?_, by rw [eT]; exact hlk, hdur,
    fun hl => .inr ?_, .inl rfl, ?_⟩
  · rw [he, List.length_append]; omega
  · rw [eT, List.map_append, hc, List.append_assoc]
  · have hkl : k < J.length := by rw [he, List.length_append] at hl; omega
    have e : s.wal[A.length + k] = J[k] := by
      rw [List.getElem_of_eq he hl, List.getElem_append_right (by omega)]
      simp
    rw [eT, e]; exact hstop hkl
  · rcases Nat.eq_zero_or_pos k with rfl | hk0
    · simpa using hX
    · have hne' : J.take k ≠ [] := by
        intro h; rw [List.take_eq_nil_iff] at h
        rcases h with h | h
        · omega
        · subst h; simp at hkJ; omega
      obtain ⟨f, hf⟩ := List.exists_mem_of_ne_nil _ hne'
      have hXc : ∀ x ∈ X, x.2.2 = false := by
        rcases hX with hX | ⟨F, rfl, -, -⟩
        · exact hX
        by_cases hp : F.pages = []
        · have e : segC F = [] := by simp [segC, seg, hp]
          intro x hx; rw [segs, e, List.append_nil] at hx; exact seg_nocommit _ _ x hx
        exfalso
        rcases endsCommit_segs F hp with h0 | ⟨a, x, hax, hx⟩
        · have := congrArg List.length h0
          simp only [segs, segS, segC, List.length_append, seg_length, List.length_nil] at this
          exact hp (List.length_eq_zero_iff.1 (by omega))
        obtain ⟨A', fl', rfl⟩ : ∃ A' fl', A = A' ++ [fl'] :=
          ⟨A.dropLast, A.getLast hAne, (List.dropLast_append_getLast hAne).symm⟩
        rw [hax, ← List.append_assoc, List.map_append, List.map_singleton] at hc
        have hcx := (List.append_inj' hc rfl).2
        have hfc : fl'.commit = true := by
          rw [List.singleton_inj] at hcx; rw [← hx, ← hcx]; rfl
        have hlen : (flat P).length ≤ A'.length := by
          have := congrArg List.length (List.append_inj' hc rfl).1; simp at this; omega
        have hq : (fl'.seq, fl'.commit) ∈
            (((A' ++ [fl']).drop (flat P).length).map fun f => (f.seq, f.commit)).getLast? := by
          rw [List.drop_append_of_le_length hlen, List.map_append, List.map_singleton, List.getLast?_concat]
          rfl
        have h1 := (hTc f hf).2 _ hq hfc
        have h2 := hT f hf
        have h3 := hseq f (by rw [he]; exact List.mem_append_right _ (List.mem_of_mem_take hf))
        simp [Durability.lastSeq] at h2
        omega
      left
      intro x hx
      rcases List.mem_append.1 hx with hx | hx
      · exact hXc x hx
      obtain ⟨f, hf, rfl⟩ := List.mem_map.1 hx
      exact (hTc f hf).1

theorem WSt.waiting {s : Sys} {B g P i tx sp c} (h : WSt s B g P i tx sp c true) :
    Norm s B g P (segs tx) [tx.id] := by
  cases h; assumption

/-- The frames after `P` while no fsync failed. -/
theorem G_normT {sc z} {s : Sys} {B g P} (hG : G sc z s B g P) (hsf : s.syncFailed = false) :
    ∃ X W, Norm s B g P X W ∧ ((∀ x ∈ X, x.2.2 = false) ∨
      ∃ F, X = segs F ∧ InS sc F ∧ ids (B ++ P) ++ [F.id] <+: s.written) := by
  cases hw : s.writer with
  | none => exact ⟨[], [], hG.idle hw hsf, .inl (by simp)⟩
  | some w =>
    obtain ⟨_, tx, sp, c, b, _, hin, hst⟩ := hG.wtr w hw
    have h1 : ∀ W, Norm s B g P (segS tx) W → ∃ X W, Norm s B g P X W ∧ ((∀ x ∈ X, x.2.2 = false) ∨
        ∃ F, X = segs F ∧ InS sc F ∧ ids (B ++ P) ++ [F.id] <+: s.written) :=
      fun W h => ⟨segS tx, W, h, .inl (seg_nocommit _ _)⟩
    have h2 : Norm s B g P (segs tx) [tx.id] → ∃ X W, Norm s B g P X W ∧ ((∀ x ∈ X, x.2.2 = false) ∨
        ∃ F, X = segs F ∧ InS sc F ∧ ids (B ++ P) ++ [F.id] <+: s.written) :=
      fun h => ⟨segs tx, [tx.id], h, .inr ⟨tx, rfl, hin, by rw [h.written]⟩⟩
    cases hst with
    | s1 _ _ h3 hR | s2 _ _ h3 hR | s3 _ _ h3 hR | s4 _ _ h3 hR => exact ⟨_, [], h3 hsf, .inl hR.nc0⟩
    | s5 _ _ _ _ _ h3 hR | s6 _ _ _ _ _ h3 hR | s7 _ _ _ _ h3 hR | s8 _ _ _ _ h3 hR =>
      exact ⟨_, [], h3 hsf, .inl hR.nc⟩
    | _ => first
      | exact ⟨[], [], by assumption, .inl (by simp)⟩ | exact h1 _ (by assumption)
      | exact h2 (by assumption)
      | exact ⟨[], [], ‹NormIf _ _ _ _ _ _› hsf, .inl (by simp)⟩ | exact h1 _ (‹NormIf _ _ _ _ _ _› hsf)
      | exact h2 (‹NormIf _ _ _ _ _ _› hsf)
      | exact absurd ‹s.syncFailed = true› (by rw [hsf]; decide)

/-! ## The kernel steps of an in-flight fsync -/

theorem OpsOk.set {s s' : Sys} {j : Nat} {op : Op} {r : Option Bool} (h : OpsOk s)
    (hj : j < s.ops.length) (hop : s.ops[j] = op)
    (ho : s'.ops = s.ops.set j { op with res := r }) (hw : s'.writer = s.writer)
    (hjob : ∀ i, (s'.conn i).job = (s.conn i).job) (hn : s'.conns.length = s.conns.length)
    (hl : s'.wal.length = s.wal.length) (hd : allDur s → allDur s')
    (hnew : r = some true → s.writer = some op.owner → allDur s') : OpsOk s' := by
  obtain ⟨h1, h2⟩ := h
  have hm : s'.ops.map (·.owner) = s.ops.map (·.owner) := by
    rw [ho]
    apply List.ext_getElem (by simp)
    intro n _ _
    simp only [List.getElem_map, List.getElem_set]
    split
    · subst hop; simp_all
    · rfl
  refine ⟨hm ▸ h1, fun o' ho' => ?_⟩
  rw [ho] at ho'
  rcases List.mem_or_eq_of_mem_set ho' with ho' | rfl
  · obtain ⟨a, b⟩ := h2 o' ho'
    refine ⟨hn ▸ a, ?_⟩
    rw [hw, hjob, hl]
    rcases b with ⟨b1, b2, b3, b4⟩ | ⟨b1, b2⟩
    · exact .inl ⟨b1, b2, b3, fun h => hd (b4 h)⟩
    · exact .inr ⟨b1, b2⟩
  · obtain ⟨a, b⟩ := h2 op (hop ▸ List.getElem_mem hj)
    refine ⟨hn ▸ a, ?_⟩
    rw [hw, hjob, hl]
    rcases b with ⟨b1, b2, b3, _⟩ | ⟨b1, b2⟩
    · exact .inl ⟨b1, b2, b3, fun h => hnew h b1⟩
    · exact .inr ⟨b1, b2⟩


theorem G_kfail {sc z} {s : Sys} {B g P} (hG : G sc z s B g P) :
    G sc z { s with wal := dropVolatile s.wal, errPending := true, errs := s.errs - 1 } B g P := by
  have hs : List.Forall₂ SameF s.wal (dropVolatile s.wal) := sameF_dropVolatile s.wal
  have hlen := hs.length_eq
  refine G_wal hG hs id rfl ?_ (hG.ops.congr rfl rfl (fun _ _ => rfl) rfl hlen.symm (dur_sameF hs))
  obtain ⟨L, Y, B1, Q, hBQ, hL, hc, hk, hd, hst, hq, hY⟩ := hG.tail
  have ht := List.forall₂_take L hs
  refine ⟨L, Y, B1, Q, hBQ, hlen ▸ hL, (cnt_sameF ht).trans hc, linked_sameF ht hk,
    dur_sameF (List.forall₂_take _ hs) hd, fun h => ?_, ?_, hY⟩
  · have hL' : L < s.wal.length := hlen ▸ h
    have hf := sameF_get hs L hL' h
    have hd' : (dropVolatile s.wal)[L].st = .durable → s.wal[L].st = .durable := by
      simp only [dropVolatile, List.getElem_map]; split <;> simp_all
    show (dropVolatile s.wal)[L].st ≠ .durable ∨ (dropVolatile s.wal)[L].prev ≠ Durability.lastSeq 0 ((dropVolatile s.wal).take L)
    rw [lastSeq_sameF ht, hf.prev]
    rcases hst hL' with e | e
    · exact .inl fun h' => e (hd' h')
    · exact .inr e
  · rcases hq with e | ⟨e, hf⟩
    · exact .inl e
    · exact .inr ⟨e, seq_sameF ht (p := fun _ b => b ≤ g) hf⟩

theorem allDur_makeDurable {s s' : Sys} (hnl : ¬ Lost s) (hw : s'.wal = makeDurable s.wal s.wal.length) :
    allDur s' := by
  intro f hf
  rw [hw, makeDurable, List.mem_mapIdx] at hf
  obtain ⟨i, h, rfl⟩ := hf
  have hnot : s.wal[i].st ≠ .lost := fun e => hnl ⟨_, List.getElem_mem h, e⟩
  split
  · rfl
  · rename_i hc
    cases hs : s.wal[i].st <;> simp_all


/-- A kernel check that finds no error makes the frames below `upto` durable. -/
theorem G_kcheck_ok {sc z} {s : Sys} {B g P} {j : Nat} {op : Op} (hgd : GoodScripts sc)
    (hG : G sc z s B g P) (hnl : ¬ Lost s) (hsf0 : s.syncFailed = false) (hj : j < s.ops.length)
    (hop : s.ops.getD j ⟨0, 0, none⟩ = op) :
    G sc z { s with wal := makeDurable s.wal op.upto, ops := s.ops.set j { op with res := some true } } B g P := by
  have hs : List.Forall₂ SameF s.wal (makeDurable s.wal op.upto) := sameF_makeDurable s.wal op.upto
  have hop' : s.ops[j] = op := by simpa [List.getD_eq_getElem?_getD, hj] using hop
  obtain ⟨hown, hcase⟩ := hG.ops.2 op (hop' ▸ List.getElem_mem hj)
  have hseq : ∀ f ∈ makeDurable s.wal op.upto, f.prev < f.seq :=
    seq_sameF hs (p := fun a b => a < b) (fun f hf => (hG.seqs.1 f hf).1)
  have hdP : ∀ f ∈ s.wal.take (flat P).length, f.st = .durable := by rw [hG.lenP]; exact hG.dur
  have hdP' := dur_sameF (List.forall₂_take _ hs) hdP
  refine G_wal hG hs id rfl ?_ ?_
  · rcases hcase with ⟨hw, ⟨tx, c, hjob⟩, -, -⟩ | ⟨hw, c, ret, hjob⟩
    · obtain ⟨-, tx', sp', c', b', hj', hin, hst⟩ := hG.wtr _ hw
      rw [hjob] at hj'
      injection hj' with e1 e2 e3 e4
      subst e1 e2 e3 e4
      have hN := hst.waiting
      have hpg : tx.pages ≠ [] := by obtain ⟨l, hl, ht⟩ := hin; exact (hgd.1 l hl tx ht).1
      have hne : flat P ++ segs tx ≠ [] := by
        intro h
        have := congrArg List.length h
        simp [segs, segC, seg_length] at this
        exact hpg this.2.2
      exact TI_norm (hN.congr hs rfl) hne hseq hdP' (.inr ⟨tx, rfl, hin, by rw [hN.written]⟩)
    · obtain ⟨X, W, hN, hX⟩ := G_normT hG hsf0
      obtain ⟨k, j', -, -, -, -, -, hck⟩ := hG.db
      have hinv : WckInv s k j' c true := by have := hck _ hown; rw [hjob] at this; exact this
      obtain ⟨-, -, -, -, -, hwait, -, hns⟩ := hinv
      obtain ⟨hph, -⟩ := hwait rfl
      obtain ⟨-, -, -, hmx, -, -, hsw, -⟩ := hns (fun h => nomatch hph.symm.trans h)
      have hpos : 0 < (flat P).length := by have := hsw hph; have := hmx.1; rw [hG.lenP]; omega
      have hne : flat P ++ X ≠ [] := by
        intro h
        rw [List.append_eq_nil_iff] at h
        rw [h.1] at hpos
        simp at hpos
      exact TI_norm (hN.congr hs rfl) hne hseq hdP' hX
  · refine hG.ops.set hj hop' rfl rfl (fun _ => rfl) rfl hs.length_eq.symm (dur_sameF hs) (fun _ hwo => ?_)
    rcases hcase with ⟨_, _, hup, _⟩ | ⟨b1, _⟩
    · exact allDur_makeDurable hnl (by rw [hup])
    · exact absurd hwo b1

/-- A kernel check that finds the pending error reports it in the op. -/
theorem G_kcheck_err {sc z} {s : Sys} {B g P} {j : Nat} {op : Op} (hG : G sc z s B g P)
    (hj : j < s.ops.length) (hop : s.ops.getD j ⟨0, 0, none⟩ = op) :
    G sc z { s with errPending := false, ops := s.ops.set j { op with res := some false } } B g P := by
  have hop' : s.ops[j] = op := by simpa [List.getD_eq_getElem?_getD, hj] using hop
  exact G_ops hG id rfl (hG.ops.set hj hop' rfl rfl (fun _ => rfl) rfl rfl id (fun h => by simp at h))

/-! ## The in-flight fsyncs -/

theorem OpsOk.erase {s s' : Sys} {j : Nat} (h : OpsOk s) (ho : s'.ops = s.ops.eraseIdx j)
    (hc : s'.conns = s.conns) (hw : s'.writer = s.writer) (hwal : s'.wal = s.wal) : OpsOk s' := by
  obtain ⟨h1, h2⟩ := h
  refine ⟨?_, fun op hop => ?_⟩
  · rw [ho]; exact ((List.eraseIdx_sublist _ _).map _).nodup h1
  · rw [ho] at hop
    have hconn : ∀ x, s'.conn x = s.conn x := fun x => by simp [Sys.conn, hc]
    obtain ⟨a, b⟩ := h2 op (List.mem_of_mem_eraseIdx hop)
    refine ⟨hc ▸ a, ?_⟩
    rw [hw, hconn, hwal]
    rcases b with ⟨b1, b2, b3, b4⟩ | b
    · exact .inl ⟨b1, b2, b3, fun h => by unfold allDur; rw [hwal]; exact b4 h⟩
    · exact .inr b

theorem owner_erase {ops : List Op} {j : Nat} (hn : (ops.map (·.owner)).Nodup) (hj : j < ops.length) :
    ∀ o ∈ ops.eraseIdx j, o.owner ≠ ops[j].owner := by
  intro o ho he
  obtain ⟨i, hi, hij, rfl⟩ := List.mem_eraseIdx_iff_getElem.1 ho
  exact hij ((hn.getElem_inj_iff (hi := by simpa using hi) (hj := by simpa using hj)).1 (by simpa using he))

theorem OpsOk.push {s s' : Sys} {i : Nat} (h : OpsOk s) (hown : ∀ op ∈ s.ops, op.owner ≠ i)
    (ho : s'.ops = s.ops ++ [⟨i, s.wal.length, none⟩]) (hn : s'.conns.length = s.conns.length)
    (hi : i < s.conns.length) (hw : s'.writer = s.writer)
    (hjob : ∀ j, j ≠ i → (s'.conn j).job = (s.conn j).job) (hwal : s'.wal = s.wal)
    (hnew : (s'.writer = some i ∧ ∃ tx c, (s'.conn i).job = .core tx false c true) ∨
      (s'.writer ≠ some i ∧ ∃ c ret, (s'.conn i).job = .wck c true ret)) : OpsOk s' := by
  obtain ⟨h1, h2⟩ := h
  refine ⟨?_, fun op hop => ?_⟩
  · rw [ho, List.map_append, List.nodup_append]
    refine ⟨h1, by simp, fun a ha b hb => ?_⟩
    simp only [List.map_cons, List.map_nil, List.mem_singleton] at hb
    obtain ⟨o, ho', rfl⟩ := List.mem_map.1 ha
    rw [hb]; exact hown o ho'
  · rw [ho, List.mem_append, List.mem_singleton] at hop
    rcases hop with hop | rfl
    · obtain ⟨a, b⟩ := h2 op hop
      refine ⟨hn ▸ a, ?_⟩
      rw [hw, hjob _ (hown op hop), hwal]
      rcases b with ⟨b1, b2, b3, b4⟩ | b
      · exact .inl ⟨b1, b2, b3, fun h => by unfold allDur; rw [hwal]; exact b4 h⟩
      · exact .inr b
    · refine ⟨hn ▸ hi, ?_⟩
      rcases hnew with ⟨a, b⟩ | ⟨a, b⟩
      · exact .inl ⟨a, b, by rw [hwal], fun h => by simp at h⟩
      · exact .inr ⟨a, b⟩

/-! ## Changes of one connection -/

/-- `G` holds after a change of the job of the writer when the new job has a
good stage and the writer owns no in-flight fsync. -/
theorem G_wjob {sc z} {s : Sys} {B g P} {i : Nat} {f : Conn → Conn} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer = some i) (hown : ∀ op ∈ s.ops, op.owner ≠ i)
    (hs : ∀ t ∈ (f (s.conn i)).script, t ∈ (s.conn i).script)
    (hwn : wtop (f (s.conn i)) ≤ wtop (s.conn i))
    (hJ : ∃ tx sp c b, (f (s.conn i)).job = .core tx sp c b ∧ InS sc tx ∧
      WSt (s.updConn i f) B g P i tx sp c b) :
    G sc z (s.updConn i f) B g P := by
  have hc : ∀ j, j ≠ i → (s.updConn i f).conn j = s.conn j := fun j h => conn_upd_ne s i j f h
  have hci : (s.updConn i f).conn i = f (s.conn i) := conn_upd_self s i f hi
  have hl := length_upd s i f
  have hgj : ∀ j, guardOf ((s.updConn i f).conn j).job = guardOf (s.conn j).job := fun j => by
    by_cases hji : j = i
    · subst hji
      obtain ⟨tx, sp, c, b, h1, -⟩ := hJ
      obtain ⟨-, tx', sp', c', b', h2, -⟩ := hG.wtr j hw
      rw [hci, h1, h2]; rfl
    · rw [hc j hji]
  have hrj : ∀ j, restartOf ((s.updConn i f).conn j).job = restartOf (s.conn j).job := fun j => by
    by_cases hji : j = i
    · subst hji
      obtain ⟨tx, sp, c, b, h1, -⟩ := hJ
      obtain ⟨-, tx', sp', c', b', h2, -⟩ := hG.wtr j hw
      rw [hci, h1, h2]; rfl
    · rw [hc j hji]
  obtain ⟨k, j, d1, d2, d3, d4, d5, d6⟩ := hG.db
  refine { hG with
    db := ⟨k, j, d1, d2, d3, d4, fun n hn hp => by
      rw [hl] at hn
      by_cases hni : n = i
      · subst hni
        obtain ⟨tx, sp, c, b, h1, -⟩ := hJ
        rw [hci, h1] at hp; exact hp.elim
      · rw [hc n hni] at hp; exact d5 n hn hp, fun n hn => ?_⟩
    wnew := ?_
    scr := ?_
    wtr := ?_
    oth := ?_
    ops := ?_
    guard := hG.guard.congr hl hgj hrj rfl rfl (fun _ => rfl) rfl }
  · intro w hw'
    have hwi : w = i := by
      have h' : s.writer = some w := hw'
      rw [hw] at h'; exact (Option.some.inj h').symm
    subst hwi
    show ∀ x ∈ List.take (wtop (Sys.conn _ w)) s.wal, g < x.seq
    rw [hci]; exact fun x hx => hG.wnew w hw x (mem_take_mono hwn hx)
  · rw [hl] at hn
    by_cases hni : n = i
    · subst hni
      obtain ⟨tx, sp, c, b, h1, -⟩ := hJ
      show CkJ s k j _; rw [hci, h1]; trivial
    · show CkJ s k j _; rw [hc n hni]; exact d6 n hn
  · intro j hj t ht
    rw [hl] at hj
    by_cases hji : j = i
    · subst hji; rw [hci] at ht; exact hG.scr j hj t (hs t ht)
    · rw [hc j hji] at ht; exact hG.scr j hj t ht
  · intro w hw'
    have hwi : w = i := by
      have h' : s.writer = some w := hw'
      rw [hw] at h'; exact (Option.some.inj h').symm
    subst hwi
    obtain ⟨tx, sp, c, b, h1, h2, h3⟩ := hJ
    exact ⟨hl ▸ hi, tx, sp, c, b, by rw [hci]; exact h1, h2, h3⟩
  · intro j hj hwj
    rw [hl] at hj
    have hji : j ≠ i := by rintro rfl; exact hwj hw
    show NJ B P _; rw [hc j hji]; exact hG.oth j hj hwj
  · exact hG.ops.congr rfl rfl (fun op hop => by rw [hc _ (hown op hop)]) hl rfl id

/-! ## The start of a checkpoint -/

theorem wckInv_new {s : Sys} {k j : Nat} {m : CkptMode} (hm : m ∈ ckModes) :
    WckInv s k j (newWck m) false :=
  ⟨rfl, rfl, hm, by simp [newWck], by simp [newWck], (fun h => nomatch h), (fun _ => ⟨rfl, rfl⟩),
    (fun h => (h rfl).elim)⟩

theorem G_ckptStart {sc z} {s : Sys} {B g P} {i : Nat} {m ret} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hown : ∀ op ∈ s.ops, op.owner ≠ i)
    (hm : m ∈ ckModes) (hret : RetOk B P ret)
    (hg : guardOf (s.conn i).job = false) (hr : restartOf (s.conn i).job = false) :
    G sc z (ckptStart s i m ret) B g P :=
  G_upd hG hi hw hown (fun t ht => ht) hret (fun k j _ => wckInv_new (s := s) (k := k) (j := j) hm) hg.symm hr.symm
    (fun h => absurd h.2 (by simp [newWck]))

/-! ## The delivery of an fsync result -/

/-- The end of the delivery: the owner `w` gets the result `ok`. -/
def dlvTail (s : Sys) (w : Nat) (ok : Bool) : Sys :=
  match (s.conn w).job with
  | .core tx sp c _ =>
    s.updConn w fun k => { k with job := .core tx sp (complete c (if ok then .Ok else .Err .Effect)) false }
  | .wck c true ret =>
    s.updConn w fun k => { k with job := .wck (completeW c (if ok then .Ok else .Err)) false ret }
  | _ => s

/-- The delivery step of `succs gateOpts` for the op at `j`. -/
def dlv (s : Sys) (j : Nat) (op : Op) (ok : Bool) : Sys :=
  dlvTail (let s := { s with ops := s.ops.eraseIdx j }
    if syncMarks ok && (gateOpts.ckptMarks || !(s.conn op.owner).job.isCkpt) then { s with syncFailed := true }
    else s) op.owner ok

theorem wckInv_complete {s : Sys} {k j : Nat} {c : WalCkptCore} {r} (h : WckInv s k j c true) :
    WckInv s k j (completeW c r) false := by
  obtain ⟨a1, a2, a3, a4, a5, a6, a7, a8⟩ := h
  obtain ⟨hp, hres⟩ := a6 rfl
  rw [completeW_none r hres]
  refine ⟨a1, a2, a3, a4, a5, (fun h => nomatch h), (fun h => nomatch hp.symm.trans h), fun h => ?_⟩
  obtain ⟨b1, b2, b3, b4, b5, b6, b7, b8, -⟩ := a8 h
  exact ⟨b1, b2, b3, b4, b5, b6, b7, b8, fun h' => nomatch hp.symm.trans h'⟩

theorem G_dlvTail {sc z} {s : Sys} {B g P} {w : Nat} {ok : Bool} (hG : G sc z s B g P)
    (hw : w < s.conns.length)
    (hown : ∀ o ∈ s.ops, o.owner ≠ w) (hfail : ok = false → s.syncFailed = true)
    (hcase : (s.writer = some w ∧ (∃ tx c, (s.conn w).job = .core tx false c true) ∧ (ok = true → allDur s)) ∨
      (s.writer ≠ some w ∧ ∃ c ret, (s.conn w).job = .wck c true ret)) :
    G sc z (dlvTail s w ok) B g P := by
  rcases hcase with ⟨hwr, ⟨tx, c, hj⟩, hdur⟩ | ⟨hwr, c, ret, hj⟩
  · obtain ⟨_, tx', sp', c', b', hj', hin, hst⟩ := hG.wtr w hwr
    rw [hj] at hj'
    injection hj' with e1 e2 e3 e4
    subst e1 e2 e3 e4
    cases hst
    rename_i r hl hr hn
    unfold dlvTail
    rw [hj]
    dsimp only
    refine G_wjob hG hw hwr hown (fun t ht => ht) (by
      have hcn : ∀ r', (complete ⟨.AwaitSync, commitCfg, some r, 0#u32, none⟩ r').range = some r :=
        fun r' => by rw [complete_none _ rfl]
      simp [wtop, hj, hcn]) ⟨tx, false, _, false, rfl, hin, ?_⟩
    cases ok
    · rw [complete_none _ rfl]; exact .c10 r .Effect (hfail rfl)
    · rw [complete_none _ rfl]
      exact .c9 r (by simp only [lmx, conn_upd_self _ _ _ hw]; exact hl) hr hn (hdur rfl)
  · obtain ⟨k, j, -, -, -, -, -, hck⟩ := hG.db
    have hinv : WckInv s k j c true := by have := hck w hw; rw [hj] at this; exact this
    have hres := (hinv.2.2.2.2.2.1 rfl).2
    unfold dlvTail
    rw [hj]
    dsimp only
    refine G_upd hG hw hwr hown (fun t ht => ht) ?_ ?_ ?_ ?_ ?_
    · show RetOk B P ret
      have := hG.oth w hw hwr; unfold NJob at this; rw [hj] at this; exact this
    · intro k j h; rw [hj] at h; exact wckInv_complete (s := s) (k := k) (j := j) h
    · rw [hj]; show (completeW c _).guard_held = c.guard_held; rw [completeW_none _ hres]
    · rw [hj]; rfl
    · rw [hj]; intro h; rw [completeW_none _ hres] at h; exact h

theorem G_deliver {sc z} {s : Sys} {B g P} {j : Nat} {op : Op} (ok : Bool) (hG : G sc z s B g P)
    (hj : j < s.ops.length) (hop : s.ops.getD j ⟨0, 0, none⟩ = op)
    (hok : ok = true → op.res = some true) : G sc z (dlv s j op ok) B g P := by
  have hop' : s.ops[j] = op := by simpa [List.getD_eq_getElem?_getD, hj] using hop
  obtain ⟨hw, hcase⟩ := hG.ops.2 op (hop' ▸ List.getElem_mem hj)
  have hne : ∀ o ∈ s.ops.eraseIdx j, o.owner ≠ op.owner := hop' ▸ owner_erase hG.ops.1 hj
  cases ok
  · have h2 : G sc z { s with ops := s.ops.eraseIdx j, syncFailed := true } B g P :=
      G_ops hG (fun _ => rfl) rfl (hG.ops.erase rfl rfl rfl rfl)
    refine G_dlvTail h2 hw hne (fun _ => rfl) ?_
    rcases hcase with ⟨a, b, _, _⟩ | ⟨a, b⟩
    · exact .inl ⟨a, b, fun h => by simp at h⟩
    · exact .inr ⟨a, b⟩
  · have h2 : G sc z { s with ops := s.ops.eraseIdx j } B g P :=
      G_ops hG id rfl (hG.ops.erase rfl rfl rfl rfl)
    refine G_dlvTail h2 hw hne (fun h => by simp at h) ?_
    rcases hcase with ⟨a, b, _, d⟩ | ⟨a, b⟩
    · exact .inl ⟨a, b, fun _ => d (hok rfl)⟩
    · exact .inr ⟨a, b⟩

theorem foldl_set_length (fs : List Frame) : ∀ v : List (Option Nat),
    (fs.foldl (fun db f => db.set f.page (some f.val)) v).length = v.length := by
  induction fs with
  | nil => intro v; rfl
  | cons f fs ih => intro v; rw [List.foldl_cons, ih]; simp

/-! ## The start of a transaction -/

theorem wst_begin {s : Sys} {B g P i tx} (hl : lmx s i = mf s) (hle : mf s ≤ s.wal.length)
    (hn : NormIf s B g P [] [])
    (hsv : (s.conn i).svp = if (tx.spill.isEmpty && !tx.undone.isEmpty) then some (s.maxFrame, u32 s.gen) else none) :
    WSt s B g P i tx (!(tx.spill.isEmpty && tx.undone.isEmpty))
      (newCore (if tx.spill.isEmpty && tx.undone.isEmpty then commitCfg else appendCfg)) false := by
  by_cases he : tx.spill = []
  · have h0 : segS tx = [] := by simp [segS, seg, he]
    by_cases hd : tx.undone = []
    · simp only [he, hd, List.isEmpty_nil, Bool.and_self, Bool.not_true, ↓reduceIte, newCore_commit]
      exact .c1 (by rw [he, List.length_nil, Nat.add_zero]; exact hl)
        (by rw [he, List.length_nil, Nat.add_zero]; exact hle) (h0 ▸ hn) (.inl he)
    · have hd' : tx.undone.isEmpty = false := by simpa using hd
      simp only [he, hd', List.isEmpty_nil, Bool.true_and, Bool.not_false, Bool.false_eq_true,
        ↓reduceIte, newCore_append]
      simp only [he, hd', List.isEmpty_nil, Bool.not_false, Bool.and_self, ↓reduceIte] at hsv
      exact .s1 (X0 := segS tx) hd hl (by rw [h0]; exact hn)
        (.inr ⟨s.maxFrame, hsv, rfl, by rw [he]; rfl, hle, rfl, rfl, .inl he⟩)
  · have he' : tx.spill.isEmpty = false := by simpa using he
    simp only [he', Bool.false_and, Bool.not_false, Bool.false_eq_true, ↓reduceIte, newCore_append]
    simp only [he', Bool.false_and, Bool.false_eq_true, ↓reduceIte] at hsv
    exact .s1 he hl hn (.inl ⟨hsv, rfl, rfl, rfl⟩)


theorem G_begin {sc z} {s : Sys} {B g P} {i tx rest} {f : Conn → Conn} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hj : (s.conn i).job = .idle) (hs : (s.conn i).script = tx :: rest)
    (hw : s.writer = none) (hck : s.ckW = false) (hfl : (f (s.conn i)).localMax = s.maxFrame)
    (hfs : (f (s.conn i)).script = (s.conn i).script)
    (hfj : (f (s.conn i)).job = .core tx (!(tx.spill.isEmpty && tx.undone.isEmpty))
      (newCore (if tx.spill.isEmpty && tx.undone.isEmpty then commitCfg else appendCfg)) false)
    (hfv : (f (s.conn i)).svp =
      if (tx.spill.isEmpty && !tx.undone.isEmpty) then some (s.maxFrame, u32 s.gen) else none) :
    G sc z { s.updConn i f with writer := some i } B g P := by
  have hown : ∀ op ∈ s.ops, op.owner ≠ i := hG.ops.not_owner (by simp [hj]) (by simp [hj])
  have hin : InS sc tx := hG.scr i hi tx (by rw [hs]; simp)
  have hc : ∀ j, j ≠ i → Sys.conn { s.updConn i f with writer := some i } j = s.conn j :=
    fun j h => conn_upd_ne s i j f h
  have hci : Sys.conn { s.updConn i f with writer := some i } i = f (s.conn i) := conn_upd_self s i f hi
  have hl : ({ s.updConn i f with writer := some i } : Sys).conns.length = s.conns.length := length_upd s i f
  have hgj : ∀ j, guardOf (Sys.conn { s.updConn i f with writer := some i } j).job = guardOf (s.conn j).job :=
    fun j => by
      by_cases hji : j = i
      · subst hji; rw [hci, hfj, hj]; rfl
      · rw [hc j hji]
  have hrj : ∀ j, restartOf (Sys.conn { s.updConn i f with writer := some i } j).job =
      restartOf (s.conn j).job := fun j => by
    by_cases hji : j = i
    · subst hji; rw [hci, hfj, hj]; rfl
    · rw [hc j hji]
  obtain ⟨k, j, d1, d2, d3, d4, d5, d6⟩ := hG.db
  refine { hG with
    db := ⟨k, j, d1, d2, d3, d4, fun n hn hp => by
      rw [hl] at hn
      by_cases hni : n = i
      · subst hni; rw [hci, hfj] at hp; exact hp.elim
      · rw [hc n hni] at hp; exact d5 n hn hp, fun n hn => ?_⟩
    wnew := ?_
    scr := ?_
    idle := fun h => absurd h (by simp)
    wtr := ?_
    oth := ?_
    ops := ?_
    guard := hG.guard.congr hl hgj hrj rfl rfl (fun h => by rw [hck] at h; cases h) rfl }
  · intro w hw'
    have hwi : w = i := (Option.some.inj hw').symm
    subst hwi
    show ∀ x ∈ List.take (wtop (Sys.conn _ w)) s.wal, g < x.seq
    have htop : wtop (f (s.conn w)) = mf s := by
      cases hc : (tx.spill.isEmpty && tx.undone.isEmpty) <;> rw [hc] at hfj <;>
        simp [wtop, hfj, newCore_commit, newCore_append, hfl]
    rw [hci, htop]; exact hG.gen
  · rw [hl] at hn
    refine CkJ.congr (s := s) ?_ rfl rfl rfl
    by_cases hni : n = i
    · subst hni; rw [hci, hfj]; trivial
    · rw [hc n hni]; exact d6 n hn
  · intro j hj' t ht
    rw [hl] at hj'
    by_cases hji : j = i
    · subst hji; rw [hci, hfs] at ht; exact hG.scr j hj' t ht
    · rw [hc j hji] at ht; exact hG.scr j hj' t ht
  · intro w hw'
    have hwi : w = i := (Option.some.inj hw').symm
    subst hwi
    refine ⟨hl ▸ hi, tx, _, _, false, by rw [hci, hfj], hin, wst_begin ?_ hG.leM (hG.idle hw) ?_⟩
    · show (Sys.conn _ w).localMax.val = s.maxFrame.val
      rw [hci, hfl]
    · show (Sys.conn _ w).svp = _
      rw [hci, hfv]; rfl
  · intro j hj' hwj
    rw [hl] at hj'
    have hji : j ≠ i := by rintro rfl; exact hwj rfl
    show NJ B P _; rw [hc j hji]; exact hG.oth j hj' (by rw [hw]; simp)
  · refine ⟨hG.ops.1, fun op hop => ?_⟩
    obtain ⟨a, b⟩ := hG.ops.2 op hop
    refine ⟨hl ▸ a, ?_⟩
    rcases b with ⟨b1, _⟩ | ⟨_, b2⟩
    · rw [hw] at b1; simp at b1
    · refine .inr ⟨fun h => hown op hop (Option.some.inj h).symm, ?_⟩
      rw [hc _ (hown op hop)]; exact b2

end TursoProtocols.System.EndToEnd
