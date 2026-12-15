import TursoProtocols.Proofs.System.EndToEnd.StepCore

/-! # The invariant `G` after one step of the writer core -/

open Aeneas Aeneas.Std Result
open turso_protocols turso_protocols.wal_commit

namespace TursoProtocols.System.EndToEnd
open TursoProtocols.System TursoProtocols.System.Durability

/-! ## Writing frames over the WAL -/

theorem at_old {w w' nf : List Frame} {a k : Nat} (hu : w' = w.take a ++ nf ++ w.drop (a + nf.length))
    (ha : a ≤ w.length) (hk : k < a) : w'[k]? = w[k]? := by
  rw [hu, List.append_assoc, List.getElem?_append_left (by simp; omega), List.getElem?_take]
  simp [hk]

theorem at_new {w w' nf : List Frame} {a : Nat} (hu : w' = w.take a ++ nf ++ w.drop (a + nf.length))
    (ha : a ≤ w.length) (hn : nf ≠ []) : ∃ f ∈ nf, w'[a]? = some f := by
  obtain ⟨f, nf', rfl⟩ := List.exists_cons_of_ne_nil hn
  refine ⟨f, by simp, ?_⟩
  rw [hu, List.append_assoc, List.getElem?_append_right (by simp)]
  simp [Nat.min_eq_left ha]

theorem linked_take {p : Nat} {l : List Frame} (k : Nat) (h : linked p l) : linked p (l.take k) := by
  rw [← List.take_append_drop k l, linked_append] at h
  exact h.1

/-- The frames of `X` are not commit frames, so they can be stale frames:
a rollback drops them from the frames of this generation. -/
theorem Norm.drop_x {s : Sys} {B g P X W} (h : Norm s B g P X W) (hX : ∀ x ∈ X, x.2.2 = false) :
    Norm s B g P [] W := by
  obtain ⟨A, J, he, hc, hk, hA, hJ, hwt⟩ := h
  have hd : (A.drop (flat P).length).map cnt = X := by
    rw [List.map_drop, hc, List.drop_left]
  refine ⟨A.take (flat P).length, A.drop (flat P).length ++ J,
    by rw [he, ← List.append_assoc, List.take_append_drop], ?_, linked_take _ hk,
    fun f hf => hA f (List.mem_of_mem_take hf), ?_, hwt⟩
  · rw [List.append_nil, List.map_take, hc, List.take_left]
  · have e : (A.take (flat P).length).drop (flat P).length = [] := by simp
    rw [e]
    intro f hf
    rcases List.mem_append.1 hf with hf | hf
    · have hm : cnt f ∈ X := hd ▸ List.mem_map_of_mem hf
      exact .inr ⟨hX _ hm, fun _ hq => by simp at hq⟩
    · exact (hJ f hf).imp_right fun h => ⟨h.1, fun _ hq => by simp at hq⟩

/-- The frames of `X2` are not commit frames, and the last frame of `X1` is
not a commit frame, so the frames of `X2` can be stale frames: a rollback to a
savepoint drops them from the frames of this generation. -/
theorem Norm.drop_x2 {s : Sys} {B g P X1 X2 W} (h : Norm s B g P (X1 ++ X2) W)
    (h1 : ∀ x ∈ X1, x.2.2 = false) (h2 : ∀ x ∈ X2, x.2.2 = false) : Norm s B g P X1 W := by
  obtain ⟨A, J, he, hc, hk, hA, hJ, hwt⟩ := h
  have hd : (A.drop (flat P ++ X1).length).map cnt = X2 := by
    rw [List.map_drop, hc, ← List.append_assoc, List.drop_left]
  have ht : (A.take (flat P ++ X1).length).map cnt = flat P ++ X1 := by
    rw [List.map_take, hc, ← List.append_assoc, List.take_left]
  have hlast : ∀ q ∈ (((A.take (flat P ++ X1).length).drop (flat P).length).map
      fun f => (f.seq, f.commit)).getLast?, q.2 = false := by
    intro q hq
    obtain ⟨f, hf, rfl⟩ := List.mem_map.1 (List.mem_of_getLast? hq)
    have e : ((A.take (flat P ++ X1).length).drop (flat P).length).map cnt = X1 := by
      rw [List.map_drop, ht, List.drop_left]
    exact h1 _ (e ▸ List.mem_map_of_mem hf)
  refine ⟨A.take (flat P ++ X1).length, A.drop (flat P ++ X1).length ++ J,
    by rw [he, ← List.append_assoc, List.take_append_drop], ht, linked_take _ hk,
    fun f hf => hA f (List.mem_of_mem_take hf), ?_, hwt⟩
  intro f hf
  rcases List.mem_append.1 hf with hf | hf
  · have hm : cnt f ∈ X2 := hd ▸ List.mem_map_of_mem hf
    exact .inr ⟨h2 _ hm, fun q hq hqc => by rw [hlast q hq] at hqc; cases hqc⟩
  · exact (hJ f hf).imp_right fun h => ⟨h.1, fun q hq hqc => by rw [hlast q hq] at hqc; cases hqc⟩

theorem take_write {w nf : List Frame} {a k : Nat} (ha : a ≤ w.length) (hk : k ≤ a) :
    (w.take a ++ nf ++ w.drop (a + nf.length)).take k = w.take k := by
  rw [List.append_assoc, List.take_append_of_le_length (by simp; omega), List.take_take, Nat.min_eq_left hk]

theorem len_write {w nf : List Frame} {a : Nat} (ha : a ≤ w.length) :
    a + nf.length ≤ (w.take a ++ nf ++ w.drop (a + nf.length)).length := by
  simp; omega

theorem wal_write {w nf : List Frame} {a : Nat} (hw : w.length = a) :
    w.take a ++ nf ++ w.drop (a + nf.length) = w ++ nf := by
  subst hw; simp

theorem lmx_le_wtop (k : Conn) : k.localMax.val ≤ wtop k := by
  unfold wtop; split <;> simp

/-- The tail rule of the invariant after a write of new volatile frames from
position `a`. The frames before `a` are of this generation. -/
theorem TI_write {sc} {s u : Sys} {B g P} (h : TI sc s B g P) (hpg : ∀ t, InS sc t → t.pages ≠ [])
    (hlen : (flat P).length = mf s) {a : Nat} (ha1 : mf s ≤ a) (ha2 : a ≤ s.wal.length)
    (hga : ∀ f ∈ s.wal.take a, g < f.seq)
    {nf : List Frame} (hn : nf ≠ []) (hv : ∀ f ∈ nf, f.st = .volatile)
    (hu : u.wal = s.wal.take a ++ nf ++ s.wal.drop (a + nf.length))
    (hwr : s.written <+: u.written) : TI sc u B g P := by
  obtain ⟨L, Y, B1, Q, hBQ, h2, h3, h4, h5, h6, hQ, hY⟩ := h
  have hY6 : ((∀ x ∈ Y, x.2.2 = false) ∨
      ∃ F, Y = segs F ∧ InS sc F ∧ ids (B ++ P) ++ [F.id] <+: u.written) := by
    rcases hY with hY | ⟨F, a1, a2, a3⟩
    · exact .inl hY
    · exact .inr ⟨F, a1, a2, a3.trans hwr⟩
  have hstopA : ∀ hA : a < u.wal.length, u.wal[a].st ≠ .durable := by
    intro hA
    obtain ⟨f, hf, he⟩ := at_new hu ha2 hn
    rw [List.getElem?_eq_getElem hA, Option.some.injEq] at he
    rw [he, hv f hf]; simp
  have htk : ∀ k ≤ a, u.wal.take k = s.wal.take k := fun k hk => by
    rw [hu]; exact take_write ha2 hk
  have hQL : (flat Q).length ≤ L := by
    have := congrArg List.length h3
    simp only [List.length_map, List.length_take, List.length_append, Nat.min_eq_left h2] at this
    omega
  by_cases hLa : L ≤ a
  · refine ⟨L, Y, B1, Q, hBQ, by have := len_write (nf := nf) ha2; rw [hu]; omega,
      by rw [htk L hLa]; exact h3, by rw [htk L hLa]; exact h4,
      by rw [htk _ (by omega)]; exact h5, ?_, ?_, hY6⟩
    · intro hL
      rcases Nat.lt_or_eq_of_le hLa with hlt | rfl
      · have e := at_old hu ha2 hlt
        have hL' : L < s.wal.length := by omega
        rw [List.getElem?_eq_getElem hL, List.getElem?_eq_getElem hL', Option.some.injEq] at e
        rw [e, htk L (le_of_lt hlt)]; exact h6 hL'
      · exact .inl (hstopA hL)
    · rcases hQ with e | ⟨e, hf⟩
      · exact .inl e
      · exact .inr ⟨e, by rw [htk L hLa]; exact hf⟩
  · have hLa' : a < L := by omega
    rcases hQ with hQP | ⟨hP0, hfg⟩
    · rw [hQP] at hBQ h3 h5
      have hYl : Y.length = L - mf s := by
        have := congrArg List.length h3
        simp only [List.length_map, List.length_take, List.length_append, Nat.min_eq_left h2, hlen] at this
        omega
      have e : s.wal.take a = (s.wal.take L).take a := by
        rw [List.take_take, Nat.min_eq_left (by omega)]
      have hsh : (s.wal.take a).map cnt = flat P ++ Y.take (a - mf s) := by
        rw [e, List.map_take, h3, List.take_append, List.take_of_length_le (by omega), hlen]
      refine ⟨a, Y.take (a - mf s), B1, P, hBQ, by have := len_write (nf := nf) ha2; rw [hu]; omega,
        by rw [htk a le_rfl]; exact hsh, by rw [htk a le_rfl, e]; exact linked_take a h4,
        by rw [htk _ (by omega)]; exact h5, fun hA => .inl (hstopA hA), .inl rfl, ?_⟩
      rcases hY with hy | ⟨F, rfl, hF, _⟩
      · exact .inl fun x hx => hy x (List.mem_of_mem_take hx)
      · exact .inl (segs_take_nocommit F (hpg F hF) _ (by omega))
    · have ha0 : a = 0 := by
        by_contra ha0
        have hm : (s.wal.take a)[a - 1]'(by simp; omega) ∈ s.wal.take a := List.getElem_mem _
        have h1 := hga _ hm
        have h2 := hfg _ (mem_take_mono (le_of_lt hLa') hm)
        omega
      subst ha0
      exact ⟨0, [], B ++ P, [], by simp, Nat.zero_le _, by simp [flat], by simp [linked],
        by simp [flat], fun hA => .inl (hstopA hA), .inr ⟨hP0, by simp⟩, .inl (by simp)⟩

/-! ## The write of frames -/

/-- `G` after the writer `i` wrote new volatile frames `nf` from position `a`. -/
theorem G_wf {sc z} {s V : Sys} {B g P} {i : Nat} {f : Conn → Conn} {tx sp c b}
    (hG : G sc z s B g P) (hpg : ∀ t, InS sc t → t.pages ≠ [])
    (hi : i < s.conns.length) (hw : s.writer = some i) (hown : ∀ op ∈ s.ops, op.owner ≠ i)
    {a : Nat} (ha1 : mf s ≤ a) (ha2 : a ≤ s.wal.length) (hat : a ≤ wtop (s.conn i))
    {nf : List Frame} (hn : nf ≠ []) (hv : ∀ f ∈ nf, f.st = .volatile)
    (hns : ∀ x ∈ nf, x.prev < x.seq ∧ s.seq < x.seq ∧ x.seq ≤ V.seq) (hsq : s.seq ≤ V.seq)
    (hc : V.conns = s.conns) (hwal : V.wal = s.wal.take a ++ nf ++ s.wal.drop (a + nf.length))
    (ho : V.ops = s.ops) (hdd : V.dbDur = s.dbDur) (hdv : V.dbVol = s.dbVol)
    (hm : V.maxFrame = s.maxFrame) (hnb : V.nbackfill = s.nbackfill) (hwr : V.writer = s.writer)
    (hak : V.acked = s.acked) (hwt : s.written <+: V.written)
    (hwk : ∀ a ∈ V.written, ∃ t, InS sc t ∧ t.id = a ∧ (t.spill = [] ∨ t.undo = false)) (hck : V.ckW = s.ckW)
    (hcl : V.ckptLock = s.ckptLock) (hsl : V.slotW = s.slotW)
    (hgs : ∀ k, (f k).script = k.script) (hin : InS sc tx)
    (htop : wtop { f (s.conn i) with job := .core tx sp c b } ≤ a + nf.length)
    (hW : WSt (setJ (V.updConn i f) i tx sp c b) B g P i tx sp c b)
    (hmk : V.marks = s.marks := by rfl) (hsr : V.slotR = s.slotR := by rfl)
    (hrd : V.rdrs = s.rdrs := by rfl) :
    G sc z (setJ (V.updConn i f) i tx sp c b) B g P := by
  have e := upd_upd V i f (fun k => { k with job := .core tx sp c b })
  rw [show setJ (V.updConn i f) i tx sp c b = _ from e] at hW ⊢
  set u := V.updConn i ((fun k => { k with job := .core tx sp c b }) ∘ f) with hu
  have hiV : i < V.conns.length := hc ▸ hi
  have hl : u.conns.length = s.conns.length := by rw [hu, length_upd, hc]
  have hcV : ∀ j, V.conn j = s.conn j := fun j => by simp only [Sys.conn, hc]
  have hcj : ∀ j, j ≠ i → u.conn j = s.conn j := fun j hj => by
    rw [hu, conn_upd_ne _ _ _ _ hj]; exact hcV j
  have hci : u.conn i = { f (s.conn i) with job := .core tx sp c b } := by
    rw [hu, conn_upd_self _ _ _ hiV, Function.comp_apply, hcV]
  have hmV : mf u = mf s := by show V.maxFrame.val = s.maxFrame.val; rw [hm]
  have huw : u.writer = some i := by show V.writer = _; rw [hwr, hw]
  have hou : u.ops = s.ops := ho
  have hwV : u.wal = s.wal.take a ++ nf ++ s.wal.drop (a + nf.length) := hwal
  have htk : ∀ k ≤ a, u.wal.take k = s.wal.take k := fun k hk => by rw [hwV]; exact take_write ha2 hk
  have hga : ∀ x ∈ s.wal.take a, g < x.seq := fun x hx => hG.wnew i hw x (mem_take_mono hat hx)
  obtain ⟨-, tx0, sp0, c0, b0, hj0, -⟩ := hG.wtr i hw
  have hgj : ∀ j, guardOf (u.conn j).job = guardOf (s.conn j).job := fun j => by
    by_cases hji : j = i
    · rw [hji, hci, hj0]; rfl
    · rw [hcj j hji]
  have hrj : ∀ j, restartOf (u.conn j).job = restartOf (s.conn j).job := fun j => by
    by_cases hji : j = i
    · rw [hji, hci, hj0]; rfl
    · rw [hcj j hji]
  have hlen := len_write (nf := nf) ha2
  obtain ⟨k, j, d1, d2, d3, d4, d5, d6⟩ := hG.db
  refine { hG with
    lenP := by rw [hmV]; exact hG.lenP
    leM := by rw [hmV, hwV]; have := hG.leM; omega
    shape := by rw [hmV, htk _ ha1]; exact hG.shape
    link := by rw [hmV, htk _ ha1]; exact hG.link
    dur := by rw [hmV, htk _ ha1]; exact hG.dur
    seqs := ⟨?_, hG.seqs.2.trans hsq⟩
    gen := by rw [hmV, htk _ ha1]; exact hG.gen
    wnew := ?_
    wr := hG.wr.trans hwt
    wok := hwk
    vlen := by show V.dbVol.length = V.dbDur.length; rw [hdd, hdv]; exact hG.vlen
    db := ⟨k, j, by show V.nbackfill ≤ k; rw [hnb]; exact d1, d2, by unfold TgtLe; rw [hmV, show u.marks = s.marks from hmk, show u.slotR = s.slotR from hsr]; exact d3,
      by show DbPP _ _ _ _ V.dbDur V.dbVol; rw [hdd, hdv]; exact d4,
      fun n hn hp => by
        show merge V.dbDur V.dbVol = _; rw [hdd, hdv]
        rw [hl] at hn
        by_cases hni : n = i
        · rw [hni, hci] at hp; exact hp.elim
        · rw [hcj n hni] at hp; exact d5 n hn hp,
      fun n hn => ?_⟩
    ack := by show ∀ x ∈ V.acked, _; rw [hak]; exact hG.ack
    tail := TI_write hG.tail hpg hG.lenP ha1 ha2 hga hn hv hwV hwt
    scr := ?_
    idle := fun h => by rw [huw] at h; cases h
    wtr := fun w hw' => by
      have hwi : w = i := by rw [huw] at hw'; exact (Option.some.inj hw').symm
      rw [hwi]
      exact ⟨hl ▸ hi, tx, sp, c, b, by rw [hci], hin, hW⟩
    oth := ?_
    ops := ?_
    guard := hG.guard.congr hl hgj hrj hcl hck (fun _ => by rw [huw, hw]) hsl (congrArg List.length hmk) (congrArg List.length hsr)
    rd := by
      show RdP V.marks V.nbackfill V.ckptLock V.slotW V.slotR V.rdrs
      rw [hmk, hnb, hcl, hsl, hsr, hrd]; exact hG.rd }
  · intro x hx
    rw [hwV] at hx
    show x.prev < x.seq ∧ x.seq ≤ V.seq
    rcases List.mem_append.1 hx with hx | hx
    · rcases List.mem_append.1 hx with hx | hx
      · have := hG.seqs.1 x (List.mem_of_mem_take hx); exact ⟨this.1, this.2.trans hsq⟩
      · exact ⟨(hns x hx).1, (hns x hx).2.2⟩
    · have := hG.seqs.1 x (List.mem_of_mem_drop hx); exact ⟨this.1, this.2.trans hsq⟩
  · intro w hw' x hx
    have hwi : w = i := by rw [huw] at hw'; exact (Option.some.inj hw').symm
    rw [hwi, hci] at hx
    have hx' := mem_take_mono htop hx
    have e1 : (s.wal.take a ++ nf).length = a + nf.length := by simp; omega
    rw [hwV, List.take_append_of_le_length (by omega), List.take_of_length_le (by omega)] at hx'
    rcases List.mem_append.1 hx' with h | h
    · exact hga x h
    · exact lt_of_le_of_lt hG.seqs.2 (hns x h).2.1
  · rw [hl] at hn
    by_cases hni : n = i
    · rw [hni]; show CkJ u k j (u.conn i).job; rw [hci]; trivial
    · show CkJ u k j (u.conn n).job; rw [hcj n hni]; exact (d6 n hn).congr hnb hm hck hmk hsr
  · intro j hj t ht
    rw [hl] at hj
    by_cases hji : j = i
    · have e2 : (u.conn i).script = (s.conn i).script := by rw [hci]; exact hgs _
      rw [hji, e2] at ht; rw [hji] at hj; exact hG.scr i hj t ht
    · rw [hcj j hji] at ht; exact hG.scr j hj t ht
  · intro j hj hwj
    rw [hl] at hj
    have hji : j ≠ i := by rintro rfl; exact hwj huw
    show NJ B P (u.conn j).job; rw [hcj j hji]
    exact hG.oth j hj (by rw [hw]; exact fun h => hji (Option.some.inj h).symm)
  · refine ⟨by rw [hou]; exact hG.ops.1, fun op hop => ?_⟩
    rw [hou] at hop
    obtain ⟨a', b'⟩ := hG.ops.2 op hop
    refine ⟨hl ▸ a', ?_⟩
    rcases b' with ⟨b1, _⟩ | ⟨_, b2⟩
    · rw [hw] at b1; exact absurd (Option.some.inj b1).symm (hown op hop)
    · refine .inr ⟨by rw [huw]; exact fun h => hown op hop (Option.some.inj h).symm, ?_⟩
      rw [hcj _ (hown op hop)]; exact b2

/-! ## The release of the write lock -/

theorem G_release {sc z} {s : Sys} {B g P} {i : Nat} {f : Conn → Conn} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hw : s.writer = some i) (hown : ∀ op ∈ s.ops, op.owner ≠ i)
    (hN : NormIf s B g P [] []) (hs : ∀ t ∈ (f (s.conn i)).script, t ∈ (s.conn i).script)
    (hJ : NJ B P (f (s.conn i)).job) (hJc : ∀ k j, CkJ s k j (f (s.conn i)).job)
    (hgf : guardOf (f (s.conn i)).job = false) (hrf : restartOf (f (s.conn i)).job = false) :
    G sc z ({ s with writer := none }.updConn i f) B g P := by
  have hc : ∀ j, j ≠ i → Sys.conn ({ s with writer := none }.updConn i f) j = s.conn j :=
    fun j h => conn_upd_ne _ i j f h
  have hci : Sys.conn ({ s with writer := none }.updConn i f) i = f (s.conn i) := conn_upd_self _ i f hi
  have hl : ({ s with writer := none }.updConn i f).conns.length = s.conns.length := length_upd _ i f
  obtain ⟨-, tx0, sp0, c0, b0, hj0, -⟩ := hG.wtr i hw
  have hgj : ∀ j, guardOf (Sys.conn ({ s with writer := none }.updConn i f) j).job =
      guardOf (s.conn j).job := fun j => by
    by_cases hji : j = i
    · rw [hji, hci, hgf, hj0]; rfl
    · rw [hc j hji]
  have hrj : ∀ j, restartOf (Sys.conn ({ s with writer := none }.updConn i f) j).job =
      restartOf (s.conn j).job := fun j => by
    by_cases hji : j = i
    · rw [hji, hci, hrf, hj0]; rfl
    · rw [hc j hji]
  have hck : s.ckW = false := by
    cases h : s.ckW
    · rfl
    · have := (hG.guard.ckw h).2; rw [hw] at this; cases this
  obtain ⟨k, j, d1, d2, d3, d4, d5, d6⟩ := hG.db
  refine { hG with
    db := ⟨k, j, d1, d2, d3, d4, fun n hn hp => by
        rw [hl] at hn
        by_cases hni : n = i
        · rw [hni, hci] at hp; have := hp.guard; rw [hgf] at this; cases this
        · rw [hc n hni] at hp; exact d5 n hn hp, fun n hn => ?_⟩
    wnew := fun w h => by simp [Sys.updConn] at h
    scr := ?_
    idle := fun _ => hN
    wtr := fun w h => by simp [Sys.updConn] at h
    oth := ?_
    ops := ?_
    guard := hG.guard.congr hl hgj hrj rfl rfl (fun h => by rw [hck] at h; cases h) rfl }
  · rw [hl] at hn
    by_cases hni : n = i
    · rw [hni]; show CkJ _ k j (Sys.conn _ i).job; rw [hci]; exact (hJc k j).congr rfl rfl rfl
    · show CkJ _ k j (Sys.conn _ n).job; rw [hc n hni]; exact (d6 n hn).congr rfl rfl rfl
  · intro j hj t ht
    rw [hl] at hj
    by_cases hji : j = i
    · subst hji; rw [hci] at ht; exact hG.scr j hj t (hs t ht)
    · rw [hc j hji] at ht; exact hG.scr j hj t ht
  · intro j hj _
    rw [hl] at hj
    show NJ B P _
    by_cases hji : j = i
    · rw [hji, hci]; exact hJ
    · rw [hc j hji]; exact hG.oth j hj (by rw [hw]; exact fun h => hji (Option.some.inj h).symm)
  · refine ⟨hG.ops.1, fun op hop => ?_⟩
    obtain ⟨a, b⟩ := hG.ops.2 op hop
    refine ⟨hl ▸ a, ?_⟩
    rcases b with ⟨b1, _⟩ | ⟨_, b2⟩
    · rw [hw] at b1; exact absurd (Option.some.inj b1).symm (hown op hop)
    · refine .inr ⟨by simp [Sys.updConn], ?_⟩
      rw [hc _ (hown op hop)]; exact b2

end TursoProtocols.System.EndToEnd
