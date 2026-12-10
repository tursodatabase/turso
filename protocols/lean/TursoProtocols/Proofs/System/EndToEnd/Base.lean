import TursoProtocols.Proofs.System.Durability
import TursoProtocols.Proofs.System.EndToEnd.Rd

/-! # End-to-end durability of the system model with the WAL fsync gate

`durable_reach`: with `serialSync := true`, in every state that `succs`
reaches from `init`, a crash recovers the result of a prefix of the
transactions that wrote a commit frame, in write order, and the prefix holds
every acked transaction. -/

open Aeneas Aeneas.Std Result
open turso_protocols turso_protocols.wal_commit

namespace TursoProtocols.System.EndToEnd
open TursoProtocols.System TursoProtocols.System.Durability

/-! ## Recovery with a stop frame -/

theorem valid_stop : ∀ (p : Nat) (a : List Frame) (g : Frame) (b : List Frame),
    g.st ≠ .durable → (recoverValid (a ++ g :: b) p).length ≤ a.length := by
  intro p a
  induction a generalizing p with
  | nil => intro g b hg; simp [recoverValid, hg]
  | cons f a ih =>
    intro g b hg
    simp only [List.cons_append, recoverValid]
    split
    · simpa using ih _ g b hg
    · simp

/-- Recovery when the WAL holds `flat P ++ Y` up to `L`, linked and durable up
to the end of `P`, and the frame at `L` (if any) is not durable or does not
link to the frame before it. -/
theorem recover_gen (s : Sys) (P : List Tx) (L : Nat) (Y : List Cnt) (z : List Nat)
    (hML : (flat P).length ≤ L) (hL : L ≤ s.wal.length)
    (hsh : (s.wal.take L).map cnt = flat P ++ Y) (hlk : linked 0 (s.wal.take L))
    (hdur : ∀ f ∈ s.wal.take (flat P).length, f.st = .durable)
    (hstop : ∀ h : L < s.wal.length,
      s.wal[L].st ≠ .durable ∨ s.wal[L].prev ≠ Durability.lastSeq 0 (s.wal.take L))
    (hP : ∀ t ∈ P, t.pages ≠ [])
    (Q : Tx → Prop) (hY : (∀ x ∈ Y, x.2.2 = false) ∨ ∃ F, Y = segs F ∧ F.pages ≠ [] ∧ Q F)
    (hdb : applyC (flat P) s.dbDur = applyC (flat P) z) (hb : s.wal.length < 2^32) :
    recover s = applyTxs z P ∨ ∃ F, Q F ∧ recover s = applyTxs z (P ++ [F]) := by
  rw [recover_eq s hb]
  have hl := congrArg List.length hsh
  simp only [List.length_map, List.length_take, List.length_append, Nat.min_eq_left hL] at hl
  generalize hMd : (flat P).length = M at hML hdur hl
  have eL : s.wal.take L = s.wal.take M ++ (s.wal.take L).drop M := by
    conv_lhs => rw [← List.take_append_drop M (s.wal.take L)]
    rw [List.take_take, Nat.min_eq_left hML]
  have hlink := hlk
  rw [eL, linked_append] at hlink
  have hv := valid_append 0 (s.wal.take M) (s.wal.drop M) hlink.1 hdur
  rw [List.take_append_drop] at hv
  have hge : M ≤ (recoverValid s.wal 0).length := by
    rw [hv]; simp; omega
  have hle : (recoverValid s.wal 0).length ≤ L := by
    by_cases hL' : L < s.wal.length
    · have e := List.take_append_drop L s.wal
      rw [List.drop_eq_getElem_cons hL'] at e
      have hb : (recoverValid (s.wal.take L ++ s.wal[L] :: s.wal.drop (L + 1)) 0).length ≤
          (s.wal.take L).length := by
        rcases hstop hL' with h | h
        · exact valid_stop 0 _ _ _ h
        · exact valid_break 0 _ _ _ h
      rw [e] at hb
      simpa [Nat.min_eq_left (Nat.le_of_lt hL')] using hb
    · have := (valid_prefix s.wal 0).length_le; omega
  have hpre : recoverValid s.wal 0 = s.wal.take (recoverValid s.wal 0).length :=
    List.prefix_iff_eq_take.mp (valid_prefix s.wal 0)
  generalize hvv : (recoverValid s.wal 0).length = v at hpre hge hle
  obtain ⟨k, rfl⟩ : ∃ k, v = M + k := ⟨v - M, by omega⟩
  have hW : (s.wal.map cnt).take L = flat P ++ Y := by rw [← List.map_take]; exact hsh
  have hpm : (recoverValid s.wal 0).map cnt = flat P ++ Y.take k := by
    rw [hpre, List.map_take, ← Nat.min_eq_left hle, ← List.take_take, hW, List.take_append,
      List.take_of_length_le (by omega), hMd, Nat.add_sub_cancel_left]
  rw [hpm]
  have hfl := endsCommit_flat P hP
  by_cases hnc : ∀ x ∈ Y.take k, x.2.2 = false
  · left
    rw [cutC_append_nocommit _ _ hnc, cutC_ends _ hfl, List.take_left' rfl, hdb, applyC_flat]
  · rcases hY with hY | ⟨F, rfl, hF, hQ⟩
    · exact absurd (fun x hx => hY x (List.mem_of_mem_take hx)) hnc
    · right
      refine ⟨F, hQ, ?_⟩
      have hk : k = (segs F).length := by
        by_contra hne
        exact hnc (segs_take_nocommit F hF k (by omega))
      rw [hk, List.take_length, ← flat_snoc, cutC_ends _ (endsCommit_flat _ (by
        intro t ht; simp at ht; rcases ht with ht | rfl; exact hP t ht; exact hF)),
        List.take_length, flat_snoc, applyC_append, hdb, ← applyC_append, ← flat_snoc, applyC_flat]

/-! ## The database file -/

theorem merge_set (d : List Nat) (v : List (Option Nat)) (h : d.length = v.length) (p x : Nat) :
    merge d (v.set p (some x)) = (merge d v).set p x := by
  apply List.ext_getElem
  · simp [merge]
  · intro i h1 h2
    simp only [merge, List.getElem_zipWith, List.getElem_set]
    split <;> simp

theorem merge_fold (fs : List Frame) : ∀ (d : List Nat) (v : List (Option Nat)), d.length = v.length →
    merge d (fs.foldl (fun db f => db.set f.page (some f.val)) v) = applyC (fs.map cnt) (merge d v) := by
  induction fs with
  | nil => intro d v _; rfl
  | cons f fs ih =>
    intro d v h
    rw [List.foldl_cons, ih d _ (by simp [h]), merge_set d v h]
    rfl

theorem merge_none (d : List Nat) (v : List (Option Nat)) (h : d.length = v.length) :
    merge d (v.map fun _ => none) = d := by
  apply List.ext_getElem <;> simp [merge, h]

/-- A backfill of the frames `a + 1 .. m` over a page cache that holds the
frames up to `j` gives the frames up to `m`, when `a ≤ j ≤ m`. -/
theorem applyC_drop_take (l : List Cnt) {a j m : Nat} (haj : a ≤ j) (hjm : j ≤ m) (d : List Nat) :
    applyC ((l.take m).drop a) (applyC (l.take j) d) = applyC (l.take m) d := by
  have ej : l.take j = l.take a ++ ((l.take m).drop a).take (j - a) := by
    rw [List.drop_take, List.take_take, Nat.min_eq_left (by omega), ← List.drop_take]
    conv_lhs => rw [← List.take_append_drop a (l.take j)]
    rw [List.take_take, Nat.min_eq_left haj]
  have em : l.take m = l.take a ++ (l.take m).drop a := by
    conv_lhs => rw [← List.take_append_drop a (l.take m)]
    rw [List.take_take, Nat.min_eq_left (by omega)]
  rw [ej, applyC_append, applyC_take]
  conv_rhs => rw [em]
  rw [applyC_append]

/-- `applyC` reads page `p` of the start database only at page `p`. -/
theorem applyC_getElem?_congr (l : List Cnt) : ∀ {d e : List Nat} (p : Nat), d[p]? = e[p]? →
    (applyC l d)[p]? = (applyC l e)[p]? := by
  induction l with
  | nil => intro d e p h; exact h
  | cons x l ih =>
    intro d e p h
    rw [applyC_cons, applyC_cons]
    apply ih
    simp only [List.getElem?_set]
    by_cases hp : x.1 = p
    · subst hp
      have hl : x.1 < d.length ↔ x.1 < e.length := by
        rw [← not_le, ← not_le, ← List.getElem?_eq_none_iff, ← List.getElem?_eq_none_iff, h]
      by_cases h1 : x.1 < d.length
      · simp [h1, hl.1 h1]
      · simp [h1, mt hl.2 h1]
    · simp [hp, h]

/-- When each page of `d` holds the frames up to some `a ≤ n` over `e`, the
frames up to `n` over `d` and over `e` give the same database. -/
theorem applyC_pp (l : List Cnt) {n : Nat} {d e : List Nat}
    (h : ∀ p : Nat, ∃ a, a ≤ n ∧ d[p]? = (applyC (l.take a) e)[p]?) :
    applyC (l.take n) d = applyC (l.take n) e := by
  apply List.ext_getElem?
  intro p
  obtain ⟨a, ha, hp⟩ := h p
  rw [applyC_getElem?_congr _ p hp, applyC_take_le _ ha]

/-- The database file per page: page `p` of the durable file holds the frames
up to `kp`, and page `p` of the page-cache view holds the frames up to `jp`,
with `k ≤ kp ≤ jp ≤ j`. A failed database fsync makes only some pages durable,
so `kp` and `jp` can differ between pages. -/
def DbPP (F : List Cnt) (D : List Nat) (k j : Nat) (dd : List Nat) (dv : List (Option Nat)) : Prop :=
  ∀ p : Nat, ∃ kp jp, k ≤ kp ∧ kp ≤ jp ∧ jp ≤ j ∧ dd[p]? = (applyC (F.take kp) D)[p]? ∧
    (merge dd dv)[p]? = (applyC (F.take jp) D)[p]?

theorem DbPP.of_exact {F D k j dd dv} (hkj : k ≤ j) (hd : dd = applyC (F.take k) D)
    (hv : merge dd dv = applyC (F.take j) D) : DbPP F D k j dd dv :=
  fun _ => ⟨k, j, le_rfl, hkj, le_rfl, by rw [hd], by rw [hv]⟩

theorem DbPP.dur {F D k j dd dv} (h : DbPP F D k j dd dv) {n : Nat} (hn : j ≤ n) :
    applyC (F.take n) dd = applyC (F.take n) D :=
  applyC_pp F fun p => by
    obtain ⟨kp, jp, -, h2, h3, h4, -⟩ := h p
    exact ⟨kp, by omega, h4⟩

theorem DbPP.file {F D k j dd dv} (h : DbPP F D k j dd dv) {n : Nat} (hn : j ≤ n) :
    applyC (F.take n) (merge dd dv) = applyC (F.take n) D :=
  applyC_pp F fun p => by
    obtain ⟨kp, jp, -, -, h3, -, h5⟩ := h p
    exact ⟨jp, by omega, h5⟩

theorem DbPP.exact {F D k dd dv} (h : DbPP F D k k dd dv) :
    dd = applyC (F.take k) D ∧ merge dd dv = applyC (F.take k) D := by
  constructor <;> apply List.ext_getElem? <;> intro p <;>
    obtain ⟨kp, jp, h1, h2, h3, h4, h5⟩ := h p
  · obtain rfl : kp = k := by omega
    exact h4
  · obtain rfl : jp = k := by omega
    exact h5

/-! ## Writing frames -/

theorem lastSeq_eq (p : Nat) (l : List Frame) (h : 0 < l.length) :
    Durability.lastSeq p l = (l[l.length - 1]'(by omega)).seq := by
  simp [Durability.lastSeq, List.getLast?_eq_getElem?, List.getElem?_eq_getElem (show l.length - 1 < l.length by omega)]

theorem wf_aux (s : Sys) (a : Nat) (ps : List Nat) (v : Nat) (c : Bool) (ha : a ≤ s.wal.length) :
    ∀ m ≤ ps.length, ∃ nf : List Frame, nf.length = m ∧
      (List.range m).foldl (fun s j =>
        let pos := a + 1 + j
        let prev := if pos ≤ 1 then 0 else (s.wal.getD (pos - 2) writeFrames.default).seq
        let f : Frame := { page := ps.getD j 0, val := v, commit := c && j + 1 == ps.length,
                           seq := s.seq + 1, prev, st := .volatile }
        let wal := if pos - 1 < s.wal.length then s.wal.set (pos - 1) f else s.wal ++ [f]
        { s with wal, seq := s.seq + 1 }) s =
        { s with wal := s.wal.take a ++ nf ++ s.wal.drop (a + m), seq := s.seq + m } ∧
      nf.map cnt = (seg ps v c).take m ∧
      (linked 0 (s.wal.take a) → linked 0 (s.wal.take a ++ nf)) ∧
      (∀ f ∈ nf, f.st = .volatile) ∧
      ((∀ f ∈ s.wal, f.seq ≤ s.seq) → ∀ f ∈ nf, f.prev < f.seq ∧ s.seq < f.seq ∧ f.seq ≤ s.seq + m) := by
  have hta : (s.wal.take a).length = a := by simp; omega
  intro m
  induction m with
  | zero => intro _; exact ⟨[], rfl, by cases s; simp, by simp, by simp, by simp, by simp⟩
  | succ m ih =>
    intro hm
    obtain ⟨nf, hlen, hf, hc, hl, hv, hs⟩ := ih (by omega)
    rw [List.range_succ, List.foldl_append, hf]
    simp only [List.foldl_cons, List.foldl_nil]
    have hA : (s.wal.take a ++ nf).length = a + m := by simp [hta, hlen]
    have hw : ∀ f : Frame, (if a + 1 + m - 1 < (s.wal.take a ++ nf ++ s.wal.drop (a + m)).length
        then (s.wal.take a ++ nf ++ s.wal.drop (a + m)).set (a + 1 + m - 1) f
        else s.wal.take a ++ nf ++ s.wal.drop (a + m) ++ [f]) =
        s.wal.take a ++ (nf ++ [f]) ++ s.wal.drop (a + (m + 1)) := by
      intro f
      split
      · rename_i hlt
        have hlt' : a + m < s.wal.length := by
          simp only [List.length_append, List.length_drop, hta, hlen] at hlt; omega
        rw [List.drop_eq_getElem_cons hlt', show a + 1 + m - 1 = (s.wal.take a ++ nf).length by omega,
          show a + (m + 1) = a + m + 1 by omega]
        simp only [List.set_append, List.length_append, lt_self_iff_false, ite_false, Nat.sub_self]
        rw [List.set_cons_zero]
        simp
      · rename_i hlt
        have h1 : s.wal.drop (a + m) = [] := by
          simp only [List.length_append, List.length_drop, hta, hlen] at hlt
          simp; omega
        have h2 : s.wal.drop (a + (m + 1)) = [] := by simp at h1 ⊢; omega
        simp [h1, h2]
    refine ⟨nf ++ [Frame.mk (ps.getD m 0) v (c && m + 1 == ps.length) (s.seq + m + 1)
      (if a + 1 + m ≤ 1 then 0 else
        ((s.wal.take a ++ nf ++ s.wal.drop (a + m)).getD (a + 1 + m - 2) writeFrames.default).seq)
      .volatile], by simp [hlen], ?_, ?_, ?_, ?_, ?_⟩
    · rw [hw, Nat.add_assoc s.seq m 1]
    · rw [List.map_append, hc, List.take_add_one]
      simp [seg, show m < ps.length by omega, cnt]
    · intro h0
      rw [← List.append_assoc, linked_append]
      refine ⟨hl h0, ?_⟩
      simp only [linked, and_true]
      split
      · rename_i h1
        have : a = 0 ∧ m = 0 := by omega
        obtain ⟨rfl, rfl⟩ := this
        simp at hlen; subst hlen; simp [Durability.lastSeq]
      · rw [lastSeq_eq _ _ (by omega), List.getD_eq_getElem?_getD,
          show a + 1 + m - 2 = (s.wal.take a ++ nf).length - 1 by omega,
          List.getElem?_append_left (by omega), List.getElem?_eq_getElem (by omega)]
        rfl
    · intro f hf
      simp only [List.mem_append, List.mem_singleton] at hf
      rcases hf with hf | rfl
      · exact hv f hf
      · rfl
    · intro hseq f hf
      simp only [List.mem_append, List.mem_singleton] at hf
      rcases hf with hf | rfl
      · obtain ⟨a1, a2, a3⟩ := hs hseq f hf; exact ⟨a1, a2, by omega⟩
      · have hL : ∀ x ∈ s.wal.take a ++ nf ++ s.wal.drop (a + m), x.seq ≤ s.seq + m := by
          intro x hx
          simp only [List.mem_append] at hx
          rcases hx with (hx | hx) | hx
          · have := hseq x (List.mem_of_mem_take hx); omega
          · exact (hs hseq x hx).2.2
          · have := hseq x (List.mem_of_mem_drop hx); omega
        refine ⟨?_, by dsimp only; omega, by dsimp only; omega⟩
        dsimp only
        split
        · omega
        · rw [List.getD_eq_getElem?_getD]
          cases h : (s.wal.take a ++ nf ++ s.wal.drop (a + m))[a + 1 + m - 2]? with
          | none => simp [writeFrames.default]
          | some x =>
            obtain ⟨hk, e⟩ := List.getElem?_eq_some_iff.1 h
            have := hL x (e ▸ List.getElem_mem hk)
            simp only [Option.getD_some]; omega

/-- `writeFrames` from position `a + 1` replaces the frames from `a` with new
volatile frames that hold `seg ps v c`. -/
theorem writeFrames_eq (s : Sys) (a : Nat) (ps : List Nat) (v : Nat) (c : Bool) (ha : a ≤ s.wal.length) :
    ∃ nf : List Frame, writeFrames s (a + 1) ps v c =
        { s with wal := s.wal.take a ++ nf ++ s.wal.drop (a + ps.length), seq := s.seq + ps.length } ∧
      nf.length = ps.length ∧ nf.map cnt = seg ps v c ∧
      (linked 0 (s.wal.take a) → linked 0 (s.wal.take a ++ nf)) ∧ (∀ f ∈ nf, f.st = .volatile) ∧
      ((∀ f ∈ s.wal, f.seq ≤ s.seq) → ∀ f ∈ nf, f.prev < f.seq ∧ s.seq < f.seq ∧ f.seq ≤ s.seq + ps.length) := by
  obtain ⟨nf, hlen, h1, h2, h3, h4, h5⟩ := wf_aux s a ps v c ha ps.length le_rfl
  refine ⟨nf, ?_, hlen, ?_, h3, h4, h5⟩
  · unfold writeFrames; exact h1
  · rw [h2, List.take_of_length_le (by simp [seg_length])]

theorem newCore_commit : newCore commitCfg = ⟨.CheckHeader, commitCfg, none, 0#u32, none⟩ := by
  simp [newCore, CommitCore.new, commitCfg]

theorem newCore_append : newCore appendCfg = ⟨.LoadPages, appendCfg, none, 0#u32, none⟩ := by
  simp [newCore, CommitCore.new, appendCfg, massert]


/-! ## The invariant -/

def allDur (s : Sys) : Prop := ∀ f ∈ s.wal, f.st = .durable

/-- The frame `f` is after the frames of this generation in the WAL: a frame
of an earlier WAL generation (sequence number up to `g`), or a frame that a
rolled-back transaction or savepoint of this generation left. Such a frame is
not a commit frame. `X` holds the pairs (sequence number, commit flag) of the
frames of `X` in `A`. When the last of them is a commit frame, the sequence
number of `f` is below its sequence number, so `f` does not link after it. -/
def Stale (g : Nat) (X : List (Nat × Bool)) (f : Frame) : Prop :=
  f.seq ≤ g ∨ (f.commit = false ∧ ∀ q ∈ X.getLast?, q.2 = true → f.seq < q.1)

/-- The WAL holds frames `A` of this generation (sequence numbers above `g`)
with the frames of `P` and then `X`, linked, and then frames `J` that are
`Stale`: they do not link after a commit frame at the end of `A`.
`written` holds the ids of `B ++ P` and then `W`. -/
def Norm (s : Sys) (B : List Tx) (g : Nat) (P : List Tx) (X : List Cnt) (W : List Nat) : Prop :=
  ∃ A J, s.wal = A ++ J ∧ A.map cnt = flat P ++ X ∧ linked 0 A ∧ (∀ f ∈ A, g < f.seq) ∧
    (∀ f ∈ J, Stale g ((A.drop (flat P).length).map fun f => (f.seq, f.commit)) f) ∧ s.written = ids (B ++ P) ++ W

/-- `Norm` while no WAL fsync failed. -/
def NormIf (s : Sys) (B : List Tx) (g : Nat) (P : List Tx) (X : List Cnt) (W : List Nat) : Prop :=
  s.syncFailed = false → Norm s B g P X W

abbrev lmx (s : Sys) (i : Nat) : Nat := (s.conn i).localMax.val
abbrev mf (s : Sys) : Nat := s.maxFrame.val

/-- The end of the frames that the connection `k` wrote: its local max frame,
or the end of the range of its commit core. -/
def wtop (k : Conn) : Nat :=
  match k.job with
  | .core _ _ c _ => max k.localMax.val ((c.range.map (·.last.val)).getD 0)
  | _ => k.localMax.val

/-- The append run of the writer `i` that runs `tx`: it writes the pages `Q` after
the frame `L`, and `X0` are the frames of `tx` before the run. Without a savepoint,
the run writes the spill after the max frame. After a savepoint at the frame `L`
of this WAL generation, the run writes the pages that the rollback to the
savepoint drops. -/
def Run (s : Sys) (i : Nat) (tx : Tx) (Q : List Nat) (L : Nat) (X0 : List Cnt) : Prop :=
  ((s.conn i).svp = none ∧ Q = tx.spill ∧ L = mf s ∧ X0 = []) ∨
  (∃ m : U64, (s.conn i).svp = some (m, u32 s.gen) ∧ m.val = L ∧ L = mf s + tx.spill.length ∧
    L ≤ s.wal.length ∧ Q = tx.undone ∧ X0 = segS tx ∧ (tx.spill = [] ∨ tx.undo = false))

/-- The stages of the core of the writer `i` that runs `tx`. `B` are the
transactions of the earlier WAL generations, `g` the sequence number at the
last restart, `P` the published transactions of this generation. -/
inductive WSt (s : Sys) (B : List Tx) (g : Nat) (P : List Tx) (i : Nat) :
    Tx → Bool → CommitCore → Bool → Prop
  | s1 {tx Q L X0} : Q ≠ [] → lmx s i = L → NormIf s B g P X0 [] → Run s i tx Q L X0 →
      WSt s B g P i tx true ⟨.LoadPages, appendCfg, none, 0#u32, none⟩ false
  | s2 {tx Q L X0} : Q ≠ [] → lmx s i = L → NormIf s B g P X0 [] → Run s i tx Q L X0 →
      WSt s B g P i tx true ⟨.AwaitPages 0#u32, appendCfg, none, 0#u32, some (.Pages (u32 Q.length))⟩ false
  | s3 {tx Q L X0} : Q ≠ [] → lmx s i = L → NormIf s B g P X0 [] → Run s i tx Q L X0 →
      WSt s B g P i tx true ⟨.CheckHeader, appendCfg, none, u32 Q.length, none⟩ false
  | s4 {tx Q L X0} : Q ≠ [] → lmx s i = L → NormIf s B g P X0 [] → Run s i tx Q L X0 →
      WSt s B g P i tx true ⟨.ReserveRange 0#u32 (u32 Q.length), appendCfg, none, u32 Q.length, none⟩ false
  | s5 {tx Q L X0} (r : FrameRange) : Q ≠ [] → lmx s i = L → r.last.val = L + Q.length →
      L + Q.length ≤ s.wal.length → NormIf s B g P (X0 ++ seg Q tx.id false) [] → Run s i tx Q L X0 →
      WSt s B g P i tx true ⟨.AwaitWrites, appendCfg, some r, u32 Q.length, some .Ok⟩ false
  | s6 {tx Q L X0} (r : FrameRange) : Q ≠ [] → lmx s i = L → r.last.val = L + Q.length →
      L + Q.length ≤ s.wal.length → NormIf s B g P (X0 ++ seg Q tx.id false) [] → Run s i tx Q L X0 →
      WSt s B g P i tx true ⟨.PublishFrames, appendCfg, some r, u32 Q.length, none⟩ false
  | s7 {tx Q L X0} (r : FrameRange) : Q ≠ [] → lmx s i = L + Q.length →
      L + Q.length ≤ s.wal.length → NormIf s B g P (X0 ++ seg Q tx.id false) [] → Run s i tx Q L X0 →
      WSt s B g P i tx true ⟨.AwaitMarkSpilled, appendCfg, some r, u32 Q.length, some .Ok⟩ false
  | s8 {tx Q L X0} (r : FrameRange) : Q ≠ [] → lmx s i = L + Q.length →
      L + Q.length ≤ s.wal.length → NormIf s B g P (X0 ++ seg Q tx.id false) [] → Run s i tx Q L X0 →
      WSt s B g P i tx true ⟨.Done .Appended, appendCfg, some r, u32 Q.length, none⟩ false
  | c1 {tx} : lmx s i = mf s + tx.spill.length → mf s + tx.spill.length ≤ s.wal.length →
      NormIf s B g P (segS tx) [] → (tx.spill = [] ∨ tx.undo = false) →
      WSt s B g P i tx false ⟨.CheckHeader, commitCfg, none, 0#u32, none⟩ false
  | c2 {tx} : lmx s i = mf s + tx.spill.length → mf s + tx.spill.length ≤ s.wal.length →
      NormIf s B g P (segS tx) [] → (tx.spill = [] ∨ tx.undo = false) →
      WSt s B g P i tx false ⟨.GetDbSize, commitCfg, none, 0#u32, none⟩ false
  | c3 {tx} : lmx s i = mf s + tx.spill.length → mf s + tx.spill.length ≤ s.wal.length →
      NormIf s B g P (segS tx) [] → (tx.spill = [] ∨ tx.undo = false) →
      WSt s B g P i tx false ⟨.AwaitDbSize, commitCfg, none, 0#u32, some (.DbSize (u32 1))⟩ false
  | c4 {tx} : lmx s i = mf s + tx.spill.length → mf s + tx.spill.length ≤ s.wal.length →
      NormIf s B g P (segS tx) [] → (tx.spill = [] ∨ tx.undo = false) →
      WSt s B g P i tx false ⟨.AwaitPages (u32 1), commitCfg, none, 0#u32, some (.Pages (u32 tx.pages.length))⟩ false
  | c5 {tx} : lmx s i = mf s + tx.spill.length → mf s + tx.spill.length ≤ s.wal.length →
      NormIf s B g P (segS tx) [] → (tx.spill = [] ∨ tx.undo = false) →
      WSt s B g P i tx false ⟨.ReserveRange (u32 1) (u32 tx.pages.length), commitCfg, none, 0#u32, none⟩ false
  | c6 {tx} (r : FrameRange) : lmx s i = mf s + tx.spill.length →
      r.last.val = mf s + tx.spill.length + tx.pages.length →
      mf s + tx.spill.length + tx.pages.length ≤ s.wal.length → NormIf s B g P (segs tx) [tx.id] →
      WSt s B g P i tx false ⟨.AwaitWrites, commitCfg, some r, 0#u32, some .Ok⟩ false
  | c7 {tx} (r : FrameRange) : lmx s i = mf s + tx.spill.length →
      r.last.val = mf s + tx.spill.length + tx.pages.length →
      mf s + tx.spill.length + tx.pages.length ≤ s.wal.length → NormIf s B g P (segs tx) [tx.id] →
      WSt s B g P i tx false ⟨.CheckSync, commitCfg, some r, 0#u32, none⟩ false
  | c8 {tx} (r : FrameRange) : lmx s i = mf s + tx.spill.length →
      r.last.val = mf s + tx.spill.length + tx.pages.length → Norm s B g P (segs tx) [tx.id] →
      WSt s B g P i tx false ⟨.AwaitSync, commitCfg, some r, 0#u32, none⟩ true
  | c9 {tx} (r : FrameRange) : lmx s i = mf s + tx.spill.length →
      r.last.val = mf s + tx.spill.length + tx.pages.length → Norm s B g P (segs tx) [tx.id] → allDur s →
      WSt s B g P i tx false ⟨.AwaitSync, commitCfg, some r, 0#u32, some .Ok⟩ false
  | c10 {tx} (r : FrameRange) (e : IoError) : s.syncFailed = true →
      WSt s B g P i tx false ⟨.AwaitSync, commitCfg, some r, 0#u32, some (.Err e)⟩ false
  | c11 {tx} (r : FrameRange) : lmx s i = mf s + tx.spill.length →
      r.last.val = mf s + tx.spill.length + tx.pages.length → Norm s B g P (segs tx) [tx.id] → allDur s →
      WSt s B g P i tx false ⟨.PublishFrames, commitCfg, some r, 0#u32, none⟩ false
  | c12 {tx} (r : FrameRange) : lmx s i = mf s + tx.spill.length + tx.pages.length →
      Norm s B g P (segs tx) [tx.id] → allDur s →
      WSt s B g P i tx false ⟨.PublishCommit, commitCfg, some r, 0#u32, none⟩ false
  | c13 {tx} (r : FrameRange) (e : CommitError) : s.syncFailed = true →
      WSt s B g P i tx false ⟨.Failed e, commitCfg, some r, 0#u32, none⟩ false
  | c14 {tx} (r : FrameRange) : tx ∈ P → Norm s B g P [] [] →
      WSt s B g P i tx false ⟨.ReleaseLocks, commitCfg, some r, 0#u32, some .Ok⟩ false

/-- The stages of a commit core after it released the write lock. -/
inductive Post : CommitCore → Prop
  | d1 (rg pg) : Post ⟨.CheckCheckpoint, commitCfg, rg, pg, none⟩
  | d2 (rg pg r) : Post ⟨.AwaitCheckpoint, commitCfg, rg, pg, r⟩
  | d3 (rg pg o r) : Post ⟨.Done o, commitCfg, rg, pg, r⟩

/-! ### The checkpoint jobs -/

open turso_protocols.wal_checkpoint (WalCkptCore PagerCkptCore CkptMode)

/-- The mode copies all frames and blocks new writers (`requires_all`). -/
def reqAll : CkptMode → Bool
  | .Passive _ => false
  | _ => true

/-- The mode starts a new WAL generation (`restarts_log`). -/
def restarts : CkptMode → Bool
  | .Restart | .Truncate _ => true
  | _ => false

/-- The mode truncates the WAL file (`is_truncate`). -/
def isTrunc : CkptMode → Bool
  | .Truncate _ => true
  | _ => false

/-- The job holds the read slots 1..4 for a restart. -/
def restartOf : Job → Bool
  | .pck c _ => c.wal.restart_held
  | _ => false

/-- The frame `x` is at most the max frame and at most the read mark of each
slot of 1..4 that a reader holds, so a reader on any of these slots reads no
frame that the database file overwrote beyond `x`. A stale read start can write
a mark on a free slot, so the bound does not cover free slots. -/
def TgtLe (s : Sys) (x : Nat) : Prop :=
  x ≤ mf s ∧ ∀ n, 1 ≤ n → n < 5 → s.slotR.getD n 0 ≠ 0 →
    x ≤ (s.marks.getD n wal_read.READMARK_NOT_USED).val

theorem TgtLe.mono {s : Sys} {x y : Nat} (h : TgtLe s x) (hy : y ≤ x) : TgtLe s y :=
  ⟨le_trans hy h.1, fun n h1 h5 hr => le_trans hy (h.2 n h1 h5 hr)⟩

theorem TgtLe.grow {s s' : Sys} {x : Nat} (h : TgtLe s x) (hm : mf s ≤ mf s')
    (hmk : s'.marks = s.marks := by rfl) (hsr : s'.slotR = s.slotR := by rfl) : TgtLe s' x :=
  ⟨le_trans h.1 hm, fun n h1 h5 hr => by rw [hmk]; rw [hsr] at hr; exact h.2 n h1 h5 hr⟩

/-- The WAL checkpoint core `c` of a connection; `waiting`: its `SyncWal` is in
flight. `k j` are the indices of the database file in `G.db`. After `Start`
the core holds the guard and copies the frames `nbackfill + 1 .. max_frame`;
the `Backfill` effect runs in the same step that emits it, so from
`AwaitBackfill` on the page cache holds the frames up to `max_frame`. -/
def WckInv (s : Sys) (k j : Nat) (c : WalCkptCore) (waiting : Bool) : Prop :=
  c.cfg.sync_off = false ∧ c.cfg.held_lock = false ∧ c.cfg.mode ∈ ckModes ∧
  c.phase ≠ .Done ∧ c.phase ≠ .Failed ∧
  (waiting = true → c.phase = .AwaitSyncWal ∧ c.result = none) ∧
  (c.phase = .Start → c.result = none ∧ c.guard_held = false) ∧
  (c.phase ≠ .Start → c.guard_held = true ∧ c.min_frame.val = s.nbackfill + 1 ∧
    s.nbackfill ≤ c.max_frame.val ∧ TgtLe s c.max_frame.val ∧
    (reqAll c.cfg.mode = true → s.ckW = true ∧
      (c.phase = .Finalize → c.max_frame.val = mf s ∧ c.wal_max = c.max_frame)) ∧
    (c.phase = .AwaitPages ∨ c.phase = .AwaitSyncWal → j ≤ c.max_frame.val) ∧
    (c.phase = .AwaitSyncWal → s.nbackfill < c.max_frame.val) ∧
    (c.phase = .AwaitBackfill ∨ c.phase = .DetermineResult ∨ c.phase = .Finalize →
      j = c.max_frame.val) ∧
    (c.phase = .AwaitPages → ∀ n, c.result = some (.Pages n) → n.val ≠ 0 →
      s.nbackfill < c.max_frame.val))

/-- The pager checkpoint core `c` of a connection. `total`: the frames that the
database file holds after the copy. The `SyncDb` effect runs in the same step
that emits it. A restart mode holds the guard. Until the restart, the WAL
holds `total` frames and no writer can add frames; from `LockRestart` on, the
durable database file holds all of them. -/
def PckInv (s : Sys) (k j : Nat) (c : PagerCkptCore) : Prop :=
  c.cfg.sync_off = false ∧ c.cfg.mode ∈ ckModes ∧ c.phase ≠ .Done ∧ c.phase ≠ .Failed ∧
  (c.wal.guard_held = false → c.wal.backfilled.val = 0 ∧ c.wal.restart_held = false ∧
    restarts c.cfg.mode = false ∧ (c.phase = .Start ∨ c.phase = .Finalize)) ∧
  (c.wal.guard_held = true →
    (c.phase = .Start ∨ c.phase = .AwaitTruncateDb →
      c.wal.total.val ≤ j ∧ (c.wal.backfilled.val = 0 → c.wal.total.val ≤ k)) ∧
    (c.phase = .AwaitSyncDb → c.result = some .Ok → c.wal.total.val ≤ k) ∧
    (c.phase = .AwaitProof → c.wal.total.val ≤ k) ∧
    (restarts c.cfg.mode = true →
      (c.phase = .AwaitTruncateWal ∨ c.phase = .Finalize → c.wal.restart_held = true) →
      c.wal.total.val = mf s ∧ s.ckW = true ∧
      (c.phase = .LockRestart ∨ c.wal.restart_held = true → c.wal.total.val ≤ k)) ∧
    (c.wal.restart_held = true → restarts c.cfg.mode = true ∧
      (c.phase = .TruncateWal ∨ c.phase = .Finalize)) ∧
    (c.phase = .LockRestart → restarts c.cfg.mode = true) ∧
    (c.phase = .AwaitTruncateWal → c.wal.restart_held = false) ∧
    (c.phase = .Start ∨ c.phase = .TruncateWal ∨ c.phase = .LockRestart → c.result = none) ∧
    (c.phase = .TruncateWal → c.wal.restart_held = true))

/-- The job ran the backfill of its checkpoint and did not sync the database
file yet: the page cache holds the frames up to `j` of `G.db` on each page. -/
def PostBf : Job → Prop
  | .wck c _ _ => c.guard_held = true ∧
      (c.phase = .AwaitBackfill ∨ c.phase = .DetermineResult ∨ c.phase = .Finalize)
  | .pck c _ => c.wal.guard_held = true ∧ (c.phase = .Start ∨ c.phase = .AwaitTruncateDb)
  | _ => False

theorem PostBf.guard {J : Job} (h : PostBf J) : guardOf J = true := by
  cases J with
  | wck c _ _ => exact h.1
  | pck c _ => exact h.1
  | idle => exact h.elim
  | core => exact h.elim

/-- The checkpoint facts of a job. -/
def CkJ (s : Sys) (k j : Nat) : Job → Prop
  | .wck c w _ => WckInv s k j c w
  | .pck c _ => PckInv s k j c
  | _ => True

/-- The commit core that a checkpoint returns to. -/
def RetOk (B P : List Tx) (ret : Option (Tx × CommitCore)) : Prop :=
  ret = none ∨ ∃ tx rg pg, tx ∈ B ++ P ∧ ret = some (tx, ⟨.AwaitCheckpoint, commitCfg, rg, pg, none⟩)

/-- A job that a connection without the write lock can have. -/
def NJ (B P : List Tx) : Job → Prop
  | .idle => True
  | .core tx sp c w => tx ∈ B ++ P ∧ sp = false ∧ w = false ∧ Post c
  | .wck _ _ ret => RetOk B P ret
  | .pck _ ret => RetOk B P ret

/-- The job of a connection that does not hold the write lock. -/
def NJob (s : Sys) (B P : List Tx) (i : Nat) : Prop := NJ B P (s.conn i).job

/-- Each in-flight fsync belongs to a different connection, which waits for it:
the writer at `AwaitSync`, or a WAL checkpoint core at `AwaitSyncWal`. -/
def OpsOk (s : Sys) : Prop :=
  (s.ops.map (·.owner)).Nodup ∧ ∀ op ∈ s.ops, op.owner < s.conns.length ∧
    ((s.writer = some op.owner ∧ (∃ tx c, (s.conn op.owner).job = .core tx false c true) ∧
        op.upto = s.wal.length ∧ (op.res = some true → allDur s)) ∨
      (s.writer ≠ some op.owner ∧ ∃ c ret, (s.conn op.owner).job = .wck c true ret))

/-- The checkpoint guard: the lock is set when one connection holds it, the
read slots are taken only for a restart, and the WAL write lock of the guard
keeps out the writer. -/
structure Guard (s : Sys) : Prop where
  lock : s.ckptLock = true ↔ ∃ i < s.conns.length, guardOf (s.conn i).job = true
  one : ∀ i < s.conns.length, ∀ i' < s.conns.length,
    guardOf (s.conn i).job = true → guardOf (s.conn i').job = true → i = i'
  rst : ∀ i < s.conns.length, restartOf (s.conn i).job = true → guardOf (s.conn i).job = true
  slots : ∀ n, (n = 0 ∨ ∀ i < s.conns.length, restartOf (s.conn i).job = false) →
    s.slotW.getD n false = false
  ckw : s.ckW = true → s.ckptLock = true ∧ s.writer = none
  /-- `lock_restart` and `max_safe_frame` loop over exactly 5 read slots. -/
  len : s.slotW.length = 5 ∧ s.marks.length = 5
  /-- `claim_read_slot` and `lock_restart` loop over exactly 5 read slots. -/
  rd : s.slotR.length = 5
  /-- The checkpoint that holds the restart holds read slots 1..4 exclusively. -/
  rsl : ∀ i < s.conns.length, restartOf (s.conn i).job = true →
    ∀ n, 1 ≤ n → n < 5 → s.slotW.getD n false = true

/-- The tail of the WAL that recovery can read: up to `L` the WAL holds the
frames of `Q` and then `Y`, linked, where `B ++ P = B1 ++ Q`. Either `Q = P`,
or no frame of this generation is in the WAL up to `L` and `P = []` (after a
restart, recovery still reads the frames of the earlier generation). The frame
at `L` is not durable or does not link to the frame before it. -/
def TI (sc : List (List Tx)) (s : Sys) (B : List Tx) (g : Nat) (P : List Tx) : Prop :=
  ∃ L Y B1 Q, B ++ P = B1 ++ Q ∧ L ≤ s.wal.length ∧ (s.wal.take L).map cnt = flat Q ++ Y ∧
    linked 0 (s.wal.take L) ∧ (∀ f ∈ s.wal.take (flat Q).length, f.st = .durable) ∧
    (∀ h : L < s.wal.length,
      s.wal[L].st ≠ .durable ∨ s.wal[L].prev ≠ Durability.lastSeq 0 (s.wal.take L)) ∧
    (Q = P ∨ (P = [] ∧ ∀ f ∈ s.wal.take L, f.seq ≤ g)) ∧
    ((∀ x ∈ Y, x.2.2 = false) ∨
      ∃ F, Y = segs F ∧ InS sc F ∧ ids (B ++ P) ++ [F.id] <+: s.written)

/-- The invariant of the reachable states. `B`: the transactions of the earlier
WAL generations. `g`: `s.seq` at the last restart. `P`: the published
transactions of this generation. -/
structure G (sc : List (List Tx)) (z : List Nat) (s : Sys) (B : List Tx) (g : Nat) (P : List Tx) :
    Prop where
  pin : ∀ t ∈ B ++ P, InS sc t
  lenP : (flat P).length = mf s
  leM : mf s ≤ s.wal.length
  shape : (s.wal.take (mf s)).map cnt = flat P
  link : linked 0 (s.wal.take (mf s))
  dur : ∀ f ∈ s.wal.take (mf s), f.st = .durable
  seqs : (∀ f ∈ s.wal, f.prev < f.seq ∧ f.seq ≤ s.seq) ∧ g ≤ s.seq
  gen : ∀ f ∈ s.wal.take (mf s), g < f.seq
  wnew : ∀ w, s.writer = some w → ∀ f ∈ s.wal.take (wtop (s.conn w)), g < f.seq
  wr : ids (B ++ P) <+: s.written
  /-- No transaction that rolls back after its spill writes its commit frames. -/
  wok : ∀ a ∈ s.written, ∃ t, InS sc t ∧ t.id = a ∧ (t.spill = [] ∨ t.undo = false)
  vlen : s.dbVol.length = s.dbDur.length
  /-- Each page of the durable database file holds the frames up to some
  index in `k .. j`, and the same page of the page cache holds the frames up to
  a larger index in `k .. j`. After a backfill, each page of the page cache
  holds the frames up to `j`. -/
  db : ∃ k j, s.nbackfill ≤ k ∧ k ≤ j ∧ TgtLe s j ∧
    DbPP (flat P) (applyTxs z B) k j s.dbDur s.dbVol ∧
    (∀ i < s.conns.length, PostBf (s.conn i).job →
      merge s.dbDur s.dbVol = applyC ((flat P).take j) (applyTxs z B)) ∧
    ∀ i < s.conns.length, CkJ s k j (s.conn i).job
  ack : ∀ a ∈ s.acked, a ∈ ids (B ++ P)
  tail : TI sc s B g P
  scr : ∀ i < s.conns.length, ∀ t ∈ (s.conn i).script, InS sc t
  idle : s.writer = none → NormIf s B g P [] []
  wtr : ∀ w, s.writer = some w → w < s.conns.length ∧
    ∃ tx sp c b, (s.conn w).job = .core tx sp c b ∧ InS sc tx ∧ WSt s B g P w tx sp c b
  oth : ∀ i < s.conns.length, s.writer ≠ some i → NJob s B P i
  ops : OpsOk s
  guard : Guard s
  /-- The read slots agree with the active readers. -/
  rd : RdP s.marks s.nbackfill s.ckptLock s.slotW s.slotR s.rdrs

/-! ## Recovery from the invariant -/

theorem applyTxs_append (d : List Nat) (a b : List Tx) :
    applyTxs d (a ++ b) = applyTxs (applyTxs d a) b := by
  simp [applyTxs, List.foldl_append]

theorem recover_of_G {sc : List (List Tx)} {z : List Nat} {s : Sys} {B : List Tx} {g : Nat}
    {P : List Tx} (hgd : GoodScripts sc) (hG : G sc z s B g P) (hb : s.wal.length < 2^32) :
    ∃ S : List Tx, recover s = applyTxs z S ∧ ids S <+: s.written ∧ (∀ t ∈ S, InS sc t) ∧
      ∀ a ∈ s.acked, a ∈ ids S := by
  have hpg : ∀ t, InS sc t → t.pages ≠ [] := fun t ⟨l, hl, ht⟩ => (hgd.1 l hl t ht).1
  obtain ⟨L, Y, B1, Q, hBQ, hL, hsh, hlk, hdur, hst, hQ, hY⟩ := hG.tail
  obtain ⟨k, j, -, hkj, hjm, hk, -, -⟩ := hG.db
  have hjl : j ≤ (flat P).length := by rw [hG.lenP]; exact hjm.1
  have hY' : (∀ x ∈ Y, x.2.2 = false) ∨
      ∃ F, Y = segs F ∧ F.pages ≠ [] ∧ (InS sc F ∧ ids (B ++ P) ++ [F.id] <+: s.written) := by
    rcases hY with h | ⟨F, rfl, hF, hw⟩
    · exact .inl h
    · exact .inr ⟨F, rfl, hpg F hF, hF, hw⟩
  have hML : (flat Q).length ≤ L := by
    have := congrArg List.length hsh
    simp only [List.length_map, List.length_take, List.length_append] at this
    omega
  have hQin : ∀ t ∈ Q, t ∈ B ++ P := fun t ht => by rw [hBQ]; exact List.mem_append_right _ ht
  -- The durable database file under the frames of `Q` is the state after `B1 ++ Q`.
  have hdb : applyC (flat Q) s.dbDur = applyC (flat Q) (applyTxs z B1) := by
    rcases hQ with rfl | ⟨rfl, -⟩
    · obtain rfl : B = B1 := List.append_cancel_right hBQ
      have := hk.dur hjl
      rwa [List.take_length] at this
    · have hk0 : s.dbDur = applyTxs z B := by
        apply List.ext_getElem?; intro p
        obtain ⟨kp, -, -, -, -, h4, -⟩ := hk p
        rw [h4]; simp [flat, applyC]
      rw [hk0]
      rw [List.append_nil] at hBQ
      subst hBQ
      have e : applyTxs z (B1 ++ Q) = applyC (flat Q) (applyTxs z B1) := by
        rw [applyTxs_append, ← applyC_flat]
      rw [e]
      have := applyC_take (flat Q) (flat Q).length (applyTxs z B1)
      rwa [List.take_length] at this
  rcases recover_gen s Q L Y (applyTxs z B1) hML hL hsh hlk hdur hst
      (fun t ht => hpg t (hG.pin t (hQin t ht))) _ hY' hdb hb with h | ⟨F, ⟨hF, hw⟩, h⟩
  · refine ⟨B ++ P, ?_, hG.wr, hG.pin, hG.ack⟩
    rw [h, hBQ, applyTxs_append]
  · refine ⟨B ++ P ++ [F], ?_, by simpa [ids] using hw, ?_, ?_⟩
    · rw [h, hBQ, applyTxs_append, applyTxs_append, applyTxs_append]
    · intro t ht
      simp only [List.mem_append, List.mem_singleton] at ht
      rcases ht with (ht | ht) | rfl
      · exact hG.pin t (List.mem_append_left _ ht)
      · exact hG.pin t (List.mem_append_right _ ht)
      · exact hF
    · intro a ha
      simp only [ids, List.map_append, List.mem_append]
      have := hG.ack a ha
      simp only [ids, List.map_append, List.mem_append] at this
      exact .inl this

/-! ## The initial state -/

theorem init_conn (sc : List (List Tx)) (pages errs ckpts : Nat) (reads : List Nat) (i : Nat)
    (hi : i < sc.length) : (init sc pages errs ckpts reads).conn i = ⟨sc[i], .idle, ⟨0⟩, false, none⟩ := by
  simp [Sys.conn, init, hi]

theorem init_job (sc : List (List Tx)) (pages errs ckpts : Nat) (reads : List Nat) (i : Nat) :
    ((init sc pages errs ckpts reads).conn i).job = .idle := by
  by_cases hi : i < sc.length
  · rw [init_conn sc pages errs ckpts reads i hi]
  · simp [Sys.conn, init, List.getD_eq_getElem?_getD, hi]

theorem G_init (sc : List (List Tx)) (pages errs ckpts : Nat) (reads : List Nat) :
    G sc (List.replicate pages 0) (init sc pages errs ckpts reads) [] 0 [] := by
  have hl : (init sc pages errs ckpts reads).conns.length = sc.length := by simp [init]
  have h0 : mf (init sc pages errs ckpts reads) = 0 := rfl
  have hj := init_job sc pages errs ckpts reads
  refine
    { pin := by simp
      lenP := by simp [flat, h0]
      leM := by simp [h0]
      shape := by simp [init, flat]
      link := by simp [init, linked]
      dur := by simp [init]
      seqs := by simp [init]
      gen := by simp [init]
      wnew := by intro w hw; simp [init] at hw
      wr := by simp [ids, init]
      wok := by simp [init]
      vlen := by simp [init]
      db := ⟨0, 0, by simp [init], le_rfl, ⟨by simp [h0], fun _ _ _ _ => Nat.zero_le _⟩,
        DbPP.of_exact le_rfl (by simp [init, flat, applyC, applyTxs]) ?_,
        fun i _ h => by rw [hj] at h; exact h.elim, fun i _ => by rw [hj]; trivial⟩
      ack := by simp [init]
      tail := ⟨0, [], [], [], rfl, by simp, by simp [init, flat], by simp [init, linked],
        by simp [init], fun h => absurd h (by simp [init]), .inl rfl, .inl (by simp)⟩
      scr := ?_
      idle := fun _ _ => ⟨[], [], by simp [init], by simp [flat], by simp [linked], by simp, by simp,
        by simp [init, ids]⟩
      wtr := by intro w hw; simp [init] at hw
      oth := by intro i _ _; simp only [NJob, hj, NJ]
      ops := ⟨by simp [init], by simp [init]⟩
      guard :=
        { lock := by simp only [hj, guardOf]; simp [init]
          one := by intro i _ i' _ h; simp [hj, guardOf] at h
          rst := by intro i _ h; simp [hj, restartOf] at h
          slots := by intro n _; rcases n with _ | _ | _ | _ | _ | n <;> simp [init]
          ckw := by simp [init]
          len := by simp [init, restartMarks]
          rd := by simp [init]
          rsl := by intro i _ h; simp [hj, restartOf] at h }
      rd :=
        { ok := by intro d hd; simp only [init, List.mem_map] at hd; obtain ⟨_, -, rfl⟩ := hd; trivial
          cnt := by
            intro n hn
            simp only [init, nOn, List.countP_map]
            rw [List.countP_eq_zero.mpr (by simp)]
            rcases n with _ | _ | _ | _ | _ | n <;> simp_all; omega
          w := by intro n _; rcases n with _ | _ | _ | _ | _ | n <;> simp [init]
          lock := by simp [init] } }
  · show merge (List.replicate pages 0) (List.replicate pages none) = applyC [] (applyTxs _ [])
    have := merge_none (List.replicate pages 0) (List.replicate pages (none : Option Nat)) (by simp)
    simpa [applyC, applyTxs] using this
  · intro i hi t ht
    rw [hl] at hi
    rw [init_conn sc pages errs ckpts reads i hi] at ht
    exact ⟨_, List.getElem_mem _, ht⟩

theorem rdr_mem {s : Sys} {r k m sn : Nat} (h : (s.rdr r).st = .active k m sn) : s.rdr r ∈ s.rdrs := by
  by_cases hr : r < s.rdrs.length
  · have e : s.rdr r = s.rdrs[r] := by simp [Sys.rdr, List.getD_eq_getElem?_getD, hr]
    rw [e]; exact List.getElem_mem hr
  · have e : s.rdr r = ⟨0, .idle⟩ := by simp [Sys.rdr, List.getD_eq_getElem?_getD, hr]
    rw [e] at h; cases h

/-- In a state of `G`, no reader is active while a connection holds the read
slots 1..4 for a restart: the restart also holds the guard, which holds read
slot 0. -/
theorem G_restart_idle {sc z} {s : Sys} {B g P} (hG : G sc z s B g P) {i : Nat}
    (hi : i < s.conns.length) (hr : restartOf (s.conn i).job = true) :
    ∀ r k m sn, (s.rdr r).st ≠ .active k m sn := by
  intro r k m sn hst
  · exfalso
    obtain ⟨hk, hpos⟩ := hG.rd.held (rdr_mem hst) hst
    rcases Nat.eq_zero_or_pos k with rfl | hk1
    · exact hpos (hG.rd.lock (hG.guard.lock.2 ⟨i, hi, hG.guard.rst i hi hr⟩))
    · exact hpos (hG.rd.w k (hG.guard.rsl i hi hr k hk1 hk))

/-- The ghost generations of `G` across one step from `s`: the earlier generations
`B` stay and the current generation `P` only grows, or no reader is active in `s`. -/
def GhStep (s : Sys) (B P B' P' : List Tx) : Prop :=
  (B' = B ∧ P <+: P') ∨ ∀ r k m sn, (s.rdr r).st ≠ .active k m sn

theorem gh_refl {s : Sys} {B P : List Tx} : GhStep s B P B P := .inl ⟨rfl, List.prefix_refl _⟩

/-! ## The end-to-end theorem, given the step lemma -/

/-- The step lemma: each step of the gated system keeps `G`, for some new ghost
state `B g P`. -/
def StepKeepsG (sc : List (List Tx)) (z : List Nat) : Prop :=
  ∀ (s : Sys) (B : List Tx) (g : Nat) (P : List Tx) (x : Label × Sys), GateInv s →
    G sc z s B g P → x ∈ succs gateOpts s → ∃ B' g' P', G sc z x.2 B' g' P'

theorem G_reach {scripts : List (List Tx)} {pages errs ckpts : Nat} {reads : List Nat} {s : Sys}
    (hstep : StepKeepsG scripts (List.replicate pages 0))
    (h : Relation.ReflTransGen (Step gateOpts) (init scripts pages errs ckpts reads) s) :
    ∃ B g P, G scripts (List.replicate pages 0) s B g P := by
  induction h with
  | refl => exact ⟨[], 0, [], G_init scripts pages errs ckpts reads⟩
  | tail hr hn ih =>
    obtain ⟨B, g, P, hP⟩ := ih
    obtain ⟨l, hl⟩ := hn
    exact hstep _ B g P _ (gate_reach hr) hP hl

theorem durable_reach_of_step {scripts : List (List Tx)} {pages errs ckpts : Nat} {reads : List Nat}
    {s : Sys}
    (hgd : GoodScripts scripts) (hstep : StepKeepsG scripts (List.replicate pages 0))
    (h : Relation.ReflTransGen (Step gateOpts) (init scripts pages errs ckpts reads) s)
    (hb : s.wal.length < 2^32) :
    ∃ S : List Tx, recover s = applyTxs (List.replicate pages 0) S ∧ ids S <+: s.written ∧
      (∀ t ∈ S, InS scripts t) ∧ ∀ a ∈ s.acked, a ∈ ids S := by
  obtain ⟨B, g, P, hP⟩ := G_reach hstep h
  exact recover_of_G hgd hP hb

end TursoProtocols.System.EndToEnd
