import TursoProtocols.Trusted.Model

/-! # The reader invariant

The shared holders of the read slots agree with the active readers, and each
active reader keeps the read mark that it took. The steps that change the read
slots or the marks keep these facts. -/

open Aeneas Aeneas.Std
open turso_protocols

namespace TursoProtocols.System.EndToEnd
open TursoProtocols.System

/-- The reader holds read slot `n`. -/
def onSlot (n : Nat) : RSt → Bool
  | .active k _ _ => k == n
  | .idle => false
  | .loaded _ _ _ => false

@[simp] theorem onSlot_loaded (n mf nb ls : Nat) : onSlot n (.loaded mf nb ls) = false := rfl

@[simp] theorem onSlot_idle (n : Nat) : onSlot n .idle = false := rfl

@[simp] theorem onSlot_active (n k m sn : Nat) : onSlot n (.active k m sn) = (k == n) := rfl

/-- The number of readers that hold read slot `n`. -/
def nOn (rd : List Rdr) (n : Nat) : Nat := rd.countP fun d => onSlot n d.st

/-- The facts of one reader. An active reader holds a slot of 0..4. On slot 0
its mark is `nb`, the backfill count. On another slot its mark is the read mark
of the slot. -/
def RdOk (marks : List Std.U32) (nb : Nat) : RSt → Prop
  | .idle => True
  | .loaded _ _ _ => True
  | .active k m _ => k < 5 ∧ (k = 0 → m = nb) ∧
      (k ≠ 0 → (marks.getD k wal_read.READMARK_NOT_USED).val = m)

/-- The reader invariant over the read marks `marks`, the backfill count `nb`,
the checkpoint lock `lock`, the exclusive locks `sw` and the shared holders `sr`
of the read slots, and the readers `rd`. -/
structure RdP (marks : List Std.U32) (nb : Nat) (lock : Bool) (sw : List Bool) (sr : List Nat)
    (rd : List Rdr) : Prop where
  ok : ∀ d ∈ rd, RdOk marks nb d.st
  /-- Slot `n` has one shared holder for each reader that holds it. -/
  cnt : ∀ n < 5, sr.getD n 0 = nOn rd n
  /-- A slot that is held exclusively has no shared holder. -/
  w : ∀ n, sw.getD n false = true → sr.getD n 0 = 0
  /-- The checkpoint guard holds slot 0 exclusively. -/
  lock : lock = true → sr.getD 0 0 = 0

theorem nOn_pos {rd : List Rdr} {d : Rdr} {k m sn : Nat} (hd : d ∈ rd) (h : d.st = .active k m sn) :
    nOn rd k ≠ 0 := by
  unfold nOn
  exact Nat.pos_iff_ne_zero.mp (List.countP_pos_iff.mpr ⟨d, hd, by simp [h, onSlot]⟩)

theorem RdP.held {mk nb cl sw sr rd} (h : RdP mk nb cl sw sr rd) {d : Rdr} {k m sn : Nat}
    (hd : d ∈ rd) (hst : d.st = .active k m sn) : k < 5 ∧ sr.getD k 0 ≠ 0 := by
  have hok := h.ok d hd
  rw [hst] at hok
  exact ⟨hok.1, by rw [h.cnt k hok.1]; exact nOn_pos hd hst⟩

/-- The invariant stays when the marks, the backfill count, the checkpoint lock
and the exclusive locks change, but not the shared holders: a mark changes only
on a slot without readers, the backfill count only when slot 0 has no readers,
and a new lock is only on a slot without shared holders. -/
theorem RdP.frame {mk nb cl sw sr rd mk' nb' cl' sw'} (h : RdP mk nb cl sw sr rd)
    (hmk : ∀ n, n ≠ 0 → n < 5 → sr.getD n 0 ≠ 0 →
      mk'.getD n wal_read.READMARK_NOT_USED = mk.getD n wal_read.READMARK_NOT_USED)
    (hnb : sr.getD 0 0 ≠ 0 → nb' = nb)
    (hcl : cl' = true → sr.getD 0 0 = 0)
    (hsw : ∀ n, sw'.getD n false = true → sr.getD n 0 = 0) :
    RdP mk' nb' cl' sw' sr rd := by
  refine ⟨fun d hd => ?_, h.cnt, hsw, hcl⟩
  have hok := h.ok d hd
  cases hst : d.st with
  | idle => trivial
  | loaded => trivial
  | active k m sn =>
    rw [hst] at hok
    obtain ⟨h5, h0, h1⟩ := hok
    have hpos := (h.held hd hst).2
    refine ⟨h5, fun hk => ?_, fun hk => ?_⟩
    · subst hk; rw [hnb hpos]; exact h0 rfl
    · rw [hmk k hk h5 hpos]; exact h1 hk

theorem countP_modify {α} (p : α → Bool) (f : α → α) : ∀ (l : List α) (r : Nat) (hr : r < l.length),
    (l.modify r f).countP p + (if p l[r] then 1 else 0) =
      l.countP p + (if p (f l[r]) then 1 else 0)
  | [], _, hr => absurd hr (by simp)
  | a :: l, 0, _ => by
    simp only [List.modify_zero_cons, List.countP_cons, List.getElem_cons_zero]
    split <;> split <;> omega
  | a :: l, r + 1, hr => by
    have := countP_modify p f l r (by simpa using hr)
    simp only [List.modify_succ_cons, List.countP_cons, List.getElem_cons_succ]
    omega

theorem mem_modify {α} {f : α → α} : ∀ {l : List α} {r : Nat} {d : α},
    d ∈ l.modify r f → d ∈ l ∨ ∃ x ∈ l, d = f x
  | [], _, _, h => by simp at h
  | a :: l, 0, d, h => by
    rw [List.modify_zero_cons, List.mem_cons] at h
    rcases h with rfl | h
    · exact .inr ⟨a, List.mem_cons_self, rfl⟩
    · exact .inl (List.mem_cons_of_mem _ h)
  | a :: l, r + 1, d, h => by
    rw [List.modify_succ_cons, List.mem_cons] at h
    rcases h with rfl | h
    · exact .inl List.mem_cons_self
    · rcases mem_modify h with h | ⟨x, hx, rfl⟩
      · exact .inl (List.mem_cons_of_mem _ h)
      · exact .inr ⟨x, List.mem_cons_of_mem _ hx, rfl⟩

theorem getD_modify (l : List Nat) (k n : Nat) (f : Nat → Nat) :
    (l.modify k f).getD n 0 = if k = n then (l[n]?.map f).getD 0 else l.getD n 0 := by
  simp only [List.getD_eq_getElem?_getD, List.getElem?_modify]
  split <;> simp

/-- A reader that holds no slot takes slot `k` with mark `m`. -/
theorem RdP.take {mk nb cl sw sr rd} {mk' : List Std.U32} {r k m sn : Nat}
    (h : RdP mk nb cl sw sr rd) (hr : r < rd.length) (hid : ∀ n, onSlot n rd[r].st = false) (hk : k < 5)
    (hlen : sr.length = 5) (hsw : sw.getD k false = false) (hcl : k = 0 → cl = false)
    (hnb : k = 0 → m = nb) (hm : k ≠ 0 → (mk'.getD k wal_read.READMARK_NOT_USED).val = m)
    (hmk : ∀ n, n ≠ 0 → n < 5 → sr.getD n 0 ≠ 0 →
      mk'.getD n wal_read.READMARK_NOT_USED = mk.getD n wal_read.READMARK_NOT_USED) :
    RdP mk' nb cl sw (sr.modify k (· + 1)) (setAt rd r fun d => { d with st := .active k m sn }) := by
  have h' : RdP mk' nb cl sw sr rd := h.frame hmk (fun _ => rfl) h.lock h.w
  have hc := countP_modify (fun d : Rdr => onSlot k d.st) (fun d => { d with st := .active k m sn }) rd r hr
  have hc' : ∀ n, n ≠ k → nOn (setAt rd r fun d => { d with st := .active k m sn }) n = nOn rd n :=
    fun n hn => by
      have := countP_modify (fun d : Rdr => onSlot n d.st) (fun d => { d with st := .active k m sn }) rd r hr
      simp only [hid, onSlot_active, Bool.false_eq_true, ↓reduceIte, beq_iff_eq, Ne.symm hn] at this
      unfold nOn setAt; omega
  simp only [hid, onSlot_active, Bool.false_eq_true, ↓reduceIte, beq_self_eq_true] at hc
  refine ⟨fun d hd => ?_, fun n hn => ?_, fun n hn => ?_, fun hl => ?_⟩
  · rcases mem_modify hd with hd | ⟨x, -, rfl⟩
    · exact h'.ok d hd
    · exact ⟨hk, hnb, hm⟩
  · rw [getD_modify]
    by_cases hkn : k = n
    · subst hkn
      have e : sr[k]? = some (sr.getD k 0) := by
        rw [List.getD_eq_getElem?_getD, List.getElem?_eq_getElem (by omega)]; rfl
      simp only [↓reduceIte]
      rw [e, Option.map_some, Option.getD_some, h.cnt k hk]
      unfold nOn setAt; omega
    · simp only [hkn, ↓reduceIte]; rw [hc' n (Ne.symm hkn)]; exact h.cnt n hn
  · have hkn : k ≠ n := by rintro rfl; rw [hsw] at hn; cases hn
    rw [getD_modify]; simp only [hkn, ↓reduceIte]; exact h.w n hn
  · have hk0 : k ≠ 0 := by rintro rfl; rw [hcl rfl] at hl; cases hl
    rw [getD_modify]; simp only [hk0, ↓reduceIte]; exact h.lock hl

/-- A reader that holds no slot changes to a state that holds no slot. -/
theorem RdP.swap {mk nb cl sw sr rd} {r : Nat} (h : RdP mk nb cl sw sr rd) (hr : r < rd.length)
    (hid : ∀ n, onSlot n rd[r].st = false) (f : Rdr → Rdr) (hf : ∀ d n, onSlot n (f d).st = false)
    (hok : ∀ d, RdOk mk nb (f d).st) : RdP mk nb cl sw sr (setAt rd r f) := by
  have hc : ∀ n, nOn (setAt rd r f) n = nOn rd n := fun n => by
    have := countP_modify (fun d : Rdr => onSlot n d.st) f rd r hr
    simp only [hid, hf, Bool.false_eq_true, ↓reduceIte] at this
    unfold nOn setAt; omega
  refine ⟨fun d hd => ?_, fun n hn => by rw [hc]; exact h.cnt n hn, h.w, h.lock⟩
  rcases mem_modify hd with hd | ⟨x, -, rfl⟩
  · exact h.ok d hd
  · exact hok x

/-- A reader that holds slot `k` drops it. -/
theorem RdP.drop {mk nb cl sw sr rd} {r k m sn : Nat} (h : RdP mk nb cl sw sr rd)
    (hr : r < rd.length) (hst : rd[r].st = .active k m sn) (f : Rdr → Rdr) (hf : ∀ d, (f d).st = .idle) :
    RdP mk nb cl sw (sr.modify k (· - 1)) (setAt rd r f) := by
  have hd : rd[r] ∈ rd := List.getElem_mem hr
  have hk := (h.held hd hst).1
  have hc := countP_modify (fun d : Rdr => onSlot k d.st) f rd r hr
  have hc' : ∀ n, n ≠ k → nOn (setAt rd r f) n = nOn rd n := fun n hn => by
    have := countP_modify (fun d : Rdr => onSlot n d.st) f rd r hr
    simp only [hst, hf, onSlot_idle, onSlot_active, Bool.false_eq_true, ↓reduceIte, beq_iff_eq, Ne.symm hn] at this
    unfold nOn setAt; omega
  simp only [hst, hf, onSlot_idle, onSlot_active, Bool.false_eq_true, ↓reduceIte, beq_self_eq_true] at hc
  have hle : ∀ n, (sr.modify k (· - 1)).getD n 0 ≤ sr.getD n 0 := fun n => by
    rw [getD_modify]
    split
    · rw [List.getD_eq_getElem?_getD]; cases sr[n]? <;> simp
    · exact le_refl _
  refine ⟨fun d hd => ?_, fun n hn => ?_, fun n hn => ?_, fun hl => ?_⟩
  · rcases mem_modify hd with hd | ⟨x, -, rfl⟩
    · exact h.ok d hd
    · rw [hf]; trivial
  · rw [getD_modify]
    by_cases hkn : k = n
    · subst hkn
      simp only [↓reduceIte]
      have e : (sr[k]?.map (· - 1)).getD 0 = sr.getD k 0 - 1 := by
        rw [List.getD_eq_getElem?_getD]; cases sr[k]? <;> simp
      rw [e, h.cnt k hk]
      unfold nOn setAt; omega
    · simp only [hkn, ↓reduceIte]; rw [hc' n (Ne.symm hkn)]; exact h.cnt n hn
  · have := hle n; rw [h.w n hn] at this; omega
  · have := hle 0; rw [h.lock hl] at this; omega

end TursoProtocols.System.EndToEnd
