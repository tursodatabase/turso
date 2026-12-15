import TursoProtocols.Trusted.MvccTxnProps
import Mathlib.Data.List.Dedup

/-! # The proofs of the properties in `Trusted/MvccTxnProps.lean`

One inductive invariant `Inv` holds in each reachable state. `LocAt` says what
holds for one transaction at its place, and the other fields relate the
transactions. Each property follows from `Inv`. -/

open Aeneas Aeneas.Std Result
open turso_protocols TursoProtocols.MvccTxn

namespace TursoProtocols.Proofs.MvccTxn

/-! ## Counting -/

theorem countP_change (l : List U64) (hl : l.Nodup) (x : U64) (hx : x ∈ l)
    (p q : U64 → Bool) (hpq : ∀ y, y ≠ x → p y = q y) (hp : p x = true) (hq : q x = false) :
    l.countP p = l.countP q + 1 := by
  induction l with
  | nil => simp at hx
  | cons y l ih =>
    rw [List.nodup_cons] at hl
    simp only [List.countP_cons]
    by_cases hy : y = x
    · subst hy
      have : l.countP p = l.countP q :=
        List.countP_congr (fun z hz => by
          have := hpq z (fun h => hl.1 (h ▸ hz)); simp [this])
      simp [this, hp, hq]
    · have hx' : x ∈ l := by simp at hx; rcases hx with h | h <;> [exact absurd h.symm hy; exact h]
      rw [ih hl.2 hx', hpq y hy]
      omega

theorem countP_le_max (l : List U64) (hl : l.Nodup) (b : U64) (p : U64 → Bool)
    (hp : p b = false) : l.countP p ≤ U64.max := by
  rw [List.countP_eq_length_filter]
  have hnd : ((l.filter p).map (fun y : U64 => y.val)).Nodup :=
    (hl.filter p).map (fun y z h => UScalar.val_eq_imp y z h)
  have hsub : (l.filter p).map (fun y : U64 => y.val) ⊆ (List.range (2 ^ 64)).erase b.val := by
    intro v hv
    simp only [List.mem_map, List.mem_filter] at hv
    obtain ⟨y, ⟨-, hy⟩, rfl⟩ := hv
    rw [List.nodup_range.mem_erase_iff]
    refine ⟨fun h => ?_, ?_⟩
    · have : y = b := UScalar.val_eq_imp y b h
      subst this; simp [hp] at hy
    · have := y.hBounds; simp at this; simpa using this
  have := (hnd.subperm hsub).length_le
  rw [List.length_map, List.length_erase_of_mem (by simpa using b.hBounds)] at this
  simp at this
  rw [U64.max_eq]; omega

theorem usize_add_one {x z : Usize} (h : x + 1#usize = ok z) : z.val = x.val + 1 := by
  have := UScalar.add_equiv x 1#usize
  rw [h] at this
  simp [Result.match.ok] at this
  exact this.2.1

/-! ## The invariant -/

/-- `b` cannot proceed: its abort flag is set, or it left the map. -/
def Flagged (s : Sys) (b : U64) : Prop := (s.cell b).abort_now = true ∨ s.live b = false

/-- A transaction that did not end: it is active or preparing. -/
def Open (s : Sys) (x : U64) : Prop :=
  ((s.cell x).state = .Active ∨ ∃ ts, (s.cell x).state = .Preparing ts) ∧ s.everAborted x = false

def Running (s : Sys) (x : U64) : Prop := Open s x ∧ s.live x = true ∧ s.fin x = none

def PostAbort (s : Sys) (x : U64) : Prop :=
  (s.cell x).state = .Aborted ∧ s.everAborted x = true

def AllFlagged (s : Sys) (t : List U64) : Prop := ∀ b ∈ t, Flagged s b

/-- The list that a drain took. -/
def memT : DrainMem → List U64
  | .walk t _ _ => t
  | _ => []

/-- What holds at each effect of a walk over the taken list `t`. -/
def WalkOk (s : Sys) (x : U64) (c : mvcc_txn.DrainCore) (t : List U64) (pos : Nat) (h : Bool) :
    mvcc_txn.DrainEffect → Prop
  | .LockDepSet => False
  | .TakeDependents => False
  | .SetAbortNow idx => h = true ∧ c.phase = .SetAbortNow ∧ c.aborted = true ∧ idx = c.i ∧
      c.i.val < c.n.val ∧ (idx.val = 0 ∨ pos = idx.val) ∧ t.length = c.n.val ∧
      (s.cell x).locked = true ∧ (s.cell x).dep_set = [] ∧ Open s x ∧
      ∀ j b, j < c.i.val → t[j]? = some b → Flagged s b
  | .StoreAborted => h = true ∧ c.phase = .StoreAborted ∧ c.aborted = true ∧ t.length = c.n.val ∧
      (s.cell x).locked = true ∧ (s.cell x).dep_set = [] ∧ Open s x ∧ AllFlagged s t
  | .UnlockDepSet => h = true ∧ c.phase = .UnlockDepSet ∧ t.length = c.n.val ∧
      (s.cell x).locked = true ∧ (s.cell x).dep_set = [] ∧
      (c.aborted = true → PostAbort s x ∧ AllFlagged s t)
  | .ReleaseCommitLock => c.phase = .ReleaseCommitLock ∧ c.aborted = true ∧
      t.length = c.n.val ∧ (s.cell x).dep_set = [] ∧ PostAbort s x ∧ AllFlagged s t
  | .DecrementCounter idx => c.phase = .DecrementCounter ∧ idx = c.i ∧ c.i.val < c.n.val ∧
      (idx.val = 0 ∨ pos = idx.val) ∧ t.length = c.n.val ∧ (s.cell x).dep_set = [] ∧
      (c.aborted = true → PostAbort s x ∧ AllFlagged s t)

/-- What holds at each effect of a drain. -/
def DrainOk (s : Sys) (x : U64) (c : mvcc_txn.DrainCore) : DrainMem → mvcc_txn.DrainEffect → Prop
  | .start, .LockDepSet => c.phase = .LockDepSet ∧ (c.aborted = true → Open s x)
  | .locked, .TakeDependents => c.phase = .TakeDependents ∧ (s.cell x).locked = true ∧
      (c.aborted = true → Open s x)
  | .walk t pos h, e => WalkOk s x c t pos h e
  | _, _ => False

/-- In the last load of a wait, each transaction that `x` registered on
committed, or the abort flag of `x` is set. -/
def WaitOk (s : Sys) (x : U64) (c : mvcc_txn.WaitCore) : Prop :=
  c.phase = .LoadAbortNowAgain → ∀ a, s.regs x a = true →
    (∃ ts, (s.cell a).state = .Committed ts) ∨ (s.cell x).abort_now = true

/-- The phase of the wait core matches the effect it emitted. -/
def WaitPh (c : mvcc_txn.WaitCore) (e : mvcc_txn.WaitEffect) : Prop :=
  (c.phase = .LoadAbortNow ∧ e = .LoadAbortNow) ∨ (c.phase = .LoadCounter ∧ e = .LoadCounter) ∨
  (c.phase = .LoadAbortNowAgain ∧ e = .LoadAbortNow)

/-- The phase of the remove core that emits the effect. -/
def remPh : mvcc_txn.RemoveEffect → mvcc_txn.RemovePhase
  | .RemoveSequenceAllocations => .RemoveSequenceAllocations
  | .LookupTx => .LookupTx
  | .LoadCheckpointRead => .LoadCheckpointRead
  | .LoadState => .LoadState
  | .LoadHasWrites => .LoadHasWrites
  | .InsertFinalized _ => .InsertFinalized
  | .TakeDepSet => .TakeDepSet
  | .RemoveTx => .RemoveTx
  | .UnlockCheckpointRead => .UnlockCheckpointRead

/-- The effects of `remove_tx` after the lookup found `x` and before it removed `x`. -/
def remLive : mvcc_txn.RemoveEffect → Bool
  | .LoadCheckpointRead => true
  | .LoadState => true
  | .LoadHasWrites => true
  | .InsertFinalized _ => true
  | .TakeDepSet => true
  | _ => false

/-- The drain of `x` ended: its set is empty and it does not prepare. -/
def Ended (s : Sys) (x : U64) : Prop :=
  (s.cell x).dep_set = [] ∧
  ((∃ ts, (s.cell x).state = .Committed ts) ∨ (s.cell x).state = .Aborted ∨
    (s.cell x).state = .Terminated)

/-- What holds for the transaction `x` at the place `p`. -/
def LocAt (s : Sys) (x : U64) : Pc → Prop
  | .init => s.cell x = Cell.empty ∧ s.fin x = none ∧ s.everAborted x = false
  | .idle => Running s x
  | .depOn a => Running s x ∧ a ≠ x ∧ (s.cell a).state ≠ .Active
  | .lookup a _ => Running s x ∧ a ≠ x ∧ (s.cell a).state ≠ .Active
  | .wait c e => Running s x ∧ WaitOk s x c ∧ WaitPh c e
  | .ready => Running s x
  | .drain c m e => s.fin x = none ∧ (memT m).Nodup ∧ (∀ b ∈ memT m, s.pc b ≠ .init ∧ b ≠ x) ∧
      (c.aborted = false → (∃ ts, (s.cell x).state = .Committed ts) ∧ s.everAborted x = false) ∧
      DrainOk s x c m e
  | .terminate => s.fin x = none ∧ PostAbort s x ∧ (s.cell x).dep_set = []
  | .finishing => Ended s x
  | .remove c e => Ended s x ∧ c.phase = remPh e ∧ (remLive e = true → s.live x = true) ∧
      (c.phase = .LoadHasWrites → (s.cell x).state = .Committed c.commit_ts) ∧
      ∀ ts, e = .InsertFinalized ts → (s.cell x).state = .Committed ts
  | .gone => True
  | .panicked => False

structure Inv (ids : List U64) (s : Sys) : Prop where
  loc : ∀ x, LocAt s x (s.pc x)
  inIds : ∀ x, s.pc x ≠ .init → x ∈ ids
  nodup : ∀ a, (s.cell a).dep_set.Nodup
  dep : ∀ a b, b ∈ (s.cell a).dep_set → s.pc b ≠ .init ∧ b ≠ a
  aborted : ∀ x, s.everAborted x = true →
    (s.cell x).state = .Aborted ∨ (s.cell x).state = .Terminated
  fin : ∀ x st, s.fin x = some st → (s.cell x).state = st ∧ ∃ ts, st = .Committed ts
  regs : ∀ b a, s.regs b a = true → s.pc b ≠ .init ∧
    (pending s a b ∨ (∃ ts, (s.cell a).state = .Committed ts) ∨ Flagged s b)
  proceeded : ∀ b a, s.proceeded b a = true → ∃ ts, (s.cell a).state = .Committed ts
  counter : ∀ b, s.live b = true →
    (s.cell b).counter.val = ids.dedup.countP (fun a => decide (pending s a b))

theorem pendTaken_sub (p : Pc) : ∀ b ∈ pendTaken p, ∃ c m e, p = .drain c m e ∧ b ∈ memT m := by
  intro b hb
  cases p
  case drain c m e =>
    refine ⟨c, m, e, rfl, ?_⟩
    cases m <;> cases e <;> simp [pendTaken, memT] at hb ⊢ <;>
      first | exact hb | exact List.mem_of_mem_drop hb
  all_goals simp [pendTaken] at hb

theorem pending_began {ids : List U64} {s : Sys} (h : Inv ids s) {a b : U64}
    (hp : pending s a b) : s.pc a ≠ .init ∧ s.pc b ≠ .init ∧ b ≠ a := by
  rcases hp with hp | hp
  · refine ⟨fun ha => ?_, h.dep a b hp⟩
    have := h.loc a; rw [ha] at this
    simp [this.1, Cell.empty] at hp
  · obtain ⟨c, m, e, he, hb⟩ := pendTaken_sub _ b hp
    have := h.loc a; rw [he] at this
    exact ⟨by simp [he], (this.2.2.1 b hb)⟩

theorem not_pending_self {ids : List U64} {s : Sys} (h : Inv ids s) (b : U64) :
    ¬ pending s b b := fun hp => (pending_began h hp).2.2 rfl

theorem counter_le {ids : List U64} {s : Sys} (h : Inv ids s) (b : U64) :
    ids.dedup.countP (fun a => decide (pending s a b)) ≤ U64.max :=
  countP_le_max _ (List.nodup_dedup ids) b _ (by simpa using not_pending_self h b)

/-! ## Steps of another transaction -/

/-- `s'` changes only the memory of `x`, and changes other transactions only in
the ways that keep what holds for them. -/
structure Frame (s s' : Sys) (x : U64) : Prop where
  pc : ∀ y, y ≠ x → s'.pc y = s.pc y
  state : ∀ y, y ≠ x → (s'.cell y).state = (s.cell y).state
  locked : ∀ y, y ≠ x → (s'.cell y).locked = (s.cell y).locked
  fin : ∀ y, y ≠ x → s'.fin y = s.fin y
  ab : ∀ y, y ≠ x → s'.everAborted y = s.everAborted y
  regs : ∀ y, y ≠ x → s'.regs y = s.regs y
  proc : ∀ y, y ≠ x → s'.proceeded y = s.proceeded y
  live : ∀ y, y ≠ x → s'.live y = s.live y
  init : ∀ y, y ≠ x → s.pc y = .init → s'.cell y = s.cell y
  began : s.pc x ≠ .init → s'.pc x ≠ .init
  committed : ∀ ts, (s.cell x).state = .Committed ts → (s'.cell x).state = .Committed ts
  abort_now : ∀ y, (s.cell y).abort_now = true → (s'.cell y).abort_now = true
  dead : s.pc x ≠ .init → s.live x = false → s'.live x = false
  nact : (s.cell x).state ≠ .Active → (s'.cell x).state ≠ .Active

namespace Frame

variable {s s' : Sys} {x : U64} (F : Frame s s' x)
include F

theorem began_all (y : U64) (hy : s.pc y ≠ .init) : s'.pc y ≠ .init := by
  by_cases h : y = x
  · subst h; exact F.began hy
  · rw [F.pc y h]; exact hy

theorem committed_all (y : U64) (ts : U64) (hy : (s.cell y).state = .Committed ts) :
    (s'.cell y).state = .Committed ts := by
  by_cases h : y = x
  · subst h; exact F.committed ts hy
  · rw [F.state y h]; exact hy

theorem committed_ex (y : U64) (hy : ∃ ts, (s.cell y).state = .Committed ts) :
    ∃ ts, (s'.cell y).state = .Committed ts :=
  let ⟨ts, h⟩ := hy; ⟨ts, F.committed_all y ts h⟩

theorem flagged (y : U64) (hy : s.pc y ≠ .init) (hf : Flagged s y) : Flagged s' y := by
  rcases hf with hf | hf
  · exact .inl (F.abort_now y hf)
  · right
    by_cases h : y = x
    · subst h; exact F.dead hy hf
    · rw [F.live y h]; exact hf

theorem allFlagged (t : List U64) (ht : ∀ b ∈ t, s.pc b ≠ .init)
    (hf : AllFlagged s t) : AllFlagged s' t :=
  fun b hb => F.flagged b (ht b hb) (hf b hb)

theorem nact_all (y : U64) (hy : (s.cell y).state ≠ .Active) : (s'.cell y).state ≠ .Active := by
  by_cases h : y = x
  · subst h; exact F.nact hy
  · rw [F.state y h]; exact hy

theorem loc (y : U64) (hy : y ≠ x)
    (hd : (s'.cell y).dep_set = (s.cell y).dep_set ∨
      ((s.cell y).locked = false ∧ ∃ ts, (s.cell y).state = .Preparing ts))
    (hl : LocAt s y (s.pc y)) : LocAt s' y (s'.pc y) := by
  rw [F.pc y hy]
  have hst := F.state y hy
  have hlk := F.locked y hy
  have hfn := F.fin y hy
  have hab := F.ab y hy
  have hlv := F.live y hy
  have hrg := F.regs y hy
  have hrun : Running s y → Running s' y := by
    simp only [Running, Open]; rw [hst, hab, hlv, hfn]; exact id
  have hopen : Open s y → Open s' y := by simp only [Open]; rw [hst, hab]; exact id
  have hpost : PostAbort s y → PostAbort s' y := by simp only [PostAbort]; rw [hst, hab]; exact id
  have hdep : ((s.cell y).locked = true ∨ ¬∃ ts, (s.cell y).state = .Preparing ts) →
      (s'.cell y).dep_set = (s.cell y).dep_set := by
    intro h
    rcases hd with hd | ⟨hl0, ts, hts⟩
    · exact hd
    · rcases h with h | h
      · simp [h] at hl0
      · exact absurd ⟨ts, hts⟩ h
  have hnp : ∀ st, (s.cell y).state = st → (∀ ts, st ≠ .Preparing ts) →
      (s'.cell y).dep_set = (s.cell y).dep_set :=
    fun st h hne => hdep (.inr fun ⟨ts, h'⟩ => hne ts (h.symm.trans h'))
  have hend : Ended s y → Ended s' y := by
    rintro ⟨h1, h2⟩
    refine ⟨?_, by rw [hst]; exact h2⟩
    rcases h2 with ⟨ts, h2⟩ | h2 | h2
    all_goals (rw [hnp _ h2 (fun _ h => by cases h)]; exact h1)
  rcases hp : s.pc y with _ | _ | a | ⟨a, fd⟩ | ⟨c, e⟩ | _ | ⟨c, m, e⟩ | _ | _ | ⟨c, e⟩ | _ | _
  all_goals (rw [hp] at hl)
  · have := F.init y hy hp
    simpa [LocAt, this, hfn, hab] using hl
  all_goals (simp only [LocAt] at hl ⊢)
  · exact hrun hl
  · exact ⟨hrun hl.1, hl.2.1, F.nact_all a hl.2.2⟩
  · exact ⟨hrun hl.1, hl.2.1, F.nact_all a hl.2.2⟩
  · refine ⟨hrun hl.1, fun hph a hr => ?_, hl.2.2⟩
    rw [hrg] at hr
    exact (hl.2.1 hph a hr).imp (F.committed_ex a) (F.abort_now y)
  · exact hrun hl
  · obtain ⟨h1, h2, h3, h4, h5⟩ := hl
    refine ⟨hfn.trans h1, h2, fun b hb => ⟨F.began_all b (h3 b hb).1, (h3 b hb).2⟩,
      fun ha => by rw [hst, hab]; exact h4 ha, ?_⟩
    rcases m with _ | _ | ⟨t, pos, hh⟩ <;> cases e <;> simp only [DrainOk, WalkOk] at h5 ⊢
    · exact ⟨h5.1, fun h => hopen (h5.2 h)⟩
    · exact ⟨h5.1, hlk.trans h5.2.1, fun h => hopen (h5.2.2 h)⟩
    all_goals have hall : AllFlagged s t → AllFlagged s' t := F.allFlagged t (fun b hb => (h3 b hb).1)
    · obtain ⟨p0, p1, p2, p3, p4, p5, p6, p7, p8, p9, p10⟩ := h5
      exact ⟨p0, p1, p2, p3, p4, p5, p6, hlk.trans p7, (hdep (.inl p7)).trans p8, hopen p9,
        fun j b hj hb => F.flagged b (h3 b (List.mem_of_getElem? hb)).1 (p10 j b hj hb)⟩
    · obtain ⟨p0, p1, p2, p3, p4, p5, p6, p7⟩ := h5
      exact ⟨p0, p1, p2, p3, hlk.trans p4, (hdep (.inl p4)).trans p5, hopen p6, hall p7⟩
    · obtain ⟨p0, p1, p2, p3, p4, p5⟩ := h5
      exact ⟨p0, p1, p2, hlk.trans p3, (hdep (.inl p3)).trans p4,
        fun h => ⟨hpost (p5 h).1, hall (p5 h).2⟩⟩
    · obtain ⟨p1, p2, p3, p4, p5, p6⟩ := h5
      exact ⟨p1, p2, p3, (hnp _ p5.1 (fun _ h => by cases h)).trans p4, hpost p5, hall p6⟩
    · obtain ⟨p1, p2, p3, p4, p5, p6, p7⟩ := h5
      refine ⟨p1, p2, p3, p4, p5, ?_, fun h => ⟨hpost (p7 h).1, hall (p7 h).2⟩⟩
      cases hc : c.aborted
      · obtain ⟨ts, hts⟩ := (h4 hc).1
        exact (hnp _ hts (fun _ h => by cases h)).trans p6
      · exact (hnp _ (p7 hc).1.1 (fun _ h => by cases h)).trans p6
  · exact ⟨hfn.trans hl.1, hpost hl.2.1, (hnp _ hl.2.1.1 (fun _ h => by cases h)).trans hl.2.2⟩
  · exact hend hl
  · exact ⟨hend hl.1, hl.2.1, fun h => hlv.trans (hl.2.2.1 h),
      fun h => hst.trans (hl.2.2.2.1 h), fun ts h => hst.trans (hl.2.2.2.2 ts h)⟩

end Frame

/-! ## Simp lemmas for the memory -/

@[simp] theorem setPc_cell (s : Sys) (x : U64) (p : Pc) : (s.setPc x p).cell = s.cell := rfl
@[simp] theorem setPc_live (s : Sys) (x : U64) (p : Pc) : (s.setPc x p).live = s.live := rfl
@[simp] theorem setPc_fin (s : Sys) (x : U64) (p : Pc) : (s.setPc x p).fin = s.fin := rfl
@[simp] theorem setPc_pc (s : Sys) (x : U64) (p : Pc) :
    (s.setPc x p).pc = Function.update s.pc x p := rfl
@[simp] theorem setPc_regs (s : Sys) (x : U64) (p : Pc) : (s.setPc x p).regs = s.regs := rfl
@[simp] theorem setPc_ab (s : Sys) (x : U64) (p : Pc) :
    (s.setPc x p).everAborted = s.everAborted := rfl
@[simp] theorem setPc_proc (s : Sys) (x : U64) (p : Pc) :
    (s.setPc x p).proceeded = s.proceeded := rfl
@[simp] theorem setPc_log (s : Sys) (x : U64) (p : Pc) : (s.setPc x p).log = s.log := rfl
@[simp] theorem modCell_cell (s : Sys) (x : U64) (f : Cell → Cell) :
    (s.modCell x f).cell = Function.update s.cell x (f (s.cell x)) := rfl
@[simp] theorem modCell_live (s : Sys) (x : U64) (f : Cell → Cell) :
    (s.modCell x f).live = s.live := rfl
@[simp] theorem modCell_fin (s : Sys) (x : U64) (f : Cell → Cell) : (s.modCell x f).fin = s.fin := rfl
@[simp] theorem modCell_pc (s : Sys) (x : U64) (f : Cell → Cell) : (s.modCell x f).pc = s.pc := rfl
@[simp] theorem modCell_regs (s : Sys) (x : U64) (f : Cell → Cell) :
    (s.modCell x f).regs = s.regs := rfl
@[simp] theorem modCell_ab (s : Sys) (x : U64) (f : Cell → Cell) :
    (s.modCell x f).everAborted = s.everAborted := rfl
@[simp] theorem modCell_proc (s : Sys) (x : U64) (f : Cell → Cell) :
    (s.modCell x f).proceeded = s.proceeded := rfl
@[simp] theorem modCell_log (s : Sys) (x : U64) (f : Cell → Cell) : (s.modCell x f).log = s.log := rfl

/-! ## The invariant holds at the start and after a step -/

theorem inv_init (ids : List U64) : Inv ids Sys.init where
  loc x := by simp [Sys.init, LocAt]
  inIds x h := by simp [Sys.init] at h
  nodup a := by simp [Sys.init, Cell.empty]
  dep a b hb := by simp [Sys.init, Cell.empty] at hb
  aborted x h := by simp [Sys.init] at h
  fin x st h := by simp [Sys.init] at h
  regs b a h := by simp [Sys.init] at h
  proceeded b a h := by simp [Sys.init] at h
  counter b h := by simp [Sys.init] at h

/-- A step of `x`. It can also add `x` to the set of a preparing transaction,
and change the counters. -/
theorem inv_gen {ids : List U64} {s s' : Sys} {x : U64} (h : Inv ids s) (F : Frame s s' x)
    (hxids : s'.pc x ≠ .init → x ∈ ids)
    (hloc : LocAt s' x (s'.pc x))
    (hdy : ∀ y, y ≠ x → (s'.cell y).dep_set = (s.cell y).dep_set ∨
      ((s.cell y).locked = false ∧ ∃ ts, (s.cell y).state = .Preparing ts))
    (hnodup : ∀ a, (s'.cell a).dep_set.Nodup)
    (hdep : ∀ a b, b ∈ (s'.cell a).dep_set → b ∈ (s.cell a).dep_set ∨ (s'.pc b ≠ .init ∧ b ≠ a))
    (hregsP : ∀ a b, pending s a b → s.regs b a = true →
      pending s' a b ∨ (∃ ts, (s'.cell a).state = .Committed ts) ∨ Flagged s' b)
    (hcounter : ∀ b, s'.live b = true →
      (s'.cell b).counter.val = ids.dedup.countP (fun a => decide (pending s' a b)))
    (hregsx : ∀ a, s'.regs x a = true → s.regs x a = true ∨
      ((pending s' a x ∨ Flagged s' x) ∧ s'.pc x ≠ .init))
    (hprocx : ∀ a, s'.proceeded x a = true →
      s.proceeded x a = true ∨ ∃ ts, (s'.cell a).state = .Committed ts)
    (habx : s'.everAborted x = true →
      (s'.cell x).state = .Aborted ∨ (s'.cell x).state = .Terminated)
    (hfinx : ∀ st, s'.fin x = some st → (s'.cell x).state = st ∧ ∃ ts, st = .Committed ts) :
    Inv ids s' where
  loc y := by
    by_cases hy : y = x
    · subst hy; exact hloc
    · exact F.loc y hy (hdy y hy) (h.loc y)
  inIds y hy := by
    by_cases hyx : y = x
    · subst hyx; exact hxids hy
    · rw [F.pc y hyx] at hy; exact h.inIds y hy
  nodup := hnodup
  dep a b hb := by
    rcases hdep a b hb with hb | hb
    · exact ⟨F.began_all b (h.dep a b hb).1, (h.dep a b hb).2⟩
    · exact hb
  aborted y hy := by
    by_cases hyx : y = x
    · subst hyx; exact habx hy
    · rw [F.ab y hyx] at hy; rw [F.state y hyx]; exact h.aborted y hy
  fin y st hy := by
    by_cases hyx : y = x
    · subst hyx; exact hfinx st hy
    · rw [F.fin y hyx] at hy; rw [F.state y hyx]; exact h.fin y st hy
  regs b a hr := by
    have old : s.regs b a = true → s'.pc b ≠ .init ∧
        (pending s' a b ∨ (∃ ts, (s'.cell a).state = .Committed ts) ∨ Flagged s' b) := by
      intro hr
      obtain ⟨h1, h2⟩ := h.regs b a hr
      refine ⟨F.began_all b h1, ?_⟩
      rcases h2 with h2 | h2 | h2
      · exact hregsP a b h2 hr
      · exact .inr (.inl (F.committed_ex a h2))
      · exact .inr (.inr (F.flagged b h1 h2))
    by_cases hbx : b = x
    · subst hbx
      rcases hregsx a hr with hr | hr
      · exact old hr
      · exact ⟨hr.2, hr.1.elim .inl (fun h => .inr (.inr h))⟩
    · rw [F.regs b hbx] at hr; exact old hr
  proceeded b a hp := by
    by_cases hbx : b = x
    · subst hbx
      rcases hprocx a hp with hp | hp
      · exact F.committed_ex a (h.proceeded b a hp)
      · exact hp
    · rw [F.proc b hbx] at hp; exact F.committed_ex a (h.proceeded b a hp)
  counter := hcounter

/-- A step of `x` that keeps the set `pending` and the counters. -/
theorem inv_simple {ids : List U64} {s s' : Sys} {x : U64} (h : Inv ids s) (F : Frame s s' x)
    (hxids : s'.pc x ≠ .init → x ∈ ids)
    (hloc : LocAt s' x (s'.pc x))
    (hdy : ∀ y, y ≠ x → (s'.cell y).dep_set = (s.cell y).dep_set)
    (hdx : (s'.cell x).dep_set = (s.cell x).dep_set ∨ (s'.cell x).dep_set = [])
    (hpend : ∀ a b, pending s' a b ↔ pending s a b)
    (hcnt : ∀ b, (s'.cell b).counter = (s.cell b).counter)
    (hlivex : s'.live x = true → s.live x = true ∨
      ((s'.cell x).counter.val = 0 ∧ ∀ a, ¬ pending s' a x))
    (hregsx : ∀ a, s'.regs x a = true → s.regs x a = true ∨
      ((pending s' a x ∨ Flagged s' x) ∧ s'.pc x ≠ .init))
    (hprocx : ∀ a, s'.proceeded x a = true →
      s.proceeded x a = true ∨ ∃ ts, (s'.cell a).state = .Committed ts)
    (habx : s'.everAborted x = true →
      (s'.cell x).state = .Aborted ∨ (s'.cell x).state = .Terminated)
    (hfinx : ∀ st, s'.fin x = some st → (s'.cell x).state = st ∧ ∃ ts, st = .Committed ts) :
    Inv ids s' := by
  apply inv_gen h F hxids hloc (fun y hy => .inl (hdy y hy)) _ _ _ _ hregsx hprocx habx hfinx
  · intro a
    by_cases ha : a = x
    · subst ha
      rcases hdx with e | e <;> rw [e]
      · exact h.nodup a
      · exact List.nodup_nil
    · rw [hdy a ha]; exact h.nodup a
  · intro a b hb
    left
    by_cases ha : a = x
    · subst ha
      rcases hdx with e | e <;> rw [e] at hb
      · exact hb
      · simp at hb
    · rwa [hdy a ha] at hb
  · intro a b hp _; exact .inl ((hpend a b).2 hp)
  · intro b hb
    have hb' : s.live b = true ∨ ((s'.cell b).counter.val = 0 ∧ ∀ a, ¬ pending s' a b) := by
      by_cases hbx : b = x
      · subst hbx; exact hlivex hb
      · rw [F.live b hbx] at hb; exact .inl hb
    rcases hb' with hb' | ⟨h0, hn⟩
    · rw [hcnt b, h.counter b hb']
      congr 1
      funext a
      exact decide_eq_decide.mpr (hpend a b).symm
    · rw [h0]; symm; exact List.countP_eq_zero.mpr (fun a _ => by simpa using hn a)

theorem wadd1 (c : U64) (h : c.val + 1 ≤ U64.max) :
    (UScalar.wrapping_add c 1#u64).val = c.val + 1 := by
  rw [UScalar.wrapping_add_val_eq, UScalar.size_def]
  rw [U64.max_def] at h
  have : U64.numBits = UScalarTy.U64.numBits := by simp [U64.numBits, UScalarTy.numBits]
  rw [this] at h
  have hp : 1 ≤ 2 ^ UScalarTy.U64.numBits := Nat.one_le_two_pow
  have h1 : (1#u64).val = 1 := by simp
  rw [h1]
  exact Nat.mod_eq_of_lt (by omega)

theorem wsub1 (c : U64) (h : c.val ≠ 0) :
    (UScalar.wrapping_sub c 1#u64).val = c.val - 1 := by
  rw [UScalar.wrapping_sub_val_eq, UScalar.size_def]
  have hb := c.hBounds
  have h1 : (1#u64).val = 1 := by simp
  rw [h1]
  have hp : 1 ≤ 2 ^ UScalarTy.U64.numBits := Nat.one_le_two_pow
  have : c.val + (2 ^ UScalarTy.U64.numBits - 1) = (c.val - 1) + 2 ^ UScalarTy.U64.numBits := by
    omega
  rw [this, Nat.add_mod_right, Nat.mod_eq_of_lt (by omega)]

theorem pending_eq {s s' : Sys} (hd : ∀ a, (s'.cell a).dep_set = (s.cell a).dep_set)
    (hp : ∀ a, pendTaken (s'.pc a) = pendTaken (s.pc a)) : ∀ a b, pending s' a b ↔ pending s a b := by
  intro a b; simp only [pending, hd a, hp a]

theorem pt_update (s : Sys) (x : U64) (p : Pc) (hp : pendTaken p = pendTaken (s.pc x)) :
    ∀ a, pendTaken (Function.update s.pc x p a) = pendTaken (s.pc a) := by
  intro a
  by_cases hax : a = x
  · subst hax; simpa using hp
  · simp [hax]

theorem inv_begin {ids : List U64} {s : Sys} {x : U64} (h : Inv ids s) (hx : x ∈ ids)
    (hi : s.pc x = .init) : Inv ids (beginTx s x) := by
  have hl := h.loc x; rw [hi] at hl; simp only [LocAt] at hl
  obtain ⟨hc, hf, ha⟩ := hl
  have F : Frame s (beginTx s x) x := by
    constructor <;> intros <;> simp_all [beginTx]
  have hpt := pt_update s x .idle (by simp [hi, pendTaken])
  have hpe : ∀ a b, pending (beginTx s x) a b ↔ pending s a b :=
    pending_eq (fun _ => rfl) hpt
  apply inv_simple h F
  · intro _; exact hx
  · simp [beginTx, LocAt, Running, Open, hc, Cell.empty, hf, ha]
  · intro y _; rfl
  · exact .inl rfl
  · exact hpe
  · intro b; rfl
  · intro _; right
    refine ⟨by simp [beginTx, hc, Cell.empty], fun a hp => ?_⟩
    exact (pending_began h ((hpe a x).1 hp)).2.1 hi
  · intro a hr; exact .inl hr
  · intro a hp; exact .inl hp
  · intro hab; simp [beginTx, ha] at hab
  · intro st hst; simp [beginTx, hf] at hst

theorem inv_prepare {ids : List U64} {s : Sys} {x ts : U64} (h : Inv ids s) (hi : s.pc x = .idle)
    (ha : (s.cell x).state = .Active) : Inv ids (storeState s x (.Preparing ts)) := by
  have hl := h.loc x; rw [hi] at hl; simp only [LocAt, Running, Open] at hl
  have F : Frame s (storeState s x (.Preparing ts)) x := by
    constructor <;> intros <;> simp_all [storeState, Function.update_apply] <;> split_ifs <;> simp_all
  have hd : ∀ a, ((storeState s x (.Preparing ts)).cell a).dep_set = (s.cell a).dep_set := by
    intro a; by_cases hax : a = x
    · subst hax; simp [storeState]
    · simp [storeState, hax]
  apply inv_simple h F
  · intro _; exact h.inIds x (by simp [hi])
  · simp [storeState, hi, LocAt, Running, Open, hl]
  · intro y _; exact hd y
  · exact .inl (hd x)
  · exact pending_eq hd (fun _ => rfl)
  · intro b; by_cases hbx : b = x
    · subst hbx; simp [storeState]
    · simp [storeState, hbx]
  · intro hl; exact .inl hl
  · intro a hr; exact .inl hr
  · intro a hp; exact .inl hp
  · intro hab; simp [storeState, hl] at hab
  · intro st hst; simp [storeState, hl] at hst

/-- A step of `x` that only moves `x` to the place `p`. -/
theorem inv_move {ids : List U64} {s : Sys} {x : U64} (h : Inv ids s) (p : Pc)
    (hx : s.pc x ≠ .init) (hp : p ≠ .init) (hpt : pendTaken p = pendTaken (s.pc x))
    (hloc : LocAt (s.setPc x p) x p) : Inv ids (s.setPc x p) := by
  have F : Frame s (s.setPc x p) x := by
    constructor <;> intros <;> simp_all
  apply inv_simple h F
  · intro _; exact h.inIds x hx
  · simpa using hloc
  · intro y _; rfl
  · exact .inl rfl
  · exact pending_eq (fun _ => rfl) (pt_update s x p hpt)
  · intro b; rfl
  · intro hl; exact .inl hl
  · intro a hr; exact .inl hr
  · intro a hp; exact .inl hp
  · intro hab; exact h.aborted x hab
  · intro st hst; exact h.fin x st hst

theorem inv_log {ids : List U64} {s : Sys} (h : Inv ids s) (l : List Ev) :
    Inv ids { s with log := l } :=
  ⟨h.loc, h.inIds, h.nodup, h.dep, h.aborted, h.fin, h.regs, h.proceeded, h.counter⟩

/-- An unlocked preparing transaction did not take dependents. -/
theorem pt_preparing {ids : List U64} {s : Sys} (h : Inv ids s) {a ts : U64}
    (hst : (s.cell a).state = .Preparing ts) (hlk : (s.cell a).locked = false) :
    pendTaken (s.pc a) = [] := by
  have hl := h.loc a
  rcases hp : s.pc a with _ | _ | _ | _ | _ | _ | ⟨c, m, e⟩ | _ | _ | _ | _ | _
  all_goals try (simp [pendTaken]; done)
  rw [hp] at hl
  obtain ⟨-, -, -, h4, h5⟩ := hl
  have hnc : ¬ ∃ ts, (s.cell a).state = .Committed ts := by simp [hst]
  have hc : c.aborted = true := by
    cases hc : c.aborted
    · exact absurd (h4 hc).1 hnc
    · rfl
  rcases m with _ | _ | ⟨t, pos, hh⟩ <;> cases e <;>
    simp only [DrainOk, WalkOk, PostAbort, hst, hlk, hc] at h5 <;> simp [pendTaken] <;> simp_all

theorem inv_register_new {ids : List U64} {s : Sys} {x a : U64} {found : Bool} (h : Inv ids s)
    (hpc : s.pc x = .lookup a found) (hlk : (s.cell a).locked = false) (hxa : x ≠ a)
    (tsa : U64) (hsta : (s.cell a).state = .Preparing tsa) (hin : x ∉ (s.cell a).dep_set) :
    Inv ids ((noteDep ((s.modCell a fun c => { c with dep_set := c.dep_set ++ [x] }).modCell x
      fun c => { c with counter := UScalar.wrapping_add c.counter 1#u64 }) x a .Register).setPc
      x .idle) := by
  set s' := (noteDep ((s.modCell a fun c => { c with dep_set := c.dep_set ++ [x] }).modCell x
      fun c => { c with counter := UScalar.wrapping_add c.counter 1#u64 }) x a .Register).setPc
      x .idle with hs'
  have hl := h.loc x; rw [hpc] at hl; simp only [LocAt, Running, Open] at hl
  have hx : s.pc x ≠ .init := by simp [hpc]
  have hax : a ≠ x := fun e => hxa e.symm
  have hcell : ∀ y, s'.cell y = if y = x then
      { s.cell x with counter := UScalar.wrapping_add (s.cell x).counter 1#u64 } else
      if y = a then { s.cell a with dep_set := (s.cell a).dep_set ++ [x] } else s.cell y := by
    intro y
    by_cases hyx : y = x
    · subst hyx; simp [hs', noteDep, Sys.modCell, hxa]
    · by_cases hya : y = a
      · subst hya; simp [hs', noteDep, Sys.modCell, hyx]
      · simp [hs', noteDep, Sys.modCell, hyx, hya]
  have hdS : ∀ y, (s'.cell y).dep_set =
      if y = a then (s.cell a).dep_set ++ [x] else (s.cell y).dep_set := by
    intro y; rw [hcell y]
    by_cases hyx : y = x
    · subst hyx; simp [hxa]
    · by_cases hya : y = a
      · subst hya; simp [hyx]
      · simp [hyx, hya]
  have hstS : ∀ y, (s'.cell y).state = (s.cell y).state ∧ (s'.cell y).locked = (s.cell y).locked ∧
      (s'.cell y).abort_now = (s.cell y).abort_now := by
    intro y; rw [hcell y]; split_ifs <;> simp_all
  have hcS : ∀ y, y ≠ x → (s'.cell y).counter = (s.cell y).counter := by
    intro y hy; rw [hcell y]; split_ifs <;> simp_all
  have hcX : (s'.cell x).counter = UScalar.wrapping_add (s.cell x).counter 1#u64 := by
    rw [hcell x]; simp
  have hpcS : s'.pc = Function.update s.pc x .idle := by simp [hs', noteDep]
  have hpt : ∀ y, pendTaken (s'.pc y) = pendTaken (s.pc y) := by
    rw [hpcS]; exact pt_update s x .idle (by simp [hpc, pendTaken])
  have hliveS : s'.live = s.live := by simp [hs', noteDep]
  have hfinS : s'.fin = s.fin := by simp [hs', noteDep]
  have habS : s'.everAborted = s.everAborted := by simp [hs', noteDep]
  have hprS : s'.proceeded = s.proceeded := by simp [hs', noteDep]
  have hrS : s'.regs = Function.update s.regs x (Function.update (s.regs x) a true) := by
    simp [hs', noteDep]
  have hpend : ∀ y b, pending s' y b ↔ pending s y b ∨ (y = a ∧ b = x) := by
    intro y b; simp only [pending, hpt y, hdS y]
    by_cases hya : y = a
    · subst hya; simp; tauto
    · simp [hya]
  have hpa : pendTaken (s.pc a) = [] := pt_preparing h hsta hlk
  have hapc : s.pc a ≠ .init := by
    intro hi; have := h.loc a; rw [hi] at this; simp [LocAt] at this
    rw [this.1] at hsta; simp [Cell.empty] at hsta
  have F : Frame s s' x := by
    constructor
    · intro y hy; rw [hpcS]; simp [hy]
    · intro y _; exact (hstS y).1
    · intro y _; exact (hstS y).2.1
    · intro y _; rw [hfinS]
    · intro y _; rw [habS]
    · intro y hy; rw [hrS]; simp [hy]
    · intro y _; rw [hprS]
    · intro y _; rw [hliveS]
    · intro y hy hi
      have hya : y ≠ a := fun e => hapc (e ▸ hi)
      rw [hcell y]; simp [hy, hya]
    · intro _; rw [hpcS]; simp
    · intro ts hts; rw [(hstS x).1]; exact hts
    · intro y hy; rw [(hstS y).2.2]; exact hy
    · intro _ hd; rw [hliveS]; exact hd
    · intro hn; rw [(hstS x).1]; exact hn
  apply inv_gen h F
  · intro _; exact h.inIds x hx
  · rw [hpcS]; simp only [Function.update_self, LocAt, Running, Open]
    rw [(hstS x).1, habS, hliveS, hfinS]; exact hl.1
  · intro y hy
    by_cases hya : y = a
    · subst hya; exact .inr ⟨hlk, tsa, hsta⟩
    · left; rw [hdS y]; simp [hya]
  · intro y; rw [hdS y]
    split_ifs with hya
    · subst hya; rw [List.nodup_append]; simp only [h.nodup y, List.nodup_singleton, true_and,
        List.mem_singleton]
      rintro b hb c rfl rfl; exact hin hb
    · exact h.nodup y
  · intro y b hb; rw [hdS y] at hb
    split_ifs at hb with hya
    · subst hya; simp at hb
      rcases hb with hb | rfl
      · exact .inl hb
      · right; exact ⟨by rw [hpcS]; simp, hxa⟩
    · exact .inl hb
  · intro y b hp _; exact .inl ((hpend y b).2 (.inl hp))
  · intro b hb; rw [hliveS] at hb
    by_cases hbx : b = x
    · subst hbx
      have hq : ∀ y, y ≠ a → decide (pending s' y b) = decide (pending s y b) := by
        intro y hy; simp [hpend y b, hy]
      have hp1 : decide (pending s' a b) = true := by simp [hpend]
      have hq1 : decide (pending s a b) = false := by
        simp [pending, hin, hpa]
      have ha : a ∈ ids.dedup := List.mem_dedup.mpr (h.inIds a hapc)
      have hc := countP_change ids.dedup (List.nodup_dedup ids) a ha _ _ hq hp1 hq1
      have hle := countP_le_max ids.dedup (List.nodup_dedup ids) b
        (fun y => decide (pending s' y b)) (by
          simp only [decide_eq_false_iff_not, hpend b b]
          rintro (hp | ⟨rfl, -⟩)
          · exact not_pending_self h b hp
          · exact hxa rfl)
      rw [hcX, wadd1 _ (by rw [h.counter b hb]; omega), h.counter b hb, hc]
    · rw [hcS b hbx, h.counter b hb]
      congr 1; funext y; simp [hpend y b, hbx]
  · intro y hr; rw [hrS] at hr
    by_cases hya : y = a
    · subst hya; right; exact ⟨.inl ((hpend y x).2 (.inr ⟨rfl, rfl⟩)), by rw [hpcS]; simp⟩
    · left; simpa [hya] using hr
  · intro y hp; left; rwa [hprS] at hp
  · intro hab; rw [habS] at hab; simp [hl] at hab
  · intro st hst; rw [hfinS] at hst; simp [hl] at hst

theorem inv_register {ids : List U64} {s s1 : Sys} {x a : U64} {found : Bool}
    {act : mvcc_txn.DepAction} (h : Inv ids s) (hpc : s.pc x = .lookup a found)
    (hlk : found = true → (s.cell a).locked = false)
    (hrd : mvcc_txn.register_dependency x a (depState s a found) = ok act)
    (hap : applyDep s x a found act = .go s1) : Inv ids ((noteDep s1 x a act).setPc x .idle) := by
  have hl := h.loc x; rw [hpc] at hl; simp only [LocAt, Running, Open] at hl
  have hx : s.pc x ≠ .init := by simp [hpc]
  have hpt : pendTaken Pc.idle = pendTaken (s.pc x) := by simp [hpc, pendTaken]
  cases act with
  | Impossible v => simp [applyDep] at hap
  | Resolved =>
    simp only [applyDep, Out.go.injEq] at hap; subst hap
    exact inv_move h .idle hx (by simp) hpt (by simp [noteDep, LocAt, Running, Open, hl])
  | CascadeAbort =>
    simp only [applyDep, Out.go.injEq] at hap; subst hap
    have F : Frame s ((noteDep (s.modCell x fun c => { c with abort_now := true }) x a
        .CascadeAbort).setPc x .idle) x := by
      constructor <;> intros <;> simp_all [noteDep, Function.update_apply] <;> split_ifs <;> simp_all
    have hd : ∀ y, (((noteDep (s.modCell x fun c => { c with abort_now := true }) x a
        .CascadeAbort).setPc x .idle).cell y).dep_set = (s.cell y).dep_set := by
      intro y; by_cases hy : y = x
      · subst hy; simp [noteDep]
      · simp [noteDep, hy]
    apply inv_simple h F
    · intro _; exact h.inIds x hx
    · simp [noteDep, LocAt, Running, Open, hl]
    · intro y _; exact hd y
    · exact .inl (hd x)
    · exact pending_eq hd (fun b => by simpa [noteDep] using pt_update s x .idle hpt b)
    · intro b; by_cases hb : b = x
      · subst hb; simp [noteDep]
      · simp [noteDep, hb]
    · intro hl'; exact .inl (by simpa [noteDep] using hl')
    · intro a' hr
      by_cases ha' : a' = a
      · subst ha'; right; exact ⟨.inr (.inl (by simp [noteDep])), by simp [noteDep]⟩
      · left; simpa [noteDep, ha'] using hr
    · intro a' hp; left; simpa [noteDep] using hp
    · intro hab; simp [noteDep, hl] at hab
    · intro st hst; simp [noteDep, hl] at hst
  | Register =>
    have hreg : x ≠ a ∧ found = true ∧ ∃ ts, (s.cell a).state = .Preparing ts := by
      by_cases hxa : x = a
      · simp [mvcc_txn.register_dependency, hxa] at hrd
      · cases found
        · simp [mvcc_txn.register_dependency, depState, hxa] at hrd
        · cases hst : (s.cell a).state <;>
            simp_all [mvcc_txn.register_dependency, depState]
    obtain ⟨hxa, rfl, tsa, hsta⟩ := hreg
    by_cases hin : x ∈ (s.cell a).dep_set
    · simp only [applyDep, hin, if_true, Bool.not_true, Bool.false_eq_true, if_false,
        Out.go.injEq] at hap; subst hap
      have F : Frame s ((noteDep s x a .Register).setPc x .idle) x := by
        constructor <;> intros <;> simp_all [noteDep, Function.update_apply]
      apply inv_simple h F
      · intro _; exact h.inIds x hx
      · simp [noteDep, LocAt, Running, Open, hl]
      · intro y _; rfl
      · exact .inl rfl
      · exact pending_eq (fun _ => rfl) (fun b => by simpa [noteDep] using pt_update s x .idle hpt b)
      · intro b; rfl
      · intro hl'; exact .inl (by simpa [noteDep] using hl')
      · intro a' hr
        by_cases ha' : a' = a
        · subst ha'; right; exact ⟨.inl (.inl (by simpa [noteDep] using hin)), by simp [noteDep]⟩
        · left; simpa [noteDep, ha'] using hr
      · intro a' hp; left; simpa [noteDep] using hp
      · intro hab; simp [noteDep, hl] at hab
      · intro st hst; simp [noteDep, hl] at hst
    · simp only [applyDep, hin, if_false, Bool.not_true, Bool.false_eq_true, Out.go.injEq] at hap
      subst hap
      exact inv_register_new h hpc (hlk rfl) hxa tsa hsta hin

theorem wait_cases {s : Sys} {x : U64} {c c' : mvcc_txn.WaitCore} {e : mvcc_txn.WaitEffect}
    {r : mvcc_txn.WaitStep} (hs : mvcc_txn.WaitCore.step c (waitInput s x e) = ok (r, c')) :
    (∃ e', r = .Emit e' ∧ WaitPh c' e' ∧
      (c'.phase = .LoadAbortNowAgain → (s.cell x).counter.val = 0)) ∨
    (r = .Done .Proceed ∧ c.phase = .LoadAbortNowAgain ∧ (s.cell x).abort_now = false) ∨
    r = .Done .Abort ∨ r = .Done .Yield := by
  rcases c with ⟨ph⟩
  cases ph <;> cases e <;>
    simp [mvcc_txn.WaitCore.step, waitInput, mvcc_txn.WaitCore.finish] at hs ⊢ <;>
    split_ifs at hs <;> (try simp only [ok.injEq, Prod.mk.injEq] at hs) <;>
    (try obtain ⟨rfl, rfl⟩ := hs) <;> simp_all [WaitPh]

theorem inv_wait {ids : List U64} {s : Sys} {x : U64} {c c' : mvcc_txn.WaitCore}
    {e : mvcc_txn.WaitEffect} {r : mvcc_txn.WaitStep} (h : Inv ids s)
    (hpc : s.pc x = .wait c e) (hs : mvcc_txn.WaitCore.step c (waitInput s x e) = ok (r, c')) :
    Inv ids (afterWait s x c' r) := by
  have hl := h.loc x; rw [hpc] at hl; simp only [LocAt] at hl
  obtain ⟨hrun, hwo, -⟩ := hl
  have hrun' := hrun; simp only [Running, Open] at hrun'
  have hx : s.pc x ≠ .init := by simp [hpc]
  rcases wait_cases hs with ⟨e', rfl, hwp, hc0⟩ | ⟨rfl, hph, hab0⟩ | rfl | rfl
  · apply inv_move h _ hx (by simp) (by simp [hpc, pendTaken])
    simp only [LocAt]
    refine ⟨by simpa [Running, Open] using hrun, fun hph a hr => ?_, hwp⟩
    simp only [setPc_regs, setPc_cell] at hr ⊢
    obtain ⟨_, hrr⟩ := h.regs x a hr
    rcases hrr with hp | hc | hf
    · exfalso
      have hc0 := hc0 hph
      rw [h.counter x hrun'.2.1] at hc0
      have ha : a ∈ ids.dedup := List.mem_dedup.mpr (h.inIds a (pending_began h hp).1)
      have : 0 < ids.dedup.countP (fun a' => decide (pending s a' x)) :=
        List.countP_pos_iff.mpr ⟨a, ha, by simpa using hp⟩
      omega
    · exact .inl hc
    · rcases hf with hf | hf
      · exact .inr hf
      · rw [hrun'.2.1] at hf; cases hf
  · have F : Frame s (afterWait s x c' (.Done .Proceed)) x := by
      constructor <;> intros <;> simp_all [afterWait, Function.update_apply]
    apply inv_simple h F
    · intro _; exact h.inIds x hx
    · simp [afterWait, LocAt, Running, Open, hrun']
    · intro y _; rfl
    · exact .inl rfl
    · exact pending_eq (fun _ => rfl)
        (fun b => by simpa [afterWait] using pt_update s x .ready (by simp [hpc, pendTaken]) b)
    · intro b; rfl
    · intro hl; exact .inl hl
    · intro a hr; exact .inl hr
    · intro a hp
      simp [afterWait] at hp
      rcases hp with hp | hp
      · exact .inl hp
      · right
        rcases hwo hph a hp with hc | hc
        · exact hc
        · rw [hab0] at hc; cases hc
    · intro hab; simp [afterWait, hrun'] at hab
    · intro st hst; simp [afterWait, hrun'] at hst
  · exact inv_log (inv_move h .idle hx (by simp) (by simp [hpc, pendTaken])
      (by simpa [LocAt, Running, Open] using hrun)) _
  · exact inv_log (inv_move h .idle hx (by simp) (by simp [hpc, pendTaken])
      (by simpa [LocAt, Running, Open] using hrun)) _

theorem inv_commit {ids : List U64} {s : Sys} {x ts : U64} {c0 c : mvcc_txn.DrainCore}
    {r : mvcc_txn.DrainStep} (h : Inv ids s) (hpc : s.pc x = .ready)
    (h0 : mvcc_txn.DrainCore.commit = ok c0)
    (h1 : mvcc_txn.DrainCore.step c0 .Start = ok (r, c)) :
    Inv ids ((storeState s x (.Committed ts)).setPc x (drainNext c .start r)) := by
  simp [mvcc_txn.DrainCore.commit] at h0; subst h0
  have hthis : r = .Emit .LockDepSet ∧ c.phase = .LockDepSet ∧ c.aborted = false := by
    simp [mvcc_txn.DrainCore.step, mvcc_txn.DrainCore.emit_lock] at h1
    obtain ⟨rfl, rfl⟩ := h1; simp
  obtain ⟨rfl, hph, hab⟩ := hthis
  show Inv ids ((storeState s x (.Committed ts)).setPc x (.drain c .start .LockDepSet))
  have hl := h.loc x; rw [hpc] at hl; simp only [LocAt, Running, Open] at hl
  have hx : s.pc x ≠ .init := by simp [hpc]
  have F : Frame s ((storeState s x (.Committed ts)).setPc x (.drain c .start .LockDepSet)) x := by
    constructor <;> intros <;> simp_all [storeState, Function.update_apply] <;> split_ifs <;> simp_all
  have hd : ∀ a, (((storeState s x (.Committed ts)).setPc x (.drain c .start .LockDepSet)).cell
      a).dep_set = (s.cell a).dep_set := by
    intro a; by_cases hax : a = x
    · subst hax; simp [storeState]
    · simp [storeState, hax]
  apply inv_simple h F
  · intro _; exact h.inIds x hx
  · simp [storeState, LocAt, DrainOk, memT, hl, hph, hab]
  · intro y _; exact hd y
  · exact .inl (hd x)
  · exact pending_eq hd (fun b => by
      simpa [storeState] using pt_update s x _ (by simp [hpc, pendTaken]) b)
  · intro b; by_cases hb : b = x
    · subst hb; simp [storeState]
    · simp [storeState, hb]
  · intro hl'; exact .inl (by simpa [storeState] using hl')
  · intro a hr; exact .inl hr
  · intro a hp; exact .inl hp
  · intro hab; simp [storeState, hl] at hab
  · intro st hst; simp [storeState, hl] at hst

theorem rollback_core {s : Sys} {x : U64} {c0 c : mvcc_txn.DrainCore} {r : mvcc_txn.DrainStep}
    (hrun : Running s x) (h0 : mvcc_txn.DrainCore.abort (s.cell x).state = ok c0)
    (h1 : mvcc_txn.DrainCore.step c0 .Start = ok (r, c)) :
    r = .Emit .LockDepSet ∧ c.phase = .LockDepSet ∧ c.aborted = true := by
  simp [mvcc_txn.DrainCore.abort] at h0; subst h0
  simp only [Running, Open] at hrun
  rcases hrun.1.1 with hst | ⟨ts, hst⟩ <;>
    simp [mvcc_txn.DrainCore.step, mvcc_txn.DrainCore.emit_lock, hst] at h1 <;>
    (obtain ⟨rfl, rfl⟩ := h1; simp)

theorem inv_rollback {ids : List U64} {s : Sys} {x : U64} {c0 c : mvcc_txn.DrainCore}
    {r : mvcc_txn.DrainStep} (h : Inv ids s) (hpc : s.pc x = .idle ∨ s.pc x = .ready)
    (h0 : mvcc_txn.DrainCore.abort (s.cell x).state = ok c0)
    (h1 : mvcc_txn.DrainCore.step c0 .Start = ok (r, c)) :
    Inv ids (s.setPc x (drainNext c .start r)) := by
  have hrun : Running s x := by
    rcases hpc with hpc | hpc <;> (have hl := h.loc x; rw [hpc] at hl; exact hl)
  have hx : s.pc x ≠ .init := by rcases hpc with hpc | hpc <;> simp [hpc]
  obtain ⟨rfl, hph, hab⟩ := rollback_core hrun h0 h1
  have hpt : pendTaken (Pc.drain c .start .LockDepSet) = pendTaken (s.pc x) := by
    rcases hpc with hpc | hpc <;> simp [hpc, pendTaken]
  apply inv_move h _ hx (by simp) hpt
  simp only [Running, Open] at hrun
  simp [LocAt, DrainOk, memT, Open, hph, hab, hrun]

theorem inv_terminate {ids : List U64} {s : Sys} {x : U64} (h : Inv ids s)
    (hpc : s.pc x = .terminate) : Inv ids ((storeState s x .Terminated).setPc x .finishing) := by
  have hl := h.loc x; rw [hpc] at hl; simp only [LocAt, PostAbort] at hl
  have hx : s.pc x ≠ .init := by simp [hpc]
  have F : Frame s ((storeState s x .Terminated).setPc x .finishing) x := by
    constructor <;> intros <;> simp_all [storeState, Function.update_apply] <;> split_ifs <;> simp_all
  have hd : ∀ a, (((storeState s x .Terminated).setPc x .finishing).cell a).dep_set =
      (s.cell a).dep_set := by
    intro a; by_cases hax : a = x
    · subst hax; simp [storeState]
    · simp [storeState, hax]
  apply inv_simple h F
  · intro _; exact h.inIds x hx
  · simp [LocAt, Ended, storeState, hl]
  · intro y _; exact hd y
  · exact .inl (hd x)
  · exact pending_eq hd (fun b => by
      simpa [storeState] using pt_update s x _ (by simp [hpc, pendTaken]) b)
  · intro b; by_cases hb : b = x
    · subst hb; simp [storeState]
    · simp [storeState, hb]
  · intro hl'; exact .inl (by simpa [storeState] using hl')
  · intro a hr; exact .inl hr
  · intro a hp; exact .inl hp
  · intro _; simp [storeState]
  · intro st hst; simp [storeState, hl] at hst

theorem inv_removeStart {ids : List U64} {s : Sys} {x : U64} {c0 c : mvcc_txn.RemoveCore}
    {r : mvcc_txn.RemoveStep} (h : Inv ids s) (hpc : s.pc x = .finishing)
    (h0 : mvcc_txn.RemoveCore.new = ok c0)
    (h1 : mvcc_txn.RemoveCore.step c0 .Start = ok (r, c)) :
    Inv ids (s.setPc x (removeNext c r)) := by
  simp [mvcc_txn.RemoveCore.new] at h0; subst h0
  simp [mvcc_txn.RemoveCore.step, mvcc_txn.RemoveCore.emit] at h1
  obtain ⟨rfl, rfl⟩ := h1
  have hl := h.loc x; rw [hpc] at hl; simp only [LocAt] at hl
  exact inv_move h _ (by simp [hpc]) (by simp [removeNext]) (by simp [removeNext, hpc, pendTaken])
    (by simp only [removeNext, LocAt]
        exact ⟨by simpa [Ended] using hl, rfl, by simp [remLive], by simp, by simp⟩)

theorem remove_core {c c' : mvcc_txn.RemoveCore} {inp : mvcc_txn.RemoveInput}
    {r : mvcc_txn.RemoveStep} (hs : mvcc_txn.RemoveCore.step c inp = ok (r, c'))
    (hr : ∀ v, r ≠ .Impossible v) :
    (c'.phase = .LoadHasWrites → inp = .State (.Committed c'.commit_ts)) ∧
    (∀ ts, r = .Emit (.InsertFinalized ts) → c.phase = .LoadHasWrites ∧ ts = c.commit_ts) ∧
    (∀ k, inp = .Taken k → k = 0#usize) := by
  rcases c with ⟨ph, f, hc, ts⟩
  cases ph <;> cases inp <;>
    simp [mvcc_txn.RemoveCore.step, mvcc_txn.RemoveCore.emit, mvcc_txn.RemoveCore.finish] at hs ⊢ <;>
    (repeat' split at hs) <;> (try simp only [ok.injEq, Prod.mk.injEq] at hs) <;>
    (try obtain ⟨rfl, rfl⟩ := hs) <;> (try exact absurd rfl (hr _)) <;> simp_all

theorem inv_drain_lock {ids : List U64} {s s1 : Sys} {x : U64} {c c' : mvcc_txn.DrainCore}
    {m m' : DrainMem} {l : List U64} {n : Usize} {inp : mvcc_txn.DrainInput}
    {r : mvcc_txn.DrainStep} {p : Pc} (h : Inv ids s) (hpc : s.pc x = .drain c m .LockDepSet)
    (heff : drainEffect s x c.aborted m l n .LockDepSet = .go (s1, inp, m'))
    (hstep : mvcc_txn.DrainCore.step c inp = ok (r, c')) (hnext : drainNext c' m' r = p) :
    Inv ids ((noteAbort s1 x .LockDepSet).setPc x p) := by
  have hl := h.loc x; rw [hpc] at hl; simp only [LocAt] at hl
  obtain ⟨hfin, hnd, ht, hcom, hok⟩ := hl
  rcases m with _ | _ | ⟨t, pos, hh⟩ <;> simp only [DrainOk, WalkOk] at hok
  obtain ⟨hph, hop⟩ := hok
  simp only [drainEffect] at heff
  split_ifs at heff with hlk
  simp only [Out.go.injEq, Prod.mk.injEq] at heff
  obtain ⟨rfl, rfl, rfl⟩ := heff
  rcases c with ⟨ph, ab, st, nn, ii⟩
  simp only at hph; subst hph
  simp [mvcc_txn.DrainCore.step] at hstep
  obtain ⟨rfl, rfl⟩ := hstep
  simp [drainNext] at hnext; subst hnext
  have hx : s.pc x ≠ .init := by simp [hpc]
  have F : Frame s ((noteAbort (s.modCell x fun c => { c with locked := true }) x .LockDepSet).setPc
      x (.drain { phase := .TakeDependents, aborted := ab, state := st, n := nn, i := ii } .locked
        .TakeDependents)) x := by
    constructor <;> intros <;> simp_all [noteAbort, Function.update_apply] <;> split_ifs <;> simp_all
  have hd : ∀ a, (((noteAbort (s.modCell x fun c => { c with locked := true }) x .LockDepSet).setPc
      x (.drain { phase := .TakeDependents, aborted := ab, state := st, n := nn, i := ii } .locked
        .TakeDependents)).cell a).dep_set = (s.cell a).dep_set := by
    intro a; by_cases hax : a = x
    · subst hax; simp [noteAbort]
    · simp [noteAbort, hax]
  apply inv_simple h F
  · intro _; exact h.inIds x hx
  · simp only [noteAbort, setPc_pc, Function.update_self, LocAt, DrainOk, Open, memT] at hop hcom ⊢
    simp_all
  · intro y _; exact hd y
  · exact .inl (hd x)
  · exact pending_eq hd (fun b => by
      simpa [noteAbort] using pt_update s x _ (by simp [hpc, pendTaken]) b)
  · intro b; by_cases hb : b = x
    · subst hb; simp [noteAbort]
    · simp [noteAbort, hb]
  · intro hl'; exact .inl (by simpa [noteAbort] using hl')
  · intro a hr; exact .inl (by simpa [noteAbort] using hr)
  · intro a hp; exact .inl (by simpa [noteAbort] using hp)
  · intro hab; simpa [noteAbort] using h.aborted x (by simpa [noteAbort] using hab)
  · intro st hst; simpa [noteAbort] using h.fin x st (by simpa [noteAbort] using hst)


theorem inv_drain_take {ids : List U64} {s s1 : Sys} {x : U64} {c c' : mvcc_txn.DrainCore}
    {m m' : DrainMem} {l : List U64} {n : Usize} {inp : mvcc_txn.DrainInput}
    {r : mvcc_txn.DrainStep} {p : Pc} (h : Inv ids s)
    (hpc : s.pc x = .drain c m .TakeDependents) (hperm : l.Perm (s.cell x).dep_set)
    (hn : n.val = l.length)
    (heff : drainEffect s x c.aborted m l n .TakeDependents = .go (s1, inp, m'))
    (hstep : mvcc_txn.DrainCore.step c inp = ok (r, c')) (hnext : drainNext c' m' r = p) :
    Inv ids ((noteAbort s1 x .TakeDependents).setPc x p) := by
  have hl := h.loc x; rw [hpc] at hl; simp only [LocAt] at hl
  obtain ⟨hfin, hnd, ht, hcom, hok⟩ := hl
  rcases m with _ | _ | ⟨t, pos, hh⟩ <;> simp only [DrainOk, WalkOk] at hok
  obtain ⟨hph, hlk, hop⟩ := hok
  simp only [drainEffect] at heff
  split_ifs at heff with hxl
  simp only [Out.go.injEq, Prod.mk.injEq] at heff
  obtain ⟨rfl, rfl, rfl⟩ := heff
  rcases c with ⟨ph, ab, st, nn, ii⟩
  simp only at hph; subst hph
  have hx : s.pc x ≠ .init := by simp [hpc]
  -- the next place is a drain of `l` at an effect whose pendTaken is `l`
  have hcore : ∃ e', p = .drain c' (.walk l 0 true) e' ∧ c'.aborted = ab ∧ c'.n = n ∧
      c'.i = 0#usize ∧
      ((e' = .SetAbortNow 0#usize ∧ c'.phase = .SetAbortNow ∧ ab = true ∧ 0 < n.val) ∨
       (e' = .StoreAborted ∧ c'.phase = .StoreAborted ∧ ab = true ∧ n.val = 0) ∨
       (e' = .UnlockDepSet ∧ c'.phase = .UnlockDepSet ∧ ab = false)) := by
    cases ab <;> simp [mvcc_txn.DrainCore.step, mvcc_txn.DrainCore.next_abort_now] at hstep
    · obtain ⟨rfl, rfl⟩ := hstep
      simp [drainNext] at hnext; subst hnext; simp
    · split_ifs at hstep with hlt <;> simp only [ok.injEq, Prod.mk.injEq] at hstep <;>
        obtain ⟨rfl, rfl⟩ := hstep <;>
        simp [drainNext] at hnext <;> subst hnext <;> simp <;> scalar_tac
  obtain ⟨e', rfl, hab, hcn, hci, hcases⟩ := hcore
  have hlnd : l.Nodup := hperm.nodup_iff.mpr (h.nodup x)
  set s' := (noteAbort (s.modCell x fun c => { c with dep_set := [] }) x .TakeDependents).setPc
      x (.drain c' (.walk l 0 true) e') with hs'
  have F : Frame s s' x := by
    constructor <;> intros <;> simp_all [noteAbort, Function.update_apply] <;> split_ifs <;> simp_all
  have hdy : ∀ y, y ≠ x → (s'.cell y).dep_set = (s.cell y).dep_set := by
    intro y hy; simp [hs', noteAbort, hy]
  have hdx : (s'.cell x).dep_set = [] := by simp [hs', noteAbort]
  have hcx : ∀ y, (s'.cell y).state = (s.cell y).state ∧ (s'.cell y).locked = (s.cell y).locked ∧
      (s'.cell y).counter = (s.cell y).counter := by
    intro y; by_cases hy : y = x
    · subst hy; simp [hs', noteAbort]
    · simp [hs', noteAbort, hy]
  have hpt : pendTaken (Pc.drain c' (.walk l 0 true) e') = l := by
    rcases hcases with ⟨rfl, -⟩ | ⟨rfl, -⟩ | ⟨rfl, -⟩ <;> simp [pendTaken]
  have hopen : Open s' x ↔ Open s x := by
    simp [Open, hs', noteAbort]
  apply inv_simple h F
  · intro _; exact h.inIds x hx
  · simp only [hs', setPc_pc, Function.update_self, LocAt]
    refine ⟨by simpa [noteAbort] using hfin, hlnd, fun b hb => ?_, fun ha => ?_, ?_⟩
    · have := h.dep x b (hperm.subset hb)
      refine ⟨?_, this.2⟩
      simp [noteAbort, this.2, this.1]
    · have := hcom (hab ▸ ha); simpa [noteAbort] using this
    · have hlk' : (s'.cell x).locked = true := by rw [(hcx x).2.1]; exact hlk
      rcases hcases with ⟨rfl, h1, h2, h3⟩ | ⟨rfl, h1, h2, h3⟩ | ⟨rfl, h1, h2⟩ <;>
        dsimp only [DrainOk, WalkOk] <;> rw [← hs']
      · exact ⟨rfl, h1, hab.trans h2, hci.symm, by rw [hci, hcn]; simpa using h3, by simp,
          by rw [hcn, hn], hlk', hdx, hopen.2 (hop h2), fun j b hj _ => by simp [hci] at hj⟩
      · have hl0 : l = [] := List.length_eq_zero_iff.mp (by omega)
        exact ⟨rfl, h1, hab.trans h2, by rw [hcn, hn], hlk', hdx, hopen.2 (hop h2),
          fun b hb => by simp [hl0] at hb⟩
      · exact ⟨rfl, h1, by rw [hcn, hn], hlk', hdx,
          fun ha => absurd (hab.symm.trans ha) (by simp [h2])⟩
  · exact hdy
  · exact .inr hdx
  · intro a b
    by_cases hax : a = x
    · subst hax
      have hpa : pendTaken (s'.pc a) = l := by
        simp only [hs', setPc_pc, Function.update_self]; exact hpt
      simp only [pending]; rw [hdx, hpa, hpc]; simp [pendTaken, hperm.mem_iff]
    · have hpa : s'.pc a = s.pc a := by simp [hs', hax, noteAbort]
      simp only [pending]; rw [hdy a hax, hpa]
  · intro b; exact (hcx b).2.2
  · intro hl'; exact .inl (by simpa [hs', noteAbort] using hl')
  · intro a hr; exact .inl (by simpa [hs', noteAbort] using hr)
  · intro a hp; exact .inl (by simpa [hs', noteAbort] using hp)
  · intro hab'; rw [(hcx x).1]; exact h.aborted x (by simpa [hs', noteAbort] using hab')
  · intro st hst; rw [(hcx x).1]; exact h.fin x st (by simpa [hs', noteAbort] using hst)


theorem inv_drain_store {ids : List U64} {s s1 : Sys} {x : U64} {c c' : mvcc_txn.DrainCore}
    {m m' : DrainMem} {l : List U64} {n : Usize} {inp : mvcc_txn.DrainInput}
    {r : mvcc_txn.DrainStep} {p : Pc} (h : Inv ids s)
    (hpc : s.pc x = .drain c m .StoreAborted)
    (heff : drainEffect s x c.aborted m l n .StoreAborted = .go (s1, inp, m'))
    (hstep : mvcc_txn.DrainCore.step c inp = ok (r, c')) (hnext : drainNext c' m' r = p) :
    Inv ids ((noteAbort s1 x .StoreAborted).setPc x p) := by
  have hl := h.loc x; rw [hpc] at hl; simp only [LocAt] at hl
  obtain ⟨hfin, hnd, ht, hcom, hok⟩ := hl
  rcases m with _ | _ | ⟨t, pos, hh⟩ <;> simp only [DrainOk, WalkOk, memT] at hok hnd ht
  obtain ⟨rfl, hph, hab, htl, hlk, hdx0, hop, hall⟩ := hok
  simp only [drainEffect, Out.go.injEq, Prod.mk.injEq] at heff
  obtain ⟨rfl, rfl, rfl⟩ := heff
  rcases c with ⟨ph, ab, st, nn, ii⟩
  simp only at hph hab htl; subst hph hab
  simp [mvcc_txn.DrainCore.step] at hstep
  obtain ⟨rfl, rfl⟩ := hstep
  simp [drainNext] at hnext; subst hnext
  have hx : s.pc x ≠ .init := by simp [hpc]
  simp only [Open] at hop
  set s' := (noteAbort (storeState s x .Aborted) x .StoreAborted).setPc x
    (.drain { phase := .UnlockDepSet, aborted := true, state := st, n := nn, i := ii }
      (.walk t pos true) .UnlockDepSet) with hs'
  have F : Frame s s' x := by
    constructor <;> intros <;> simp_all [noteAbort, storeState, Function.update_apply] <;>
      split_ifs <;> simp_all
  have hd : ∀ a, (s'.cell a).dep_set = (s.cell a).dep_set := by
    intro a; by_cases hax : a = x
    · subst hax; simp [hs', noteAbort, storeState]
    · simp [hs', noteAbort, storeState, hax]
  have hpcb : ∀ b ∈ t, s'.pc b = s.pc b := by
    intro b hb; simp [hs', noteAbort, storeState, (ht b hb).2]
  have hpx : s'.pc x = .drain { phase := .UnlockDepSet, aborted := true, state := st, n := nn, i := ii } (.walk t pos true) .UnlockDepSet := by simp [hs']
  apply inv_simple h F
  · intro _; exact h.inIds x hx
  · rw [hpx]; dsimp only [LocAt, DrainOk, WalkOk, memT]
    exact ⟨by simpa [hs', noteAbort, storeState] using hfin, hnd,
      fun b hb => ⟨by rw [hpcb b hb]; exact (ht b hb).1, (ht b hb).2⟩, fun h => by simp at h,
      rfl, rfl, htl, by simpa [hs', noteAbort, storeState] using hlk, by rw [hd x]; exact hdx0,
      fun _ => ⟨⟨by simp [hs', noteAbort, storeState], by simp [hs', noteAbort, storeState]⟩,
        F.allFlagged t (fun b hb => (ht b hb).1) hall⟩⟩
  · intro y _; exact hd y
  · exact .inl (hd x)
  · exact pending_eq hd (fun b => by
      simpa [hs', noteAbort, storeState] using pt_update s x _ (by simp [hpc, pendTaken]) b)
  · intro b; by_cases hb : b = x
    · subst hb; simp [hs', noteAbort, storeState]
    · simp [hs', noteAbort, storeState, hb]
  · intro hl'; exact .inl (by simpa [hs', noteAbort, storeState] using hl')
  · intro a hr; exact .inl (by simpa [hs', noteAbort, storeState] using hr)
  · intro a hp; exact .inl (by simpa [hs', noteAbort, storeState] using hp)
  · intro _; left; simp [hs', noteAbort, storeState]
  · intro st hst; simp [hs', noteAbort, storeState, hfin] at hst

theorem inv_drain_unlock {ids : List U64} {s s1 : Sys} {x : U64} {c c' : mvcc_txn.DrainCore}
    {m m' : DrainMem} {l : List U64} {n : Usize} {inp : mvcc_txn.DrainInput}
    {r : mvcc_txn.DrainStep} {p : Pc} (h : Inv ids s)
    (hpc : s.pc x = .drain c m .UnlockDepSet)
    (heff : drainEffect s x c.aborted m l n .UnlockDepSet = .go (s1, inp, m'))
    (hstep : mvcc_txn.DrainCore.step c inp = ok (r, c')) (hnext : drainNext c' m' r = p) :
    Inv ids ((noteAbort s1 x .UnlockDepSet).setPc x p) := by
  have hl := h.loc x; rw [hpc] at hl; simp only [LocAt] at hl
  obtain ⟨hfin, hnd, ht, hcom, hok⟩ := hl
  rcases m with _ | _ | ⟨t, pos, hh⟩ <;> simp only [DrainOk, WalkOk, memT] at hok hnd ht
  obtain ⟨rfl, hph, htl, hlk, hdx0, hpost⟩ := hok
  simp only [drainEffect, Out.go.injEq, Prod.mk.injEq, eq_self_iff_true, if_true] at heff
  obtain ⟨rfl, rfl, rfl⟩ := heff
  rcases c with ⟨ph, ab, st, nn, ii⟩
  simp only at hph htl hcom hpost; subst hph
  have hx : s.pc x ≠ .init := by simp [hpc]
  have hcore : (p = .drain { phase := .ReleaseCommitLock, aborted := ab, state := st, n := nn, i := ii } (.walk t pos false) .ReleaseCommitLock ∧ ab = true) ∨
      (p = .drain { phase := .DecrementCounter, aborted := ab, state := st, n := nn, i := (0#usize) } (.walk t pos false) (.DecrementCounter (0#usize)) ∧ ab = false ∧ 0 < nn.val) ∨
      (p = .finishing ∧ ab = false ∧ nn.val = 0) := by
    cases ab <;> simp [mvcc_txn.DrainCore.step, mvcc_txn.DrainCore.next_decrement] at hstep
    · split_ifs at hstep with hlt <;> simp only [ok.injEq, Prod.mk.injEq] at hstep <;>
        obtain ⟨rfl, rfl⟩ := hstep <;> simp [drainNext] at hnext <;> subst hnext <;> simp <;>
        scalar_tac
    · obtain ⟨rfl, rfl⟩ := hstep; simp [drainNext] at hnext; subst hnext; simp
  simp only [noteAbort]
  have hpi : p ≠ .init := by
    rcases hcore with ⟨rfl, -⟩ | ⟨rfl, -⟩ | ⟨rfl, -⟩ <;> simp
  have hpt : pendTaken p = pendTaken (s.pc x) := by
    rw [hpc]
    rcases hcore with ⟨rfl, -⟩ | ⟨rfl, -⟩ | ⟨rfl, -, hn0⟩
    · simp [pendTaken]
    · simp [pendTaken]
    · have : t = [] := List.length_eq_zero_iff.mp (by omega)
      subst this; simp [pendTaken]
  set s' := (s.modCell x fun c => { c with locked := false }).setPc x p with hs'
  have F : Frame s s' x := by
    constructor <;> intros <;> simp_all [Function.update_apply] <;> split_ifs <;> simp_all
  have hpx : s'.pc x = p := by simp [hs']
  have hd : ∀ a, (s'.cell a).dep_set = (s.cell a).dep_set := by
    intro a; by_cases hax : a = x
    · subst hax; simp [hs']
    · simp [hs', hax]
  have hcx : (s'.cell x).state = (s.cell x).state := by simp [hs']
  have hab' : s'.everAborted x = s.everAborted x := by simp [hs']
  have hfin' : s'.fin x = none := by simpa [hs'] using hfin
  have ht' : ∀ b ∈ t, s'.pc b ≠ .init ∧ b ≠ x := fun b hb =>
    ⟨by simp [hs', (ht b hb).2, (ht b hb).1], (ht b hb).2⟩
  have hcom' : ab = false → (∃ ts, (s'.cell x).state = .Committed ts) ∧
      s'.everAborted x = false := by rw [hcx, hab']; exact hcom
  have hpost' : ab = true → PostAbort s' x ∧ AllFlagged s' t := by
    intro ha
    obtain ⟨⟨h1, h2⟩, h3⟩ := hpost ha
    exact ⟨⟨by rw [hcx]; exact h1, by rw [hab']; exact h2⟩,
      F.allFlagged t (fun b hb => (ht b hb).1) h3⟩
  apply inv_simple h F
  · intro _; exact h.inIds x hx
  · rw [hpx]
    rcases hcore with ⟨rfl, rfl⟩ | ⟨rfl, rfl, hn0⟩ | ⟨rfl, rfl, -⟩
    · dsimp only [LocAt, DrainOk, WalkOk, memT]
      exact ⟨hfin', hnd, ht', hcom', rfl, rfl, htl, by rw [hd x]; exact hdx0, (hpost' rfl).1,
        (hpost' rfl).2⟩
    · dsimp only [LocAt, DrainOk, WalkOk, memT]
      exact ⟨hfin', hnd, ht', hcom', rfl, rfl, by simpa using hn0, .inl (by simp), htl,
        by rw [hd x]; exact hdx0, fun h => by simp at h⟩
    · exact ⟨by rw [hd x]; exact hdx0, .inl (hcom' rfl).1⟩
  · intro y _; exact hd y
  · exact .inl (hd x)
  · exact pending_eq hd (fun a => by
      simp only [hs', setPc_pc, modCell_pc]; exact pt_update s x p hpt a)
  · intro b; by_cases hb : b = x
    · subst hb; simp [hs']
    · simp [hs', hb]
  · intro hl'; exact .inl (by simpa [hs'] using hl')
  · intro a hr; exact .inl (by simpa [hs'] using hr)
  · intro a hp; exact .inl (by simpa [hs'] using hp)
  · intro hab; rw [hcx]; exact h.aborted x (by rw [← hab']; exact hab)
  · intro st hst; rw [hcx]; exact h.fin x st (by simpa [hs'] using hst)

theorem inv_drain_release {ids : List U64} {s s1 : Sys} {x : U64} {c c' : mvcc_txn.DrainCore}
    {m m' : DrainMem} {l : List U64} {n : Usize} {inp : mvcc_txn.DrainInput}
    {r : mvcc_txn.DrainStep} {p : Pc} (h : Inv ids s)
    (hpc : s.pc x = .drain c m .ReleaseCommitLock)
    (heff : drainEffect s x c.aborted m l n .ReleaseCommitLock = .go (s1, inp, m'))
    (hstep : mvcc_txn.DrainCore.step c inp = ok (r, c')) (hnext : drainNext c' m' r = p) :
    Inv ids ((noteAbort s1 x .ReleaseCommitLock).setPc x p) := by
  have hl := h.loc x; rw [hpc] at hl; simp only [LocAt] at hl
  obtain ⟨hfin, hnd, ht, hcom, hok⟩ := hl
  rcases m with _ | _ | ⟨t, pos, hh⟩ <;> simp only [DrainOk, WalkOk, memT] at hok hnd ht
  obtain ⟨hph, hab, htl, hdx0, hpost, hall⟩ := hok
  simp only [drainEffect, Out.go.injEq, Prod.mk.injEq] at heff
  obtain ⟨rfl, rfl, rfl⟩ := heff
  rcases c with ⟨ph, ab, st, nn, ii⟩
  simp only at hph hab htl; subst hph hab
  have hx : s.pc x ≠ .init := by simp [hpc]
  have hcore : (p = .drain { phase := .DecrementCounter, aborted := true, state := st, n := nn, i := (0#usize) } (.walk t pos hh) (.DecrementCounter (0#usize)) ∧ 0 < nn.val) ∨
      (p = .terminate ∧ nn.val = 0) := by
    simp [mvcc_txn.DrainCore.step, mvcc_txn.DrainCore.next_decrement] at hstep
    split_ifs at hstep with hlt <;> simp only [ok.injEq, Prod.mk.injEq] at hstep <;>
      obtain ⟨rfl, rfl⟩ := hstep <;> simp [drainNext] at hnext <;> subst hnext <;> simp <;>
      scalar_tac
  simp only [noteAbort]
  apply inv_move h p hx
  · rcases hcore with ⟨rfl, -⟩ | ⟨rfl, -⟩ <;> simp
  · rw [hpc]
    rcases hcore with ⟨rfl, -⟩ | ⟨rfl, hn0⟩
    · simp [pendTaken]
    · have : t = [] := List.length_eq_zero_iff.mp (by omega)
      subst this; simp [pendTaken]
  · rcases hcore with ⟨rfl, hn0⟩ | ⟨rfl, -⟩
    · dsimp only [LocAt, DrainOk, WalkOk, memT]
      exact ⟨by simpa using hfin, hnd, fun b hb => ⟨by simp [(ht b hb).2, (ht b hb).1], (ht b hb).2⟩,
        fun h => by simp at h, rfl, rfl, by simpa using hn0, .inl (by simp), htl, by simpa using hdx0,
        fun _ => ⟨by simpa [PostAbort] using hpost,
          fun b hb => by simpa [Flagged] using hall b hb⟩⟩
    · dsimp only [LocAt]
      exact ⟨by simpa using hfin, by simpa [PostAbort] using hpost, by simpa using hdx0⟩

theorem usize_add_cases (x : Usize) :
    (∃ z, x + 1#usize = ok z) ∨ ∃ e, x + 1#usize = fail e := by
  show (∃ z, UScalar.tryMk _ (x.val + (1#usize).val) = ok z) ∨
    ∃ e, UScalar.tryMk _ (x.val + (1#usize).val) = fail e
  unfold UScalar.tryMk
  cases UScalar.tryMkOpt _ _ <;> simp [Result.ofOption]

theorem cell_upd (s : Sys) (b : U64) (f : Cell → Cell) (s1 : Sys)
    (hs1 : (if s.live b = true then s.modCell b f else s) = s1) :
    s1.pc = s.pc ∧ s1.live = s.live ∧ s1.fin = s.fin ∧ s1.everAborted = s.everAborted ∧
    s1.regs = s.regs ∧ s1.proceeded = s.proceeded ∧ (∀ y, y ≠ b → s1.cell y = s.cell y) ∧
    (s.live b = true → s1.cell b = f (s.cell b)) ∧ (s.live b = false → s1.cell b = s.cell b) := by
  subst hs1
  split_ifs with hl
  · exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, fun y hy => by simp [hy], fun _ => by simp,
      fun h => by simp_all⟩
  · exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, fun _ _ => rfl, fun h => absurd h hl, fun _ => rfl⟩

theorem walk_eq {pos : Nat} {i : Usize} (h : i.val = 0 ∨ pos = i.val) : walk pos i = i.val := by
  simp only [walk]; split_ifs <;> omega

theorem inv_drain_abortnow {ids : List U64} {s s1 : Sys} {x : U64} {c c' : mvcc_txn.DrainCore}
    {m m' : DrainMem} {l : List U64} {n idx : Usize} {inp : mvcc_txn.DrainInput}
    {r : mvcc_txn.DrainStep} {p : Pc} (h : Inv ids s)
    (hpc : s.pc x = .drain c m (.SetAbortNow idx))
    (heff : drainEffect s x c.aborted m l n (.SetAbortNow idx) = .go (s1, inp, m'))
    (hstep : mvcc_txn.DrainCore.step c inp = ok (r, c')) (hnext : drainNext c' m' r = p) :
    Inv ids ((noteAbort s1 x (.SetAbortNow idx)).setPc x p) := by
  have hl := h.loc x; rw [hpc] at hl; simp only [LocAt] at hl
  obtain ⟨hfin, hnd, ht, hcom, hok⟩ := hl
  rcases m with _ | _ | ⟨t, pos, hh⟩ <;> simp only [DrainOk, WalkOk, memT] at hok hnd ht
  obtain ⟨rfl, hph, hab, hidx, hlt, hpos, htl, hlk, hdx0, hop, hfl⟩ := hok
  rcases c with ⟨ph, ab, st, nn, ii⟩
  simp only at hph hab hidx hlt htl hfl; subst hph hab hidx
  have hw := walk_eq hpos
  obtain ⟨b, hb⟩ : ∃ b, t[idx.val]? = some b := ⟨t[idx.val]'(by omega), List.getElem?_eq_getElem _⟩
  have hbmem : b ∈ t := List.mem_of_getElem? hb
  have hbx : b ≠ x := (ht b hbmem).2
  have hbi : s.pc b ≠ .init := (ht b hbmem).1
  simp only [drainEffect, hw, hb, Out.go.injEq, Prod.mk.injEq] at heff
  obtain ⟨hs1, rfl, rfl⟩ := heff
  obtain ⟨hp1, hl1, hf1, ha1, hr1, hpr1, ho1, hy1, hn1⟩ := cell_upd _ _ _ _ hs1
  have hcore : ∃ i' : Usize, idx.val + 1 = i'.val ∧
      ((p = .drain { phase := .SetAbortNow, aborted := true, state := st, n := nn, i := i' } (.walk t (idx.val + 1) true) (.SetAbortNow i') ∧ i'.val < nn.val) ∨
       (p = .drain { phase := .StoreAborted, aborted := true, state := st, n := nn, i := i' } (.walk t (idx.val + 1) true) .StoreAborted ∧ nn.val = i'.val)) := by
    simp only [mvcc_txn.DrainCore.step] at hstep
    rcases usize_add_cases idx with ⟨i', hadd⟩ | ⟨e, hadd⟩
    · rw [hadd, bind_ok] at hstep
      have hi' := usize_add_one hadd
      simp [mvcc_txn.DrainCore.next_abort_now] at hstep
      refine ⟨i', hi'.symm, ?_⟩
      split_ifs at hstep with hlt' <;> simp only [ok.injEq, Prod.mk.injEq] at hstep <;>
        obtain ⟨rfl, rfl⟩ := hstep <;> simp [drainNext] at hnext <;> subst hnext <;> simp <;>
        scalar_tac
    · rw [hadd] at hstep; simp at hstep
  obtain ⟨i', hi', hcases⟩ := hcore
  simp only [noteAbort]
  have hx : s.pc x ≠ .init := by simp [hpc]
  have hd1 : ∀ y, (s1.cell y).dep_set = (s.cell y).dep_set ∧ (s1.cell y).state = (s.cell y).state ∧
      (s1.cell y).locked = (s.cell y).locked ∧ (s1.cell y).counter = (s.cell y).counter ∧
      ((s.cell y).abort_now = true → (s1.cell y).abort_now = true) := by
    intro y
    by_cases hy : y = b
    · subst hy
      cases hlb : s.live y
      · simp [hn1 hlb]
      · simp [hy1 hlb]
    · simp [ho1 y hy]
  have hflb : Flagged s1 b := by
    cases hlb : s.live b
    · exact .inr (by rw [hl1]; exact hlb)
    · exact .inl (by simp [hy1 hlb])
  have hpt : pendTaken p = pendTaken (s.pc x) := by
    rw [hpc]; rcases hcases with ⟨rfl, -⟩ | ⟨rfl, -⟩ <;> simp [pendTaken]
  set s' := s1.setPc x p with hs'
  have F : Frame s s' x := {
    pc := fun y hy => by simp [hs', hy, hp1]
    state := fun y _ => by simp [hs', (hd1 y).2.1]
    locked := fun y _ => by simp [hs', (hd1 y).2.2.1]
    fin := fun y _ => by simp [hs', hf1]
    ab := fun y _ => by simp [hs', ha1]
    regs := fun y _ => by simp [hs', hr1]
    proc := fun y _ => by simp [hs', hpr1]
    live := fun y _ => by simp [hs', hl1]
    init := fun y _ hy => by
      simp only [hs', setPc_cell]; exact ho1 y (fun e => by subst e; exact hbi hy)
    began := fun _ => by rcases hcases with ⟨rfl, -⟩ | ⟨rfl, -⟩ <;> simp [hs']
    committed := fun ts h => by simp [hs', (hd1 x).2.1, h]
    abort_now := fun y h => by simp [hs', (hd1 y).2.2.2.2 h]
    dead := fun _ h => by simp [hs', hl1, h]
    nact := fun hn => by simpa [hs', (hd1 x).2.1] using hn }
  have hpx : s'.pc x = p := by simp [hs']
  have hfl' : ∀ j b', j < i'.val → t[j]? = some b' → Flagged s' b' := by
    intro j b' hj hb'
    by_cases hji : j < idx.val
    · exact F.flagged b' (ht b' (List.mem_of_getElem? hb')).1 (hfl j b' hji hb')
    · have : j = idx.val := by omega
      subst this
      rw [hb, Option.some.injEq] at hb'; subst hb'
      simpa [hs', Flagged] using hflb
  have hht : ∀ b' ∈ t, s'.pc b' ≠ .init ∧ b' ≠ x := fun b' hb' =>
    ⟨F.began_all b' (ht b' hb').1, (ht b' hb').2⟩
  have hop' : Open s' x := by simpa [Open, hs', (hd1 x).2.1, ha1] using hop
  apply inv_simple h F
  · intro _; exact h.inIds x hx
  · rw [hpx]
    rcases hcases with ⟨rfl, hlt'⟩ | ⟨rfl, hn'⟩
    · dsimp only [LocAt, DrainOk, WalkOk, memT]
      exact ⟨by simpa [hs', hf1] using hfin, hnd, hht, fun h => by simp at h, rfl, rfl, rfl, rfl,
        hlt', .inr hi', htl, by simpa [hs', (hd1 x).2.2.1] using hlk,
        by simpa [hs', (hd1 x).1] using hdx0, hop', hfl'⟩
    · dsimp only [LocAt, DrainOk, WalkOk, memT]
      refine ⟨by simpa [hs', hf1] using hfin, hnd, hht, fun h => by simp at h, rfl, rfl, rfl, htl,
        by simpa [hs', (hd1 x).2.2.1] using hlk, by simpa [hs', (hd1 x).1] using hdx0, hop',
        fun b' hb' => ?_⟩
      obtain ⟨j, hjb⟩ := List.mem_iff_getElem?.mp hb'
      have hj : j < t.length := (List.getElem?_eq_some_iff.mp hjb).1
      exact hfl' j b' (by omega) hjb
  · intro y _; simp [hs', (hd1 y).1]
  · exact .inl (by simp [hs', (hd1 x).1])
  · exact pending_eq (fun a => by simp [hs', (hd1 a).1])
      (fun a => by simp only [hs', setPc_pc, hp1]; exact pt_update s x p hpt a)
  · intro y; simp [hs', (hd1 y).2.2.2.1]
  · intro hl'; exact .inl (by simpa [hs', hl1] using hl')
  · intro a hr; exact .inl (by simpa [hs', hr1] using hr)
  · intro a hp; exact .inl (by simpa [hs', hpr1] using hp)
  · intro hab; rw [show s'.cell x = s1.cell x from rfl, ho1 x hbx.symm]
    exact h.aborted x (by simpa [hs', ha1] using hab)
  · intro st hst; rw [show s'.cell x = s1.cell x from rfl, ho1 x hbx.symm]
    exact h.fin x st (by simpa [hs', hf1] using hst)

theorem drop_succ_mem {t : List U64} {i : Nat} {b : U64} (hnd : t.Nodup) (hb : t[i]? = some b)
    (b' : U64) : b' ∈ t.drop (i + 1) ↔ b' ∈ t.drop i ∧ b' ≠ b := by
  obtain ⟨hi, hbe⟩ := List.getElem?_eq_some_iff.mp hb
  have hnd' := (List.drop_sublist i t).nodup hnd
  rw [List.drop_eq_getElem_cons hi, hbe] at hnd' ⊢
  simp only [List.mem_cons]
  constructor
  · intro h; exact ⟨.inr h, fun e => (List.nodup_cons.mp hnd').1 (e ▸ h)⟩
  · rintro ⟨h | h, hne⟩
    · exact absurd h hne
    · exact h

theorem inv_drain_decrement {ids : List U64} {s s1 : Sys} {x : U64} {c c' : mvcc_txn.DrainCore}
    {m m' : DrainMem} {l : List U64} {n idx : Usize} {inp : mvcc_txn.DrainInput}
    {r : mvcc_txn.DrainStep} {p : Pc} (h : Inv ids s)
    (hpc : s.pc x = .drain c m (.DecrementCounter idx))
    (heff : drainEffect s x c.aborted m l n (.DecrementCounter idx) = .go (s1, inp, m'))
    (hstep : mvcc_txn.DrainCore.step c inp = ok (r, c')) (hnext : drainNext c' m' r = p) :
    Inv ids ((noteAbort s1 x (.DecrementCounter idx)).setPc x p) := by
  have hl := h.loc x; rw [hpc] at hl; simp only [LocAt] at hl
  obtain ⟨hfin, hnd, ht, hcom, hok⟩ := hl
  rcases m with _ | _ | ⟨t, pos, hh⟩ <;> simp only [DrainOk, WalkOk, memT] at hok hnd ht
  obtain ⟨hph, hidx, hlt, hpos, htl, hdx0, hpost⟩ := hok
  rcases c with ⟨ph, ab, st, nn, ii⟩
  simp only at hph hidx hlt htl hcom hpost; subst hph hidx
  have hw := walk_eq hpos
  obtain ⟨b, hb⟩ : ∃ b, t[idx.val]? = some b := ⟨t[idx.val]'(by omega), List.getElem?_eq_getElem _⟩
  have hbmem : b ∈ t := List.mem_of_getElem? hb
  have hbx : b ≠ x := (ht b hbmem).2
  have hbi : s.pc b ≠ .init := (ht b hbmem).1
  simp only [drainEffect, hw, hb, Out.go.injEq, Prod.mk.injEq] at heff
  obtain ⟨hs1, rfl, rfl⟩ := heff
  obtain ⟨hp1, hl1, hf1, ha1, hr1, hpr1, ho1, hy1, hn1⟩ := cell_upd _ _ _ _ hs1
  have hcore : ∃ i' : Usize, idx.val + 1 = i'.val ∧
      ((p = .drain { phase := .DecrementCounter, aborted := ab, state := st, n := nn, i := i' } (.walk t (idx.val + 1) hh) (.DecrementCounter i') ∧ i'.val < nn.val) ∨
       (p = .terminate ∧ ab = true ∧ nn.val = i'.val) ∨
       (p = .finishing ∧ ab = false ∧ nn.val = i'.val)) := by
    simp only [mvcc_txn.DrainCore.step] at hstep
    rcases usize_add_cases idx with ⟨i', hadd⟩ | ⟨e, hadd⟩
    · rw [hadd, bind_ok] at hstep
      have hi' := usize_add_one hadd
      simp [mvcc_txn.DrainCore.next_decrement] at hstep
      refine ⟨i', hi'.symm, ?_⟩
      split_ifs at hstep with hlt' <;> simp only [ok.injEq, Prod.mk.injEq] at hstep <;>
        obtain ⟨rfl, rfl⟩ := hstep <;> cases ab <;> simp [drainNext] at hnext <;> subst hnext <;>
        simp <;> scalar_tac
    · rw [hadd] at hstep; simp at hstep
  obtain ⟨i', hi', hcases⟩ := hcore
  simp only [noteAbort]
  have hx : s.pc x ≠ .init := by simp [hpc]
  have hd1 : ∀ y, (s1.cell y).dep_set = (s.cell y).dep_set ∧ (s1.cell y).state = (s.cell y).state ∧
      (s1.cell y).locked = (s.cell y).locked ∧ (s1.cell y).abort_now = (s.cell y).abort_now := by
    intro y
    by_cases hy : y = b
    · subst hy
      cases hlb : s.live y
      · simp [hn1 hlb]
      · simp [hy1 hlb]
    · simp [ho1 y hy]
  have hpt : pendTaken p = t.drop (idx.val + 1) := by
    rcases hcases with ⟨rfl, -⟩ | ⟨rfl, -, hn'⟩ | ⟨rfl, -, hn'⟩
    · simp [pendTaken, ← hi']
    all_goals simp only [pendTaken]; symm; apply List.drop_eq_nil_of_le; omega
  set s' := s1.setPc x p with hs'
  have hpi : p ≠ .init := by rcases hcases with ⟨rfl, -⟩ | ⟨rfl, -⟩ | ⟨rfl, -⟩ <;> simp
  have F : Frame s s' x := {
    pc := fun y hy => by simp [hs', hy, hp1]
    state := fun y _ => by simp [hs', (hd1 y).2.1]
    locked := fun y _ => by simp [hs', (hd1 y).2.2.1]
    fin := fun y _ => by simp [hs', hf1]
    ab := fun y _ => by simp [hs', ha1]
    regs := fun y _ => by simp [hs', hr1]
    proc := fun y _ => by simp [hs', hpr1]
    live := fun y _ => by simp [hs', hl1]
    init := fun y _ hy => by
      simp only [hs', setPc_cell]; exact ho1 y (fun e => by subst e; exact hbi hy)
    began := fun _ => by simp [hs', hpi]
    committed := fun ts h => by simp [hs', (hd1 x).2.1, h]
    abort_now := fun y h => by simp [hs', (hd1 y).2.2.2, h]
    dead := fun _ h => by simp [hs', hl1, h]
    nact := fun hn => by simpa [hs', (hd1 x).2.1] using hn }
  have hpx : s'.pc x = p := by simp [hs']
  have hpend : ∀ a b', pending s' a b' ↔ pending s a b' ∧ ¬ (a = x ∧ b' = b) := by
    intro a b'
    by_cases hax : a = x
    · subst hax
      have hc : (s'.cell a).dep_set = [] := by simp [hs', (hd1 a).1, hdx0]
      simp only [pending]; rw [hc, hpx, hpt, hpc, hdx0]
      simp only [pendTaken, List.not_mem_nil, false_or, true_and]
      exact drop_succ_mem hnd hb b'
    · have hpa : s'.pc a = s.pc a := by simp [hs', hax, hp1]
      have hc : (s'.cell a).dep_set = (s.cell a).dep_set := by simp [hs', (hd1 a).1]
      simp only [pending]; rw [hc, hpa]; simp [hax]
  have hht : ∀ b' ∈ t, s'.pc b' ≠ .init ∧ b' ≠ x := fun b' hb' =>
    ⟨F.began_all b' (ht b' hb').1, (ht b' hb').2⟩
  have hcx : (s'.cell x).state = (s.cell x).state := by simp [hs', (hd1 x).2.1]
  have hax' : s'.everAborted x = s.everAborted x := by simp [hs', ha1]
  have hpost' : ab = true → PostAbort s' x ∧ AllFlagged s' t := by
    intro ha
    obtain ⟨⟨h1, h2⟩, h3⟩ := hpost ha
    exact ⟨⟨by rw [hcx]; exact h1, by rw [hax']; exact h2⟩,
      F.allFlagged t (fun b hb => (ht b hb).1) h3⟩
  apply inv_gen h F
  · intro _; exact h.inIds x hx
  · rw [hpx]
    rcases hcases with ⟨rfl, hlt'⟩ | ⟨rfl, rfl, -⟩ | ⟨rfl, rfl, -⟩
    · dsimp only [LocAt, DrainOk, WalkOk, memT]
      exact ⟨by simpa [hs', hf1] using hfin, hnd, hht,
        by rw [hcx, hax']; exact hcom, rfl, rfl, hlt', .inr hi', htl,
        by simpa [hs', (hd1 x).1] using hdx0, hpost'⟩
    · dsimp only [LocAt]
      exact ⟨by simpa [hs', hf1] using hfin, (hpost' rfl).1, by simpa [hs', (hd1 x).1] using hdx0⟩
    · exact ⟨by simpa [hs', (hd1 x).1] using hdx0, .inl (by rw [hcx]; exact (hcom rfl).1)⟩
  · intro y _; exact .inl (by simp [hs', (hd1 y).1])
  · intro a; simpa [hs', (hd1 a).1] using h.nodup a
  · intro a b' hb'; exact .inl (by simpa [hs', (hd1 a).1] using hb')
  · intro a b' hp _
    by_cases hab : a = x ∧ b' = b
    · obtain ⟨rfl, rfl⟩ := hab
      right
      cases ab
      · exact .inl (F.committed_ex a (hcom rfl).1)
      · exact .inr (F.flagged b' hbi ((hpost rfl).2 b' hbmem))
    · exact .inl ((hpend a b').mpr ⟨hp, hab⟩)
  · intro b' hlv
    have hlv0 : s.live b' = true := by simpa [hs', hl1] using hlv
    by_cases hbb : b' = b
    · subst hbb
      have hc := h.counter b' hlv0
      have hxd : x ∈ ids.dedup := List.mem_dedup.mpr (h.inIds x hx)
      have hch := countP_change ids.dedup (List.nodup_dedup ids) x hxd
        (fun a => decide (pending s a b')) (fun a => decide (pending s' a b'))
        (fun y hy => by simp [hpend y b', hy])
        (by
          simp only [decide_eq_true_eq, pending, hpc, pendTaken]; right
          obtain ⟨hi, hbe⟩ := List.getElem?_eq_some_iff.mp hb
          rw [List.drop_eq_getElem_cons hi, hbe]; simp)
        (by simp [hpend x b'])
      have hcv : (s'.cell b').counter = UScalar.wrapping_sub (s.cell b').counter 1#u64 := by
        simp [hs', hy1 hlv0]
      rw [hcv, wsub1 _ (by omega), hc, hch]; rfl
    · have hcv : (s'.cell b').counter = (s.cell b').counter := by simp [hs', ho1 b' hbb]
      rw [hcv, h.counter b' hlv0]
      congr 1; funext a; simp [hpend a b', hbb]
  · intro a hr; exact .inl (by simpa [hs', hr1] using hr)
  · intro a hp; exact .inl (by simpa [hs', hpr1] using hp)
  · intro hab; rw [hcx]; exact h.aborted x (by rw [← hax']; exact hab)
  · intro st hst; rw [hcx]; exact h.fin x st (by simpa [hs', hf1] using hst)


theorem inv_drain {ids : List U64} {s s1 : Sys} {x : U64} {c c' : mvcc_txn.DrainCore}
    {m m' : DrainMem} {l : List U64} {e : mvcc_txn.DrainEffect} {n : Usize}
    {inp : mvcc_txn.DrainInput} {r : mvcc_txn.DrainStep} {p : Pc} (h : Inv ids s)
    (hpc : s.pc x = .drain c m e) (hperm : l.Perm (s.cell x).dep_set) (hn : n.val = l.length)
    (heff : drainEffect s x c.aborted m l n e = .go (s1, inp, m'))
    (hstep : mvcc_txn.DrainCore.step c inp = ok (r, c')) (hnext : drainNext c' m' r = p) :
    Inv ids ((noteAbort s1 x e).setPc x p) := by
  cases e <;> first
    | exact inv_drain_lock h hpc heff hstep hnext
    | exact inv_drain_take h hpc hperm hn heff hstep hnext
    | exact inv_drain_store h hpc heff hstep hnext
    | exact inv_drain_unlock h hpc heff hstep hnext
    | exact inv_drain_release h hpc heff hstep hnext
    | exact inv_drain_abortnow h hpc heff hstep hnext
    | exact inv_drain_decrement h hpc heff hstep hnext

theorem begin_dep {r : mvcc_visibility.Reader} {m : mvcc_visibility.Mark} {eu : Bool} {a : U64}
    (h : mvcc_visibility.begin_visible r m eu = ok (.VisibleWithDependency a)) :
    r.tx_id ≠ a ∧ ∃ ts, m = .Tx a (.Live (.Preparing ts)) := by
  rcases m with _ | ts | ⟨id, ow⟩
  · simp [mvcc_visibility.begin_visible] at h
  · simp only [mvcc_visibility.begin_visible, mvcc_visibility.visible_after] at h
    split_ifs at h <;> simp at h
  · rcases ow with st | st | _ <;> (try cases st) <;>
      simp only [mvcc_visibility.begin_visible, mvcc_visibility.visible_after] at h <;>
      (try split_ifs at h) <;> simp_all

theorem end_dep {r : mvcc_visibility.Reader} {m : mvcc_visibility.Mark} {a : U64}
    (h : mvcc_visibility.end_visible r m = ok (.HiddenWithDependency a)) :
    r.tx_id ≠ a ∧ ∃ ts, m = .Tx a (.Live (.Preparing ts)) := by
  rcases m with _ | ts | ⟨id, ow⟩
  · simp [mvcc_visibility.end_visible] at h
  · simp only [mvcc_visibility.end_visible, mvcc_visibility.hidden_after] at h
    split_ifs at h <;> simp at h
  · rcases ow with st | st | _ <;> (try cases st) <;>
      simp only [mvcc_visibility.end_visible, mvcc_visibility.hidden_after] at h <;>
      (try split_ifs at h) <;> simp_all

theorem mark_live {s : Sys} {f : Option Mvcc.Field} {a ts : U64}
    (hm : Mvcc.markOf s.table f = .Tx a (.Live (.Preparing ts))) :
    (s.cell a).state ≠ .Active := by
  rcases f with _ | (c | id)
  · simp [Mvcc.markOf] at hm
  · simp [Mvcc.markOf] at hm
  · simp only [Mvcc.markOf, Sys.table] at hm
    by_cases hl : s.live id = true
    · simp [hl] at hm
      obtain ⟨rfl, hm⟩ := hm; rw [hm]; simp
    · simp only [hl, Bool.false_eq_true, if_false] at hm
      (repeat' split at hm) <;> simp_all

/-- A dependency that a check finds is on another transaction that is not active. -/
theorem spec_ok {ids : List U64} {s : Sys} (h : Inv ids s) {x a : U64} (hs : specDep s x a) :
    a ≠ x ∧ (s.cell a).state ≠ .Active := by
  obtain ⟨bt, ⟨f, eu, hv⟩ | ⟨f, hv⟩ | ⟨hax, ets, hst, -⟩⟩ := hs
  · obtain ⟨hne, ts, hm⟩ := begin_dep hv
    exact ⟨fun e => hne e.symm, mark_live hm⟩
  · obtain ⟨hne, ts, hm⟩ := end_dep hv
    exact ⟨fun e => hne e.symm, mark_live hm⟩
  · refine ⟨hax, ?_⟩
    simp only [Mvcc.stateOf, Sys.table] at hst
    by_cases hl : s.live a = true
    · simp only [hl, if_true, Option.some.injEq] at hst; rw [hst]; simp
    · simp only [hl, Bool.false_eq_true, if_false] at hst
      obtain ⟨-, ts, hts⟩ := h.fin a _ hst; cases hts

theorem inv_speculate {ids : List U64} {s : Sys} {x a : U64} (h : Inv ids s) (hpc : s.pc x = .idle)
    (hs : specDep s x a) : Inv ids (s.setPc x (.depOn a)) := by
  have hl := h.loc x; rw [hpc] at hl
  apply inv_move h _ (by simp [hpc]) (by simp) (by simp [hpc, pendTaken])
  simp only [LocAt, Running, Open] at hl ⊢
  exact ⟨by simpa using hl, spec_ok h hs⟩

theorem inv_lookup {ids : List U64} {s : Sys} {x a : U64} (h : Inv ids s) (hpc : s.pc x = .depOn a) :
    Inv ids (s.setPc x (.lookup a (s.live a))) := by
  have hl := h.loc x; rw [hpc] at hl
  apply inv_move h _ (by simp [hpc]) (by simp) (by simp [hpc, pendTaken])
  simp only [LocAt, Running, Open] at hl ⊢
  exact ⟨by simpa using hl.1, hl.2⟩

theorem inv_waitStart {ids : List U64} {s : Sys} {x : U64} {c0 c : mvcc_txn.WaitCore}
    {r : mvcc_txn.WaitStep} (h : Inv ids s) (hpc : s.pc x = .idle)
    (h0 : mvcc_txn.WaitCore.new = ok c0) (h1 : mvcc_txn.WaitCore.step c0 .Start = ok (r, c)) :
    Inv ids (afterWait s x c r) := by
  simp [mvcc_txn.WaitCore.new] at h0; subst h0
  simp [mvcc_txn.WaitCore.step] at h1
  obtain ⟨rfl, rfl⟩ := h1
  have hl := h.loc x; rw [hpc] at hl
  show Inv ids (s.setPc x (.wait _ _))
  apply inv_move h _ (by simp [hpc]) (by simp) (by simp [hpc, pendTaken])
  simp only [LocAt, Running, Open, WaitOk, WaitPh] at hl ⊢
  exact ⟨by simpa using hl, fun hh => by simp at hh, by simp⟩

theorem remove_core2 {c c' : mvcc_txn.RemoveCore} {e e' : mvcc_txn.RemoveEffect}
    {inp : mvcc_txn.RemoveInput} (hph : c.phase = remPh e)
    (hs : mvcc_txn.RemoveCore.step c inp = ok (.Emit e', c')) :
    c'.phase = remPh e' ∧
      (remLive e' = true → (e = .LookupTx ∧ inp = .Flag true) ∨ remLive e = true) := by
  rcases c with ⟨ph, f, hc, ts⟩
  simp only at hph; subst hph
  cases e <;> cases inp <;>
    simp [mvcc_txn.RemoveCore.step, mvcc_txn.RemoveCore.emit, mvcc_txn.RemoveCore.finish,
      remPh] at hs ⊢ <;>
    (repeat' split at hs) <;>
    (try simp only [ok.injEq, Prod.mk.injEq, mvcc_txn.RemoveStep.Emit.injEq] at hs) <;>
    (try obtain ⟨rfl, rfl⟩ := hs) <;> simp_all [remPh, remLive]

theorem remove_imp {c c' : mvcc_txn.RemoveCore} {inp : mvcc_txn.RemoveInput}
    {v : mvcc_txn.RemoveViolation}
    (hs : mvcc_txn.RemoveCore.step c inp = ok (.Impossible v, c')) :
    ∃ k, inp = .Taken k ∧ k ≠ 0#usize := by
  rcases c with ⟨ph, f, hc, ts⟩
  cases ph <;> cases inp <;>
    simp [mvcc_txn.RemoveCore.step, mvcc_txn.RemoveCore.emit, mvcc_txn.RemoveCore.finish] at hs ⊢ <;>
    (repeat' split at hs) <;> simp_all

theorem remove_loc {s s1 : Sys} {x : U64} {c c' : mvcc_txn.RemoveCore}
    {e : mvcc_txn.RemoveEffect} {inp : mvcc_txn.RemoveInput}
    {r : mvcc_txn.RemoveStep} {p : Pc} (hl : LocAt s x (.remove c e))
    (hs : mvcc_txn.RemoveCore.step c inp = ok (r, c')) (hnext : removeNext c' r = p)
    (hr : ∀ v, r ≠ .Impossible v)
    (hst : (s1.cell x).state = (s.cell x).state) (hdep : (s1.cell x).dep_set = (s.cell x).dep_set)
    (hliv : (e = .LookupTx ∧ inp = .Flag true) ∨ remLive e = true → s1.live x = true)
    (hstate : ∀ st, inp = .State st → st = (s.cell x).state) :
    LocAt (s1.setPc x p) x p := by
  obtain ⟨⟨hd, hen⟩, hph, -, hA, hB⟩ := hl
  obtain ⟨k1, k2, -⟩ := remove_core hs hr
  cases r with
  | Done => subst hnext; simp [removeNext, LocAt]
  | Impossible v => exact absurd rfl (hr v)
  | Emit e' =>
    obtain ⟨q1, q2⟩ := remove_core2 hph hs
    simp only [removeNext] at hnext; subst hnext
    refine ⟨⟨by simp [hdep, hd], by simpa [hst] using hen⟩, q1,
      fun hh => by simpa using hliv (q2 hh), fun hph' => ?_, fun ts he => ?_⟩
    · simp only [setPc_cell, hst]; exact (hstate _ (k1 hph')).symm
    · subst he
      obtain ⟨hph2, rfl⟩ := k2 ts rfl
      simp only [setPc_cell, hst]; exact hA hph2

theorem inv_remove_gen {ids : List U64} {s s1 : Sys} {x : U64} {p : Pc} (h : Inv ids s)
    (hx : s.pc x ≠ .init) (hpx : pendTaken (s.pc x) = []) (hp : p ≠ .init) (hpt : pendTaken p = [])
    (hpc1 : s1.pc = s.pc) (hcell : s1.cell = s.cell) (hab : s1.everAborted = s.everAborted)
    (hregs : s1.regs = s.regs) (hproc : s1.proceeded = s.proceeded)
    (hlive : ∀ y, y ≠ x → s1.live y = s.live y) (hlivex : s1.live x = true → s.live x = true)
    (hfin : ∀ y, y ≠ x → s1.fin y = s.fin y)
    (hfinx : ∀ st, s1.fin x = some st → (s.cell x).state = st ∧ ∃ ts, st = .Committed ts)
    (hloc : LocAt (s1.setPc x p) x p) : Inv ids (s1.setPc x p) := by
  have F : Frame s (s1.setPc x p) x := by
    constructor <;> intros <;> simp_all [Function.update_apply]
  apply inv_simple h F
  · intro _; exact h.inIds x hx
  · simpa using hloc
  · intro y _; simp [hcell]
  · exact .inl (by simp [hcell])
  · exact pending_eq (fun a => by simp [hcell]) (fun a => by
      rw [setPc_pc, hpc1]; exact pt_update s x p (by rw [hpt, hpx]) a)
  · intro b; simp [hcell]
  · intro hl; exact .inl (hlivex (by simpa using hl))
  · intro a hr; exact .inl (by simpa [hregs] using hr)
  · intro a hp; exact .inl (by simpa [hproc] using hp)
  · intro ha; simpa [hcell] using h.aborted x (by simpa [hab] using ha)
  · intro st hst; have := hfinx st (by simpa using hst); simpa [hcell] using this

theorem inv_remove {ids : List U64} {s s1 : Sys} {x : U64} {c c' : mvcc_txn.RemoveCore}
    {e : mvcc_txn.RemoveEffect} {b : Bool} {n : Usize} {inp : mvcc_txn.RemoveInput}
    {r : mvcc_txn.RemoveStep} {p : Pc} (h : Inv ids s) (hpc : s.pc x = .remove c e)
    (hn : n.val = (s.cell x).dep_set.length) (heff : removeEffect s x b n e = .go (s1, inp))
    (hs : mvcc_txn.RemoveCore.step c inp = ok (r, c')) (hnext : removeNext c' r = p) :
    Inv ids (s1.setPc x p) := by
  have hl := h.loc x; rw [hpc] at hl
  have hx : s.pc x ≠ .init := by simp [hpc]
  have hpx : pendTaken (s.pc x) = [] := by simp [hpc, pendTaken]
  have hd0 : (s.cell x).dep_set = [] := hl.1.1
  have hlv : remLive e = true → s.live x = true := hl.2.2.1
  have hn0 : n = 0#usize := by
    have : n.val = 0 := by rw [hn, hd0]; rfl
    exact UScalar.eq_of_val_eq (by simpa using this)
  have hr : ∀ v, r ≠ .Impossible v := by
    rintro v rfl
    obtain ⟨k, rfl, hk⟩ := remove_imp hs
    cases e <;> simp only [removeEffect] at heff <;> (try split_ifs at heff) <;>
      simp only [Out.go.injEq, Prod.mk.injEq, reduceCtorEq, mvcc_txn.RemoveInput.Taken.injEq,
        and_false] at heff
    obtain ⟨-, rfl⟩ := heff; exact hk hn0
  have hpp : p ≠ .init ∧ pendTaken p = [] := by
    subst hnext; cases r <;> simp [removeNext, pendTaken]
  cases e <;> simp only [removeEffect] at heff <;> (try split_ifs at heff) <;>
    simp only [Out.go.injEq, Prod.mk.injEq, reduceCtorEq] at heff <;>
    obtain ⟨rfl, rfl⟩ := heff
  all_goals first
    | (exact inv_remove_gen h hx hpx hpp.1 hpp.2 rfl rfl rfl rfl rfl (fun _ _ => rfl) id
        (fun _ _ => rfl) (fun st hst => h.fin x st hst)
        (remove_loc hl hs hnext hr rfl rfl
          (fun hh => hh.elim (fun ⟨he, hi⟩ => by cases he <;> simpa using hi) hlv)
          (fun st hi => by cases hi <;> rfl)))
    | (rename_i ts
       exact inv_remove_gen h hx hpx hpp.1 hpp.2 rfl rfl rfl rfl rfl (fun _ _ => rfl) id
        (fun y hy => by simp [hy])
        (fun st hst => by simp at hst; subst hst; exact ⟨hl.2.2.2.2 ts rfl, ts, rfl⟩)
        (remove_loc hl hs hnext hr rfl rfl
          (fun hh => hh.elim (fun ⟨he, _⟩ => by cases he) hlv)
          (fun st hi => by cases hi)))
    | (exact inv_remove_gen h hx hpx hpp.1 hpp.2 rfl rfl rfl rfl rfl (fun y hy => by simp [hy])
        (fun hh => by simp at hh) (fun _ _ => rfl) (fun st hst => h.fin x st hst)
        (remove_loc hl hs hnext hr rfl rfl
          (fun hh => hh.elim (fun ⟨he, _⟩ => by cases he) (fun hh => by simp [remLive] at hh))
          (fun st hi => by cases hi)))
    | (have hs1 : s.modCell x (fun c => { c with dep_set := [] }) = s := by
         have hc : { s.cell x with dep_set := [] } = s.cell x := by
           rw [← hd0]
         simp only [Sys.modCell, hc, Function.update_eq_self]
       rw [hs1]
       exact inv_remove_gen h hx hpx hpp.1 hpp.2 rfl rfl rfl rfl rfl (fun _ _ => rfl) id
        (fun _ _ => rfl) (fun st hst => h.fin x st hst)
        (remove_loc hl hs hnext hr rfl rfl
          (fun hh => hh.elim (fun ⟨he, _⟩ => by cases he) hlv)
          (fun st hi => by cases hi)))

theorem ite_ok {α : Type} {p : Prop} [Decidable p] {a b : α} :
    (if p then (ok a : Result α) else ok b) = ok (if p then a else b) := by
  split_ifs <;> rfl

theorem usize_add_ok {x n : Usize} (h : x.val < n.val) : ∃ z, x + 1#usize = ok z := by
  rcases usize_add_cases x with hz | ⟨e, he⟩
  · exact hz
  · have := UScalar.add_equiv x 1#usize
    rw [he] at this; simp at this; scalar_tac

theorem reg_no_panic {ids : List U64} {s : Sys} {x a : U64} {found : Bool} (h : Inv ids s)
    (hpc : s.pc x = .lookup a found)
    (hor : Fails (mvcc_txn.register_dependency x a (depState s a found)) ∨
      ∃ act, mvcc_txn.register_dependency x a (depState s a found) = ok act ∧
        applyDep s x a found act = .panic) : False := by
  have hl := h.loc x; rw [hpc] at hl; simp only [LocAt] at hl
  obtain ⟨-, hax, hna⟩ := hl
  have hxa : x ≠ a := fun e => hax e.symm
  clear h hpc
  rcases hor with hf | ⟨act, hrd, hap⟩
  · cases found <;> cases hst : (s.cell a).state <;>
      simp_all [Fails, mvcc_txn.register_dependency, depState]
  · cases found <;> cases hst : (s.cell a).state <;>
      simp [mvcc_txn.register_dependency, depState, hxa, hst] at hrd <;> subst hrd <;>
      simp only [applyDep] at hap <;> (try split_ifs at hap) <;> simp_all

theorem wait_no_panic {s : Sys} {x : U64} {c : mvcc_txn.WaitCore} {e : mvcc_txn.WaitEffect}
    (hwp : WaitPh c e) (hf : Fails (mvcc_txn.WaitCore.step c (waitInput s x e))) : False := by
  rcases c with ⟨ph⟩
  rcases hwp with ⟨h1, rfl⟩ | ⟨h1, rfl⟩ | ⟨h1, rfl⟩ <;> simp only at h1 <;> subst h1 <;>
    simp [Fails, mvcc_txn.WaitCore.step, waitInput, mvcc_txn.WaitCore.finish, ite_ok] at hf

theorem next_abort_ok (c : mvcc_txn.DrainCore) :
    ∃ v, mvcc_txn.DrainCore.next_abort_now c = ok v := by
  simp [mvcc_txn.DrainCore.next_abort_now, ite_ok]

theorem drain_no_panic {ids : List U64} {s : Sys} {x : U64} {c : mvcc_txn.DrainCore}
    {m : DrainMem} {l : List U64} {e : mvcc_txn.DrainEffect} {n : Usize} (h : Inv ids s)
    (hpc : s.pc x = .drain c m e) (hperm : l.Perm (s.cell x).dep_set)
    (heff : drainEffect s x c.aborted m l n e = .panic) : False := by
  have hl := h.loc x; rw [hpc] at hl; simp only [LocAt] at hl
  obtain ⟨-, -, -, -, hok⟩ := hl
  have hget : ∀ (t : List U64) (pos : Nat) (idx : Usize), idx.val < t.length →
      (idx.val = 0 ∨ pos = idx.val) → ∃ b, t[walk pos idx]? = some b := by
    intro t pos idx hlt hw; rw [walk_eq hw]; exact ⟨_, List.getElem?_eq_getElem hlt⟩
  rcases m with _ | _ | ⟨t, pos, hh⟩ <;> cases e <;> simp only [DrainOk, WalkOk] at hok <;>
    simp only [drainEffect, reduceCtorEq] at heff
  all_goals first
    | (split_ifs at heff with hab
       exact (h.dep x x (hperm.mem_iff.mp hab.2)).2 rfl)
    | (obtain ⟨-, -, -, rfl, hlt, hw, hlen, -⟩ := hok
       obtain ⟨b, hb⟩ := hget t pos _ (by omega) hw
       rw [hb] at heff; simp at heff)
    | (obtain ⟨-, rfl, hlt, hw, hlen, -⟩ := hok
       obtain ⟨b, hb⟩ := hget t pos _ (by omega) hw
       rw [hb] at heff; simp at heff)
    | (split_ifs at heff)

theorem drain_no_fail {ids : List U64} {s s1 : Sys} {x : U64} {c : mvcc_txn.DrainCore}
    {m m' : DrainMem} {l : List U64} {e : mvcc_txn.DrainEffect} {n : Usize}
    {inp : mvcc_txn.DrainInput} (h : Inv ids s) (hpc : s.pc x = .drain c m e)
    (heff : drainEffect s x c.aborted m l n e = .go (s1, inp, m'))
    (hf : Fails (mvcc_txn.DrainCore.step c inp)) : False := by
  have hl := h.loc x; rw [hpc] at hl; simp only [LocAt] at hl
  obtain ⟨-, -, -, -, hok⟩ := hl
  rcases c with ⟨ph, ab, st, nn, ii⟩
  cases e
  case LockDepSet =>
    rcases m with _ | _ | ⟨t, pos, hh⟩ <;> simp only [DrainOk, WalkOk] at hok
    obtain ⟨rfl, -⟩ := hok
    simp only [drainEffect] at heff; split_ifs at heff
    simp only [Out.go.injEq, Prod.mk.injEq] at heff; obtain ⟨-, rfl, -⟩ := heff
    simp [Fails, mvcc_txn.DrainCore.step] at hf
  case TakeDependents =>
    rcases m with _ | _ | ⟨t, pos, hh⟩ <;> simp only [DrainOk, WalkOk] at hok
    obtain ⟨rfl, -⟩ := hok
    simp only [drainEffect] at heff; split_ifs at heff
    simp only [Out.go.injEq, Prod.mk.injEq] at heff; obtain ⟨-, rfl, -⟩ := heff
    cases ab <;>
      simp [Fails, mvcc_txn.DrainCore.step, mvcc_txn.DrainCore.next_abort_now, ite_ok] at hf
  case SetAbortNow idx =>
    rcases m with _ | _ | ⟨t, pos, hh⟩ <;> simp only [DrainOk, WalkOk] at hok
    obtain ⟨-, rfl, -, -, hlt, -⟩ := hok
    simp only [drainEffect] at heff; split at heff
    · simp at heff
    · simp only [Out.go.injEq, Prod.mk.injEq] at heff; obtain ⟨-, rfl, -⟩ := heff
      obtain ⟨z, hz⟩ := usize_add_ok hlt
      simp [Fails, mvcc_txn.DrainCore.step, hz, mvcc_txn.DrainCore.next_abort_now, ite_ok] at hf
  case StoreAborted =>
    rcases m with _ | _ | ⟨t, pos, hh⟩ <;> simp only [DrainOk, WalkOk] at hok
    obtain ⟨-, rfl, -⟩ := hok
    simp only [drainEffect] at heff
    simp only [Out.go.injEq, Prod.mk.injEq] at heff; obtain ⟨-, rfl, -⟩ := heff
    simp [Fails, mvcc_txn.DrainCore.step] at hf
  case UnlockDepSet =>
    rcases m with _ | _ | ⟨t, pos, hh⟩ <;> simp only [DrainOk, WalkOk] at hok
    obtain ⟨-, rfl, -⟩ := hok
    simp only [drainEffect] at heff
    simp only [Out.go.injEq, Prod.mk.injEq] at heff; obtain ⟨-, rfl, -⟩ := heff
    cases ab <;>
      simp [Fails, mvcc_txn.DrainCore.step, mvcc_txn.DrainCore.next_decrement, ite_ok] at hf
  case ReleaseCommitLock =>
    rcases m with _ | _ | ⟨t, pos, hh⟩ <;> simp only [DrainOk, WalkOk] at hok
    obtain ⟨rfl, -⟩ := hok
    simp only [drainEffect] at heff
    simp only [Out.go.injEq, Prod.mk.injEq] at heff; obtain ⟨-, rfl, -⟩ := heff
    simp [Fails, mvcc_txn.DrainCore.step, mvcc_txn.DrainCore.next_decrement, ite_ok] at hf
  case DecrementCounter idx =>
    rcases m with _ | _ | ⟨t, pos, hh⟩ <;> simp only [DrainOk, WalkOk] at hok
    obtain ⟨rfl, -, hlt, -⟩ := hok
    simp only [drainEffect] at heff; split at heff
    · simp at heff
    · simp only [Out.go.injEq, Prod.mk.injEq] at heff; obtain ⟨-, rfl, -⟩ := heff
      obtain ⟨z, hz⟩ := usize_add_ok hlt
      simp [Fails, mvcc_txn.DrainCore.step, hz, mvcc_txn.DrainCore.next_decrement, ite_ok] at hf

theorem remove_no_panic {ids : List U64} {s : Sys} {x : U64} {c : mvcc_txn.RemoveCore}
    {e : mvcc_txn.RemoveEffect} {b : Bool} {n : Usize} (h : Inv ids s)
    (hpc : s.pc x = .remove c e) (heff : removeEffect s x b n e = .panic) : False := by
  have hl := h.loc x; rw [hpc] at hl
  obtain ⟨-, -, hlv, -⟩ := hl
  clear h hpc
  cases e <;> simp only [removeEffect, reduceCtorEq] at heff <;> (try split_ifs at heff) <;>
    simp_all [remLive]

theorem remove_no_fail {ids : List U64} {s s1 : Sys} {x : U64} {c : mvcc_txn.RemoveCore}
    {e : mvcc_txn.RemoveEffect} {b : Bool} {n : Usize} {inp : mvcc_txn.RemoveInput}
    (h : Inv ids s) (hpc : s.pc x = .remove c e) (heff : removeEffect s x b n e = .go (s1, inp))
    (hf : Fails (mvcc_txn.RemoveCore.step c inp)) : False := by
  have hl := h.loc x; rw [hpc] at hl
  obtain ⟨-, hph, -⟩ := hl
  clear h hpc
  rcases c with ⟨ph, f, hc, ts⟩
  simp only at hph; subst hph
  cases e <;> simp only [removeEffect] at heff <;> (try split_ifs at heff) <;>
    simp only [Out.go.injEq, Prod.mk.injEq, reduceCtorEq] at heff <;> obtain ⟨-, rfl⟩ := heff <;>
    (try cases b) <;> cases hst : (s.cell x).state <;>
    simp [Fails, remPh, mvcc_txn.RemoveCore.step, mvcc_txn.RemoveCore.emit,
      mvcc_txn.RemoveCore.finish, ite_ok, hst] at hf

theorem inv_step {ids : List U64} {s s' : Sys} (h : Inv ids s) (hs : Step ids s s') :
    Inv ids s' := by
  cases hs with
  | begin x hx hi => exact inv_begin h hx hi
  | prepare x ts hi ha => exact inv_prepare h hi ha
  | speculate x a hi hspec => exact inv_speculate h hi hspec
  | lookup x a hi => exact inv_lookup h hi
  | register _ x a found act hpc hlk hrd hap => exact inv_register h hpc hlk hrd hap
  | registerPanic x a found hpc _ hor => exact (reg_no_panic h hpc hor).elim
  | waitStart x c0 c r hi _ h0 h1 => exact inv_waitStart h hi h0 h1
  | waitStartPanic x _ _ hf =>
    simp [Fails, mvcc_txn.WaitCore.new, mvcc_txn.WaitCore.step] at hf
  | wait x c c' e r hpc hst => exact inv_wait h hpc hst
  | waitPanic x c e hpc hf =>
    have hl := h.loc x; rw [hpc] at hl
    exact (wait_no_panic hl.2.2 hf).elim
  | commit x ts c0 c r hpc _ h0 h1 => exact inv_commit h hpc h0 h1
  | commitPanic x _ _ hf =>
    simp [Fails, mvcc_txn.DrainCore.commit, mvcc_txn.DrainCore.step,
      mvcc_txn.DrainCore.emit_lock] at hf
  | rollback x c0 c r hpc h0 h1 => exact inv_rollback h hpc h0 h1
  | rollbackPanic x hpc hf =>
    have hrun : Running s x := by
      rcases hpc with hpc | hpc <;> (have hl := h.loc x; rw [hpc] at hl; exact hl)
    simp only [Running, Open] at hrun
    rcases hrun.1.1 with hst | ⟨ts, hst⟩ <;>
      simp [Fails, mvcc_txn.DrainCore.abort, mvcc_txn.DrainCore.step,
        mvcc_txn.DrainCore.emit_lock, hst] at hf
  | drain _ x c c' m m' l e n inp r hpc hperm hn heff hst =>
    exact inv_drain h hpc hperm hn heff hst rfl
  | drainPanic x c m l e n hpc hperm _ heff => exact (drain_no_panic h hpc hperm heff).elim
  | drainFail _ x c m m' l e n inp hpc _ _ heff hf => exact (drain_no_fail h hpc heff hf).elim
  | terminate x hpc => exact inv_terminate h hpc
  | removeStart x c0 c r hpc h0 h1 => exact inv_removeStart h hpc h0 h1
  | removeStartPanic x _ hf =>
    simp [Fails, mvcc_txn.RemoveCore.new, mvcc_txn.RemoveCore.step,
      mvcc_txn.RemoveCore.emit] at hf
  | remove _ x c c' e b n inp r hpc hn heff hst => exact inv_remove h hpc hn heff hst rfl
  | removePanic x c e b n hpc _ heff => exact (remove_no_panic h hpc heff).elim
  | removeFail _ x c e b n inp hpc _ heff hf => exact (remove_no_fail h hpc heff hf).elim

theorem inv_reach {ids : List U64} {s : Sys} (h : Reach ids s) : Inv ids s := by
  induction h with
  | refl => exact inv_init ids
  | tail _ hst ih => exact inv_step ih hst

theorem dependent_of_aborted_never_proceeds_holds :
    MvccTxnProps.dependent_of_aborted_never_proceeds := by
  intro ids s b a hr _ hab
  have h := inv_reach hr
  cases hp : s.proceeded b a
  · rfl
  · obtain ⟨ts, hts⟩ := h.proceeded b a hp
    rcases h.aborted a hab with h1 | h1 <;> simp [h1] at hts

theorem proceed_only_after_dep_resolved_holds : MvccTxnProps.proceed_only_after_dep_resolved := by
  intro ids s b a hr hp; exact (inv_reach hr).proceeded b a hp

theorem finalized_cache_only_committed_holds : MvccTxnProps.finalized_cache_only_committed := by
  intro ids s x st hr hf; exact (inv_reach hr).fin x st hf

theorem no_panic_holds : MvccTxnProps.no_panic := by
  intro ids s x _ _ hr hp
  have := (inv_reach hr).loc x; rw [hp] at this; exact this

theorem counter_never_underflows_holds : MvccTxnProps.counter_never_underflows := by
  intro ids s a b c t pos hh idx hnd _ hr
  have h := inv_reach hr
  have hdd : ids.dedup = ids := List.dedup_eq_self.mpr hnd
  have hc : ∀ b, s.live b = true →
      (s.cell b).counter.val = ids.countP (fun a => decide (pending s a b)) := by
    intro b hb; rw [h.counter b hb, hdd]
  refine ⟨hc b, fun hpc hb hlive => ?_⟩
  rw [hc b hlive]
  have hl := h.loc a; rw [hpc] at hl
  obtain ⟨-, -, -, -, hd⟩ := hl
  simp only [DrainOk] at hd
  obtain ⟨-, -, -, hw, -⟩ := hd
  have hpend : pending s a b := by
    right; simp only [hpc, pendTaken]
    rw [walk_eq hw] at hb
    obtain ⟨hi, hbe⟩ := List.getElem?_eq_some_iff.mp hb
    rw [List.drop_eq_getElem_cons hi, hbe]; simp
  have ha : a ∈ ids := h.inIds a (by simp [hpc])
  intro h0
  have := List.countP_eq_zero.mp h0 a ha
  simp [hpend] at this

theorem zero_add_one : (0#usize) + 1#usize = ok 1#usize := by
  rcases usize_add_cases 0#usize with ⟨z, hz⟩ | ⟨e, he⟩
  · rw [hz]; have := usize_add_one hz
    congr 1; apply UScalar.eq_of_val_eq; simpa using this
  · have := UScalar.add_equiv (0#usize) 1#usize
    rw [he] at this; simp at this
    rcases System.Platform.numBits_eq with h | h <;> simp [h] at this

theorem dec_last (c : mvcc_txn.DrainCore) (hp : c.phase = .DecrementCounter) (hi : c.i = 0#usize)
    (hn : c.n = 1#usize) :
    mvcc_txn.DrainCore.step c .Ok = ok (.Done, { c with i := 1#usize, phase := .Done }) := by
  rcases c with ⟨ph, ab, st, n, i⟩
  simp only at hp hi hn; subst hp hi hn
  simp only [mvcc_txn.DrainCore.step, zero_add_one, bind_ok, mvcc_txn.DrainCore.next_decrement]
  simp

theorem abort_last (c : mvcc_txn.DrainCore) (hp : c.phase = .SetAbortNow) (hi : c.i = 0#usize)
    (hn : c.n = 1#usize) :
    mvcc_txn.DrainCore.step c .Ok =
      ok (.Emit .StoreAborted, { c with i := 1#usize, phase := .StoreAborted }) := by
  rcases c with ⟨ph, ab, st, n, i⟩
  simp only at hp hi hn; subst hp hi hn
  simp only [mvcc_txn.DrainCore.step, zero_add_one, bind_ok, mvcc_txn.DrainCore.next_abort_now]
  simp

theorem reach_tail {ids : List U64} {s s' : Sys} (h : Reach ids s) (hs : Step ids s s') :
    Reach ids s' := Relation.ReflTransGen.tail h hs

theorem nonvacuous_holds : MvccTxnProps.nonvacuous := by
  have r1 := reach_tail (ids := [1#u64, 2#u64]) Relation.ReflTransGen.refl
    (Step.begin _ 1#u64 (by simp) rfl)
  have r2 := reach_tail r1 (Step.begin _ 2#u64 (by simp) rfl)
  have r3 := reach_tail r2 (Step.prepare _ 1#u64 5#u64 rfl rfl)
  have r4 := reach_tail r3 (Step.prepare _ 2#u64 6#u64 rfl rfl)
  have r5 := reach_tail r4 (Step.speculate _ 2#u64 1#u64 rfl
    ⟨6#u64, .inr (.inr ⟨by decide, 5#u64, rfl, by decide⟩)⟩)
  have r6 := reach_tail r5 (Step.lookup _ 2#u64 1#u64 rfl)
  have r7 := reach_tail r6 (Step.register _ _ 2#u64 1#u64 _ _ rfl (fun _ => rfl) rfl rfl)
  refine ⟨?_, ?_⟩
  · have r8 := reach_tail r7 (Step.waitStart _ 1#u64 _ _ _ rfl ⟨5#u64, rfl⟩ rfl rfl)
    have r9 := reach_tail r8 (Step.wait _ 1#u64 _ _ _ _ rfl rfl)
    have r10 := reach_tail r9 (Step.wait _ 1#u64 _ _ _ _ rfl rfl)
    have r11 := reach_tail r10 (Step.wait _ 1#u64 _ _ _ _ rfl rfl)
    have r12 := reach_tail r11 (Step.commit _ 1#u64 7#u64 _ _ _ rfl ⟨5#u64, rfl⟩ rfl rfl)
    have r13 := reach_tail r12 (Step.drain _ _ 1#u64 _ _ _ _ [2#u64] _ 1#usize _ _ rfl
      (List.Perm.refl _) rfl rfl rfl)
    have r14 := reach_tail r13 (Step.drain _ _ 1#u64 _ _ _ _ [2#u64] _ 1#usize _ _ rfl
      (List.Perm.refl _) rfl rfl rfl)
    have r15 := reach_tail r14 (Step.drain _ _ 1#u64 _ _ _ _ [] _ 0#usize _ _ rfl
      (List.Perm.refl _) rfl rfl rfl)
    have r16 := reach_tail r15 (Step.drain _ _ 1#u64 _ _ _ _ [] _ 0#usize _ _ rfl
      (List.Perm.refl _) rfl rfl (dec_last _ rfl rfl rfl))
    have r17 := reach_tail r16 (Step.waitStart _ 2#u64 _ _ _ rfl ⟨6#u64, rfl⟩ rfl rfl)
    have r18 := reach_tail r17 (Step.wait _ 2#u64 _ _ _ _ rfl rfl)
    have r19 := reach_tail r18 (Step.wait _ 2#u64 _ _ _ _ rfl rfl)
    have r20 := reach_tail r19 (Step.wait _ 2#u64 _ _ _ _ rfl rfl)
    refine ⟨_, r20, ?_, rfl, ?_, rfl⟩
    · show Ev.registered 2#u64 1#u64 ∈
        [] ++ [Ev.registered 2#u64 1#u64] ++ [Ev.waited 1#u64 .Proceed] ++ [Ev.waited 2#u64 .Proceed]
      simp
    · exact List.mem_append_right _ (List.mem_singleton_self _)
  · have r8 := reach_tail r7 (Step.rollback _ 1#u64 _ _ _ (.inl rfl) rfl rfl)
    have r9 := reach_tail r8 (Step.drain _ _ 1#u64 _ _ _ _ [2#u64] _ 1#usize _ _ rfl
      (List.Perm.refl _) rfl rfl rfl)
    have r10 := reach_tail r9 (Step.drain _ _ 1#u64 _ _ _ _ [2#u64] _ 1#usize _ _ rfl
      (List.Perm.refl _) rfl rfl rfl)
    have r11 := reach_tail r10 (Step.drain _ _ 1#u64 _ _ _ _ [] _ 0#usize _ _ rfl
      (List.Perm.refl _) rfl rfl (abort_last _ rfl rfl rfl))
    have r12 := reach_tail r11 (Step.drain _ _ 1#u64 _ _ _ _ [] _ 0#usize _ _ rfl
      (List.Perm.refl _) rfl rfl rfl)
    have r13 := reach_tail r12 (Step.waitStart _ 2#u64 _ _ _ rfl ⟨6#u64, rfl⟩ rfl rfl)
    have r14 := reach_tail r13 (Step.wait _ 2#u64 _ _ _ _ rfl rfl)
    refine ⟨_, r14, ?_, rfl, ?_⟩
    · show Ev.registered 2#u64 1#u64 ∈
        [] ++ [Ev.registered 2#u64 1#u64] ++ [Ev.waited 2#u64 .Abort]
      simp
    · exact List.mem_append_right _ (List.mem_singleton_self _)

end TursoProtocols.Proofs.MvccTxn
