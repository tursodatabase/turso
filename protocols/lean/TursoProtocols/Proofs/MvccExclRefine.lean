import TursoProtocols.Proofs.MvccExcl
import TursoProtocols.Trusted.MvccExclProps

/-! # The model runs the steps of the spec

Each step of the model in `Trusted/MvccExclModel.lean`, which runs the
extracted Rust `step`, is a step of the spec in `MvccExclSpec.lean` (with the
CAS under the clock lock). Then the invariant of the spec gives
`exclusive_serial` for the model. -/

namespace TursoProtocols.MvccExclRefine
open Aeneas Aeneas.Std Result turso_protocols TursoProtocols.MvccExcl
open TursoProtocols.MvccExclProofs (acquire_ok release_ok prepare_state_ok publish_ok
  commit_conflict_ok committed_since_begin_ok)

/-- The phase of the model as a `Pc` of the spec. -/
def absPc : mvcc_exclusive.Phase → MvccExclSpec.Pc
  | .NotStarted => .notStarted
  | .Active => .active
  | .AcquireScan next => .acqScan next.val
  | .Holding => .holding
  | .Prepared c ts => .prepared c ts
  | .Committing ts => .committing ts
  | .Publishing ts => .publishing ts
  | .Releasing => .releasing
  | .Finished => .finished
  | .Removed => .removed

def absTx (t : mvcc_exclusive.Tx) : MvccExclSpec.Tx :=
  ⟨absPc t.phase, t.state, t.begin_ts, t.has_writes⟩

def abs (s : Sys) : MvccExclSpec.Sys :=
  ⟨s.shared.clock, s.shared.clock_lock, s.shared.exclusive_tx, s.shared.last_committed,
    fun y => absTx (s.tx y)⟩

theorem abs_init : abs init = MvccExclSpec.init := by
  simp only [abs, init, MvccExclSpec.init, absTx, mvcc_exclusive.INITIAL_SHARED,
    mvcc_exclusive.INITIAL_TX, absPc]

theorem abs_after (s : Sys) (x : U64) (sh : mvcc_exclusive.Shared) (t : mvcc_exclusive.Tx) :
    abs (s.after x sh t) =
      { (abs s).set x (absTx t) with
        clock := sh.clock, lock := sh.clock_lock, excl := sh.exclusive_tx,
        lastCommitted := sh.last_committed } := by
  simp only [abs, MvccExclSpec.Sys.set, MvccExclSpec.Sys.mk.injEq]
  refine ⟨rfl, rfl, rfl, rfl, ?_⟩
  funext y
  by_cases hy : y = x
  · subst hy; simp [Sys.after]
  · simp [Sys.after, hy]

theorem add_one_bind {β : Type} {a : U64} {f : U64 → Result β} {b : β}
    (h : (do let i ← a + 1#u64; f i) = ok b) :
    ∃ i, a.val + 1 = i.val ∧ f i = ok b := by
  have hq := UScalar.add_equiv a 1#u64
  revert h hq
  generalize a + 1#u64 = r
  cases r with
  | ret z => intro h hq; simp at h hq; exact ⟨z, hq.2.1.symm, h⟩
  | vis e k => intro h; simp at h
  | div => intro h; simp at h

theorem inMap_abs (s : Sys) (y : U64) : (abs s).inMap y ↔ s.inMap y := by
  cases h : (s.tx y).phase <;>
    simp [MvccExclSpec.Sys.inMap, Sys.inMap, abs, absTx, absPc, h]

theorem step_of_eq {txIds : List U64} {a b c : MvccExclSpec.Sys} (h : MvccExclSpec.Step txIds a b)
    (e : b = c) : MvccExclSpec.Step txIds a c := e ▸ h

theorem step_refines {txIds : List U64} {s s' : Sys} (hs : Step txIds s s') :
    MvccExclSpec.Step txIds (abs s) (abs s') := by
  cases hs with
  | step x ev sh t hx hal h =>
    rw [abs_after]
    cases ev with
    | Begin =>
      cases hp : (s.tx x).phase <;> simp [mvcc_exclusive.step, hp] at h
      cases hl : s.shared.clock_lock <;> simp [hl] at h
      split_ifs at h with h1 <;> try (simp at h; done)
      obtain ⟨i, hi, h⟩ := add_one_bind h
      simp at h
      obtain ⟨rfl, rfl⟩ := h
      refine step_of_eq (MvccExclSpec.Step.begin (abs s) x _ hx h1
        (by simp [abs, absTx, absPc, hp]) (by simpa [abs] using hl) hi) ?_
      simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hl]
    | Write =>
      cases hp : (s.tx x).phase <;> simp [mvcc_exclusive.step, hp] at h
      case Active =>
        obtain ⟨rfl, rfl⟩ := h
        refine step_of_eq (MvccExclSpec.Step.write (abs s) x
          (Or.inl (by simp [abs, absTx, absPc, hp]))) ?_
        simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp]
      case Holding =>
        obtain ⟨rfl, rfl⟩ := h
        refine step_of_eq (MvccExclSpec.Step.write (abs s) x
          (Or.inr (by simp [abs, absTx, absPc, hp]))) ?_
        simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp]
    | Acquire =>
      cases hp : (s.tx x).phase <;> simp [mvcc_exclusive.step, hp] at h
      cases hl : s.shared.clock_lock <;> simp [hl] at h
      obtain ⟨i, hi, h⟩ := add_one_bind h
      by_cases he : s.shared.exclusive_tx = mvcc_exclusive.NO_EXCLUSIVE_TX
      · simp [mvcc_exclusive.acquire, he] at h
        obtain ⟨rfl, rfl⟩ := h
        refine step_of_eq (MvccExclSpec.Step.cas (abs s) x i x
          (by simp [abs, absTx, absPc, hp]) (by simp [acquire_ok, abs, he])
          (by simpa [abs] using hl) hi) ?_
        simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp, hl]
      · simp [mvcc_exclusive.acquire, he] at h
        obtain ⟨rfl, rfl⟩ := h
        refine step_of_eq (MvccExclSpec.Step.casFail (abs s) x i
          (by simp [abs, absTx, absPc, hp]) (by simp [acquire_ok, abs, he])
          (by simpa [abs] using hl) hi) ?_
        simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp, hl]
    | ScanEntry y o =>
      cases hp : (s.tx x).phase <;> simp [mvcc_exclusive.step, hp] at h
      case AcquireScan next =>
      obtain ⟨rfl, hskip⟩ := hal
      have hskip' : ∀ e ∈ txIds, next.val ≤ e.val → e.val < y.val → ¬(abs s).inMap e :=
        fun e he h1 h2 hm => hskip next hp e he h1 h2 ((inMap_abs s e).1 hm)
      by_cases hlt : y.val < next.val
      · simp [hlt] at h
      have hny : next.val ≤ y.val := by omega
      rw [if_neg hlt] at h
      obtain ⟨b, hb⟩ : ∃ b, mvcc_exclusive.blocks_acquire x (some (s.tx x).begin_ts) y
          (s.tx y).state = ok b := by
        unfold mvcc_exclusive.blocks_acquire
        split
        · exact ⟨_, rfl⟩
        · cases (s.tx y).state <;> simp
      have hsc := MvccExclSpec.Step.scan (txIds := txIds) (abs s) x y next.val b
        (if s.shared.exclusive_tx = x then some mvcc_exclusive.NO_EXCLUSIVE_TX else none)
        (by simp [abs, absTx, absPc, hp]) hny hskip' (by simpa [abs, absTx] using hb)
        ((release_ok _ _ _).2 rfl)
      by_cases hblk : s.inMap y ∧ b = true
      · obtain ⟨hlv, rfl⟩ := hblk
        rw [ite_eq_left ⟨(inMap_abs s y).2 hlv, rfl⟩] at hsc
        simp [Sys.mapEntry, hlv, hb] at h
        by_cases he : s.shared.exclusive_tx = x
        · simp [mvcc_exclusive.released, mvcc_exclusive.release, he] at h
          obtain ⟨rfl, rfl⟩ := h
          refine step_of_eq hsc ?_
          simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp, he]
        · simp [mvcc_exclusive.released, mvcc_exclusive.release, he] at h
          obtain ⟨rfl, rfl⟩ := h
          refine step_of_eq hsc ?_
          simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp, he]
      · rw [ite_eq_right (fun hc => hblk ⟨(inMap_abs s y).1 hc.1, hc.2⟩)] at hsc
        by_cases hlv : s.inMap y
        · have hbf : b = false := by cases b <;> simp_all
          subst hbf
          simp [Sys.mapEntry, hlv, hb] at h
          obtain ⟨i, hi, h⟩ := add_one_bind h
          simp at h
          obtain ⟨rfl, rfl⟩ := h
          refine step_of_eq hsc ?_
          simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp, hi]
        · simp [Sys.mapEntry, hlv] at h
          obtain ⟨i, hi, h⟩ := add_one_bind h
          simp at h
          obtain ⟨rfl, rfl⟩ := h
          refine step_of_eq hsc ?_
          simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp, hi]
    | ScanDone =>
      cases hp : (s.tx x).phase <;> simp [mvcc_exclusive.step, hp] at h
      case AcquireScan next =>
      have hsc := MvccExclSpec.Step.check (txIds := txIds) (abs s) x next.val
        (decide ((s.tx x).begin_ts.val < s.shared.last_committed.val))
        (if s.shared.exclusive_tx = x then some mvcc_exclusive.NO_EXCLUSIVE_TX else none)
        (by simp [abs, absTx, absPc, hp])
        (fun e he h1 hm => hal next hp e he h1 ((inMap_abs s e).1 hm)) (by simp [abs, absTx])
        ((release_ok _ _ _).2 rfl)
      by_cases hlt : (s.tx x).begin_ts.val < s.shared.last_committed.val
      · by_cases he : s.shared.exclusive_tx = x
        · simp [mvcc_exclusive.committed_since_begin, mvcc_exclusive.released,
            mvcc_exclusive.release, hlt, he] at h
          obtain ⟨rfl, rfl⟩ := h
          refine step_of_eq hsc ?_
          simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp, hlt, he]
        · simp [mvcc_exclusive.committed_since_begin, mvcc_exclusive.released,
            mvcc_exclusive.release, hlt, he] at h
          obtain ⟨rfl, rfl⟩ := h
          refine step_of_eq hsc ?_
          simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp, hlt, he]
      · simp [mvcc_exclusive.committed_since_begin, hlt] at h
        obtain ⟨rfl, rfl⟩ := h
        refine step_of_eq hsc ?_
        simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp, hlt]
    | GiveUp =>
      cases hp : (s.tx x).phase <;> simp [mvcc_exclusive.step, hp] at h
      have hsc := MvccExclSpec.Step.giveUp (txIds := txIds) (abs s) x
        (if s.shared.exclusive_tx = x then some mvcc_exclusive.NO_EXCLUSIVE_TX else none)
        (by simp [abs, absTx, absPc, hp]) ((release_ok _ _ _).2 rfl)
      by_cases he : s.shared.exclusive_tx = x
      · simp [mvcc_exclusive.released, mvcc_exclusive.release, he] at h
        obtain ⟨rfl, rfl⟩ := h
        refine step_of_eq hsc ?_
        simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp, he]
      · simp [mvcc_exclusive.released, mvcc_exclusive.release, he] at h
        obtain ⟨rfl, rfl⟩ := h
        refine step_of_eq hsc ?_
        simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp, he]
    | Release =>
      cases hp : (s.tx x).phase <;> simp [mvcc_exclusive.step, hp] at h
      have hsc := MvccExclSpec.Step.release (txIds := txIds) (abs s) x
        (if s.shared.exclusive_tx = x then some mvcc_exclusive.NO_EXCLUSIVE_TX else none)
        (by simp [abs, absTx, absPc, hp]) ((release_ok _ _ _).2 rfl)
      by_cases he : s.shared.exclusive_tx = x
      · simp [mvcc_exclusive.released, mvcc_exclusive.release, he] at h
        obtain ⟨rfl, rfl⟩ := h
        refine step_of_eq hsc ?_
        simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp, he]
      · simp [mvcc_exclusive.released, mvcc_exclusive.release, he] at h
        obtain ⟨rfl, rfl⟩ := h
        refine step_of_eq hsc ?_
        simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp, he]
    | PrepareCheck =>
      obtain ⟨c, hc⟩ : ∃ c, mvcc_exclusive.commit_conflict s.shared.exclusive_tx x = ok c := by
        unfold mvcc_exclusive.commit_conflict; split <;> simp
      cases hp : (s.tx x).phase <;> simp [mvcc_exclusive.step, hp] at h
      all_goals
        cases hl : s.shared.clock_lock <;> simp [hl, hc] at h
        obtain ⟨i, hi, h⟩ := add_one_bind h
        simp at h
        obtain ⟨rfl, rfl⟩ := h
        refine step_of_eq (MvccExclSpec.Step.prepCheck (abs s) x i c
          (by simp [abs, absTx, absPc, hp]) (by simpa [abs] using hl) hi
          (by simpa [abs] using hc)) ?_
        simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp, hl]
    | PrepareStore sc =>
      cases hp : (s.tx x).phase <;> simp [mvcc_exclusive.step, hp] at h
      case Prepared c ts =>
        have hr := (prepare_state_ok c sc (!(s.tx x).has_writes) ts _).2 rfl
        have hsc := MvccExclSpec.Step.prepStore (txIds := txIds) (abs s) x ts c sc _
          (by simp [abs, absTx, absPc, hp]) (by simpa [abs, absTx] using hr)
        cases c <;> cases sc <;> cases hw : (s.tx x).has_writes <;>
          simp [mvcc_exclusive.prepare_state, hw] at h <;>
          obtain ⟨rfl, rfl⟩ := h <;>
          refine step_of_eq hsc ?_ <;>
          simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp, hw]
    | Commit =>
      cases hp : (s.tx x).phase <;> simp [mvcc_exclusive.step, hp] at h
      case Committing ts =>
        have hsc := MvccExclSpec.Step.commit (txIds := txIds) (abs s) x ts (s.tx x).has_writes
          (by simp [abs, absTx, absPc, hp]) (fun hw => by simpa [abs, absTx] using hw)
        cases hw : (s.tx x).has_writes <;> simp [hw] at h <;>
          obtain ⟨rfl, rfl⟩ := h <;>
          refine step_of_eq hsc ?_ <;>
          simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp, hw]
    | AbortPrepared =>
      cases hp : (s.tx x).phase <;> simp [mvcc_exclusive.step, hp] at h
      case Committing ts =>
        obtain ⟨rfl, rfl⟩ := h
        refine step_of_eq (MvccExclSpec.Step.abortPrepared (abs s) x ts
          (by simp [abs, absTx, absPc, hp])) ?_
        simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp]
    | Publish =>
      cases hp : (s.tx x).phase <;> simp [mvcc_exclusive.step, hp] at h
      case Publishing ts =>
        have hsc := MvccExclSpec.Step.publish (txIds := txIds) (abs s) x ts
          (if s.shared.last_committed < ts then some ts else none)
          (by simp [abs, absTx, absPc, hp]) ((publish_ok _ _ _).2 rfl)
        by_cases hlt : s.shared.last_committed < ts
        · simp [mvcc_exclusive.publish, hlt] at h
          obtain ⟨rfl, rfl⟩ := h
          refine step_of_eq hsc ?_
          simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp, hlt]
        · simp [mvcc_exclusive.publish, hlt] at h
          obtain ⟨rfl, rfl⟩ := h
          refine step_of_eq hsc ?_
          simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp, hlt]
    | Rollback =>
      cases hp : (s.tx x).phase <;> simp [mvcc_exclusive.step, hp] at h
      case Active =>
        obtain ⟨rfl, rfl⟩ := h
        refine step_of_eq (MvccExclSpec.Step.rollback (abs s) x
          (Or.inl (by simp [abs, absTx, absPc, hp]))) ?_
        simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp]
      case Holding =>
        obtain ⟨rfl, rfl⟩ := h
        refine step_of_eq (MvccExclSpec.Step.rollback (abs s) x
          (Or.inr (by simp [abs, absTx, absPc, hp]))) ?_
        simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp]
    | Remove =>
      cases hp : (s.tx x).phase <;> simp [mvcc_exclusive.step, hp] at h
      obtain ⟨rfl, rfl⟩ := h
      refine step_of_eq (MvccExclSpec.Step.remove (abs s) x
        (by simp [abs, absTx, absPc, hp])) ?_
      simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp]

theorem reach_refines {txIds : List U64} {s : Sys} (h : Reach txIds s) :
    MvccExclSpec.Reach txIds (abs s) := by
  induction h with
  | init => rw [abs_init]; exact .init
  | step _ _ _ hs ih => exact .step _ _ ih (step_refines hs)

theorem exclusive_serial_holds : MvccExclProps.exclusive_serial := by
  intro txIds s x y ex ey hr hxy hex hx hy hw
  exact MvccExclProofs.spec_serial (reach_refines hr) hxy hex hx hy hw

theorem reachNext {txIds : List U64} {s s' : Sys} (h : Reach txIds s)
    (hs : Step txIds s s') : Reach txIds s' :=
  Reach.step _ _ h hs

theorem add_one_ok {a b : U64} (h : a.val + 1 = b.val) : a + 1#u64 = ok b := by
  have hq := UScalar.add_equiv a 1#u64
  revert hq
  generalize a + 1#u64 = r
  cases r with
  | ret z => intro hq; simp at hq; simp; exact UScalar.eq_of_val_eq (by omega)
  | vis e k =>
    intro hq
    cases e with
    | fail _ => simp [UScalar.inBounds] at hq; have := b.hBounds; simp at this; omega
  | div => intro hq; simp at hq

theorem add_0 : 0#u64 + 1#u64 = ok 1#u64 := add_one_ok (by decide)
theorem add_1 : 1#u64 + 1#u64 = ok 2#u64 := add_one_ok (by decide)
theorem add_2 : 2#u64 + 1#u64 = ok 3#u64 := add_one_ok (by decide)
theorem add_3 : 3#u64 + 1#u64 = ok 4#u64 := add_one_ok (by decide)
theorem add_4 : 4#u64 + 1#u64 = ok 5#u64 := add_one_ok (by decide)

/-- Computes one step of a concrete trace: `step` gives `ok (some (sh, t))`. -/
macro "step_ok" : tactic => `(tactic| (
  simp [mvcc_exclusive.step, Sys.after, Sys.mapEntry, Sys.inMap, init,
    mvcc_exclusive.INITIAL_SHARED, mvcc_exclusive.INITIAL_TX, TursoProtocols.MvccExclProofs.noex_val,
    add_0, add_1, add_2, add_3, add_4, mvcc_exclusive.acquire, mvcc_exclusive.release,
    mvcc_exclusive.released, mvcc_exclusive.commit_conflict, mvcc_exclusive.prepare_state,
    mvcc_exclusive.publish, mvcc_exclusive.blocks_acquire,
    mvcc_exclusive.committed_since_begin, Function.update]
  exact ⟨rfl, rfl⟩))

/-- Computes a fact of the state at the end of a concrete trace. -/
macro "state_ok" : tactic => `(tactic| (
  simp [Sys.after, Sys.scanAgreesWithMap, init, mvcc_exclusive.INITIAL_SHARED, mvcc_exclusive.INITIAL_TX, TursoProtocols.MvccExclProofs.noex_val,
    Function.update]))

/-- 2 writes and commits, and then 1 takes `exclusive_tx` and commits without
writes. 1 still holds `exclusive_tx` at the end. -/
theorem nonvacuous_exclusive_holds : MvccExclProps.nonvacuous_exclusive := by
  have r0 := Reach.init (txIds := [1#u64, 2#u64])
  have r1 := reachNext r0 (Step.step _ 2#u64 .Begin _ _ (by decide) trivial (by step_ok))
  have r2 := reachNext r1 (Step.step _ 2#u64 .Write _ _ (by decide) trivial (by step_ok))
  have r3 := reachNext r2
    (Step.step _ 2#u64 .PrepareCheck _ _ (by decide) trivial (by step_ok))
  have r4 := reachNext r3
    (Step.step _ 2#u64 (.PrepareStore false) _ _ (by decide) trivial (by step_ok))
  have r5 := reachNext r4 (Step.step _ 2#u64 .Commit _ _ (by decide) trivial (by step_ok))
  have r6 := reachNext r5 (Step.step _ 2#u64 .Publish _ _ (by decide) trivial (by step_ok))
  have r7 := reachNext r6 (Step.step _ 2#u64 .Release _ _ (by decide) trivial (by step_ok))
  have r8 := reachNext r7 (Step.step _ 1#u64 .Begin _ _ (by decide) trivial (by step_ok))
  have r9 := reachNext r8 (Step.step _ 1#u64 .Acquire _ _ (by decide) trivial (by step_ok))
  have r10 := reachNext r9 (Step.step _ 1#u64 (.ScanEntry 1#u64 _) _ _ (by decide)
    ⟨rfl, by state_ok⟩ (by step_ok))
  have r11 := reachNext r10 (Step.step _ 1#u64 (.ScanEntry 2#u64 _) _ _ (by decide)
    ⟨rfl, by state_ok⟩ (by step_ok))
  have r12 := reachNext r11
    (Step.step _ 1#u64 .ScanDone _ _ (by decide) (by state_ok) (by step_ok))
  have r13 := reachNext r12
    (Step.step _ 1#u64 .PrepareCheck _ _ (by decide) trivial (by step_ok))
  have r14 := reachNext r13
    (Step.step _ 1#u64 (.PrepareStore false) _ _ (by decide) trivial (by step_ok))
  have r15 := reachNext r14 (Step.step _ 1#u64 .Commit _ _ (by decide) trivial (by step_ok))
  exact ⟨_, r15, by state_ok, ⟨4#u64, by state_ok⟩, ⟨1#u64, by state_ok⟩, by state_ok⟩

end TursoProtocols.MvccExclRefine
