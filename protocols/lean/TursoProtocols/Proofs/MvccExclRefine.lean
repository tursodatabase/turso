import TursoProtocols.Proofs.MvccExcl
import TursoProtocols.Trusted.MvccExclProps

/-! # The model runs the steps of the spec

Each step of the model in `Trusted/MvccExclModel.lean`, which runs the
extracted Rust `step`, is a step of the spec in `MvccExclSpec.lean` (with the
CAS under the clock lock). Then the invariant of the spec gives
`exclusive_alone` for each run of the model. -/

namespace TursoProtocols.MvccExclRefine
open Aeneas Aeneas.Std Result turso_protocols TursoProtocols.MvccExcl TursoProtocols.Mvcc
open TursoProtocols.MvccExclProofs (acquire_ok release_ok prepare_state_ok publish_ok
  commit_conflict_ok committed_since_begin_ok)

/-- The phase of the model as a `Pc` of the spec. -/
def absPc : mvcc.Phase → MvccExclSpec.Pc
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

def absTx (t : mvcc.Tx) : MvccExclSpec.Tx :=
  ⟨absPc t.phase, t.state, t.begin_ts, t.has_writes⟩

def abs (s : Sys) : MvccExclSpec.Sys :=
  ⟨s.shared.clock, s.shared.clock_lock, s.shared.exclusive_tx, s.shared.last_committed,
    fun y => absTx (s.tx y)⟩

theorem abs_init : abs init = MvccExclSpec.init := by
  simp only [abs, init, MvccExclSpec.init, absTx, mvcc.INITIAL_SHARED,
    mvcc.INITIAL_TX, absPc]

theorem abs_after (s : Sys) (x : U64) (sh : mvcc.Shared) (t : mvcc.Tx) :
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

theorem step_of_eq {a b c : MvccExclSpec.Sys} (h : MvccExclSpec.Step a b)
    (e : b = c) : MvccExclSpec.Step a c := e ▸ h

theorem step_refines {s s' : Sys} {x : U64} {ev : mvcc.Event}
    {r : Option mvcc.AcquireResult} (hs : Step s x ev r s') :
    MvccExclSpec.Step (abs s) (abs s') := by
  cases hs with
  | step sh t _ hal h =>
    rw [abs_after]
    cases ev with
    | BeginTx =>
      cases hp : (s.tx x).phase <;> simp [mvcc.step, hp] at h
      cases hl : s.shared.clock_lock <;> simp [hl] at h
      split_ifs at h with h1 <;> try (simp at h; done)
      obtain ⟨i, hi, h⟩ := add_one_bind h
      simp at h
      obtain ⟨rfl, rfl, rfl⟩ := h
      refine step_of_eq (MvccExclSpec.Step.begin (abs s) x _ h1
        (by simp [abs, absTx, absPc, hp]) (by simpa [abs] using hl) hi) ?_
      simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hl]
    | WriteRow =>
      cases hp : (s.tx x).phase <;> simp [mvcc.step, hp] at h
      case Active =>
        obtain ⟨rfl, rfl, rfl⟩ := h
        refine step_of_eq (MvccExclSpec.Step.write (abs s) x
          (Or.inl (by simp [abs, absTx, absPc, hp]))) ?_
        simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp]
      case Holding =>
        obtain ⟨rfl, rfl, rfl⟩ := h
        refine step_of_eq (MvccExclSpec.Step.write (abs s) x
          (Or.inr (by simp [abs, absTx, absPc, hp]))) ?_
        simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp]
    | CallAcquireExclusiveTx =>
      cases hp : (s.tx x).phase <;> simp [mvcc.step, hp] at h
      cases hl : s.shared.clock_lock <;> simp [hl] at h
      obtain ⟨i, hi, h⟩ := add_one_bind h
      by_cases he : s.shared.exclusive_tx = mvcc.NO_EXCLUSIVE_TX
      · simp [mvcc.acquire, he] at h
        obtain ⟨rfl, rfl, rfl⟩ := h
        refine step_of_eq (MvccExclSpec.Step.cas (abs s) x i x
          (by simp [abs, absTx, absPc, hp]) (by simp [acquire_ok, abs, he])
          (by simpa [abs] using hl) hi) ?_
        simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp, hl]
      · simp [mvcc.acquire, he] at h
        obtain ⟨rfl, rfl, rfl⟩ := h
        refine step_of_eq (MvccExclSpec.Step.casFail (abs s) x i
          (by simp [abs, absTx, absPc, hp]) (by simp [acquire_ok, abs, he])
          (by simpa [abs] using hl) hi) ?_
        simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp, hl]
    | AcquireScanTx y o =>
      cases hp : (s.tx x).phase <;> simp [mvcc.step, hp] at h
      case AcquireScan next =>
      obtain ⟨rfl, hskip⟩ := hal
      have hskip' : ∀ e : U64, next.val ≤ e.val → e.val < y.val → ¬(abs s).inMap e :=
        fun e h1 h2 hm => hskip next hp e h1 h2 ((inMap_abs s e).1 hm)
      by_cases hlt : y.val < next.val
      · simp [hlt] at h
      have hny : next.val ≤ y.val := by omega
      rw [if_neg hlt] at h
      obtain ⟨b, hb⟩ : ∃ b, mvcc.blocks_acquire x (some (s.tx x).begin_ts) y
          (s.tx y).state = ok b := by
        unfold mvcc.blocks_acquire
        split
        · exact ⟨_, rfl⟩
        · cases (s.tx y).state <;> simp
      have hsc := MvccExclSpec.Step.scan (abs s) x y next.val b
        (if s.shared.exclusive_tx = x then some mvcc.NO_EXCLUSIVE_TX else none)
        (by simp [abs, absTx, absPc, hp]) hny hskip' (by simpa [abs, absTx] using hb)
        ((release_ok _ _ _).2 rfl)
      by_cases hblk : s.inMap y ∧ b = true
      · obtain ⟨hlv, rfl⟩ := hblk
        rw [ite_eq_left ⟨(inMap_abs s y).2 hlv, rfl⟩] at hsc
        simp [Sys.mapEntry, hlv, hb] at h
        by_cases he : s.shared.exclusive_tx = x
        · simp [mvcc.released, mvcc.release, he] at h
          obtain ⟨rfl, rfl, rfl⟩ := h
          refine step_of_eq hsc ?_
          simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp, he]
        · simp [mvcc.released, mvcc.release, he] at h
          obtain ⟨rfl, rfl, rfl⟩ := h
          refine step_of_eq hsc ?_
          simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp, he]
      · rw [ite_eq_right (fun hc => hblk ⟨(inMap_abs s y).1 hc.1, hc.2⟩)] at hsc
        by_cases hlv : s.inMap y
        · have hbf : b = false := by cases b <;> simp_all
          subst hbf
          simp [Sys.mapEntry, hlv, hb] at h
          obtain ⟨i, hi, h⟩ := add_one_bind h
          simp at h
          obtain ⟨rfl, rfl, rfl⟩ := h
          refine step_of_eq hsc ?_
          simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp, hi]
        · simp [Sys.mapEntry, hlv] at h
          obtain ⟨i, hi, h⟩ := add_one_bind h
          simp at h
          obtain ⟨rfl, rfl, rfl⟩ := h
          refine step_of_eq hsc ?_
          simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp, hi]
    | AcquireCheckLastCommit =>
      cases hp : (s.tx x).phase <;> simp [mvcc.step, hp] at h
      case AcquireScan next =>
      have hsc := MvccExclSpec.Step.check (abs s) x next.val
        (decide ((s.tx x).begin_ts.val < s.shared.last_committed.val))
        (if s.shared.exclusive_tx = x then some mvcc.NO_EXCLUSIVE_TX else none)
        (by simp [abs, absTx, absPc, hp])
        (fun e h1 hm => hal next hp e h1 ((inMap_abs s e).1 hm)) (by simp [abs, absTx])
        ((release_ok _ _ _).2 rfl)
      by_cases hlt : (s.tx x).begin_ts.val < s.shared.last_committed.val
      · by_cases he : s.shared.exclusive_tx = x
        · simp [mvcc.committed_since_begin, mvcc.released,
            mvcc.release, hlt, he] at h
          obtain ⟨rfl, rfl, rfl⟩ := h
          refine step_of_eq hsc ?_
          simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp, hlt, he]
        · simp [mvcc.committed_since_begin, mvcc.released,
            mvcc.release, hlt, he] at h
          obtain ⟨rfl, rfl, rfl⟩ := h
          refine step_of_eq hsc ?_
          simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp, hlt, he]
      · simp [mvcc.committed_since_begin, hlt] at h
        obtain ⟨rfl, rfl, rfl⟩ := h
        refine step_of_eq hsc ?_
        simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp, hlt]
    | GiveUpExclusiveTx =>
      cases hp : (s.tx x).phase <;> simp [mvcc.step, hp] at h
      have hsc := MvccExclSpec.Step.giveUp (abs s) x
        (if s.shared.exclusive_tx = x then some mvcc.NO_EXCLUSIVE_TX else none)
        (by simp [abs, absTx, absPc, hp]) ((release_ok _ _ _).2 rfl)
      by_cases he : s.shared.exclusive_tx = x
      · simp [mvcc.released, mvcc.release, he] at h
        obtain ⟨rfl, rfl, rfl⟩ := h
        refine step_of_eq hsc ?_
        simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp, he]
      · simp [mvcc.released, mvcc.release, he] at h
        obtain ⟨rfl, rfl, rfl⟩ := h
        refine step_of_eq hsc ?_
        simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp, he]
    | ReleaseExclusiveTx =>
      cases hp : (s.tx x).phase <;> simp [mvcc.step, hp] at h
      have hsc := MvccExclSpec.Step.release (abs s) x
        (if s.shared.exclusive_tx = x then some mvcc.NO_EXCLUSIVE_TX else none)
        (by simp [abs, absTx, absPc, hp]) ((release_ok _ _ _).2 rfl)
      by_cases he : s.shared.exclusive_tx = x
      · simp [mvcc.released, mvcc.release, he] at h
        obtain ⟨rfl, rfl, rfl⟩ := h
        refine step_of_eq hsc ?_
        simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp, he]
      · simp [mvcc.released, mvcc.release, he] at h
        obtain ⟨rfl, rfl, rfl⟩ := h
        refine step_of_eq hsc ?_
        simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp, he]
    | CommitTakeTimestamp =>
      obtain ⟨c, hc⟩ : ∃ c, mvcc.commit_conflict s.shared.exclusive_tx x = ok c := by
        unfold mvcc.commit_conflict; split <;> simp
      cases hp : (s.tx x).phase <;> simp [mvcc.step, hp] at h
      all_goals
        cases hl : s.shared.clock_lock <;> simp [hl, hc] at h
        obtain ⟨i, hi, h⟩ := add_one_bind h
        simp at h
        obtain ⟨rfl, rfl, rfl⟩ := h
        refine step_of_eq (MvccExclSpec.Step.prepCheck (abs s) x i c
          (by simp [abs, absTx, absPc, hp]) (by simpa [abs] using hl) hi
          (by simpa [abs] using hc)) ?_
        simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp, hl]
    | CommitStoreState sc =>
      cases hp : (s.tx x).phase <;> simp [mvcc.step, hp] at h
      case Prepared c ts =>
        have hr := (prepare_state_ok c sc (!(s.tx x).has_writes) ts _).2 rfl
        have hsc := MvccExclSpec.Step.prepStore (abs s) x ts c sc _
          (by simp [abs, absTx, absPc, hp]) (by simpa [abs, absTx] using hr)
        cases c <;> cases sc <;> cases hw : (s.tx x).has_writes <;>
          simp [mvcc.prepare_state, hw] at h <;>
          obtain ⟨rfl, rfl, rfl⟩ := h <;>
          refine step_of_eq hsc ?_ <;>
          simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp, hw]
    | CommitMarkCommitted =>
      cases hp : (s.tx x).phase <;> simp [mvcc.step, hp] at h
      case Committing ts =>
        have hsc := MvccExclSpec.Step.commit (abs s) x ts (s.tx x).has_writes
          (by simp [abs, absTx, absPc, hp]) (fun hw => by simpa [abs, absTx] using hw)
        cases hw : (s.tx x).has_writes <;> simp [hw] at h <;>
          obtain ⟨rfl, rfl, rfl⟩ := h <;>
          refine step_of_eq hsc ?_ <;>
          simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp, hw]
    | CommitDependencyAbort =>
      cases hp : (s.tx x).phase <;> simp [mvcc.step, hp] at h
      case Committing ts =>
        obtain ⟨rfl, rfl, rfl⟩ := h
        refine step_of_eq (MvccExclSpec.Step.abortPrepared (abs s) x ts
          (by simp [abs, absTx, absPc, hp])) ?_
        simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp]
    | CommitPublishTimestamp =>
      cases hp : (s.tx x).phase <;> simp [mvcc.step, hp] at h
      case Publishing ts =>
        have hsc := MvccExclSpec.Step.publish (abs s) x ts
          (if s.shared.last_committed < ts then some ts else none)
          (by simp [abs, absTx, absPc, hp]) ((publish_ok _ _ _).2 rfl)
        by_cases hlt : s.shared.last_committed < ts
        · simp [mvcc.publish, hlt] at h
          obtain ⟨rfl, rfl, rfl⟩ := h
          refine step_of_eq hsc ?_
          simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp, hlt]
        · simp [mvcc.publish, hlt] at h
          obtain ⟨rfl, rfl, rfl⟩ := h
          refine step_of_eq hsc ?_
          simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp, hlt]
    | RollbackTx =>
      cases hp : (s.tx x).phase <;> simp [mvcc.step, hp] at h
      case Active =>
        obtain ⟨rfl, rfl, rfl⟩ := h
        refine step_of_eq (MvccExclSpec.Step.rollback (abs s) x
          (Or.inl (by simp [abs, absTx, absPc, hp]))) ?_
        simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp]
      case Holding =>
        obtain ⟨rfl, rfl, rfl⟩ := h
        refine step_of_eq (MvccExclSpec.Step.rollback (abs s) x
          (Or.inr (by simp [abs, absTx, absPc, hp]))) ?_
        simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp]
    | RemoveTx =>
      cases hp : (s.tx x).phase <;> simp [mvcc.step, hp] at h
      obtain ⟨rfl, rfl, rfl⟩ := h
      refine step_of_eq (MvccExclSpec.Step.remove (abs s) x
        (by simp [abs, absTx, absPc, hp])) ?_
      simp [MvccExclSpec.Sys.set, abs, absTx, absPc, hp]

theorem reach_refines {s : Sys} (h : Reach s) :
    MvccExclSpec.Reach (abs s) := by
  induction h with
  | init => rw [abs_init]; exact .init
  | step _ _ _ _ _ _ hs ih => exact .step _ _ ih (step_refines hs)

theorem bind_eq_ok' {α β : Type} {m : Result α} {f : α → Result β} {b : β} :
    (do let a ← m; f a) = ok b ↔ ∃ a, m = ok a ∧ f a = ok b := by
  cases m <;> simp

/-- When `acquire_exclusive_tx` returns `Ok` at a step, the transaction is in
`Holding` after the step. -/
theorem reply_ok {sh sh' : mvcc.Shared} {x : U64} {t t' : mvcc.Tx} {ev : mvcc.Event}
    (h : mvcc.step sh x t ev = ok (some (sh', t', some .Ok))) : t'.phase = .Holding := by
  cases ev <;> cases hp : t.phase <;> simp [mvcc.step, hp] at h
  all_goals try (cases hl : sh.clock_lock <;> simp [hl] at h)
  all_goals
    repeat' (first | (split at h) | (rw [bind_eq_ok'] at h; obtain ⟨_, _, h⟩ := h))
  all_goals ((try simp at h); try (obtain ⟨-, rfl⟩ := h; rfl))

/-- A step from `Holding` to `Active` is `GiveUpExclusiveTx`. -/
theorem holding_active {sh sh' : mvcc.Shared} {x : U64} {t t' : mvcc.Tx} {ev : mvcc.Event}
    {r : Option mvcc.AcquireResult}
    (h : mvcc.step sh x t ev = ok (some (sh', t', r))) (hp : t.phase = .Holding)
    (hp' : t'.phase = .Active) : ev = .GiveUpExclusiveTx := by
  cases ev <;> simp [mvcc.step, hp] at h
  all_goals try rfl
  all_goals try (cases hl : sh.clock_lock <;> simp [hl] at h)
  all_goals
    repeat' (first | (split at h) | (rw [bind_eq_ok'] at h; obtain ⟨_, _, h⟩ := h))
  all_goals ((try simp at h); try (obtain ⟨-, rfl, -⟩ := h; simp at hp'))

/-- A step from `Releasing` is `ReleaseExclusiveTx`. -/
theorem releasing_finished {sh sh' : mvcc.Shared} {x : U64} {t t' : mvcc.Tx}
    {ev : mvcc.Event} {r : Option mvcc.AcquireResult}
    (h : mvcc.step sh x t ev = ok (some (sh', t', r))) (hp : t.phase = .Releasing) :
    ev = .ReleaseExclusiveTx := by
  cases ev <;> simp [mvcc.step, hp] at h
  rfl

/-- A step of `z` keeps the state of each other transaction. -/
theorem step_other {s s' : Sys} {z x : U64} {ev : mvcc.Event}
    {r : Option mvcc.AcquireResult} (hs : Step s z ev r s') (hz : z ≠ x) :
    s'.tx x = s.tx x := by
  cases hs; simp [Sys.after, Function.update, Ne.symm hz]

/-- A step of `z` is an `ok` result of `mvcc::step` for `z`. -/
theorem step_self {s s' : Sys} {z : U64} {ev : mvcc.Event}
    {r : Option mvcc.AcquireResult} (hs : Step s z ev r s') :
    ∃ sh, mvcc.step s.shared z (s.tx z) ev = ok (some (sh, s'.tx z, r)) := by
  cases hs with
  | step sh t _ _ h => exact ⟨sh, by simpa [Sys.after] using h⟩

theorem run_reach (run : Run) :
    ∀ k ≤ run.len, Reach (run.state k)
  | 0, _ => run.start ▸ .init
  | k + 1, hk => .step _ _ _ _ _ (run_reach run k (by omega)) (run.step k (by omega))

theorem interval_ind {P : Nat → Prop} {a b : Nat} (hab : a ≤ b) (h0 : P a)
    (hs : ∀ j, a ≤ j → j < b → P j → P (j + 1)) : P b := by
  obtain ⟨d, rfl⟩ := Nat.exists_eq_add_of_le hab
  induction d with
  | zero => exact h0
  | succ d ih =>
    exact hs (a + d) (by omega) (by omega) (ih (by omega) (fun j h1 _ => hs j h1 (by omega)))

theorem exclusive_alone_holds : MvccExclProps.exclusive_alone := by
  intro run x y ey a i k hacq hcom hxy hkeep
  obtain ⟨_, _, hi, hxi, hok, _⟩ := hacq
  obtain ⟨⟨hk, hyk, _⟩, hcy, hwy⟩ := hcom
  have hgap : ∀ j, i < j → j < k → ¬(run.txId j = x ∧
      (run.event j = .GiveUpExclusiveTx ∨ run.event j = .ReleaseExclusiveTx)) :=
    fun j h1 h2 ⟨hz, he⟩ => by
      rcases he with he | he
      · exact (hkeep j h1 h2).1 ⟨by omega, hz, he⟩
      · exact (hkeep j h1 h2).2 ⟨by omega, hz, he⟩
  have hreach : ∀ j ≤ run.len, MvccExclSpec.Reach (abs (run.state j)) :=
    fun j hj => reach_refines (run_reach run j hj)
  have hstep : ∀ j < run.len,
      MvccExclSpec.Step (abs (run.state j)) (abs (run.state (j + 1))) :=
    fun j hj => step_refines (run.step j hj)
  -- After step `i`, `x` is in `holding` with the begin timestamp of step `i`.
  obtain ⟨sh, hsx⟩ := step_self (run.step i hi)
  rw [hxi, hok] at hsx
  have hh : ((abs (run.state (i + 1))).tx x).pc = .holding := by
    simp [abs, absTx, absPc, reply_ok hsx]
  have hb : ((abs (run.state (i + 1))).tx x).begin = ((run.state i).tx x).begin_ts :=
    MvccExclProofs.holding_begin (hstep i hi) hh
  obtain ⟨hex, hx0, hscan⟩ := MvccExclProofs.spec_holding (hreach (i + 1) (by omega)) hh
  have hcom : ((abs (run.state (k + 1))).tx y).st = .Committed ey ∧
      ((abs (run.state (k + 1))).tx y).ws = true := by
    simp [abs, absTx, hcy, hwy]
  rcases Nat.lt_or_gt_of_ne (show i ≠ k by rintro rfl; exact hxy (hxi.symm.trans hyk))
    with hik | hki
  · -- `x` keeps `exclusive_tx` and its begin timestamp up to the commit of `y`.
    have hkeep := interval_ind (P := fun j => (abs (run.state j)).excl = x ∧
        MvccExclProofs.Pc.held ((abs (run.state j)).tx x).pc = true ∧
        ((abs (run.state j)).tx x).begin = ((run.state i).tx x).begin_ts)
      (a := i + 1) (b := k + 1) (by omega) ⟨hex, by simp [hh, MvccExclProofs.Pc.held], hb⟩
      (fun j hj1 hj2 ⟨hexj, hhj, hbj⟩ => by
        rcases MvccExclProofs.held_step (hstep j (by omega)) hexj hx0 hhj with
          h | ⟨h1, h2⟩ | ⟨h1, h2⟩
        · exact ⟨h.1, h.2.1, h.2.2.trans hbj⟩
        all_goals
          exfalso
          by_cases hz : run.txId j = x
          · have hjk : j < k := by
              rcases Nat.lt_or_eq_of_le (show j ≤ k by omega) with h | h
              · exact h
              · subst h; exact absurd (hz.symm.trans hyk) hxy
            obtain ⟨sh', hs'⟩ := step_self (run.step j (by omega))
            rw [hz] at hs'
            refine hgap j (by omega) hjk ⟨hz, ?_⟩
            cases hp : ((run.state j).tx x).phase <;> simp [abs, absTx, absPc, hp] at h1
            all_goals
              cases hp' : ((run.state (j + 1)).tx x).phase <;>
                simp [abs, absTx, absPc, hp'] at h2
            first
              | exact Or.inl (holding_active hs' hp hp')
              | exact Or.inr (releasing_finished hs' hp)
          · have e := step_other (run.step j (by omega)) hz
            have e' : ((abs (run.state (j + 1))).tx x).pc = ((abs (run.state j)).tx x).pc := by
              simp [abs, absTx, e]
            rw [e', h1] at h2
            cases h2)
    obtain ⟨hexk, hhk, hbk⟩ := hkeep
    rw [← hbk]
    exact MvccExclProofs.spec_alone (hreach (k + 1) (by omega)) hxy hx0 hexk
      (fun r hr => by rw [hr] at hhk; simp [MvccExclProofs.Pc.held] at hhk) hcom.1 hcom.2
  · -- The commit of `y` stays up to step `i + 1`.
    have hkeep := interval_ind (P := fun j => ((abs (run.state j)).tx y).st = .Committed ey ∧
        ((abs (run.state j)).tx y).ws = true)
      (a := k + 1) (b := i + 1) (by omega) hcom
      (fun j _ hj2 ⟨h1, h2⟩ => MvccExclProofs.committed_step
        (MvccExclProofs.reach_inv (hreach j (by omega))) (hstep j (by omega)) h1 h2)
    rw [← hb]
    exact MvccExclProofs.spec_alone (hreach (i + 1) (by omega)) hxy hx0 hex hscan
      hkeep.1 hkeep.2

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

/-- The state after the step `h`. -/
def _root_.TursoProtocols.MvccExcl.Step.target {s s' : Sys} {z : U64}
    {ev : mvcc.Event} {r : Option mvcc.AcquireResult} (_ : Step s z ev r s') : Sys := s'

/-- Computes one step of a concrete trace: `step` gives `ok (some (sh, t, r))`. -/
macro "step_ok" : tactic => `(tactic| (
  simp [Step.target, mvcc.step, Sys.after, Sys.mapEntry, Sys.inMap, init,
    mvcc.INITIAL_SHARED, mvcc.INITIAL_TX, TursoProtocols.MvccExclProofs.noex_val,
    add_0, add_1, add_2, add_3, add_4, mvcc.acquire, mvcc.release,
    mvcc.released, mvcc.commit_conflict, mvcc.prepare_state,
    mvcc.publish, mvcc.blocks_acquire,
    mvcc.committed_since_begin, Function.update]
  first | exact ⟨rfl, rfl, rfl⟩ | exact ⟨rfl, rfl⟩))

/-- Computes a fact of the state at the end of a concrete trace. -/
macro "state_ok" : tactic => `(tactic| (
  simp [Step.target, Sys.after, scanAgreesWithMap, init, mvcc.INITIAL_SHARED,
    mvcc.INITIAL_TX, TursoProtocols.MvccExclProofs.noex_val, Function.update]))

/-- Proves that the scan agrees with the map of a concrete trace. Only the
transactions 1 and 2 began, so no other ID is in the map. -/
macro "scan_ok" : tactic => `(tactic| (
  state_ok
  intro e
  by_cases h1 : e = 1#u64 <;> by_cases h2 : e = 2#u64 <;>
    simp_all [Sys.inMap, Function.update]))

/-- 2 writes and commits, and then `acquire_exclusive_tx` of 1 returns `Ok`. -/
theorem nonvacuous_exclusive_holds : MvccExclProps.nonvacuous_exclusive := by
  have h0 := Step.step init 2#u64 .BeginTx _ _ none
    trivial (by step_ok)
  have h1 := Step.step h0.target 2#u64 .WriteRow _ _ none
    trivial (by step_ok)
  have h2 := Step.step h1.target 2#u64 .CommitTakeTimestamp _ _ none
    trivial (by step_ok)
  have h3 := Step.step h2.target 2#u64 (.CommitStoreState false) _ _ none
    trivial (by step_ok)
  have h4 := Step.step h3.target 2#u64 .CommitMarkCommitted _ _ none
    trivial (by step_ok)
  have h5 := Step.step h4.target 2#u64 .CommitPublishTimestamp _ _ none
    trivial (by step_ok)
  have h6 := Step.step h5.target 2#u64 .ReleaseExclusiveTx _ _ none
    trivial (by step_ok)
  have h7 := Step.step h6.target 1#u64 .BeginTx _ _ none
    trivial (by step_ok)
  have h8 := Step.step h7.target 1#u64 .CallAcquireExclusiveTx _ _ none
    trivial (by step_ok)
  have h9 := Step.step h8.target 1#u64 (.AcquireScanTx 1#u64 _) _ _ none
    ⟨rfl, by scan_ok⟩ (by step_ok)
  have h10 := Step.step h9.target 1#u64 (.AcquireScanTx 2#u64 _) _ _ none
    ⟨rfl, by scan_ok⟩ (by step_ok)
  have h11 := Step.step h10.target 1#u64 .AcquireCheckLastCommit _ _ (some .Ok)
    (by scan_ok) (by step_ok)
  refine ⟨⟨12,
    fun j => [init, h0.target, h1.target, h2.target, h3.target, h4.target, h5.target,
      h6.target, h7.target, h8.target, h9.target, h10.target, h11.target].getD j init,
    fun j => [2#u64, 2#u64, 2#u64, 2#u64, 2#u64, 2#u64, 2#u64, 1#u64, 1#u64, 1#u64, 1#u64,
      1#u64].getD j 0#u64,
    fun j => ([.BeginTx, .WriteRow, .CommitTakeTimestamp, .CommitStoreState false, .CommitMarkCommitted, .CommitPublishTimestamp, .ReleaseExclusiveTx,
      .BeginTx, .CallAcquireExclusiveTx, .AcquireScanTx 1#u64 (some .Active),
      .AcquireScanTx 2#u64 (some (.Committed 1#u64)), .AcquireCheckLastCommit] : List mvcc.Event).getD j .BeginTx,
    fun j => if j = 11 then some .Ok else none, rfl,
    fun k hk => match k, hk with
      | 0, _ => h0 | 1, _ => h1 | 2, _ => h2 | 3, _ => h3 | 4, _ => h4 | 5, _ => h5
      | 6, _ => h6 | 7, _ => h7 | 8, _ => h8 | 9, _ => h9 | 10, _ => h10 | 11, _ => h11
      | n + 12, h => absurd h (by omega)⟩,
    8, 11, 4, 1#u64,
    ⟨⟨show 8 < 12 by decide, rfl, rfl⟩, by decide, show 11 < 12 by decide, rfl, rfl,
      fun j _ hj => by simp [show j ≠ 11 by omega]⟩,
    ⟨⟨show 4 < 12 by decide, rfl, rfl⟩, by state_ok, by state_ok⟩⟩

end TursoProtocols.MvccExclRefine
