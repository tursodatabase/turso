import TursoProtocols.Proofs.Mvcc.SysInv

/-! # The trusted commit order is the hand-written commit order

The trusted model runs the commit core of `protocols/src/mvcc_commit.rs` at each
point of a commit. This file proves that each such run gives the same next
system as the hand-written order in `SysSpec.lean`. So the trusted `Step` and
`Reach` are equal to the `Step` and `Reach` of `SysSpec.lean`. -/

open Aeneas Aeneas.Std Result
open turso_protocols TursoProtocols.MvccSys

namespace TursoProtocols.Proofs.MvccSys

/-- `drive` after one step of the core: the proofs unfold `drive` one level at a
time through this function, so that `simp` does not unfold all levels in each
branch. -/
noncomputable def driveK (x next : U64) (stop : mvcc_commit.Phase → Bool) (n : Nat)
    (r : Result (Option mvcc_commit.Step × mvcc_commit.MvccCommitCore × Sys)) :
    Result (Option mvcc_commit.Step × mvcc_commit.MvccCommitCore × Sys) := do
  let (o, c1, s1) ← r
  match o with
  | some (.Emit .WriteLog) => do
    let c2 ← mvcc_commit.MvccCommitCore.complete c1 .Ok
    drive x next stop n c2 s1
  | none => if stop c1.phase then ok (none, c1, s1) else drive x next stop n c1 s1
  | some st => ok (some st, c1, s1)

theorem drive_succ (x next : U64) (stop : mvcc_commit.Phase → Bool) (n : Nat) c s :
    drive x next stop (n + 1) c s = driveK x next stop n (mvcc_commit.MvccCommitCore.step_once (inst x next) c s) := by
  rw [drive]; rfl

theorem driveK_none (x next : U64) (stop : mvcc_commit.Phase → Bool) (n : Nat) c1 s1 :
    driveK x next stop n (ok (none, c1, s1)) =
      if stop c1.phase then ok (none, c1, s1) else drive x next stop n c1 s1 := by
  simp [driveK]

theorem driveK_log (x next : U64) (stop : mvcc_commit.Phase → Bool) (n : Nat) (c1 : mvcc_commit.MvccCommitCore) s1 :
    driveK x next stop n (ok (some (.Emit .WriteLog), c1, s1)) =
      (mvcc_commit.MvccCommitCore.complete c1 .Ok >>= fun c2 => drive x next stop n c2 s1) := by
  simp [driveK]; rfl

theorem driveK_some (x next : U64) (stop : mvcc_commit.Phase → Bool) (n : Nat) st c1 s1
    (h : st ≠ .Emit .WriteLog) :
    driveK x next stop n (ok (some st, c1, s1)) = ok (some st, c1, s1) := by
  rcases st with (_ | _ | _ | _ | _ | _) | _ | _ <;> simp_all [driveK]

theorem driveK_fail (x next : U64) (stop : mvcc_commit.Phase → Bool) (n : Nat) (e : Error) :
    driveK x next stop n (fail e) = fail e := by
  simp [driveK]

attribute [local simp] mvcc_commit.MvccCommitCore.step_once mvcc_commit.MvccCommitCore.emit
  mvcc_commit.MvccCommitCore.take_result mvcc_commit.MvccCommitCore.complete
  core.option.Option.take core.option.Option.expect Result.ofOption massert
  inst coreAt commitOut runCommit Result.match.ok Result.match.fail
  drive_succ driveK_none driveK_log driveK_some driveK_fail

theorem run_prepared (s : Sys) (x : U64) :
    runCommit x s.clock (fun _ => false) (coreAt s x .Validate none) s =
      .go (s.setPc x (chkFrom s (s.tx x).ws)) := by
  by_cases hw : (s.tx x).ws = [] <;> simp [hw]

theorem run_chk_last (s : Sys) (x : U64) :
    runCommit x s.clock (fun | .WaitDeps => true | _ => false) (coreAt s x .AwaitValidate (some .Ok)) s =
      .go (s.setPc x .waitDeps) := by
  by_cases hw : (s.tx x).ws = [] <;> simp [hw]

theorem run_conflict (s s0 : Sys) (x next : U64) :
    runCommit x next (fun _ => false) (coreAt s0 x .AwaitValidate (some .Conflict)) s =
      .go (s.setPc x .idle) := by
  by_cases hw : (s0.tx x).ws = [] <;> simp [hw]

theorem run_rewrite_nil (s : Sys) (x e : U64) (h : (s.tx x).state = .Committed e) :
    runCommit x s.clock (fun | .Finish => true | _ => false)
        (if (s.tx x).ws = [] then coreAt s x .Notify none else coreAt s x .AwaitRewrite (some .Ok)) s =
      match releaseIfHolder (publishTx s x e) x with
      | .go s' => .go (s'.setPc x .finishing)
      | _ => .panic := by
  by_cases hw : (s.tx x).ws = []
  · have hp : publishTx s x e = s := by simp [publishTx, hw]
    rw [hp]
    cases hr : releaseIfHolder s x <;> simp [hw, hr]
  · cases hr : releaseIfHolder (publishTx s x e) x <;> simp [hw, hr, h]

theorem run_finish (s : Sys) (x : U64) :
    runCommit x s.clock (fun _ => false) (coreAt s x .Finish none) s = .go (removeTx s x) := by
  by_cases hw : (s.tx x).ws = [] <;> simp [hw]

theorem run_commit (s s' : Sys) (x : U64) :
    runCommit x s.clock (fun | .Notify => true | _ => false) (coreAt s x .WaitDeps none) s = .go s' ↔
      ∃ e, (s.tx x).state = .Preparing e ∧ (∀ a, s.deps x a = true → ∃ c, (s.tx a).state = .Committed c) ∧
        s' = (s.modTx x fun t => { t with state := .Committed e }).setPc x (.rewrite (s.tx x).ws) := by
  by_cases hd : ∀ a, s.deps x a = true → ∃ c, (s.tx a).state = .Committed c
  · have hd' := eq_true hd
    by_cases hw : (s.tx x).ws = []
    · cases hs : (s.tx x).state <;> simp [↓hd', hs, hw, Sys.modTx]
      exact eq_comm
    · cases hs : (s.tx x).state <;> simp [↓hd', hs, hw, Sys.modTx]
      exact eq_comm
  · have hd' := eq_false hd
    simp [↓hd']

theorem prepareRun_eq (s : Sys) (x next : U64) : prepareRun s x next = prepareTx s x next := by
  unfold prepareRun prepareTx
  by_cases hb : s.clock ≤ (s.tx x).begin
  · have hb2 : (s.clock : Nat) ≤ ((s.tx x).begin : Nat) := hb
    simp [hb, hb2, mvcc_commit.MvccCommitCore.new]
  · have hb2 : ¬ (s.clock : Nat) ≤ ((s.tx x).begin : Nat) := hb
    by_cases hc : ¬ (s.excl : Nat) = (x : Nat) ∧ ¬ (s.excl : Nat) = (mvcc_exclusive.NO_EXCLUSIVE_TX : Nat) <;>
    by_cases hw : (s.tx x).ws = [] <;>
    simp [hb, hb2, hc, hw, mvcc_commit.MvccCommitCore.new, commit_conflict_eq, mvcc_commit.prepare_stores]

theorem tick_eq (s : Sys) (x : U64) (p : Pc) : TursoProtocols.MvccSys.tick s x p = tick s x p := by
  cases p <;> try rfl
  case prepared => exact run_prepared s x
  case read k i => rcases i with _ | i <;> rfl
  case delBegin k i => rcases i with _ | i <;> rfl
  case rbChain ks => rcases ks with _ | ⟨k, ks⟩ <;> rfl
  case exclScan rest => rcases rest with _ | ⟨y, rest⟩ <;> rfl
  case chk ks i =>
    rcases ks with _ | ⟨k, _ | ⟨k2, ks⟩⟩ <;> rcases i with _ | i
    all_goals try rfl
    · exact run_chk_last s x
    all_goals simp only [TursoProtocols.MvccSys.tick, tick, run_conflict]; rfl
  case chkBegin ks i =>
    rcases ks with _ | ⟨k, ks⟩
    · rfl
    · simp only [TursoProtocols.MvccSys.tick, tick, run_conflict]; rfl
  case rewrite ks =>
    rcases ks with _ | ⟨k, ks⟩
    · simp only [TursoProtocols.MvccSys.tick, tick]
      cases hs : (s.tx x).state <;> first | exact run_rewrite_nil s x _ hs | rfl
    · rfl
  case finishing =>
    simp only [TursoProtocols.MvccSys.tick, tick]
    cases (s.tx x).state <;> simp only [run_finish]

theorem step_iff (ids : List U64) (s s' : Sys) :
    TursoProtocols.MvccSys.Step ids s s' ↔ Step ids s s' := by
  constructor
  · intro h
    cases h with
    | begin x next h1 h2 h3 => exact .begin _ x next h1 h2 h3
    | skip next h1 => exact .skip _ next h1
    | readStart x k h1 h2 h3 => exact .readStart _ x k h1 h2 h3
    | delStart x k h1 h2 h3 => exact .delStart _ x k h1 h2 h3
    | insert s' x k h1 h2 h3 h4 h5 => exact .insert _ s' x k h1 h2 h3 h4 h5
    | insertPanic x k h1 h2 h3 h4 h5 => exact .insertPanic _ x k h1 h2 h3 h4 h5
    | prepare s' x next h1 h2 h3 h4 => exact .prepare _ s' x next h1 h2 h3 (prepareRun_eq s x next ▸ h4)
    | preparePanic x next h1 h2 h3 h4 =>
      exact .preparePanic _ x next h1 h2 h3 (prepareRun_eq s x next ▸ h4)
    | commit s' x h1 h2 =>
      obtain ⟨e, he, hd, rfl⟩ := (run_commit s s' x).1 h2
      exact .commit _ x e h1 he hd
    | rollback s' x h1 h2 h3 h4 => exact .rollback _ s' x h1 h2 h3 h4
    | rollbackPanic x h1 h2 h3 h4 => exact .rollbackPanic _ x h1 h2 h3 h4
    | exclCas x next h1 h2 h3 h4 => exact .exclCas _ x next h1 h2 h3 h4
    | exclScan x y rest b h1 h2 h3 => exact .exclScan _ x y rest b h1 h2 h3
    | exclGiveUp s' x h1 h2 h3 => exact .exclGiveUp _ s' x h1 h2 h3
    | tick s' x h1 h2 => exact .tick _ s' x h1 (tick_eq s x _ ▸ h2)
    | tickPanic x h1 h2 => exact .tickPanic _ x h1 (tick_eq s x _ ▸ h2)
    | gcStart next lwm passive ks h1 h2 h3 => exact .gcStart _ next lwm passive ks h1 h2 h3
    | gcChain lwm l passive k ks refs kept gone h1 h2 h3 h4 =>
      exact .gcChain _ lwm l passive k ks refs kept gone h1 h2 h3 h4
    | gcChainPanic lwm l passive k ks refs h1 h2 h3 h4 =>
      exact .gcChainPanic _ lwm l passive k ks refs h1 h2 h3 h4
    | gcScanEnd lwm passive refs h1 => exact .gcScanEnd _ lwm passive refs h1
    | gcPrune refs t h1 h2 => exact .gcPrune _ refs t h1 h2
    | gcEnd refs h1 => exact .gcEnd _ refs h1
  · intro h
    cases h with
    | begin x next h1 h2 h3 => exact .begin _ x next h1 h2 h3
    | skip next h1 => exact .skip _ next h1
    | readStart x k h1 h2 h3 => exact .readStart _ x k h1 h2 h3
    | delStart x k h1 h2 h3 => exact .delStart _ x k h1 h2 h3
    | insert s' x k h1 h2 h3 h4 h5 => exact .insert _ s' x k h1 h2 h3 h4 h5
    | insertPanic x k h1 h2 h3 h4 h5 => exact .insertPanic _ x k h1 h2 h3 h4 h5
    | prepare s' x next h1 h2 h3 h4 =>
      exact .prepare _ s' x next h1 h2 h3 ((prepareRun_eq s x next).symm ▸ h4)
    | preparePanic x next h1 h2 h3 h4 =>
      exact .preparePanic _ x next h1 h2 h3 ((prepareRun_eq s x next).symm ▸ h4)
    | commit x e h1 h2 h3 => exact .commit _ _ x h1 ((run_commit s _ x).2 ⟨e, h2, h3, rfl⟩)
    | rollback s' x h1 h2 h3 h4 => exact .rollback _ s' x h1 h2 h3 h4
    | rollbackPanic x h1 h2 h3 h4 => exact .rollbackPanic _ x h1 h2 h3 h4
    | exclCas x next h1 h2 h3 h4 => exact .exclCas _ x next h1 h2 h3 h4
    | exclScan x y rest b h1 h2 h3 => exact .exclScan _ x y rest b h1 h2 h3
    | exclGiveUp s' x h1 h2 h3 => exact .exclGiveUp _ s' x h1 h2 h3
    | tick s' x h1 h2 => exact .tick _ s' x h1 ((tick_eq s x _).symm ▸ h2)
    | tickPanic x h1 h2 => exact .tickPanic _ x h1 ((tick_eq s x _).symm ▸ h2)
    | gcStart next lwm passive ks h1 h2 h3 => exact .gcStart _ next lwm passive ks h1 h2 h3
    | gcChain lwm l passive k ks refs kept gone h1 h2 h3 h4 =>
      exact .gcChain _ lwm l passive k ks refs kept gone h1 h2 h3 h4
    | gcChainPanic lwm l passive k ks refs h1 h2 h3 h4 =>
      exact .gcChainPanic _ lwm l passive k ks refs h1 h2 h3 h4
    | gcScanEnd lwm passive refs h1 => exact .gcScanEnd _ lwm passive refs h1
    | gcPrune refs t h1 h2 => exact .gcPrune _ refs t h1 h2
    | gcEnd refs h1 => exact .gcEnd _ refs h1

/-- The trusted `Reach` is the `Reach` of `SysSpec.lean`. -/
theorem reach_iff (ids : List U64) (s : Sys) : TursoProtocols.MvccSys.Reach ids s ↔ Reach ids s :=
  ⟨fun h => Relation.ReflTransGen.mono (fun a b => (step_iff ids a b).1) _ _ h,
    fun h => Relation.ReflTransGen.mono (fun a b => (step_iff ids a b).2) _ _ h⟩

end TursoProtocols.Proofs.MvccSys
