import TursoProtocols.Proofs.Steps

open Aeneas Aeneas.Std Result ControlFlow
open turso_protocols turso_protocols.wal_commit TursoProtocols.CommitEnv

namespace TursoProtocols.Proofs

attribute [local simp] CommitCore.step_once CommitCore.emit CommitCore.take_result
  CommitCore.after_sync CommitCore.after_header CommitCore.sync_error CommitCore.committed_range
  CommitCore.complete core.option.Option.expect core.option.Option.take
  core.option.Option.is_some core.option.Option.is_none inst lift bind_tc_eq or_imp forall_and

theorem cfg_next {c s c' s'} (hn : Next c s c' s') : c'.cfg = c.cfg := by
  next_cases hn using simp_all

/-- If an invariant `I` holds at the start and every `Next` step keeps it, then
it holds in the last state of every run that ends. -/
theorem run_final (I : CommitCore → St → Prop)
    (hI : ∀ c s c' s', Good c → I c s → Next c s c' s' → I c' s')
    {env : List Call → Effect → EffectResult} (hv : ∀ l e, valid e (env l e) = true)
    {cfg c0 s0 n t s'} (hnew : CommitCore.new cfg = ok c0) (h0 : I c0 s0)
    (h : run env n c0 s0 = ok (some t, s')) :
    ∃ c, Good c ∧ I c s' ∧ isEmit t = false ∧ c.cfg = cfg ∧ c.phase = termPhase t := by
  obtain ⟨c1, s1, c2, hr, hs, he⟩ := run_reach env hv n c0 s0 t s' h
  have hinv := reach_inv (fun c s => c.cfg = cfg ∧ I c s)
    (fun c s c' s' hg hi hn => ⟨(cfg_next hn).trans hi.1, hI c s c' s' hg hi.2 hn⟩)
    hr (new_good hnew) ⟨(new_spec hnew).1, h0⟩
  obtain ⟨rfl, hp⟩ := term_step hs he
  exact ⟨c1, hinv.1, hinv.2.2, he, hinv.2.1, hp⟩

/-! # 1. Durability order -/

def pubPhase : Phase → Bool
  | .PublishFrames | .PublishCommit => true
  | _ => false

def I1 (d0 : Bool) (c : CommitCore) (s : St) : Prop :=
  c.cfg.mode = .Commit → c.cfg.sync_full = true →
    (durOrder d0 s.log).1 = false ∧ (pubPhase c.phase = true → (durOrder d0 s.log).2 = false) ∧
    (c.phase = .AwaitSync → c.result = some .Ok → (durOrder d0 s.log).2 = false)

theorem i1_next (d0 : Bool) : ∀ c s c' s', Good c → I1 d0 c s → Next c s c' s' → I1 d0 c' s' := by
  intro c s c' s' hg hi hn
  next_cases hn using simp_all [I1, durOrder, durStep, pubPhase, Good, awaits, resOk, needsRange,
    commitPhase, appendPhase]

/-- With `sync_full` in commit mode, the core never calls `publish_frames` or
`publish_commit` while a frame write, or a dirty WAL at the start, is not synced. -/
theorem durability_order {env : List Call → Effect → EffectResult}
    (hv : ∀ l e, valid e (env l e) = true) {cfg c0 s0 n t s'}
    (hm : cfg.mode = .Commit) (hs : cfg.sync_full = true) (hnew : CommitCore.new cfg = ok c0)
    (hl : s0.log = []) (h : run env n c0 s0 = ok (some t, s')) :
    (durOrder s0.dirty s'.log).1 = false := by
  have h0 : I1 s0.dirty c0 s0 := by
    obtain ⟨h1, -, -, h4, -⟩ := new_spec hnew
    simp_all [I1, durOrder, pubPhase]
  obtain ⟨c, -, hi, -, hc, -⟩ := run_final _ (i1_next s0.dirty) hv hnew h0 h
  exact (hi (hc ▸ hm) (hc ▸ hs)).1

/-! # 2. No sync and no publish after a failed sync (fsyncgate) -/

def I2 (c : CommitCore) (s : St) : Prop :=
  c.cfg.mode = .Commit → c.cfg.sync_full = true →
    s.syncFailed = true ∧ (∀ x ∈ s.log, syncOrPub x = false) ∧
    c.phase ≠ .AwaitSync ∧ c.phase ≠ .AwaitHeaderSync ∧ pubPhase c.phase = false

set_option maxHeartbeats 2000000 in
theorem i2_next : ∀ c s c' s', Good c → I2 c s → Next c s c' s' → I2 c' s' := by
  intro c s c' s' hg hi hn
  next_cases hn using simp_all [I2, syncOrPub, pubPhase, Good, awaits, resOk, needsRange,
    commitPhase, appendPhase]

/-- With `sync_full` in commit mode, when an earlier WAL sync failed, the core
does not sync again and does not publish. -/
theorem sync_failed_no_sync {env : List Call → Effect → EffectResult}
    (hv : ∀ l e, valid e (env l e) = true) {cfg c0 s0 n t s'}
    (hm : cfg.mode = .Commit) (hs : cfg.sync_full = true) (hf : s0.syncFailed = true)
    (hnew : CommitCore.new cfg = ok c0) (hl : s0.log = [])
    (h : run env n c0 s0 = ok (some t, s')) :
    ∀ x ∈ s'.log, syncOrPub x = false := by
  have h0 : I2 c0 s0 := by
    obtain ⟨h1, -, -, h4, -⟩ := new_spec hnew
    simp_all [I2, pubPhase]
  obtain ⟨c, -, hi, -, hc, -⟩ := run_final _ i2_next hv hnew h0 h
  exact (hi (hc ▸ hm) (hc ▸ hs)).2.1

/-! # 3. An error result fails the commit, except for `Checkpoint` -/

def isFailed : Phase → Bool
  | .Failed _ => true
  | _ => false

def errRes : Option EffectResult → Bool
  | some (.Err _) => true
  | _ => false

def I3 (c : CommitCore) (s : St) : Prop :=
  (∃ x ∈ s.log, errNC x = true) →
    isFailed c.phase = true ∨ (errRes c.result = true ∧ c.phase ≠ .AwaitCheckpoint)

set_option maxHeartbeats 2000000 in
theorem i3_next : ∀ c s c' s', Good c → I3 c s → Next c s c' s' → I3 c' s' := by
  intro c s c' s' hg hi hn
  next_cases hn using simp_all [I3, errNC, isFailed, errRes, Good, awaits, resOk, needsRange,
    commitPhase, appendPhase]

/-- When an effect other than `Checkpoint` returns an error, the run ends in `Failed`. -/
theorem err_fails {env : List Call → Effect → EffectResult}
    (hv : ∀ l e, valid e (env l e) = true) {cfg c0 s0 n t s'}
    (hnew : CommitCore.new cfg = ok c0) (hl : s0.log = [])
    (h : run env n c0 s0 = ok (some t, s')) (he : ∃ x ∈ s'.log, errNC x = true) :
    ∃ e, t = .Failed e := by
  have h0 : I3 c0 s0 := by simp [I3, hl]
  obtain ⟨c, hg, hi, ht, -, hp⟩ := run_final _ i3_next hv hnew h0 h
  have hr := hg.1
  rcases t with _ | o | e <;> cases hres : c.result <;>
    simp_all [I3, isFailed, errRes, isEmit, awaits, resOk, termPhase]

/-! # 4. Append mode never publishes a commit -/

def I4 (c : CommitCore) (s : St) : Prop :=
  c.cfg.mode = .Append → Call.publishCommit ∉ s.log

theorem i4_next : ∀ c s c' s', Good c → I4 c s → Next c s c' s' → I4 c' s' := by
  intro c s c' s' hg hi hn
  next_cases hn using simp_all [I4, Good, awaits, resOk, needsRange, commitPhase, appendPhase]

/-- In append mode the core never calls `publish_commit`, and a run that ends
with `Done` ends with `Done Appended`. -/
theorem append_no_commit {env : List Call → Effect → EffectResult}
    (hv : ∀ l e, valid e (env l e) = true) {cfg c0 s0 n t s'}
    (hm : cfg.mode = .Append) (hnew : CommitCore.new cfg = ok c0) (hl : s0.log = [])
    (h : run env n c0 s0 = ok (some t, s')) :
    Call.publishCommit ∉ s'.log ∧ ∀ o, t = .Done o → o = .Appended := by
  have h0 : I4 c0 s0 := by simp [I4, hl]
  obtain ⟨c, hg, hi, -, hc, hp⟩ := run_final _ i4_next hv hnew h0 h
  refine ⟨hi (hc ▸ hm), fun o ho => ?_⟩
  have ha := (hg.2.2.2 (hc ▸ hm)).1
  subst ho
  rw [hp] at ha
  cases o <;> simp_all [appendPhase, termPhase]

/-! # 5. Locks are released before `Done` -/

def postRelease : Phase → Bool
  | .CheckCheckpoint | .AwaitCheckpoint | .Done _ => true
  | _ => false

def I5 (c : CommitCore) (s : St) : Prop :=
  c.cfg.release_locks = true → postRelease c.phase = true → Call.releaseLocks ∈ s.log

theorem i5_next : ∀ c s c' s', Good c → I5 c s → Next c s c' s' → I5 c' s' := by
  intro c s c' s' hg hi hn
  next_cases hn using (cases hm : cfg.mode <;> simp_all [I5, postRelease, Good, awaits, resOk,
    needsRange, commitPhase, appendPhase])

/-- With `release_locks`, a run that ends with `Done` called `release_locks`.
This is not true for `Failed`; see `failed_keeps_locks`. -/
theorem release_on_done {env : List Call → Effect → EffectResult}
    (hv : ∀ l e, valid e (env l e) = true) {cfg c0 s0 n t s'}
    (hr : cfg.release_locks = true) (hnew : CommitCore.new cfg = ok c0) (hl : s0.log = [])
    (h : run env n c0 s0 = ok (some t, s')) (o : Outcome) (ho : t = .Done o) :
    Call.releaseLocks ∈ s'.log := by
  have h0 : I5 c0 s0 := by
    obtain ⟨h1, -, -, h4, h5⟩ := new_spec hnew
    cases hm : cfg.mode <;> simp_all [I5, postRelease]
  obtain ⟨c, -, hi, -, hc, hp⟩ := run_final _ i5_next hv hnew h0 h
  subst ho
  exact hi (hc ▸ hr) (by simp [hp, postRelease, termPhase])

/-! # 6. Bound on the number of effects -/

/-- The most effects that a phase can still emit. -/
def budget : Mode → Phase → Nat
  | .Commit, .CheckHeader => 8 | .Commit, .AwaitHeader => 7 | .Commit, .AwaitHeaderSync => 6
  | .Commit, .ReserveRange _ _ => 4 | .Commit, .AwaitWrites => 3 | .Commit, .PublishFrames => 2
  | .Append, .CheckHeader => 4 | .Append, .AwaitHeader => 3 | .Append, .AwaitHeaderSync => 2
  | .Append, .ReserveRange _ _ => 2 | .Append, .AwaitWrites => 1 | .Append, .PublishFrames => 1
  | _, .GetDbSize => 6 | _, .AwaitDbSize => 5 | _, .LoadPages => 5 | _, .AwaitPages _ => 4
  | _, .CheckSync => 3 | _, .AwaitSync => 2 | _, .PublishCommit => 2 | _, .ReleaseLocks => 1
  | _, .CheckCheckpoint => 1 | _, .AwaitCheckpoint => 0 | _, .AwaitMarkSpilled => 0
  | _, .Done _ => 0 | _, .Failed _ => 0

def I6 (c : CommitCore) (s : St) : Prop :=
  s.log.countP isEffect + budget c.cfg.mode c.phase ≤ 8

theorem i6_next : ∀ c s c' s', Good c → I6 c s → Next c s c' s' → I6 c' s' := by
  intro c s c' s' hg hi hn
  next_cases hn using (cases hm : cfg.mode <;>
    simp_all [I6, isEffect, budget, Good, awaits, resOk, needsRange, commitPhase, appendPhase, -List.countP_eq_zero] <;>
    omega)

/-- Every run that ends emits at most 8 effects. -/
theorem effect_bound {env : List Call → Effect → EffectResult}
    (hv : ∀ l e, valid e (env l e) = true) {cfg c0 s0 n t s'}
    (hnew : CommitCore.new cfg = ok c0) (hl : s0.log = [])
    (h : run env n c0 s0 = ok (some t, s')) :
    s'.log.countP isEffect ≤ 8 := by
  have h0 : I6 c0 s0 := by
    obtain ⟨h1, -, -, h4, h5⟩ := new_spec hnew
    cases hm : cfg.mode <;> simp_all [I6, budget]
  obtain ⟨c, -, hi, -, -, -⟩ := run_final _ i6_next hv hnew h0 h
  unfold I6 at hi
  omega

end TursoProtocols.Proofs
