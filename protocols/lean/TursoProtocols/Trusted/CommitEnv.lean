import TursoProtocols.Extracted.Funs

open Aeneas Aeneas.Std Result ControlFlow
open turso_protocols turso_protocols.wal_commit

/-! # The environment of the WAL commit core

The shared WAL state as a pure structure, the driver that runs the extracted
core against an environment, and the observers of the call log that
`Trusted/Props.lean` uses. -/

namespace TursoProtocols.CommitEnv

/-! ## Model of the shared WAL state -/

/-- A call that the core made on the shared WAL state. -/
inductive Call where
  | markInitialized
  | clearDirty
  | publishFrames (r : FrameRange)
  | publishCommit
  | releaseLocks
  | markSyncFailed
  /-- The shell ran the effect `e` and got `r`. -/
  | effect (e : Effect) (r : EffectResult)

/-- The shared WAL state. The oracle fields are free in every theorem. -/
structure St where
  /-- The WAL header was written. -/
  initialized : Bool
  /-- The WAL position of the connection. -/
  localMax : Std.U64
  /-- The WAL has frames that no successful fsync covered. -/
  dirty : Bool
  /-- An earlier WAL fsync failed. -/
  syncFailed : Bool
  /-- The oracle of `should_checkpoint`. -/
  ckpt : Std.U32 → Bool
  /-- The calls that the core made, in order. -/
  log : List Call

/-- Each method is a pure function of `St` and records its changes in `log`.
This is not the `WalCommitShared` of the system model (`System.inst` in
`Leaves.lean`). The property `CommitRefines` (Props.lean) connects the two for
one step of the core. There, `wal_initialized` is
always `true` because the system model has no WAL header (Model.lean, "Not
modeled"), and `local_max_frame` is the position of the current connection,
which `publish_frames` moves. Here both are free fields of `St`, so the
properties of this file hold for each start value of them, and
`publish_frames` only records the call. -/
def inst : WalCommitShared St where
  wal_initialized s := ok (s.initialized, s)
  mark_initialized s := ok { s with initialized := true, log := s.log ++ [.markInitialized] }
  local_max_frame s := ok (s.localMax, s)
  is_dirty s := ok (s.dirty, s)
  clear_dirty s := ok { s with dirty := false, log := s.log ++ [.clearDirty] }
  publish_frames s r := ok { s with log := s.log ++ [.publishFrames r] }
  publish_commit s := ok { s with log := s.log ++ [.publishCommit] }
  release_locks s := ok { s with log := s.log ++ [.releaseLocks] }
  should_checkpoint s t := ok (s.ckpt t, s)
  sync_failed s := ok (s.syncFailed, s)
  mark_sync_failed s := ok { s with syncFailed := true, log := s.log ++ [.markSyncFailed] }

/-! ## Driver -/

/-- The results that the shell can give for an effect. Any other result hits a
`panic!` arm of `step_once`. -/
def valid : Effect → EffectResult → Bool
  | .WriteHeader, .Ok | .WriteHeader, .Err _ => true
  | .SyncHeader, .Ok | .SyncHeader, .Err _ => true
  | .ReadDbSize, .DbSize _ => true
  | .LoadDirtyPages, .Pages _ | .LoadDirtyPages, .Err _ => true
  | .WriteFrames _ _, .Ok | .WriteFrames _ _, .Err _ => true
  | .SyncWal, .Ok | .SyncWal, .Err _ => true
  | .MarkPagesClean _, .Ok => true
  | .MarkPagesSpilled _, .Ok => true
  | .Checkpoint, .Ok | .Checkpoint, .Err _ => true
  | _, _ => false

/-- Runs the shell loop for at most `fuel` effects. `env l e` is the result of
the effect `e` when `l` is the log so far. The driver records each effect and
its result in the log. Returns the last step when it is `Done` or `Failed`
(`none` when the fuel ran out) and the state. -/
def run (env : List Call → Effect → EffectResult) :
    Nat → CommitCore → St → Result (Option Step × St)
  | fuel, c, s => do
    let (t, c1, s1) ← CommitCore.step inst c s
    match t with
    | .Emit e =>
      match fuel with
      | 0 => ok (none, s1)
      | n + 1 =>
        let r := env s1.log e
        let c2 ← CommitCore.complete c1 r
        run env n c2 { s1 with log := s1.log ++ [.effect e r] }
    | t => ok (some t, s1)

/-! ## Observers of the call log -/

/-- The state `(bad, pending)` after a call. `pending` is true while a frame
write (or a dirty WAL at the start) has no successful `SyncWal` after it. `bad`
becomes true when the core publishes frames or the commit while `pending` is true. -/
def durStep (x : Bool × Bool) : Call → Bool × Bool
  | .effect (.WriteFrames _ _) _ => (x.1, true)
  | .effect .SyncWal .Ok => (x.1, false)
  | .publishFrames _ | .publishCommit => (x.1 || x.2, x.2)
  | _ => x

/-- `durStep` over the log `l`, from `pending = d0`. It ignores `WriteHeader`
and `SyncHeader`: the WAL header holds no frame, and `DurabilityOrder` is about
the frames and the commit that the core publishes. `SyncFailedNoSync` covers
`SyncHeader`. -/
def durOrder (d0 : Bool) (l : List Call) : Bool × Bool := l.foldl durStep (false, d0)

/-- A WAL or header sync, or a publish. -/
def syncOrPub : Call → Bool
  | .effect .SyncWal _ | .effect .SyncHeader _ | .publishFrames _ | .publishCommit => true
  | _ => false

/-- An error result of an effect other than `Checkpoint`. -/
def errNC : Call → Bool
  | .effect .Checkpoint _ => false
  | .effect _ (.Err _) => true
  | _ => false

/-- An effect that the shell ran. -/
def isEffect : Call → Bool
  | .effect _ _ => true
  | _ => false

/-! ## Names for the properties -/

/-- An environment: the result of each effect, given the log so far. -/
abbrev Env := List Call → Effect → EffectResult

/-- The environment gives only results that `step_once` accepts. -/
abbrev ValidEnv (env : List Call → Effect → EffectResult) : Prop := ∀ l e, valid e (env l e) = true

/-- The run with fuel `n` from core `c0` and state `s0` ends with the step `t`
in the state `s'`. -/
abbrev Ends (env : List Call → Effect → EffectResult) (n : Nat) (c0 : CommitCore) (s0 : St)
    (t : Step) (s' : St) : Prop :=
  run env n c0 s0 = .ok (some t, s')

/-- In the log `l`, the core published frames or the commit while a frame write
(or a dirty WAL at the start, `d0`) had no successful `SyncWal` after it. -/
abbrev publishedUnsynced (d0 : Bool) (l : List Call) : Bool := (durOrder d0 l).1

end TursoProtocols.CommitEnv
