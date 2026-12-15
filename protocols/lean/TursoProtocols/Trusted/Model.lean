import TursoProtocols.Trusted.Leaves
import Mathlib.Logic.Relation

/-! # One-process system model of the WAL commit and checkpoint cores

N connections run `CommitCore.step_once` (the Aeneas translation of
`protocols/src/wal_commit.rs`) and the two checkpoint cores `WalCkptCore` and
`PagerCkptCore` (the translation of `protocols/src/wal_checkpoint.rs`) over one
shared WAL state. The leaves (the WAL file, the database file, the kernel fsync
behavior, the shared-memory locks) are small hand models. `succs` lists every next state; the bounded search
(`TursoProtocols/Search/Main.lean`) and the proofs use the same `succs`.

How to read the steps (the forms are in `Trusted/Dsl.lean`; `Leaves.lean`
explains `leaf`, `(rust := ...)` and `.match`):
- `label ⟶ s` is one possible step: its name is `label` and it goes to the
  state `s`. A list of steps joined with `++` is all the possible steps.
- `no_step` is no possible step.
- `for i < n, steps` is the steps for each `i` from 0 to `n - 1`, in order.
- `setJob s i j` is the state `s` where writer connection `i` runs the job `j`.

## Names from the extracted code

Each name is the Aeneas translation of the Rust item in `protocols/src/`:
- `CommitCore.step_once`, `WalCkptCore.step_once`, `PagerCkptCore.step_once`:
  run the core until it emits an effect or ends
  (protocols/src/wal_commit.rs:220, protocols/src/wal_checkpoint.rs:251,
  protocols/src/wal_checkpoint.rs:514). The result is `none` (no effect yet),
  `some (.Emit e)` (the shell must do the effect `e`), `some .Done` /
  `some (.Done o)` (the core ended), or `some (.Failed e)` (the core ended with
  the error `e`). The step enums are `Step` (protocols/src/wal_commit.rs:115),
  `WalCkptStep` (protocols/src/wal_checkpoint.rs:208) and `PagerCkptStep`
  (protocols/src/wal_checkpoint.rs:477).
- A `&mut` argument of a Rust function comes back in the result of its
  translation. So `step_once c sh` gives `(step, c', sh')`: the step, the new
  core and the new shared state. In `wckStep` the shared state is `s.ck` and its
  new value is `k`. In `coreStep` the shared state is the whole `Sys` and its
  new value is `s'`.
- `data_sync_retry := true` (in `commitCfg`, `appendCfg`): a failed WAL fsync
  ends the core with `Failed`. With `false` the core panics
  (protocols/src/wal_commit.rs:420-427).
- `CommitCore.step` (`CommitEnv.run` uses it): run `step_once` again while it
  gives `none`, and return the first `some` step
  (protocols/src/wal_commit.rs:204-210). The
  system model calls `step_once` directly, so that the other connections can
  take steps between two calls.
- `complete c r`: give the result `r` of the last effect to the core `c`
  (protocols/src/wal_commit.rs:392, protocols/src/wal_checkpoint.rs:246,
  protocols/src/wal_checkpoint.rs:509).
- `restart_held`: the pager checkpoint core holds read slots 1..4 exclusively,
  so the WAL can start a new generation. It takes them in phase `LockRestart`,
  after the database file is durable (`CkptResult`,
  protocols/src/wal_checkpoint.rs:76-78).
- `finish_restart`: start the new WAL generation (`apply_restart`), then unlock
  the restart slots (`end_restart`) (protocols/src/wal_checkpoint.rs:418-422).
- `wal_read.claim_read_slot`: the read-slot choice of `begin_read_tx`
  (protocols/src/wal_read.rs:51).
- `wal_recovery.scan`: the WAL frame scan of recovery; it gives the number of
  the last valid commit frame (protocols/src/wal_recovery.rs:94). The numbers
  start at 1 (`FrameScan::new`, protocols/src/wal_recovery.rs:58-63), and 0
  means no commit frame, so the result is also the count of WAL frames that
  recovery applies.

## Not modeled

- A crash that keeps only some of the volatile frames or pages, or a torn
  frame. A crash keeps exactly the durable frames and the durable pages.
- A crash that brings back an old WAL frame at a position where a frame of a
  later WAL generation overwrote it in the page cache. The model keeps only the
  new frame at that position.
- Errors from `pwrite`, ENOSPC, truncate, and an error from `file.sync` when it
  is submitted. Only writeback failures, failed fsyncs and the WAL fsyncs that
  fail after a failed fsync are errors.
- A writeback failure while no WAL fsync is in flight (`kfail` needs an fsync
  in flight).
- An fsync that makes frames after its `upto` durable (see `Op.upto`).
- The WAL header and the salt. A new WAL generation is the `seq` and `prev`
  link of the frames.
- A WAL restart that a writer starts. Only a checkpoint restarts the WAL.
- Growth of the database file: `ReadDbSize` always gives the size 1, and the
  database has a fixed number of pages.
- Liveness: the properties say what cannot happen, not that a step will happen.
- The sync modes NORMAL and OFF: each commit uses `sync_full := true`.
- Readers and writers in other processes: all connections are in one process.

## Why some failures are modeled as they are

- A failed database fsync (`ckDb i false`) makes some dirty pages durable and
  drops the page-cache values (`dbVol`) of the others (`syncDbFail`). After a
  writeback error Linux marks the pages clean and can evict them, so a later
  read can give the old disk value.
- A failed WAL writeback (`kfail`) marks the volatile frames `lost` but keeps
  their bytes, as Linux keeps the clean pages in the cache. A reader does not
  read a lost frame: each frame up to the max frame is durable (invariant
  `G.dur` in `Proofs/System/EndToEnd/Base.lean`), and a reader reads only up
  to its snapshot. Only recovery reads the `lost` mark.
- The count of shared holders of a read slot (`slotR`) goes down with a
  subtraction that stops at 0. This is safe: a reader unlocks only a slot that
  it holds, and the count equals the number of readers that hold the slot
  (invariant `RdP.cnt` in `Proofs/System/EndToEnd/Rd.lean`), so the count is
  at least 1 there. -/

open Aeneas Aeneas.Std Result
open turso_protocols turso_protocols.wal_commit
open turso_protocols.wal_checkpoint (WalCkptCore PagerCkptCore CkptMode)

namespace TursoProtocols.System

/-- The configuration of a commit: full WAL sync and an auto-checkpoint. -/
def commitCfg : CommitCfg :=
  { mode := .Commit, sync_full := true, data_sync_retry := true, ckpt_threshold := u32 1,
    auto_ckpt := true, release_locks := true }

/-- The configuration of an append run (a cache spill). -/
def appendCfg : CommitCfg :=
  { mode := .Append, sync_full := false, data_sync_retry := true, ckpt_threshold := u32 0,
    auto_ckpt := false, release_locks := false }

/-- A fresh core. `CommitCore.new` is the translation; it only fails on the
append assertion, which these configurations meet. -/
def newCore (cfg : CommitCfg) : CommitCore :=
  match (CommitCore.new cfg).match with
  | .ok c => c
  | _ => { phase := .Failed .Aborted, cfg, range := none, pages := u32 0, result := none }

/-- The database `db` after the writes of the transactions `txs`, in order. -/
def applyTxs (db : List Nat) (txs : List Tx) : List Nat :=
  txs.foldl (fun db t => t.writes.foldl (fun db p => db.set p t.id) db) db

/-! ## Steps -/

/-- The name of a step. `i` is a writer connection, `j` is a WAL fsync in
flight and `r` is a reader connection. -/
inductive Label
  /-- Connection `i` takes the write lock and starts its next transaction. -/
  | begin (i : Nat)
  /-- The commit core of connection `i` runs one step and emits `e`. -/
  | core (i : Nat) (e : String)
  /-- Connection `i` starts a standalone checkpoint in mode `m`. -/
  | ckptStart (i : Nat) (m : CkptMode)
  /-- The kernel fails a writeback while fsync `j` is in flight. -/
  | kfail (j : Nat)
  /-- The kernel checks the writeback error state for fsync `j`. -/
  | kcheck (j : Nat)
  /-- The result of fsync `j` reaches the connection that submitted it. -/
  | deliver (j : Nat)
  /-- The WAL checkpoint core of connection `i` runs one step and emits `e`. -/
  | wck (i : Nat) (e : String)
  /-- The pager checkpoint core of connection `i` runs one step and emits `e`. -/
  | pck (i : Nat) (e : String)
  /-- The database file fsync of the checkpoint of connection `i` ends with `ok`. -/
  | ckDb (i : Nat) (ok : Bool)
  /-- A core of connection `i` panics. -/
  | panic (i : Nat)
  /-- Reader `r` loads the shared snapshot. -/
  | rload (r : Nat)
  /-- Reader `r` claims a read slot for its snapshot, or goes back to idle to retry. -/
  | rbegin (r : Nat)
  /-- Reader `r` ends its read transaction. -/
  | rend (r : Nat)
  /-- Reader `r` panics. -/
  | rpanic (r : Nat)
  deriving BEq, Hashable, Repr

/-- Gives the result `r` of the last effect to the commit core. -/
def complete (c : CommitCore) (r : EffectResult) : CommitCore :=
  match (CommitCore.complete c r).match with
  | .ok c => c
  | _ => { c with phase := .Failed .Aborted }

/-- A WAL fsync is in flight. -/
def inFlight (s : Sys) : Bool := !s.ops.isEmpty

/-- Ends the checkpoint of connection `i` with result `ok`. The cores release
the checkpoint guard themselves. -/
def ckptEnd (s : Sys) (i : Nat) (ret : Option (Tx × CommitCore)) (ok : Bool) : Sys :=
  setJob s i (match ret with
    | some (tx, core) => .core tx false (complete core (if ok then .Ok else .Err .Effect)) false
    | none => .idle)

/-- A fresh WAL checkpoint core (`checkpoint_inner`). -/
leaf newWck (rust := "core/storage/wal.rs:5230-5235 WalCkptCore") (m : CkptMode) : WalCkptCore :=
  { phase := .Start, cfg := { mode := m, sync_off := false, held_lock := false },
    min_frame := u64 0, max_frame := u64 0, wal_max := u64 0, guard_held := false,
    result := none }

/-- Starts a checkpoint in mode `m` on connection `i`. -/
def ckptStart (s : Sys) (i : Nat) (m : CkptMode) (ret : Option (Tx × CommitCore)) : Sys :=
  setJob s i (.wck (newWck m) false ret)

/-- Gives the result `r` of the last effect to the WAL checkpoint core. -/
def completeW (c : WalCkptCore) (r : wal_checkpoint.WalCkptEffectResult) : WalCkptCore :=
  match (WalCkptCore.complete c r).match with
  | .ok c => c
  | _ => { c with phase := .Failed }

/-- Gives the result `r` of the last effect to the pager checkpoint core. -/
def completeP (c : PagerCkptCore) (r : wal_checkpoint.PagerCkptEffectResult) : PagerCkptCore :=
  match (PagerCkptCore.complete c r).match with
  | .ok c => c
  | _ => { c with phase := .Failed }

/-- The frames at positions `mn..mx` (1-based). -/
def frameRange (s : Sys) (mn mx : Nat) : List Frame := (s.wal.take mx).drop (mn - 1)

/-- Handles effect `e` that the WAL checkpoint core of connection `i` emitted
(`run_checkpoint_effect`). -/
leaf wckEffect (rust := "core/storage/wal.rs:5303-5354 run_checkpoint_effect")
    (s : Sys) (i : Nat) (c : WalCkptCore) (ret : Option (Tx × CommitCore))
    (e : wal_checkpoint.WalCkptEffect) : Sys :=
  let set (s : Sys) (c : WalCkptCore) (w : Bool) := setJob s i (.wck c w ret)
  match e with
  | .PrepareBackfill mn mx =>
    -- `try_iter_latest_frames` gives the latest frame of each page in the
    -- range, and the result is the length of that list
    -- (core/storage/wal.rs:5321-5329). So `n` is the number of different pages
    -- in the range.
    let n := ((frameRange s mn.bv.toNat mx.bv.toNat).map (·.page)).eraseDups.length
    set s (completeW c (.Pages (u64 n))) false
  | .SyncWal =>
    match submitSync s i with
    | none => set s (completeW c .Err) false
    | some s => set s c true
  | .Backfill =>
    -- `backfill_step` writes the frames into the database file (page cache).
    let db := (frameRange s c.min_frame.bv.toNat c.max_frame.bv.toNat).foldl
      (fun db f => db.set f.page (some f.val)) s.dbVol
    set { s with dbVol := db } (completeW c .Ok) false

/-- A fresh pager checkpoint core (`Pager::checkpoint_inner`). -/
leaf newPck (rust := "core/storage/pager.rs:5069-5075 PagerCkptCore")
    (m : CkptMode) (r : wal_checkpoint.CkptResult) : PagerCkptCore :=
  { phase := .Start, cfg := { mode := m, sync_off := false }, wal := r, result := none }

/-- One `step_once` of the WAL checkpoint core of connection `i`. -/
def wckStep (o : Opts) (s : Sys) (i : Nat) (c : WalCkptCore) (ret : Option (Tx × CommitCore)) :
    Label × Sys :=
  match (WalCkptCore.step_once walCkInst c s.ck).match with
  | .ok (none, c', k) => (.wck i "", setJob (s.setCk k) i (.wck c' false ret))
  | .ok (some (.Emit e), c', k) => (.wck i (reprStr e), wckEffect (s.setCk k) i c' ret e)
  | .ok (some (.Done r), _, k) =>
    -- The mutation `restartEarly` takes the restart slots and starts the new
    -- WAL generation (and truncates the WAL file) before the pager syncs the
    -- database file.
    let (r, s') :=
      if o.restartEarly && (c.cfg.mode matches .Restart | .Truncate _) then
        match (wal_checkpoint.lock_restart ckSlotsInst k).match with
        | .ok (true, k1) =>
          match (wal_checkpoint.finish_restart restartInst k1).match with
          | .ok k2 =>
            let s2 := s.setCk k2
            (r, if c.cfg.mode matches .Truncate _ then { s2 with wal := [] } else s2)
          | _ => (r, s.setCk k)
        | _ => (r, s.setCk k)
      else (r, s.setCk k)
    (.wck i "done", setJob s' i (.pck (newPck c.cfg.mode r) ret))
  | .ok (some (.Failed _), _, k) => (.wck i "failed", ckptEnd (s.setCk k) i ret false)
  | _ => (.panic i, s)

/-- Each list of `n` booleans. -/
def boolMasks : Nat → List (List Bool)
  | 0 => [[]]
  | n + 1 => (boolMasks n).flatMap fun m => [false :: m, true :: m]

/-- The state after a failed database fsync. The kernel wrote some dirty pages
before the error: page `p` is durable when `m[p]` is true. It marks the other
dirty pages clean, and the model drops them from the page cache. Such a page
can also stay in the cache, clean: then a read gives the new value, but no
later fsync writes it. The model does not take that case, because no read and
no recovery can see the difference: the page holds the value of a frame `f`
after `nbackfill`, and the failed checkpoint does not move `nbackfill`. Until a
later backfill writes the page again, frame `f` stays in the WAL, each reader
and recovery apply the WAL frames up to their snapshot on top of the database
file (`view`, `recover`), and their snapshot includes `f` (a checkpoint
copies no frame past the read mark of a reader). -/
def syncDbFail (s : Sys) (m : List Bool) : Sys :=
  { s with dbDur := List.zipWith (fun d (vb : Option Nat × Bool) => if vb.2 then vb.1.getD d else d)
                      s.dbDur (s.dbVol.zip m),
           dbVol := s.dbVol.map fun _ => none, errs := s.errs - 1 }

/-- One `step_once` of the pager checkpoint core of connection `i`, with the
effect leaves: `checkpoint_sync_db_file` (core/storage/pager.rs:5310-5338) for
`SyncDb` and `checkpoint_truncate_wal_file` (core/storage/pager.rs:5439-5456)
for `TruncateWal`. -/
leaf pckStep (rust := "core/storage/pager.rs:5080-5172 PagerCkptStep")
    (s : Sys) (i : Nat) (c : PagerCkptCore) (ret : Option (Tx × CommitCore)) :
    List (Label × Sys) :=
  let set (s : Sys) (c : PagerCkptCore) := setJob s i (.pck c ret)
  match (PagerCkptCore.step_once pagerCkInst c s.ck).match with
  | .ok (none, c', k) => .pck i "" ⟶ set (s.setCk k) c'
  | .ok (some (.Emit .SyncDb), c', k) =>
    let s' := s.setCk k
    let okS := { s' with dbDur := s'.dbDur.zipWith (fun d v => v.getD d) s'.dbVol,
                         dbVol := s'.dbVol.map fun _ => none }
    (.ckDb i true ⟶ set okS (completeP c' .Ok)) ++
      (if s'.errs > 0 then
        (boolMasks s'.dbVol.length).map fun m => (.ckDb i false, set (syncDbFail s' m) (completeP c' .Err))
       else no_step)
  | .ok (some (.Emit .TruncateWal), c', k) =>
    -- `checkpoint_truncate_wal_file` (core/storage/pager.rs:5439-5456) calls
    -- `truncate_wal` (core/storage/wal.rs:5026-5041), which calls
    -- `truncate_log` (core/storage/wal.rs:5542-5590): it truncates the WAL file
    -- to 0 and then syncs it. The model has no separate sync step, and no
    -- error of the truncate: `truncate_log` only logs that error.
    -- `ops` stays: the property `TruncateNoFsyncInFlight` (Props.lean) proves
    -- that `ops` is empty here.
    -- The new WAL generation started before this effect: in phase
    -- `LockRestart` the pager core takes the restart slots
    -- (protocols/src/wal_checkpoint.rs:565-579), and in phase `TruncateWal` it
    -- calls `finish_restart` (protocols/src/wal_checkpoint.rs:618-623) through
    -- `PagerCkptShell::finish_restart` (core/storage/pager.rs:1328-1330), which
    -- releases the slots. So `k` holds the restart, and `truncate_wal` restarts
    -- nothing, because `restart_pending` is false
    -- (core/storage/wal.rs:5034-5039).
    -- A failed sync of the truncate gives an error to the caller. The caller
    -- drops the pager core without `complete` (core/vdbe/mod.rs:3191-3208) and
    -- calls `cleanup_after_checkpoint_failure` (core/storage/pager.rs:4983-4988),
    -- which calls `reset_checkpoint_state` (core/storage/pager.rs:4961-4965) and
    -- `abort_checkpoint` (core/storage/wal.rs:4604-4607).
    -- `reset_checkpoint_state` drops the `CheckpointResult` through
    -- `clear_checkpoint_state` (core/storage/pager.rs:4969-4975), and its `Drop`
    -- (core/storage/wal.rs:105-110) drops the guard locks, which release the
    -- guard (core/storage/wal.rs:3448-3459). So the checkpoint ends as failed
    -- and releases the guard (`releaseGuard`); `unlockRestart` changes nothing,
    -- because the restart released the slots.
    -- The database file is durable here, and the restart needs each WAL frame
    -- below the max frame in the database file, so the old WAL and an empty WAL
    -- give the same pages to recovery.
    if syncRefused s.syncFailed then
      -- After a failed WAL fsync, `truncate_log` still truncates the WAL file
      -- (core/storage/wal.rs:5549-5564), but `sync_wal_file` fails the sync of
      -- the truncate without a sync (core/storage/wal.rs:5612-5616). So the
      -- truncate is not durable: after a crash the file can have its old
      -- length and its old frames, or be empty. The two steps are the two cases, as for a new failure below.
      (.pck i "TruncateWal" ⟶
        (rust := "core/storage/wal.rs:5612-5616 sync_failed" "core/storage/pager.rs:4983-4988 cleanup_after_checkpoint_failure"
          "core/storage/pager.rs:4961-4965 reset_checkpoint_state" "core/storage/wal.rs:105-110 maybe_guard" "core/storage/wal.rs:3448-3459 release_checkpoint_guard")
        ckptEnd (s.setCk (releaseGuard (unlockRestart k))) i ret false) ++
      (.pck i "TruncateWal" ⟶
        ckptEnd { s.setCk (releaseGuard (unlockRestart k)) with wal := [] } i ret false)
    else
      (.pck i "TruncateWal" ⟶ set { s.setCk k with wal := [] } (completeP c' .Ok)) ++
      -- A new failure of the fsync of the truncate (an injected I/O error).
      -- Both completions of the fsync call `mark_sync_failed`
      -- (core/storage/wal.rs:5570-5573, core/storage/wal.rs:5628-5630), so each
      -- later WAL fsync fails until the database is opened again
      -- (core/storage/wal.rs:5609-5616). The failed fsync does not make the
      -- truncate durable: after a crash the file can have its old length and its
      -- old frames, or be empty. The two steps are the two cases. In the first
      -- case the frames keep their state, so recovery reads the durable frames
      -- of the old WAL. Later frames go from position 1 with a new salt
      -- (`prev` 0 at position 1, `writeFrames`), and recovery stops at the first
      -- frame whose `prev` is not the `seq` of the frame before it, so it never
      -- puts an old frame after a new one. No WAL fsync succeeds after this
      -- step, so a new frame never becomes durable.
      (if s.errs > 0 then
        let sf := { s with syncFailed := syncMarks false, errs := s.errs - 1 }
        (.pck i "TruncateWal sync failed" ⟶
          (rust := "core/storage/wal.rs:5542-5590 truncate_log" "core/storage/wal.rs:5570-5573 mark_sync_failed"
            "core/storage/wal.rs:5628-5630 mark_sync_failed")
          ckptEnd (sf.setCk (releaseGuard (unlockRestart k))) i ret false) ++
        (.pck i "TruncateWal sync failed" ⟶
          ckptEnd { sf.setCk (releaseGuard (unlockRestart k)) with wal := [] } i ret false)
       else no_step)
  | .ok (some (.Emit e), c', k) =>
    -- `TruncateDb`: the database file has a fixed size in the model.
    -- `PublishProof`: reads the database header.
    .pck i (reprStr e) ⟶ set (s.setCk k) (completeP c' .Ok)
  | .ok (some .Done, _, k) => .pck i "done" ⟶ ckptEnd (s.setCk k) i ret true
  | .ok (some (.Failed _), _, k) => .pck i "failed" ⟶ ckptEnd (s.setCk k) i ret false
  | _ => .panic i ⟶ s

/-- Handles effect `e` that the core of connection `i` emitted. -/
def effect (s : Sys) (i : Nat) (tx : Tx) (sp : Bool) (c : CommitCore) (e : Effect) : Sys :=
  let setCore (s : Sys) (c : CommitCore) (w : Bool) := setJob s i (.core tx sp c w)
  -- An append run after a savepoint writes the pages that the rollback drops.
  let pages := if sp then (if (s.conn i).svp.isSome then tx.undone else tx.spill) else tx.pages
  match e with
  | .ReadDbSize => setCore s (complete c (.DbSize (u32 1))) false
  | .LoadDirtyPages => setCore s (complete c (.Pages (u32 pages.length))) false
  | .WriteFrames r _ =>
    let s := writeFrames s r.first.bv.toNat pages tx.id (!sp)
    -- `commit_prepared_frames` calls `complete_append_frame` for each frame,
    -- which caches the frame.
    let s := (rust := "core/storage/wal.rs:4970-4975 commit_prepared_frames" "core/storage/wal.rs:5197-5202 complete_append_frame")
      (List.range pages.length).foldl (fun s j => cacheFrame s (pages.getD j 0) (r.first.bv.toNat + j)) s
    let s := if sp then s else { s with written := s.written ++ [tx.id] }
    let s := s.updConn i fun k => { k with dirty := true }
    setCore s (complete c .Ok) false
  | .SyncWal =>
    match submitSync s i with
      | none => setCore s (complete c (.Err .SyncFailed)) false
      | some s => setCore s c true
  -- The auto-checkpoint after a commit is PASSIVE.
  | .Checkpoint => ckptStart s i (.Passive none) (some (tx, c))
  | _ => setCore s (complete c .Ok) false

/-- Connection `i` rolls back its write transaction (`Pager::rollback_tx`).
`WalFile::rollback` runs the extracted `wal_rollback.plan` with no savepoint:
the WAL position of the connection goes back to the committed max frame. Then
`end_write_tx` releases the write lock. The frames that the transaction wrote
stay in the WAL above the committed max frame, and `rollback_cache` drops them
from the frame cache. The model has no checksums, so the checksum of the
position is 0. The generation of the position is `gen`. `msg` is the label. -/
leaf rollbackTx (rust := "core/storage/pager.rs:3940-3966 rollback_tx" "core/storage/wal.rs:4545-4602 rollback"
    "core/storage/wal.rs:4596 rollback_cache")
    (s : Sys) (i : Nat) (msg : String) : Label × Sys :=
  match (wal_rollback.plan ⟨s.maxFrame, (0#u32, 0#u32), u32 s.gen⟩ none).match with
  | .ok (.Ok p) =>
    (.core i msg, { rollbackCache s p.max_frame.val with writer := none }.updConn i fun k =>
      { k with job := .idle, script := k.script.drop 1, localMax := p.max_frame })
  | _ => (.panic i, s)

/-- The WAL position that a savepoint records (`SavepointWalPos`): the local
max frame of the connection and the WAL generation. Rust records it only when
the connection holds the write lock; the model takes a savepoint only in a write
transaction. `get_checkpoint_seq` reads the generation of the connection; the
writer holds the write lock, so the model reads the shared generation `gen`. -/
leaf savepointPos (rust := "core/storage/pager.rs:2865-2885 open_savepoint_with_kind"
    "core/storage/wal.rs:4512 get_max_frame" "core/storage/wal.rs:4504 get_checkpoint_seq")
    (s : Sys) (k : Conn) : Std.U64 × Std.U32 :=
  (k.localMax, u32 s.gen)

/-- Connection `i` rolls back to its savepoint `sv` (`Pager::rollback_to_snapshot`).
`WalFile::rollback` runs the extracted `wal_rollback.plan` with the savepoint
position: the WAL position of the connection goes back to the savepoint, and
`rollback_cache` drops the frames above it from the frame cache. The frames stay
in the WAL. Then the transaction continues with the commit run of `pages`. The
assertion of `rollback_to_snapshot` (the max frame did not go back behind the
savepoint) is a panic. -/
leaf rollbackSavepoint (rust := "core/storage/pager.rs:2931-3057 rollback_to_snapshot"
    "core/storage/wal.rs:4545-4602 rollback" "core/storage/wal.rs:4596 rollback_cache")
    (s : Sys) (i : Nat) (tx : Tx) (sv : Std.U64 × Std.U32) : Label × Sys :=
  if (s.conn i).localMax.val < sv.1.val then (.panic i, s) else
  match (wal_rollback.plan ⟨s.maxFrame, (0#u32, 0#u32), u32 s.gen⟩ (some ⟨sv.1, (0#u32, 0#u32), sv.2⟩)).match with
  | .ok (.Ok p) =>
    (.core i "rollback to savepoint", setJob ((rollbackCache s p.max_frame.val).updConn i fun k =>
      { k with localMax := p.max_frame, svp := none }) i (.core tx false (newCore commitCfg) false))
  | _ => (.panic i, s)

/-- One `step_once` of the core of connection `i`. -/
def coreStep (o : Opts) (s : Sys) (i : Nat) (tx : Tx) (sp : Bool) (c : CommitCore) : Label × Sys :=
  match (CommitCore.step_once inst c { s with cur := i }).match with
  | .ok (none, c', s') => (.core i "", setJob s' i (.core tx sp c' false))
  | .ok (some (.Emit e), c', s') => (.core i (reprStr e), effect s' i tx sp c' e)
  | .ok (some (.Done _), _, s') =>
    if sp then
      match (s'.conn i).svp with
      | some sv => rollbackSavepoint s' i tx sv
      | none =>
        if tx.undo then rollbackTx s' i "rollback"
        else if tx.undone.isEmpty then (.core i "spill done", setJob s' i (.core tx false (newCore commitCfg) false))
        else (.core i "savepoint", setJob (s'.updConn i fun k => { k with svp := some (savepointPos s' k) }) i
          (.core tx true (newCore appendCfg) false))
    else
      (.core i "ACK", { s' with acked := s'.acked ++ [tx.id] }.updConn i fun k =>
        { k with job := .idle, script := k.script.drop 1 })
  | .ok (some (.Failed err), _, s') =>
    -- `Failed` returns an error from the commit (core/storage/pager.rs:4781-4784).
    -- The connection then rolls back with `rollback_tx`, which also calls
    -- `end_write_tx` and releases the write lock (core/storage/pager.rs:3961).
    rollbackTx s' i s!"failed {reprStr err}"
  | _ => (.panic i, s)

/-- Connection `i` takes the write lock and starts `tx`. -/
def beginTx (s : Sys) (i : Nat) (tx : Tx) : Sys :=
  -- With no spill, the savepoint is at the start of the transaction.
  let sv := tx.spill.isEmpty && !tx.undone.isEmpty
  let cfg := if tx.spill.isEmpty && tx.undone.isEmpty then commitCfg else appendCfg
  let job := Job.core tx (!(tx.spill.isEmpty && tx.undone.isEmpty)) (newCore cfg) false
  let pos := fun k : Conn => savepointPos s { k with localMax := s.maxFrame }
  let s' := s.updConn i fun k =>
    { k with localMax := s.maxFrame, job := job, svp := if sv then some (pos k) else none }
  { s' with writer := some i }

/-- The modes of a standalone checkpoint. -/
def ckModes : List CkptMode := [.Passive none, .Full, .Restart, .Truncate none]

/-- The job is a checkpoint. -/
def Job.isCkpt : Job → Bool
  | .wck .. | .pck .. => true
  | _ => false

/-- The `seq` of the last committed frame, or 0 when the max frame is 0. The
snapshot comparison uses it in place of `last_checksum` and `checkpoint_seq`
(core/storage/wal.rs:1240-1249): the model has no checksums and no WAL header,
and each frame write gets a new `seq`. When the max frame is 0 before and after
a restart, the model sees no change and Rust sees a new `checkpoint_seq`; then
the reader keeps a snapshot that equals the shared one. -/
def lastSeq (s : Sys) : Nat := ((s.wal.take s.maxFrame.val).getLast?.map (·.seq)).getD 0

/-- Reader `r` loads the shared snapshot (`load_coordination_snapshot` in
`WalFile::try_begin_read_tx`). It takes no lock. -/
leaf rloadStep (rust := "core/storage/wal.rs:3675 load_coordination_snapshot") (s : Sys) (r : Nat) : Sys :=
  s.updRdr r fun d => { d with st := .loaded s.maxFrame.val s.nbackfill (lastSeq s) }

/-- Reader `r` runs the extracted `claim_read_slot` on the snapshot `mf`, `nb`,
`ls` that it loaded in an earlier step (`WalFile::try_begin_read_tx`). Other
connections can take steps between the load and the claim, so the snapshot can
be stale; `snapshot_unchanged` compares it with the shared snapshot now.
`none` is a retry (`begin_read_tx`): the reader goes back to idle and loads
the snapshot again. -/
leaf rbeginStep (rust := "core/storage/wal.rs:3650-3732 try_begin_read_tx" "core/storage/wal.rs:3736-3758 begin_read_tx")
    (s : Sys) (r mf nb ls : Nat) : Label × Sys :=
  let u := s.maxFrame.val == mf && s.nbackfill == nb && lastSeq s == ls
  match (wal_read.claim_read_slot (readSlotsInst u) s.ck (u64 mf) (u64 nb)).match with
  | .ok (some .DbFile, k) =>
    (.rbegin r, (s.setCk k).updRdr r fun d => { d with st := .active 0 nb mf })
  | .ok (some (.Mark i), k) =>
    (.rbegin r, (s.setCk k).updRdr r fun d =>
      { d with st := .active i.val (k.marks.getD i.val wal_read.READMARK_NOT_USED).val mf })
  | .ok (none, k) => (.rbegin r, (s.setCk k).updRdr r fun d => { d with st := .idle })
  | _ => (.rpanic r, s)

/-- Reader `r` ends its read transaction (`end_read_tx`): it unlocks its slot,
which drops one shared holder. The `· - 1` does not stop at 0 in a reachable
state: the reader holds the slot, and `RdP.cnt` (Proofs/System/EndToEnd/Rd.lean)
makes the count equal to the number of readers that hold it. -/
leaf rendStep (rust := "core/storage/wal.rs:3767-3784 end_read_tx" "core/storage/wal.rs:1392-1398 unlock_read_mark")
    (s : Sys) (r slot : Nat) : Sys :=
  { s with slotR := s.slotR.modify slot (· - 1) }.updRdr r fun d => { left := d.left - 1, st := .idle }

/-- The steps of the reader connections. -/
def rdrSuccs (s : Sys) : List (Label × Sys) :=
  for r < s.rdrs.length,
    match (s.rdr r).st with
    | .idle => if (s.rdr r).left = 0 then no_step else .rload r ⟶ rloadStep s r
    | .loaded mf nb ls => [rbeginStep s r mf nb ls]
    | .active slot _ _ => .rend r ⟶ rendStep s r slot

/-- Every next state of `s`. -/
def succs (o : Opts) (s : Sys) : List (Label × Sys) :=
  let perConn := for i < s.conns.length,
    let k := s.conn i
    match k.job with
    | .idle =>
      (match k.script with
        | tx :: _ =>
          if s.writer.isNone && !s.ckW then .begin i ⟶ beginTx s i tx
          else no_step
        | [] => no_step) ++
      (if s.ckpts > 0 then
        ckModes.map fun m => (.ckptStart i m, ckptStart { s with ckpts := s.ckpts - 1 } i m none)
       else no_step)
    | .core tx sp c false => [coreStep o s i tx sp c]
    | .core _ _ _ true => no_step
    | .wck _ true _ => no_step
    | .wck c false ret => [wckStep o s i c ret]
    | .pck c ret => pckStep s i c ret
  -- With the gate, an op with `res = some _` holds the gate until its completion.
  let gateFree := s.ops.all (·.res.isNone)
  let perOp := for j < s.ops.length,
    let op := s.ops.getD j ⟨0, 0, none⟩
    let deliver (s : Sys) (ok : Bool) : Sys :=
      let s := { s with ops := s.ops.eraseIdx j }
      let s := if syncMarks ok && (o.ckptMarks || !(s.conn op.owner).job.isCkpt) then
        { s with syncFailed := true } else s
      match (s.conn op.owner).job with
      | .core tx sp c _ =>
        setJob s op.owner (.core tx sp (complete c (if ok then .Ok else .Err .Effect)) false)
      | .wck c true ret =>
        setJob s op.owner (.wck (completeW c (if ok then .Ok else .Err)) false ret)
      -- Not reached: `OpsOk` (Proofs/System/EndToEnd/Base.lean:450) is part of
      -- the invariant `G` of the proofs, and it says that the owner of each op
      -- runs `.core _ false _ true` or `.wck _ true _`. The reason is that only
      -- `submitSync` adds an op, its callers set one of these jobs, and a job in
      -- these forms takes no step (`perConn` above).
      | _ => s
    let check (s : Sys) : Bool × Sys :=
      if s.errPending then (false, { s with errPending := false })
      else (true, { s with wal := makeDurable s.wal op.upto })
    match op.res with
    | none =>
      let fail := if s.errs > 0 then
        .kfail j ⟶ { s with wal := dropVolatile s.wal, errPending := true, errs := s.errs - 1 }
        else no_step
      let (b, s2) := check s
      let run := if o.splitCheck then .kcheck j ⟶ { s2 with ops := s2.ops.set j { op with res := some b } }
                 else .deliver j ⟶ deliver s2 b
      fail ++ (if !o.serialSync then run
               else if !gateFree then no_step
               else if syncRefused s.syncFailed then .deliver j ⟶ deliver s false
               else run)
    | some b => .deliver j ⟶ deliver s b
  perConn ++ perOp ++ rdrSuccs s

/-- The initial state. `reads`: the number of read transactions of each reader
connection. -/
def init (scripts : List (List Tx)) (pages errs ckpts : Nat) (reads : List Nat := []) : Sys :=
  { conns := scripts.map fun sc => ⟨sc, .idle, ⟨0⟩, false, none⟩, wal := [], seq := 0, ops := [],
    errPending := false, errs, dbDur := List.replicate pages 0,
    dbVol := List.replicate pages none, maxFrame := ⟨0⟩, nbackfill := 0, syncFailed := false,
    writer := none, ckptLock := false, ckW := false, marks := restartMarks,
    slotW := List.replicate 5 false, ckpts, cur := 0, written := [], acked := [],
    slotR := List.replicate 5 0, rdrs := reads.map fun n => ⟨n, .idle⟩ }

/-! ## Frame contents, the database and runs -/

/-- The contents of a frame: page, value, commit mark. -/
abbrev Cnt := Nat × Nat × Bool

/-- The contents of the frame `f`. -/
def cnt (f : Frame) : Cnt := (f.page, f.val, f.commit)

/-- The database `d` with the frame contents `l` written on top, in order. -/
def applyC (l : List Cnt) (d : List Nat) : List Nat := l.foldl (fun d x => d.set x.1 x.2.1) d

/-- The page-cache view of the database file. -/
def merge (d : List Nat) (v : List (Option Nat)) : List Nat := List.zipWith (fun d v => v.getD d) d v

/-- The database that a reader with snapshot `sn` reads: the page-cache view of
the database file with the WAL frames `1..sn` on top. -/
def view (s : Sys) (sn : Nat) : List Nat := applyC ((s.wal.take sn).map cnt) (merge s.dbDur s.dbVol)

/-- The options of every system property: Turso with the WAL fsync gate
(`sync_wal_file`, see `Opts.serialSync`). -/
def gateOpts : Opts := { serialSync := true }

/-- One step of the system. -/
def Step (o : Opts) (a b : Sys) : Prop := ∃ l, (l, b) ∈ succs o a

/-- The state `s` is reachable by the gated system. -/
abbrev Reach (scripts : List (List Tx)) (pages errs ckpts : Nat) (reads : List Nat) (s : Sys) : Prop :=
  Relation.ReflTransGen (Step gateOpts) (init scripts pages errs ckpts reads) s

/-- One step of a run in which reader `r` stays active on slot `k` with read mark `m`. -/
def StepA (r k m : Nat) (s s' : Sys) : Prop :=
  Step gateOpts s s' ∧ ∃ sn, (s'.rdr r).st = .active k m sn

/-- `t` is a transaction of one of the scripts. -/
def InS (sc : List (List Tx)) (t : Tx) : Prop := ∃ l ∈ sc, t ∈ l

/-- The ids of the transactions. -/
def ids (P : List Tx) : List Nat := P.map (·.id)

/-- The scripts that the theorems cover. A page number can be `pages` or more:
then `List.set` ignores the write in the database and in recovery alike, so the
theorems still hold, but such a write models no Rust page. A condition
`p < pages` would only make the theorems weaker, so it is not here.
The conditions:
- each transaction has commit pages, and the page counts fit in a `u32`;
- no two transactions have the same id, so an id in `written` or `acked` names
  one transaction;
- no transaction has the id 0, so a page that a transaction wrote is different
  from a page of the empty database. -/
def GoodScripts (sc : List (List Tx)) : Prop :=
  (∀ l ∈ sc, ∀ t ∈ l, t.pages ≠ [] ∧ t.spill.length < 2 ^ 32 ∧ t.pages.length < 2 ^ 32 ∧
    t.undone.length < 2 ^ 32) ∧
  (sc.flatMap ids).Nodup ∧
  ∀ l ∈ sc, ∀ t ∈ l, t.id ≠ 0

/-- The job holds the checkpoint guard. -/
def guardOf : Job → Bool
  | .wck c _ _ => c.guard_held
  | .pck c _ => c.wal.guard_held
  | _ => false

/-- The step that starts a new WAL generation. `apply_restart` (Leaves.lean,
`applyRestart`: max frame 0, backfill count 0, new read marks) runs only in
`PagerCkptCore::finish_restart`, which the pager checkpoint core calls in the
phases `TruncateWal` and `Finalize` and which restarts only when
`wal.restart_held` is set (Extracted/Funs.lean, `wal_checkpoint.PagerCkptCore.finish_restart`).
The other caller, the `restartEarly` branch of `wckStep`, is off in `gateOpts`.
The property `RestartComplete` (Props.lean) proves that each gated step that
makes the max frame or the backfill count smaller is a `RestartStep`. -/
def RestartStep (s s' : Sys) : Prop :=
  ∃ i c ret l, (s.conn i).job = .pck c ret ∧ c.wal.restart_held = true ∧
    (c.phase = .TruncateWal ∨ c.phase = .Finalize) ∧ (l, s') ∈ pckStep s i c ret

/-! ## Names for the properties

`Trusted/Props.lean` states the claims with these names. Each name is short
for the term on its right. -/

/-- The database of `pages` pages, all 0 at first, after the transactions `S`,
in order. -/
abbrev dbAfter (pages : Nat) (S : List Tx) : List Nat := applyTxs (List.replicate pages 0) S

/-- The state of the read transaction of reader `r`. -/
abbrev Sys.readerState (s : Sys) (r : Nat) : RSt := (s.rdr r).st

/-- The read mark of read slot `k`. -/
abbrev Sys.readMark (s : Sys) (k : Nat) : Nat := (s.marks.getD k wal_read.READMARK_NOT_USED).val

/-- The database file as a read sees it: the page cache over the durable file. -/
abbrev Sys.dbFile (s : Sys) : List Nat := merge s.dbDur s.dbVol

/-- The database `d` with the WAL frames 1..n of `s` on top. -/
abbrev withFrames (s : Sys) (n : Nat) (d : List Nat) : List Nat := applyC ((s.wal.take n).map cnt) d

/-- WAL fsync number `j` in flight. -/
abbrev Sys.fsync (s : Sys) (j : Nat) : Op := s.ops.getD j ⟨0, 0, none⟩

/-- `s'` comes after `s` in a run of the gated system in which reader `r` stays
active on read slot `k` with read mark `m`. -/
abbrev ActiveRun (r k m : Nat) (s s' : Sys) : Prop := Relation.ReflTransGen (StepA r k m) s s'

end TursoProtocols.System
