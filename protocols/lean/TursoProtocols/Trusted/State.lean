import TursoProtocols.Extracted.Types
import TursoProtocols.Trusted.Dsl

/-! # The state of the system model

The state of N connections, the shared WAL state, the WAL file, the database
file and the reader connections. `Trusted/Leaves.lean` gives the hand-written
I/O leaves over this state, and `Trusted/Model.lean` gives the steps. -/

open Aeneas Aeneas.Std Result
open turso_protocols turso_protocols.wal_commit
open turso_protocols.wal_checkpoint (WalCkptCore PagerCkptCore CkptMode)

namespace TursoProtocols.System

instance {ty} : Hashable (UScalar ty) := ⟨fun x => hash x.bv.toNat⟩
instance {ty} : Repr (UScalar ty) := ⟨fun x _ => repr x.bv.toNat⟩

/- Equality, hashing and printing for the types of the extracted cores. The
bounded search uses them. -/
deriving instance BEq, Hashable, Repr for
  IoError, FrameRange, Mode, CommitCfg,
  Effect, EffectResult, CommitError, Outcome,
  Step, Phase, CommitCore, wal_checkpoint.CkptMode,
  wal_checkpoint.CkptError, wal_checkpoint.CkptResult, wal_checkpoint.WalCkptCfg, wal_checkpoint.WalCkptPhase,
  wal_checkpoint.WalCkptEffect, wal_checkpoint.WalCkptEffectResult, wal_checkpoint.WalCkptStep, wal_checkpoint.WalCkptCore,
  wal_checkpoint.PagerCkptCfg, wal_checkpoint.PagerCkptPhase, wal_checkpoint.PagerCkptEffect, wal_checkpoint.PagerCkptEffectResult,
  wal_checkpoint.PagerCkptStep, wal_checkpoint.PagerCkptCore

/-- The number `n` as a 32-bit value (it wraps). -/
def u32 (n : Nat) : Std.U32 := ⟨BitVec.ofNat _ n⟩
/-- The number `n` as a 64-bit value (it wraps). -/
def u64 (n : Nat) : Std.U64 := ⟨BitVec.ofNat _ n⟩

/-- The durability of a WAL frame. -/
inductive FSt
  /-- A successful fsync covered the frame. A crash keeps it. -/
  | durable
  /-- The frame is in the page cache only. A crash can lose it. -/
  | volatile
  /-- A failed writeback dropped the frame. The page cache still holds its
  bytes, but a crash loses them. -/
  | lost
  deriving BEq, Hashable, Repr

/-- A WAL frame. Recovery uses `seq` and `prev` as the checksum chain. -/
structure Frame where
  /-- The database page that the frame holds. -/
  page : Nat
  /-- The value of the page (the id of the transaction that wrote it). -/
  val : Nat
  /-- The frame is the commit frame of its transaction. -/
  commit : Bool
  /-- A unique write number. -/
  seq : Nat
  /-- The `seq` of the frame before this one when this frame was written. -/
  prev : Nat
  st : FSt
  deriving BEq, Hashable, Repr

/-- A write transaction. Each page that it writes gets the value `id`. -/
structure Tx where
  id : Nat
  /-- Pages that go out first as an append run (a cache spill). -/
  spill : List Nat
  /-- Pages that go out with the commit. -/
  pages : List Nat
  /-- After the spill, the connection runs `ROLLBACK` in place of the commit
  (`rollbackTx` in Model.lean). It has no effect when `spill` is empty. -/
  undo : Bool := false
  /-- Pages that the transaction writes after a savepoint and then drops with a
  rollback to that savepoint (`ROLLBACK TO`). After the spill, the connection
  takes a savepoint, writes these pages as an append run, rolls back to the
  savepoint, and then commits `pages`. With `[]`, there is no savepoint. -/
  undone : List Nat := []
  deriving BEq, Hashable, Repr

/-- All the pages that the transaction writes. -/
def Tx.writes (t : Tx) : List Nat := t.spill ++ t.pages

/-- A WAL fsync in flight. -/
structure Op where
  /-- The connection that submitted the fsync. -/
  owner : Nat
  /-- The length of the WAL when the fsync was submitted. The Rust fsync
  (`file.sync`, core/storage/wal.rs:5637) syncs the whole WAL file: it covers
  each write that completed before it, and maybe later writes too. The model
  covers exactly the frames below `upto` (`makeDurable`). It does not model a
  later frame that this fsync makes durable. -/
  upto : Nat
  /-- `none` until the kernel checks the writeback error state; then the result. -/
  res : Option Bool
  deriving BEq, Hashable, Repr

/-- What a connection does now. -/
inductive Job
  /-- Nothing. -/
  | idle
  /-- The connection runs a commit core for `tx`. `spill`: the core writes the
  append run. `waiting`: its `SyncWal` is in flight. -/
  | core (tx : Tx) (spill : Bool) (c : CommitCore) (waiting : Bool)
  /-- The WAL part of a checkpoint (`WalFile::checkpoint_inner`). `waiting`: its
  `SyncWal` is in flight. `ret`: the commit core that emitted
  `Effect::Checkpoint`, if any. -/
  | wck (c : WalCkptCore) (waiting : Bool) (ret : Option (Tx × CommitCore))
  /-- The pager part of a checkpoint (`Pager::checkpoint`, `CheckpointPhase::Step`). -/
  | pck (c : PagerCkptCore) (ret : Option (Tx × CommitCore))
  deriving BEq, Hashable, Repr

/-- A writer connection. -/
structure Conn where
  /-- The transactions that the connection still runs, in order. -/
  script : List Tx
  job : Job
  /-- The WAL position of this connection (`WalFile.max_frame`). -/
  localMax : Std.U64
  /-- The connection wrote frames that no successful fsync covered (`WalFile.dirty`). -/
  dirty : Bool
  /-- The WAL position of the open savepoint (`SavepointWalPos`): the max frame
  and the generation (`checkpoint_seq`). The model has no checksums. -/
  svp : Option (Std.U64 × Std.U32) := none
  deriving BEq, Hashable, Repr

/-- The read transaction of a reader connection (`WalFile::begin_read_tx` ..
`end_read_tx`). -/
@[rust "core/storage/wal.rs:3644-3778 try_begin_read_tx"]
inductive RSt
  /-- The reader has no read transaction. -/
  | idle
  /-- The reader loaded the shared snapshot (`load_coordination_snapshot`,
  core/storage/wal.rs:3669) and holds no slot yet. `mf`: the max frame, `nb`:
  the backfill count, `ls`: `lastSeq` (Model.lean) of the snapshot. -/
  | loaded (mf nb ls : Nat)
  /-- The reader holds read slot `slot` in shared mode. `mark`: the read mark of
  the slot when the reader took it. `snap`: the max frame of its snapshot. -/
  | active (slot mark snap : Nat)
  deriving BEq, Hashable, Repr

/-- A reader connection. -/
structure Rdr where
  /-- The number of read transactions that the reader can still start. -/
  left : Nat
  st : RSt
  deriving BEq, Hashable, Repr

/-- The state of the whole system: the connections, the WAL file, the database
file and the shared WAL state. `slotR` is the reader count of `TursoRwLock`. -/
@[rust "core/storage/wal.rs:549-725 TursoRwLock"]
structure Sys where
  /-- The writer connections. -/
  conns : List Conn
  /-- The WAL file. Frame `i` (1-based) is `wal[i - 1]`. -/
  wal : List Frame
  /-- The last frame write number. -/
  seq : Nat
  /-- The WAL fsyncs in flight. -/
  ops : List Op
  /-- A writeback error that no fsync reported yet (Linux errseq on the shared fd). -/
  errPending : Bool
  /-- The number of I/O errors that the environment can still inject. -/
  errs : Nat
  /-- The durable value of each database page. -/
  dbDur : List Nat
  /-- The page-cache value of each database page, if it differs from the durable one. -/
  dbVol : List (Option Nat)
  /-- The shared committed max frame (the `WalSharedRuntime` snapshot). -/
  maxFrame : Std.U64
  /-- The number of WAL frames that a checkpoint copied into the database file. -/
  nbackfill : Nat
  /-- An earlier WAL fsync failed (`sync_failed`). -/
  syncFailed : Bool
  /-- The connection that holds the WAL write lock. -/
  writer : Option Nat
  /-- The checkpoint lock (a part of the checkpoint guard). -/
  ckptLock : Bool
  /-- The checkpoint guard holds the WAL write lock (FULL, RESTART, TRUNCATE). -/
  ckW : Bool
  /-- The read marks of the read slots 0..4. -/
  marks : List Std.U32
  /-- The exclusive lock of each read slot. -/
  slotW : List Bool
  /-- The number of standalone checkpoints that idle connections can still start. -/
  ckpts : Nat
  /-- The connection that runs `step_once` now. The shared-state methods use it. -/
  cur : Nat
  /-- The transactions that wrote their commit frame, in write order. -/
  written : List Nat
  /-- The transactions whose commit returned `Done` (the acked commits). -/
  acked : List Nat
  /-- The number of shared holders of each read slot. -/
  slotR : List Nat
  /-- The reader connections. -/
  rdrs : List Rdr
  /-- The frame cache (`frame_cache`): the pairs (page, frame) in the order
  that `cache_frame` added them. The Rust cache keeps one ascending list of
  frames for each page; this list in that order gives the same lists. -/
  cache : List (Nat × Nat) := []
  /-- The high-water mark of the frame cache (`frame_cache_high_water`). -/
  cacheHw : Nat := 0
  /-- The WAL generation (`checkpoint_seq` of the WAL header). A WAL restart
  adds 1 to it. The Rust value is a `u32` that wraps; the cores get it as
  `u32 gen`, which wraps the same way. -/
  gen : Nat := 0
  deriving BEq, Hashable, Repr

/-- Choices of the model. Every property in `Props.lean` uses `gateOpts`: the
defaults with `serialSync := true`, which is Turso now. For each field:
- `ckptMarks := true` is Turso (each failed WAL fsync calls `mark_sync_failed`,
  core/storage/wal.rs:5626-5628); `false` is a mutation.
- `splitCheck := true` is Turso with threads or io_uring; `false` is a variant
  with one atomic step.
- `serialSync := false` is Turso before the gate, which has a durability
  counterexample (`Search/Main.lean`); `true` is Turso with the gate.
- `restartEarly := false` is Turso; `true` is a mutation.

Each WAL fsync of the model goes through `start_sync`
(core/storage/wal.rs:5039-5066): the commit `SyncWal` calls `sync_keep_dirty`
(core/storage/pager.rs:1529) and the checkpoint `SyncWal` calls `sync`
(core/storage/wal.rs:5338). `start_sync` calls `sync_wal_file`
(core/storage/wal.rs:5596-5648). When the fsync fails, two completions call
`mark_sync_failed`: the one of `start_sync` (core/storage/wal.rs:5051) and the
one of `sync_wal_file` (core/storage/wal.rs:5626-5628). Either call is enough
for `ckptMarks := true`. The field cites the call in `sync_wal_file` because
that call also runs for the fsync of `truncate_log` (core/storage/wal.rs:5563),
which does not use `start_sync`. `Opts` cites both calls, `sync_wal_file` and
the gate (core/storage/wal.rs:1602-1625). -/
@[rust "core/storage/wal.rs:5039-5066 start_sync" "core/storage/wal.rs:5051 mark_sync_failed" "core/storage/wal.rs:5596-5648 sync_wal_file"
  "core/storage/wal.rs:1602-1625 try_acquire_sync_gate"]
structure Opts where
  /-- The completion of a failed checkpoint WAL fsync calls `mark_sync_failed`. -/
  ckptMarks : Bool := true
  /-- The kernel error check and the completion callback are separate steps
  (two threads, or io_uring). With false, they are one atomic step. -/
  splitCheck : Bool := true
  /-- The WAL fsync gate (`sync_wal_file`, core/storage/wal.rs:5596-5648). One
  WAL fsync (commit or
  checkpoint) holds the gate at a time. Waiters take it in any order. The fsync
  checks `sync_failed` when it takes the gate, and the gate refuses it (Err)
  when `sync_failed` is set. A failed fsync sets `sync_failed`. The completion
  releases the gate. Taking the gate and the kernel check are one step: between
  the two, no other WAL fsync can run and nothing sets `sync_failed`. -/
  serialSync : Bool := false
  /-- The mutation: when a RESTART or TRUNCATE WAL checkpoint core ends, the
  shell takes the restart slots and restarts the WAL (and truncates the file for
  TRUNCATE) at once, before the pager core syncs the database file. -/
  restartEarly : Bool := false
  deriving BEq, Hashable, Repr

/-- The list `l` with `f` applied to element `i`. -/
def setAt {α} (l : List α) (i : Nat) (f : α → α) : List α :=
  l.modify i f

/-- Writer connection `i`. -/
def Sys.conn (s : Sys) (i : Nat) : Conn :=
  s.conns.getD i ⟨[], .idle, ⟨0⟩, false, none⟩

/-- The state `s` with `f` applied to writer connection `i`. -/
def Sys.updConn (s : Sys) (i : Nat) (f : Conn → Conn) : Sys :=
  { s with conns := setAt s.conns i f }

/-- The part of `Sys` that the checkpoint cores read and write. The cores run
on this part only, so they cannot change the WAL file, the fsyncs or the
database file. The part has the frame cache, because `apply_restart` clears it. -/
structure CkSh where
  maxFrame : Std.U64
  nbackfill : Nat
  writer : Option Nat
  ckptLock : Bool
  ckW : Bool
  marks : List Std.U32
  slotW : List Bool
  slotR : List Nat
  cache : List (Nat × Nat)
  cacheHw : Nat
  gen : Nat

/-- The checkpoint part of `s`. -/
def Sys.ck (s : Sys) : CkSh :=
  ⟨s.maxFrame, s.nbackfill, s.writer, s.ckptLock, s.ckW, s.marks, s.slotW, s.slotR, s.cache, s.cacheHw, s.gen⟩

/-- Writes back the checkpoint part. The cores only read `writer`. -/
def Sys.setCk (s : Sys) (c : CkSh) : Sys :=
  { s with maxFrame := c.maxFrame, nbackfill := c.nbackfill, ckptLock := c.ckptLock,
           ckW := c.ckW, marks := c.marks, slotW := c.slotW, slotR := c.slotR,
           cache := c.cache, cacheHw := c.cacheHw, gen := c.gen }

/-- Reader connection `r`. -/
def Sys.rdr (s : Sys) (r : Nat) : Rdr := s.rdrs.getD r ⟨0, .idle⟩

/-- The state `s` with `f` applied to reader connection `r`. -/
def Sys.updRdr (s : Sys) (r : Nat) (f : Rdr → Rdr) : Sys :=
  { s with rdrs := setAt s.rdrs r f }

end TursoProtocols.System
