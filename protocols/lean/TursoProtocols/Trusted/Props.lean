import TursoProtocols.Trusted.Model
import TursoProtocols.Trusted.CommitEnv

/-! # The properties that the proofs prove

Each `property` is a claim: for all its parameters, the `requires` lines give
the `ensures` lines. The `ensures` lines are joined with "and": each one is
true. A binder such as `(h : i < s'.wal.length)` is the proof that the index is
in range, which `s'.wal[i]` needs. It is a closed `Prop` over the names of `Extracted/` and
`Trusted/` only. `Proofs/Top.lean` proves each one, and `Check.lean` fails the
build unless each proof uses only the standard axioms. Put only properties in
this namespace: `Check.lean` refuses any other constant. To trust the result,
read this file and the other files of `Trusted/`.

The system properties talk about one run of the model (`Reach`). Each one uses
`gateOpts`, so each one is about Turso WITH the WAL fsync gate: one WAL fsync
runs at a time in the process, and it fails at once when an earlier WAL fsync
failed. The gate is in Rust: `sync_wal_file` (core/storage/wal.rs:5566-5616)
and `try_acquire_sync_gate` / `release_sync_gate` (core/storage/wal.rs:1599-1622).
Without the gate (`Opts` defaults, `serialSync := false`) durability is false:
`lake exe wal_search` finds a counterexample for "turso, 1 error"
(`Search/Main.lean`). In Rust the gate is released before the result reaches
the caller (core/storage/wal.rs:5597-5603). The model releases it in the same
step that delivers the result (`deliver` in `succs`).

The parameters of the run are the transactions of each writer
(`scripts`), the number of database pages, the number of I/O errors that the
environment can inject, the number of standalone checkpoints and the number of
read transactions of each reader. -/

open Aeneas Aeneas.Std
open turso_protocols
open TursoProtocols.System

/-- The frame of page `p` that the WAL gives for the range `lo..=hi`: the last
frame of page `p` at or below frame `hi`, if it is not below frame `lo`. Frame
`n + 1` is `s.wal[n]`. -/
def TursoProtocols.System.walFind (s : Sys) (p lo hi : Nat) : Option Nat :=
  ((((List.range hi).filter fun n => s.wal[n]?.map (·.page) == some p).getLast?).map (· + 1)).filter (lo ≤ ·)

namespace TursoProtocols.Props

/-- Durability: a crash at any reachable state recovers the database after a
prefix `S` of the transactions that wrote a commit frame. `S` holds every acked
transaction. `GoodScripts` makes each id name one transaction, so "the acked id
`a` is in `ids S`" means that the acked transaction is in `S`. -/
property DurableReach (scripts : List (List Tx)) (pages errs ckpts : Nat) (reads : List Nat)
    (s : Sys)
  requires
    GoodScripts scripts
    Reach scripts pages errs ckpts reads s
    s.wal.length < 2^32
  ensures
    ∃ S : List Tx,
      recover s = dbAfter pages S ∧
      ids S is_prefix_of s.written ∧
      (∀ t ∈ S, InS scripts t) ∧
      ∀ a ∈ s.acked, a ∈ ids S

/-- A WAL fsync that reports success makes each frame below its end durable. -/
property FsyncOkDurable (scripts : List (List Tx)) (pages errs ckpts : Nat) (reads : List Nat)
    (s s' : Sys) (j : Nat)
  requires
    Reach scripts pages errs ckpts reads s
    (Label.kcheck j, s') ∈ succs gateOpts s
    (s'.fsync j).res = some true
  ensures
    ∀ i (h : i < s'.wal.length), i < (s.fsync j).upto → s'.wal[i].st = .durable

/-- The step that starts a new WAL generation begins and ends with no reader on a
read slot. A reader can have loaded the shared snapshot (`.loaded`) and hold no
slot: its claim compares the snapshot again under `shared.read()` and retries when
it changed (core/storage/wal.rs:1377-1380, `readSlotsInst`). -/
property RestartSafe (scripts : List (List Tx)) (pages errs ckpts : Nat) (reads : List Nat)
    (s s' : Sys)
  requires
    GoodScripts scripts
    Reach scripts pages errs ckpts reads s
    RestartStep s s'
  ensures
    ∀ r k m sn, s.readerState r ≠ .active k m sn ∧ s'.readerState r ≠ .active k m sn

/-- Each step of the gated system that makes the max frame or the backfill
count smaller is a `RestartStep`. So `RestartSafe` is about each such step. A
restart when the max frame and the backfill count are already 0 changes no mark
that a reader uses, and this property does not cover it. -/
property RestartComplete (scripts : List (List Tx)) (pages errs ckpts : Nat) (reads : List Nat)
    (s s' : Sys)
  requires
    GoodScripts scripts
    Reach scripts pages errs ckpts reads s
    Step gateOpts s s'
    s'.maxFrame.val < s.maxFrame.val ∨ s'.nbackfill < s.nbackfill
  ensures
    RestartStep s s'

/-- A reader on read slot `k ≥ 1` with read mark `m`:
- the slot still has mark `m`;
- the backfill count is at most `m`;
- each page of the database file is the page of the database after a prefix
  `B` of the written transactions (the earlier WAL generations), with the
  frames of this WAL generation on top only up to `j ≤ m` (page cache) and
  `kd ≤ j` (durable). `kd` and `j` can be different for each page, because a
  failed database fsync makes only some pages durable (`syncDbFail`, Model.lean);
- each WAL checkpoint copies no frame after `m`. -/
property ReaderSafe (scripts : List (List Tx)) (pages errs ckpts : Nat) (reads : List Nat)
    (s : Sys) (r k m sn : Nat)
  requires
    GoodScripts scripts
    Reach scripts pages errs ckpts reads s
    s.readerState r = .active k m sn
    k ≠ 0
  ensures
    s.readMark k = m
    s.nbackfill ≤ m
    ∃ B, ids B is_prefix_of s.written ∧ (∀ t ∈ B, InS scripts t) ∧
      ∀ p : Nat, ∃ kd j, kd ≤ j ∧ j ≤ m ∧
        s.dbDur[p]? = (withFrames s kd (dbAfter pages B))[p]? ∧
        s.dbFile[p]? = (withFrames s j (dbAfter pages B))[p]?
    ∀ i c w ret, (s.conn i).job = .wck c w ret → c.phase ≠ .Start →
      c.min_frame.val = s.nbackfill + 1 ∧ c.max_frame.val ≤ m

/-- While a reader holds read slot 0, no checkpoint holds the guard, so no
checkpoint copies frames. -/
property Reader0Safe (scripts : List (List Tx)) (pages errs ckpts : Nat) (reads : List Nat)
    (s : Sys) (r m sn : Nat)
  requires
    GoodScripts scripts
    Reach scripts pages errs ckpts reads s
    s.readerState r = .active 0 m sn
  ensures
    m = s.nbackfill
    s.ckptLock = false
    ∀ i, guardOf (s.conn i).job = false
    ∀ i c w ret, (s.conn i).job = .wck c w ret → c.phase = .Start
    ∀ i c ret, (s.conn i).job = .pck c ret → c.wal.guard_held = false ∧ c.wal.backfilled.val = 0

/-- Across one step in which a reader stays active with the same slot, mark and
snapshot, its slot keeps its read mark (slot `k ≥ 1`), or the backfill count
stays the same (slot 0). -/
property ReaderPinned (scripts : List (List Tx)) (pages errs ckpts : Nat) (reads : List Nat)
    (s s' : Sys) (r k m sn : Nat)
  requires
    GoodScripts scripts
    Reach scripts pages errs ckpts reads s
    Step gateOpts s s'
    s.readerState r = .active k m sn
    s'.readerState r = .active k m sn
  ensures
    k = 0 → s'.nbackfill = s.nbackfill
    k ≠ 0 → s'.readMark k = s.readMark k

/-- View stability: in a run in which a reader on read slot `k ≥ 1` stays active
with mark `m`, the reader keeps its snapshot `sn`, its view stays the same, and
the view is the database after a prefix `S` of the written transactions. -/
property ViewStable (scripts : List (List Tx)) (pages errs ckpts : Nat) (reads : List Nat)
    (s s' : Sys) (r k m sn : Nat)
  requires
    GoodScripts scripts
    Reach scripts pages errs ckpts reads s
    s.readerState r = .active k m sn
    k ≠ 0
    ActiveRun r k m s s'
  ensures
    s'.readerState r = .active k m sn
    view s' sn = view s sn
    ∃ S, view s sn = dbAfter pages S ∧ ids S is_prefix_of s.written ∧ ∀ t ∈ S, InS scripts t

/-- View stability on read slot 0. The first `ensures` line follows almost
directly from `ActiveRun`, which keeps the slot and the mark at each step; the
claim is in the second line. A reader takes slot 0 only when the max frame
equals the backfill count, and then it reads only the database file
(`ReadSlot::DbFile`). A checkpoint takes slot 0 exclusively (`acquire_guard`).
So in a run in which a reader stays active on slot 0 with mark `m`, the reader
keeps its snapshot `sn` and the database file that it reads stays the same. -/
property View0Stable (rust := "protocols/src/wal_read.rs:66 try_read_slot" "protocols/src/wal_read.rs:74 DbFile"
    "protocols/src/wal_checkpoint.rs:308 acquire_guard")
    (scripts : List (List Tx)) (pages errs ckpts : Nat) (reads : List Nat)
    (s s' : Sys) (r m sn : Nat)
  requires
    GoodScripts scripts
    Reach scripts pages errs ckpts reads s
    s.readerState r = .active 0 m sn
    ActiveRun r 0 m s s'
  ensures
    s'.readerState r = .active 0 m sn
    s'.dbFile = s.dbFile

/-- When the pager checkpoint core of connection `i` emits `TruncateWal`, no WAL
fsync is in flight. That step of `pckStep` (Model.lean) sets `wal := []` and
keeps `ops`, so this property is necessary: else an fsync that started before
the truncate could mark frames of the new WAL as durable. In Rust, the TRUNCATE
checkpoint holds the checkpoint lock, read slot 0 exclusively and the write
lock (`acquire_checkpoint_guard`). A committing writer holds the write lock
until its WAL fsync ends (`Effect::SyncWal`, `submitted_sync`). A statement
reset waits for its pending I/O before the rollback. The model does not include
one Rust case: an fsync that the backend runs after `file.sync` returned an
error (core/storage/wal.rs:5605-5613), which is a submit error. -/
property TruncateNoFsyncInFlight (rust := "core/storage/wal.rs:1401-1421 acquire_checkpoint_guard"
    "core/storage/pager.rs:1529-1530 sync_keep_dirty" "core/storage/pager.rs:1575-1582 submitted_sync"
    "core/statement.rs:1751-1764 io_completions")
    (scripts : List (List Tx)) (pages errs ckpts : Nat) (reads : List Nat)
    (s : Sys) (i : Nat) (c c' : wal_checkpoint.PagerCkptCore)
    (ret : Option (Tx × wal_commit.CommitCore)) (k : CkSh)
  requires
    GoodScripts scripts
    Reach scripts pages errs ckpts reads s
    (s.conn i).job = .pck c ret
    wal_checkpoint.PagerCkptCore.step_once pagerCkInst c s.ck = .ok (some (.Emit .TruncateWal), c', k)
  ensures
    s.ops = []

/-- A witness for the system properties: some scripts with at least one
transaction meet `GoodScripts`. So
the `requires` line `GoodScripts scripts` does not make the system properties
true only because nothing meets it. -/
property GoodScriptsExist
  ensures
    ∃ scripts : List (List Tx), (∃ l ∈ scripts, l ≠ []) ∧ GoodScripts scripts

/-- A witness for the durability properties: some run with `GoodScripts` acks a
transaction. So the `∀ a ∈ s.acked` line of `DurableReach` is not true only
because no run acks a transaction. -/
property AckReachable
  ensures
    ∃ (scripts : List (List Tx)) (pages errs ckpts : Nat) (reads : List Nat) (s : Sys),
      GoodScripts scripts ∧ Reach scripts pages errs ckpts reads s ∧ s.acked ≠ []

/-- A witness for `View0Stable`: while a reader holds read slot 0, a writer
can write frames to the WAL. So `View0Stable` is not true only because no
frame is written while a slot-0 reader is active.
The witness has reader 0 active with `m = 0` and `sn = 0`. -/
property Reader0CommitReachable
  ensures
    ∃ (scripts : List (List Tx)) (pages errs ckpts : Nat) (reads : List Nat) (s s' : Sys)
      (r m sn : Nat),
      GoodScripts scripts ∧ Reach scripts pages errs ckpts reads s ∧
      s.readerState r = .active 0 m sn ∧ ActiveRun r 0 m s s' ∧
      s.written.length < s'.written.length

/-- A witness for `ReaderSafe`, `ReaderPinned` and `ViewStable`: while a reader
holds a read slot that is not 0, a writer can write frames to the WAL and a
checkpoint can backfill frames. So these properties are not true only because
no frame is written or backfilled while such a reader is active. -/
property ReaderCkptReachable
  ensures
    ∃ (scripts : List (List Tx)) (pages errs ckpts : Nat) (reads : List Nat) (s s' : Sys)
      (r k m sn : Nat),
      GoodScripts scripts ∧ Reach scripts pages errs ckpts reads s ∧
      s.readerState r = .active k m sn ∧ k ≠ 0 ∧ ActiveRun r k m s s' ∧
      s.written.length < s'.written.length ∧ s.nbackfill < s'.nbackfill

/-- A witness for `TruncateNoFsyncInFlight`: a pager checkpoint core in a
reachable state emits `TruncateWal` while the WAL has frames. -/
property TruncateReachable
  ensures
    ∃ (scripts : List (List Tx)) (pages errs ckpts : Nat) (reads : List Nat) (s : Sys) (i : Nat)
      (c c' : wal_checkpoint.PagerCkptCore) (ret : Option (Tx × wal_commit.CommitCore)) (k : CkSh),
      GoodScripts scripts ∧ Reach scripts pages errs ckpts reads s ∧
      (s.conn i).job = .pck c ret ∧
      wal_checkpoint.PagerCkptCore.step_once pagerCkInst c s.ck = .ok (some (.Emit .TruncateWal), c', k) ∧
      s.wal ≠ []

/-- A witness for `RestartSafe` and `RestartComplete`: a reachable step starts a
new WAL generation after a commit. -/
property RestartReachable
  ensures
    ∃ (scripts : List (List Tx)) (pages errs ckpts : Nat) (reads : List Nat) (s s' : Sys),
      GoodScripts scripts ∧ Reach scripts pages errs ckpts reads s ∧
      RestartStep s s' ∧ 0 < s.maxFrame.val

/-- A witness for the error paths: with one injected I/O error, a run reaches a
failed WAL fsync. After it, `syncFailed` is set, a transaction wrote its
commit frame, no commit is acked and each connection is idle. -/
property FsyncFailReachable
  ensures
    ∃ (scripts : List (List Tx)) (pages errs ckpts : Nat) (reads : List Nat) (s : Sys),
      GoodScripts scripts ∧ Reach scripts pages errs ckpts reads s ∧
      s.syncFailed = true ∧ s.written ≠ [] ∧ s.acked = [] ∧
      ∀ i < s.conns.length, (s.conn i).job = .idle

/-- A witness for `Reader0Safe` after a backfill: a reader can hold read slot 0
when a checkpoint copied all frames into the database file
(`claim_read_slot` takes slot 0 only if the max frame equals the backfill
count). -/
property Reader0BackfillReachable (rust := "protocols/src/wal_read.rs:66 nbackfills")
  ensures
    ∃ (scripts : List (List Tx)) (pages errs ckpts : Nat) (reads : List Nat) (s : Sys)
      (r m sn : Nat),
      GoodScripts scripts ∧ Reach scripts pages errs ckpts reads s ∧
      s.readerState r = .active 0 m sn ∧ 0 < s.nbackfill

/-- No gated step from a reachable state is a panic of a core or of a reader.
`coreStep`, `wckStep`, `pckStep` and `rbeginStep` (Model.lean) give the label
`panic` or `rpanic` when the extracted `step_once` fails, for example on an
arithmetic overflow or a failed assertion. The total count of pages in the
scripts fits in a `u32`, as frame numbers do. -/
property NoPanic
    (scripts : List (List Tx)) (pages errs ckpts : Nat) (reads : List Nat)
    (s s' : Sys) (l : Label)
  requires
    GoodScripts scripts
    ((scripts.flatMap id).map fun t => t.pages.length + t.spill.length).sum < 2 ^ 32
    Reach scripts pages errs ckpts reads s
    (l, s') ∈ succs gateOpts s
  ensures
    ∀ i, l ≠ .panic i
    ∀ r, l ≠ .rpanic r

/-- The savepoint of a writer in its append run fits its WAL position:
`rollbackSavepoint` (Model.lean) does not take its panic branch, and the
extracted `wal_rollback.plan` gives neither `StaleGeneration` nor
`BehindCommitted`. The plan rolls back to the frame of the savepoint. -/
property SavepointPlanOk
    (scripts : List (List Tx)) (pages errs ckpts : Nat) (reads : List Nat)
    (s : Sys) (i : Nat) (tx : Tx) (c : wal_commit.CommitCore) (sv : Std.U64 × Std.U32)
  requires
    GoodScripts scripts
    ((scripts.flatMap id).map fun t => t.pages.length + t.spill.length).sum < 2 ^ 32
    Reach scripts pages errs ckpts reads s
    (s.conn i).job = .core tx true c false
    (s.conn i).svp = some sv
  ensures
    sv.1.val ≤ (s.conn i).localMax.val
    wal_rollback.plan ⟨s.maxFrame, (0#u32, 0#u32), u32 s.gen⟩ (some ⟨sv.1, (0#u32, 0#u32), sv.2⟩) =
      .ok (.Ok ⟨sv.1, (0#u32, 0#u32), false⟩)

/-! ## No silent `complete` failure and more witnesses -/

/-- `complete`, `completeW`, `completeP` and `ckptEnd` (Model.lean) map a
failure of the extracted `complete` to a `Failed` core, with no `panic` label.
The extracted `complete` of each core fails only on `massert result.is_none`.
This property shows that each core that the model gives to `complete` has no
result yet, so that mapping never runs:
- the core of a commit job and of a WAL checkpoint job that waits for a WAL
  fsync;
- the core that `step_once` gives with an effect, for each of the three cores;
- the commit core that a checkpoint job gives back when it ends. -/
property CompleteOk (rust := "protocols/src/wal_commit.rs:392-398 complete")
    (scripts : List (List Tx)) (pages errs ckpts : Nat) (reads : List Nat)
    (s : Sys) (i : Nat)
  requires
    GoodScripts scripts
    Reach scripts pages errs ckpts reads s
  ensures
    ∀ tx sp c, (s.conn i).job = .core tx sp c true → c.result = none
    ∀ tx sp c c' k e, (s.conn i).job = .core tx sp c false →
      wal_commit.CommitCore.step_once inst c { s with cur := i } = .ok (some (.Emit e), c', k) →
      c'.result = none
    ∀ c w ret c' k e, (s.conn i).job = .wck c w ret →
      wal_checkpoint.WalCkptCore.step_once walCkInst c s.ck = .ok (some (.Emit e), c', k) →
      c'.result = none
    ∀ c ret c' k e, (s.conn i).job = .pck c ret →
      wal_checkpoint.PagerCkptCore.step_once pagerCkInst c s.ck = .ok (some (.Emit e), c', k) →
      c'.result = none
    ∀ c w tx core, (s.conn i).job = .wck c w (some (tx, core)) → core.result = none
    ∀ c tx core, (s.conn i).job = .pck c (some (tx, core)) → core.result = none
    ∀ c ret, (s.conn i).job = .wck c true ret → c.result = none

/-- A witness for the reader properties across a restart attempt: while a
reader stays active, a connection starts a RESTART checkpoint, and that
checkpoint ends (blocked or done) while the reader is still active. -/
property ReaderRestartReachable
  ensures
    ∃ (scripts : List (List Tx)) (pages errs ckpts : Nat) (reads : List Nat) (s s1 s2 : Sys)
      (r k m sn i : Nat) (c : wal_checkpoint.WalCkptCore) (w : Bool)
      (ret : Option (Tx × wal_commit.CommitCore)),
      GoodScripts scripts ∧ Reach scripts pages errs ckpts reads s ∧
      s.readerState r = .active k m sn ∧ ActiveRun r k m s s1 ∧
      (s1.conn i).job = .wck c w ret ∧ c.cfg.mode = .Restart ∧
      ActiveRun r k m s1 s2 ∧ (s2.conn i).job = .idle

/-- A witness for the spill path: a transaction with spill pages is acked. -/
property SpillAckReachable
  ensures
    ∃ (scripts : List (List Tx)) (pages errs ckpts : Nat) (reads : List Nat) (s : Sys) (t : Tx),
      GoodScripts scripts ∧ Reach scripts pages errs ckpts reads s ∧
      InS scripts t ∧ t.spill ≠ [] ∧ t.id ∈ s.acked

/-- Rollback after a spill: a transaction that runs `ROLLBACK` after its spill
(`Tx.undo`) writes no commit frame and is not acked. Each frame below
`maxFrame` comes from another transaction, so a reader that reads up to
`maxFrame` or less does not see its frames. A crash recovers a database that
does not include it. The spill frames can stay in the WAL above `maxFrame`. -/
property RollbackHidden (scripts : List (List Tx)) (pages errs ckpts : Nat) (reads : List Nat)
    (s : Sys) (t : Tx)
  requires
    GoodScripts scripts
    Reach scripts pages errs ckpts reads s
    InS scripts t
    t.spill ≠ []
    t.undo = true
  ensures
    t.id ∉ s.written
    t.id ∉ s.acked
    ∀ (n : Nat) (h : n < s.wal.length), n < s.maxFrame.val → s.wal[n].val ≠ t.id
    s.wal.length < 2^32 → ∃ S : List Tx, recover s = dbAfter pages S ∧ t ∉ S

/-- Rollback to a savepoint: a transaction writes `spill`, takes a savepoint,
writes `undone`, rolls back to the savepoint and commits `pages`. The frames of
the transaction below `maxFrame` hold the pages of `spill` and then of `pages`,
or there is no such frame (a checkpoint copied them and reset the WAL). So no
frame below `maxFrame` holds a page of the append run that the rollback drops,
and a reader that reads up to `maxFrame` or less does not see it. Recovery gives
the database after the writes `spill ++ pages` of the transactions, and an acked
transaction is one of them. -/
property SavepointCommitted (scripts : List (List Tx)) (pages errs ckpts : Nat) (reads : List Nat)
    (s : Sys) (t : Tx)
  requires
    GoodScripts scripts
    ((scripts.flatMap id).map fun t => t.pages.length + t.spill.length).sum < 2 ^ 32
    Reach scripts pages errs ckpts reads s
    InS scripts t
    t.undone ≠ []
  ensures
    (s.wal.take s.maxFrame.val).filter (fun f => f.val == t.id) = [] ∨
      ((s.wal.take s.maxFrame.val).filter (fun f => f.val == t.id)).map (·.page) = t.spill ++ t.pages
    s.wal.length < 2^32 → ∃ S : List Tx, recover s = dbAfter pages S ∧ (t.id ∈ s.acked → t ∈ S)

/-- A witness for `SavepointCommitted`: a run reaches a state where a
transaction that rolled back to a savepoint is acked, and the page of its
dropped append run is not a page that it writes. -/
property SavepointReachable
  ensures
    ∃ (scripts : List (List Tx)) (pages errs ckpts : Nat) (reads : List Nat) (s : Sys) (t : Tx),
      GoodScripts scripts ∧ Reach scripts pages errs ckpts reads s ∧
      InS scripts t ∧ t.undone ≠ [] ∧ (∀ p ∈ t.undone, p ∉ t.writes) ∧ t.id ∈ s.acked

/-- A witness for `RollbackHidden`: a run reaches a state where a transaction
rolled back after its spill, no transaction holds the write lock, and a spill
frame of the transaction is still in the WAL. -/
property RollbackReachable
  ensures
    ∃ (scripts : List (List Tx)) (pages errs ckpts : Nat) (reads : List Nat) (s : Sys) (t : Tx),
      GoodScripts scripts ∧ Reach scripts pages errs ckpts reads s ∧
      InS scripts t ∧ t.spill ≠ [] ∧ t.undo = true ∧ s.writer = none ∧
      ∃ (n : Nat) (h : n < s.wal.length), s.wal[n].val = t.id

/-- The frame cache agrees with the WAL: for each page `p` and each range of
frames that ends at or below `maxFrame`, `find_frame` gives the frame that the
WAL gives. -/
property CacheFindWal (scripts : List (List Tx)) (pages errs ckpts : Nat) (reads : List Nat)
    (s : Sys) (p lo hi : Nat)
  requires
    GoodScripts scripts
    Reach scripts pages errs ckpts reads s
    hi ≤ s.maxFrame.val
  ensures
    cacheFind s p lo hi = walFind s p lo hi

/-- A witness for `CacheFindWal`: a run reaches a state where frames 1 and 2
are frames of one page at or below `maxFrame`, and `find_frame` gives frame 1
for the range `1..=1` and frame 2 for the range `1..=2`. -/
property CacheFindReachable
  ensures
    ∃ (scripts : List (List Tx)) (pages errs ckpts : Nat) (reads : List Nat) (s : Sys) (p : Nat),
      GoodScripts scripts ∧ Reach scripts pages errs ckpts reads s ∧ 2 ≤ s.maxFrame.val ∧
      cacheFind s p 1 1 = some 1 ∧ cacheFind s p 1 2 = some 2

/-! ## The WAL commit core alone

In each property below, `env l e` is the result that the shell gives for the
effect `e` when `l` is the call log so far. `env` gives only results that
`step_once` accepts (`CommitEnv.ValidEnv`), and the run starts from a fresh core
and an empty log. -/

open turso_protocols.wal_commit in
/-- A witness for the commit-core properties: an environment that meets
`CommitEnv.ValidEnv` exists. So the `requires` line `CommitEnv.ValidEnv env`
does not make the properties below true only because no `env` meets it. -/
property ValidEnvExists
  ensures
    ∃ env : List CommitEnv.Call → Effect → EffectResult, CommitEnv.ValidEnv env

open turso_protocols.wal_commit in
/-- Durability order: with `sync_full` in commit mode, the core never publishes
frames or the commit while a frame write, or a dirty WAL at the start, is not
synced. -/
property DurabilityOrder (env : List CommitEnv.Call → Effect → EffectResult) (cfg : CommitCfg)
    (c0 : CommitCore) (s0 s' : CommitEnv.St) (n : Nat) (t : Step)
  requires
    CommitEnv.ValidEnv env
    cfg.mode = .Commit
    cfg.sync_full = true
    CommitCore.new cfg = .ok c0
    s0.log = []
    CommitEnv.Ends env n c0 s0 t s'
  ensures
    CommitEnv.publishedUnsynced s0.dirty s'.log = false

open turso_protocols.wal_commit in
/-- fsyncgate: with `sync_full` in commit mode, when an earlier WAL sync failed,
the core does not sync again and does not publish. -/
property SyncFailedNoSync (env : List CommitEnv.Call → Effect → EffectResult) (cfg : CommitCfg)
    (c0 : CommitCore) (s0 s' : CommitEnv.St) (n : Nat) (t : Step)
  requires
    CommitEnv.ValidEnv env
    cfg.mode = .Commit
    cfg.sync_full = true
    s0.syncFailed = true
    CommitCore.new cfg = .ok c0
    s0.log = []
    CommitEnv.Ends env n c0 s0 t s'
  ensures
    ∀ x ∈ s'.log, CommitEnv.syncOrPub x = false

open turso_protocols.wal_commit in
/-- An error result of an effect other than `Checkpoint` makes the run end with
`Failed`. -/
property ErrFails (env : List CommitEnv.Call → Effect → EffectResult) (cfg : CommitCfg)
    (c0 : CommitCore) (s0 s' : CommitEnv.St) (n : Nat) (t : Step)
  requires
    CommitEnv.ValidEnv env
    CommitCore.new cfg = .ok c0
    s0.log = []
    CommitEnv.Ends env n c0 s0 t s'
    ∃ x ∈ s'.log, CommitEnv.errNC x = true
  ensures
    ∃ e, t = .Failed e

open turso_protocols.wal_commit in
/-- In append mode, the core does not publish the commit, and a run that ends
with `Done` gives `Appended`. -/
property AppendNoCommit (env : List CommitEnv.Call → Effect → EffectResult) (cfg : CommitCfg)
    (c0 : CommitCore) (s0 s' : CommitEnv.St) (n : Nat) (t : Step)
  requires
    CommitEnv.ValidEnv env
    cfg.mode = .Append
    CommitCore.new cfg = .ok c0
    s0.log = []
    CommitEnv.Ends env n c0 s0 t s'
  ensures
    CommitEnv.Call.publishCommit ∉ s'.log
    ∀ o, t = .Done o → o = .Appended

open turso_protocols.wal_commit in
/-- With `release_locks`, a run that ends with `Done` releases the locks. -/
property ReleaseOnDone (env : List CommitEnv.Call → Effect → EffectResult) (cfg : CommitCfg)
    (c0 : CommitCore) (s0 s' : CommitEnv.St) (n : Nat) (t : Step) (o : Outcome)
  requires
    CommitEnv.ValidEnv env
    cfg.release_locks = true
    CommitCore.new cfg = .ok c0
    s0.log = []
    CommitEnv.Ends env n c0 s0 t s'
    t = .Done o
  ensures
    CommitEnv.Call.releaseLocks ∈ s'.log

open turso_protocols.wal_commit in
/-- Every run that ends emits at most 8 effects. -/
property EffectBound (env : List CommitEnv.Call → Effect → EffectResult) (cfg : CommitCfg)
    (c0 : CommitCore) (s0 s' : CommitEnv.St) (n : Nat) (t : Step)
  requires
    CommitEnv.ValidEnv env
    CommitCore.new cfg = .ok c0
    s0.log = []
    CommitEnv.Ends env n c0 s0 t s'
  ensures
    s'.log.countP CommitEnv.isEffect ≤ 8

open turso_protocols.wal_commit in
/-- A witness for the commit-core properties: a run in commit mode with
`sync_full` ends with `Done` and publishes the commit. -/
property CommitDoneReachable
  ensures
    ∃ (env : List CommitEnv.Call → Effect → EffectResult) (cfg : CommitCfg) (c0 : CommitCore)
      (s0 s' : CommitEnv.St) (n : Nat) (o : Outcome),
      CommitEnv.ValidEnv env ∧ cfg.mode = .Commit ∧ cfg.sync_full = true ∧
      CommitCore.new cfg = .ok c0 ∧ s0.log = [] ∧
      CommitEnv.Ends env n c0 s0 (.Done o) s' ∧ CommitEnv.Call.publishCommit ∈ s'.log

open turso_protocols.wal_commit in
/-- The commit core in the system: one `step_once` with the system shared state
(`System.inst`, Leaves.lean) gives the same step and the same core as with
`CommitEnv.inst` on the matching `CommitEnv` state of connection `i`, and the
two states agree after it on `dirty` and `syncFailed`. So each step of the
commit core in the system is a step that the commit-core properties above
cover. The matching state takes `should_checkpoint` from the system and any log
`l`.

This property is about one step. No property here says that each commit core
of a reachable state started from `CommitCore.new` with an empty log, because
such a property does not let the run properties above apply to the system:
- The system makes each core with `newCore`, that is `CommitCore.new`
  (`beginTx` and the spill step in Model.lean), and changes a core only by
  `step_once` and by `complete`. So the start of a core is already fresh.
- The run properties need `ValidEnv env` and an `Ends` run of `CommitEnv.inst`.
  In the system, the effect results come from the system, not from an `env`, and
  other connections change `syncFailed`, `maxFrame` and the WAL between two steps
  of a core. A `CommitEnv.St` changes only by the calls of its own core.
- The system properties (`DurableReach` and the others) are proved on the
  system model directly. No proof of them uses a property of `CommitEnv`. -/
property CommitRefines (s s' : Sys) (i : Nat) (c c' : CommitCore) (t : Option Step)
    (l : List CommitEnv.Call)
  requires
    CommitCore.step_once inst c { s with cur := i } = .ok (t, c', s')
  ensures
    ∃ e' : CommitEnv.St,
      CommitCore.step_once CommitEnv.inst c
        { initialized := true, localMax := (s.conn i).localMax, dirty := (s.conn i).dirty,
          syncFailed := s.syncFailed,
          ckpt := fun n => n.bv.toNat > 0 && s.maxFrame.bv.toNat > n.bv.toNat + s.nbackfill,
          log := l } = .ok (t, c', e') ∧
      e'.dirty = (s'.conn i).dirty ∧ e'.syncFailed = s'.syncFailed

end TursoProtocols.Props
