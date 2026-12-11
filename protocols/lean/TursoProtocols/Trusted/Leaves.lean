import TursoProtocols.Trusted.State
import TursoProtocols.Extracted.Funs

/-! # The hand-written I/O leaves of the system model

The shared-memory state as the extracted cores see it (the instances of the
`*Shared` traits), the WAL file writes, the kernel fsync and crash behavior,
and the frame verdicts of recovery. Each leaf names the Rust code that it
models. The external functions of the extracted code are axioms in
`Trusted/External.lean`.

How to read the Lean in `Trusted/`:
- `leaf name (rust := "path:line") params : T := body` is the definition
  `def name params : T := body`. It models the Rust code at `path:line` (path
  relative to the repository root). `Check.lean` makes sure that the file and
  the lines exist.
- `(rust := "path:line") e` is the value `e`. The citation is for this part only.
- An extracted Rust function gives a `Result`: `ok v` when the Rust function
  returns `v`, or a failure when it panics (for example on an overflow).
  `match (f x).match with | .ok v => A | _ => B` is `A` when `f x` gives
  `ok v`, and `B` when it panics. `.match` only changes the form of the
  `Result` so that `match` can read it.
- A method of a `*Shared` trait takes the shared state `s` and gives
  `ok (answer, new state)`, or `ok new state` when it has no answer. -/

open Aeneas Aeneas.Std Result
open turso_protocols turso_protocols.wal_commit
open turso_protocols.wal_checkpoint (WalCkptCore PagerCkptCore CkptMode)

namespace TursoProtocols.System

/-- The shared WAL state as the commit core sees it (`PagerCommitShared`).
`wal_initialized` is always `true` because the model has no WAL header
(Model.lean, "Not modeled"). `CommitEnv.inst` is a different model of the same
methods, for the properties of the commit core alone. -/
leaf inst (rust := "core/storage/pager.rs:1809-1866 PagerCommitShared") : WalCommitShared Sys where
  wal_initialized s := ok (true, s)
  mark_initialized s := ok s
  local_max_frame s := ok ((s.conn s.cur).localMax, s)
  is_dirty s := ok ((s.conn s.cur).dirty, s)
  clear_dirty s := ok (s.updConn s.cur fun c => { c with dirty := false })
  publish_frames s r := ok (s.updConn s.cur fun c => { c with localMax := r.last })
  publish_commit s := ok { s with maxFrame := (s.conn s.cur).localMax }
  release_locks s := ok { s with writer := none }
  should_checkpoint s t := (rust := "core/storage/wal.rs:4389-4395 should_checkpoint")
    ok (t.bv.toNat > 0 && s.maxFrame.bv.toNat > t.bv.toNat + s.nbackfill, s)
  sync_failed s := ok (s.syncFailed, s)
  mark_sync_failed s := ok { s with syncFailed := true }

/-! ## The shared state of the checkpoint cores

The shell side of `protocols/src/wal_checkpoint.rs`: `WalCkptShell`,
`RestartShell` and `PagerCkptShell` over the in-process coordination. -/

/-- The read marks after a WAL restart (`restart_wal_header`): slot 0 and
slot 1 are 0, the others are not used. -/
leaf restartMarks (rust := "core/storage/wal.rs:6321-6326 READMARK_NOT_USED") : List Std.U32 :=
  [u32 0, u32 0, wal_read.READMARK_NOT_USED, wal_read.READMARK_NOT_USED, wal_read.READMARK_NOT_USED]

/-- Releases the exclusive locks of read slots 1..4 (`end_restart`). -/
def unlockRestart (s : CkSh) : CkSh :=
  { s with slotW := s.slotW.mapIdx fun i b => if i == 0 then b else false }

/-- The read slots of the in-process coordination (`ReadLockSlots`) over
`TursoRwLock`:
- `read` fails only when the slot is held exclusively.
- `write` fails when the slot has any holder.
- `unlock` drops the exclusive lock if it is held, and else one shared holder.

`ckptLock` stands also for the exclusive lock on read slot 0 that the checkpoint
guard takes (`acquire_checkpoint_guard`), so `try_read_slot 0` fails under the
guard. `snapshot_unchanged` is true here: the checkpoint cores use this instance,
and the read start uses `readSlotsInst`. `register_reader` is true in one
process (core/storage/wal.rs:1385). -/
leaf slotsInst (rust := "core/storage/wal.rs:309-339 ReadLockSlots" "core/storage/wal.rs:545-726 TursoRwLock"
    "core/storage/wal.rs:1407-1416 try_read_mark_exclusive" "core/storage/wal.rs:1376-1389 register_reader") :
    wal_read.ReadSlotsShared CkSh where
  try_read_slot s i :=
    if s.slotW.getD i.val false || (i.val == 0 && s.ckptLock) then ok (false, s)
    else ok (true, { s with slotR := s.slotR.modify i.val (· + 1) })
  try_write_slot s i :=
    if s.slotW.getD i.val false || s.slotR.getD i.val 0 != 0 then ok (false, s)
    else ok (true, { s with slotW := s.slotW.set i.val true })
  -- The `· - 1` does not stop at 0: each shared unlock in `claim_read_slot`
  -- (protocols/src/wal_read.rs:68, protocols/src/wal_read.rs:117) follows a
  -- `try_read_slot` of the same slot that succeeded in the same step, so the
  -- count is at least 1.
  unlock_slot s i :=
    if s.slotW.getD i.val false then ok { s with slotW := s.slotW.set i.val false }
    else ok { s with slotR := s.slotR.modify i.val (· - 1) }
  slot_mark s i := ok (s.marks.getD i.val wal_read.READMARK_NOT_USED, s)
  set_slot_mark s i m := ok { s with marks := s.marks.set i.val m }
  snapshot_unchanged s := ok (true, s)
  register_reader s _ := ok (true, s)

/-- The read slots of a read start (`InProcessWalCoordination::try_begin_read_tx`).
The reader loaded its snapshot in an earlier step, so it can be stale.
`snapshot_unchanged` compares it with the shared snapshot (core/storage/wal.rs:1384);
`u` is the result of that comparison. The comparison runs under `shared.read()`
(core/storage/wal.rs:1381), and `publish_commit` takes `shared.write()`
(core/storage/wal.rs:1301-1302), so no commit changes the snapshot during the
claim. The model runs the whole claim in one step. -/
leaf readSlotsInst (rust := "core/storage/wal.rs:1376-1389 snapshot_unchanged") (u : Bool) :
    wal_read.ReadSlotsShared CkSh :=
  { slotsInst with snapshot_unchanged := fun s => ok (u, s) }

/-- `CkptSlotsShared for WalCkptShell` in one process. -/
leaf ckSlotsInst (rust := "core/storage/wal.rs:426-436 CkptSlotsShared") : wal_checkpoint.CkptSlotsShared CkSh where
  wal_readReadSlotsSharedInst := slotsInst
  extra_reader_limit s m := ok (m, s)
  cross_process_wal_readers s := ok (false, s)
  restart_clears_marks s := ok (true, s)

/-- Releases the checkpoint lock and the WAL write lock of the guard. -/
def releaseGuard (s : CkSh) : CkSh := { s with ckptLock := false, ckW := false }

/-- `WalCkptShared for WalCkptShell`. -/
leaf walCkInst (rust := "core/storage/wal.rs:438-475 WalCkptShared") : wal_checkpoint.WalCkptShared CkSh where
  CkptSlotsSharedInst := ckSlotsInst
  max_frame s := ok (s.maxFrame, s)
  nbackfills s := ok (u64 s.nbackfill, s)
  -- `acquire_checkpoint_guard`: the checkpoint lock, the exclusive lock on read
  -- slot 0, then the WAL write lock when `writer`.
  acquire_guard s w := (rust := "core/storage/wal.rs:1407-1427 acquire_checkpoint_guard" "core/storage/wal.rs:1412 try_read_mark_exclusive")
    if s.ckptLock || s.slotR.getD 0 0 != 0 || (w && s.writer.isSome) then ok (false, s)
    else ok (true, { s with ckptLock := true, ckW := w })
  release_guard s := ok (releaseGuard s)
  frame_cap s := ok (none, s)
  bump_epoch s := ok s

/-- `apply_restart` and `restart_wal_header`: a new WAL generation in memory.
The frames of the WAL file stay. The next commit writes from position 1 and
starts a new checksum chain. The restart clears the frame cache, sets its
high-water mark to 0 and adds 1 to the generation (`checkpoint_seq`). -/
leaf applyRestart (rust := "core/storage/wal.rs:1476-1487 apply_restart" "core/storage/wal.rs:6301-6327 restart_wal_header"
    "core/storage/wal.rs:6301-6320 restart_wal_header" "core/storage/wal.rs:2153-2191 restart_snapshot_from_authority"
    "core/storage/wal.rs:2158 checkpoint_seq")
    (s : CkSh) : CkSh :=
  { s with maxFrame := u64 0, nbackfill := 0, marks := restartMarks, cache := [], cacheHw := 0, gen := s.gen + 1 }

/-- `RestartShared for RestartShell`. -/
leaf restartInst (rust := "core/storage/wal.rs:483-499 RestartShared") : wal_checkpoint.RestartShared CkSh where
  apply_restart s := ok (applyRestart s)
  bump_epoch s := ok s
  end_restart s := ok (unlockRestart s)

/-- `PagerCkptShared for PagerCkptShell`. -/
leaf pagerCkInst (rust := "core/storage/pager.rs:1324-1340 PagerCkptShared") : wal_checkpoint.PagerCkptShared CkSh where
  -- `WalFile::lock_restart_log` runs `lock_restart` on the coordination slots
  -- and keeps them in the `CheckpointResult`.
  lock_restart s := (rust := "core/storage/wal.rs:5003-5015 lock_restart_log")
    wal_checkpoint.lock_restart ckSlotsInst s
  finish_restart s := wal_checkpoint.finish_restart restartInst s
  end_restart s := ok (unlockRestart s)
  -- `WalFile::publish_backfill` asserts the range.
  publish_backfill s m := (rust := "core/storage/wal.rs:4455-4467 publish_backfill")
    if s.nbackfill ≤ m.bv.toNat && m.bv.toNat ≤ s.maxFrame.bv.toNat then
      ok { s with nbackfill := m.bv.toNat }
    else fail .panic
  -- `CheckpointResult::release_guard` drops the restart slots and the guard.
  release_guard s := (rust := "core/storage/wal.rs:152-155 release_guard")
    ok (releaseGuard (unlockRestart s))

/-! ## The WAL file, the kernel and recovery -/

/-- Writes `pages` (values `v`) as frames from position `first` (1-based). The
last frame has the commit mark when `commit` (`prepare_frames`). -/
leaf writeFrames (rust := "core/storage/wal.rs:4832 prepare_frames")
    (s : Sys) (first : Nat) (pages : List Nat) (v : Nat) (commit : Bool) : Sys :=
  let n := pages.length
  (List.range n).foldl (fun s j =>
    let pos := first + j
    let prev := if pos ≤ 1 then 0 else (s.wal.getD (pos - 2) default).seq
    let f : Frame := { page := pages.getD j 0, val := v, commit := commit && j + 1 == n,
                       seq := s.seq + 1, prev, st := .volatile }
    let wal := if pos - 1 < s.wal.length then s.wal.set (pos - 1) f else s.wal ++ [f]
    { s with wal, seq := s.seq + 1 }) s
where
  default : Frame := ⟨0, 0, false, 0, 0, .lost⟩

/-- `cache_frame`: adds frame `frame` of page `page` to the frame cache. When
`frame` is not above the high-water mark, the frames from `frame` up are
overwritten, so Rust pops them from the end of each list of a page. The lists
are ascending (the spec `frame_cache_is_ordered`), so the pop removes exactly
the frames `≥ frame`, which is the filter here. -/
leaf cacheFrame (rust := "core/storage/wal.rs:1651-1689 cache_frame") (s : Sys) (page frame : Nat) : Sys :=
  let c := if frame ≤ s.cacheHw then s.cache.filter (·.2 < frame) else s.cache
  { s with cache := c ++ [(page, frame)], cacheHw := frame }

/-- `rollback_cache`: drops the cached frames above `m` and sets the
high-water mark to `m`. It does nothing when the mark is not above `m`. The
filter is the pop of `rollback_cache` for the same reason as in `cacheFrame`. -/
leaf rollbackCache (rust := "core/storage/wal.rs:1692-1717 rollback_cache") (s : Sys) (m : Nat) : Sys :=
  if s.cacheHw ≤ m then s else { s with cache := s.cache.filter (·.2 ≤ m), cacheHw := m }

/-- `find_frame`: the frame that the frame cache gives for page `p` in the
range `lo..=hi`. `latest_frame_in_range` takes the last cached frame of the page
that is not above `hi`, and gives it when it is not below `lo`. -/
leaf cacheFind (rust := "core/storage/wal.rs:1332-1348 find_frame" "core/storage/wal.rs:3242-3254 latest_frame_in_range")
    (s : Sys) (p lo hi : Nat) : Option Nat :=
  (((s.cache.filter fun e => e.1 == p && e.2 ≤ hi).getLast?).map (·.2)).filter (lo ≤ ·)

/-- A failed writeback: the kernel drops the dirty pages of the WAL file
(Linux writeback error). This models the kernel, not Turso code. -/
def dropVolatile (w : List Frame) : List Frame :=
  w.map fun f => if f.st == .volatile then { f with st := .lost } else f

/-- A successful fsync of the WAL file makes the frames below `upto` durable.
The citation is `sync_wal_file`, which starts the fsync. Which frames become
durable is a fact of the kernel, not of Turso code. -/
leaf makeDurable (rust := "core/storage/wal.rs:5595 sync_wal_file") (w : List Frame) (upto : Nat) : List Frame :=
  w.mapIdx fun i f => if i < upto && f.st == .volatile then { f with st := .durable } else f

/-- The frame decode and checksum leaf of recovery: the `FrameVerdict` that
`process_frames` gives for each frame of `w`. `p` is the `seq` of the frame
before.
- The checksum of a frame starts from the checksum of the frame before it
  (`st.cumulative_checksum`). So a frame passes the salt and checksum check
  when it is durable and its `prev` is `p`.
- Model page `n` is page number `n + 1` on disk (saturated, because a model
  page is a `Nat`).
- A commit frame has `db_size > 0`. -/
leaf verdicts (rust := "core/storage/sqlite3_ondisk.rs:1865-1951 process_frames"
    "core/storage/sqlite3_ondisk.rs:1897 cumulative_checksum" "core/storage/sqlite3_ondisk.rs:1886-1910 checksum_ok") :
    List Frame → Nat → List wal_recovery.FrameVerdict
  | [], _ => []
  | f :: fs, p =>
    { checksum_ok := f.st == .durable && f.prev == p,
      page := u32 (min (f.page + 1) (2^32 - 1)),
      db_size := if f.commit then 1#u32 else 0#u32 } :: verdicts fs f.seq

/-- The database after a crash at `s` and recovery. The extracted
`wal_recovery::scan` (protocols/src/wal_recovery.rs) reads the verdicts of the
WAL frames and returns the last commit frame `m`. Recovery applies frames 1..m
over the durable database file. The proofs cover a WAL of fewer than 2^32
frames, where the scan does not fail. Otherwise recovery gives the database
file. `Slice.from vs h` is the list `vs` as the Rust slice `&[FrameVerdict]`;
`h` shows that its length is at most `Usize.max`, the largest `usize`. -/
def recover (s : Sys) : List Nat :=
  let vs := verdicts s.wal 0
  if h : vs.length ≤ Usize.max then
    match (wal_recovery.scan (Slice.from vs h)).match with
    | .ok m => (s.wal.take m.val).foldl (fun db f => db.set f.page f.val) s.dbDur
    | _ => s.dbDur
  else s.dbDur

/-- `sync_wal_file` refuses a new WAL fsync when `sync_failed` is `failed`:
the extracted `wal_sync.on_submit` (protocols/src/wal_sync.rs) gives `Refuse`. -/
def syncRefused (failed : Bool) : Bool :=
  match (wal_sync.on_submit failed).match with
  | .ok .Start => false
  | _ => true

/-- A WAL fsync that ends with `ok` sets `sync_failed`: the extracted
`wal_sync.on_complete` (protocols/src/wal_sync.rs) gives `true`. The model has
no aborted fsync, so `ok = false` is the result `Err`. -/
def syncMarks (ok : Bool) : Bool :=
  match (wal_sync.on_complete (if ok then .Ok else .Err)).match with
  | .ok b => b
  | _ => true

/-- Submits a WAL fsync for connection `i`. `none`: the shell refuses it
because an earlier WAL fsync failed (`sync_wal_file`). -/
leaf submitSync (rust := "core/storage/wal.rs:5607-5611 sync_failed") (s : Sys) (i : Nat) : Option Sys :=
  if syncRefused s.syncFailed then none
  else some { s with ops := s.ops ++ [⟨i, s.wal.length, none⟩] }

end TursoProtocols.System
