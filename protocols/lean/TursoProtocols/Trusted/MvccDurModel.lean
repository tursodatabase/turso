import TursoProtocols.Extracted.Funs
import TursoProtocols.Trusted.Dsl
import Mathlib.Logic.Relation

/-! # The locks and the durability of MVCC

The cores of `protocols/src/rw_lock.rs` and `protocols/src/mvcc_durability.rs`
decide. The shell in `core/mvcc/database/mod.rs`,
`core/mvcc/database/checkpoint.rs` and
`core/mvcc/persistent_storage/logical_log.rs` runs their effects on the two
lock words, the clock, the logical log, the database file and the metadata
table. This file models that memory and how one effect changes it.

The system is a set of transactions with the IDs `ids` and one checkpoint
actor. A transaction with the ID `x` writes the value `W x k` to the key `k`,
or does not write `k` when `W x k = none`. `syncMode` is true when the commit
must sync the log before it ends (`log_sync_required`). `passive` is true when
`experimental_mvcc_passive_checkpoint` is on (core/mvcc/database/mod.rs:8446-8447).
In one `Step`, the scheduler picks one actor and runs one effect. The step is
atomic.

## Abstractions

- Without `passive`, each transaction holds the read lock of
  `blocking_checkpoint_lock` from its begin to its end, and the checkpoint takes
  the write lock before it takes the snapshot
  (core/mvcc/database/checkpoint.rs:2496-2510).
- With `passive`, no transaction takes the read lock, and the checkpoint takes
  the snapshot without the lock (core/mvcc/database/checkpoint.rs:2482-2483). So
  transactions run and commit while the checkpoint runs. In the TRUNCATE mode the
  checkpoint takes the write lock after it collected the rows
  (core/mvcc/database/checkpoint.rs:3240-3246,
  core/mvcc/database/checkpoint.rs:3433-3438). No transaction holds the read
  lock, so the model does not change the lock word in this mode. The gate
  `checkpoint_in_progress` lets one checkpoint run at a time
  (core/mvcc/database/checkpoint.rs:2458-2479); the model has one checkpoint
  actor.
- The checkpoint writes only the rows of `Committed` transactions at or below the
  snapshot (core/mvcc/database/checkpoint.rs:1756-1767,
  core/mvcc/database/checkpoint.rs:3579-3585). A version of a newer commit
  stays in memory for the next checkpoint. The model does not model the rows:
  `collect` takes the records of these transactions.
- A begin whose `try_read` fails, because a checkpoint holds the write lock or
  the reader count is full, returns `Busy` and changes no state
  (core/storage/wal.rs:583-607 `TursoRwLock::read`). The model has no step
  for it: the transaction stays in `init`.
- Group commit: a leader writes the records of other transactions and does one
  sync for all of them. The model lets each transaction append its own record.
  A record goes to the log while its transaction holds the commit lock, and
  the leader also holds the commit lock, so the order of the records is an
  order that the model can reach.
- A begin that takes the read lock and then fails to take the commit lock gives
  both locks back and changes no other state. The model does the begin of an
  exclusive transaction in one step that takes both locks.
- The checkpoint writes the B-tree and the metadata table in one pager
  transaction (core/mvcc/database/checkpoint.rs:2394-2446) and syncs the
  database file before it truncates the log. The model makes this one atomic
  step that is durable at once. The WAL model (`Trusted/Props.lean`) proves
  the durability of a WAL commit.
- The truncate of the log is not synced
  (core/mvcc/persistent_storage/logical_log.rs:1089-1114). After a crash the
  file can hold the log of before the truncate. `olds` keeps each such log until
  the next sync, and a crash can leave any prefix of one of them. A crash
  can also leave any prefix of the current log that holds the synced part. The
  CRC chain and the new salt of each truncate make the recovery stop at the end
  of one of these
  (core/mvcc/persistent_storage/logical_log.rs:2541-2543).
- The B-tree holds, for each key, the value of the newest checkpointed
  transaction that wrote it. A replayed record replaces the B-tree value, and
  between two replayed records of one key the newer commit timestamp wins.

## Not modeled

- The I/O of the truncate of the log as a separate step: the model checks
  `log_truncate_ok` and truncates in one step.
- The publish window, the GC and the pruning of the dirty keys of the passive
  checkpoint.
- Rows, versions, conflicts and visibility: `MvccSysModel.lean` models them.
- `upgrade` and `downgrade` of the lock, and the auto-checkpoint after a commit.
- Errors of the I/O, a rollback after the append, and the abandoned commit paths.
- Memory orderings: the model is sequentially consistent. -/

open Aeneas Aeneas.Std Result
open turso_protocols

namespace TursoProtocols.MvccDur

/-- A record of the logical log: the transaction ID and its commit
timestamp. A frame holds only the timestamp; the ID is ghost. -/
abbrev Rec := U64 × U64

/-- Where a transaction is. `excl` is true for an exclusive transaction, which
holds the commit lock from its begin. `e` is the commit timestamp. -/
inductive TPc where
  | init
  /-- The transaction holds the read lock and runs statements. -/
  | active (excl : Bool)
  /-- The transaction stored `Preparing e`. -/
  | preparing (excl : Bool) (e : U64)
  /-- The transaction holds the commit lock. -/
  | locked (e : U64)
  /-- The record of the transaction is in the log. -/
  | appended (e : U64)
  /-- The transaction gave back the commit lock. -/
  | logged (e : U64)
  /-- The transaction stored `Committed e`. -/
  | committed (e : U64)
  /-- The transaction gave back the read lock. -/
  | done (e : U64)
  | aborted

/-- Where the checkpoint is. `trunc` is true in the TRUNCATE mode, `snap` is
the snapshot timestamp. -/
inductive CkPc where
  | idle
  | locked (trunc : Bool) (snap : U64)
  | written (trunc : Bool)
  | truncated

/-- The system. `clock`, `lastCommitted` (`last_committed_tx_ts`), `cmLock`
(`pager_commit_lock`) and `ckLock` (`blocking_checkpoint_lock`) are the shared
memory. `log` is the logical log file, `durable` the length of its synced
prefix, and `maxAppended` is `max_appended_commit_ts`. `ckpt` holds the records
of the transactions in the database file, and `metaTs` is `persistent_tx_ts_max`.
`olds` and the transaction IDs in the records are ghost. -/
@[rust "core/mvcc/clock.rs:88-90 MvccClock" "core/mvcc/persistent_storage/logical_log.rs:621 max_appended_commit_ts" "core/mvcc/database/mod.rs:4904 blocking_checkpoint_lock" "core/mvcc/database/mod.rs:4939 last_committed_tx_ts"]
structure Sys where
  clock : U64
  lastCommitted : U64
  cmLock : U64
  ckLock : U64
  pc : U64 → TPc
  ck : CkPc
  log : List Rec
  durable : Nat
  maxAppended : U64
  olds : List (List Rec)
  ckpt : List Rec
  metaTs : U64

def Sys.init : Sys :=
  ⟨0#u64, 0#u64, 0#u64, 0#u64, fun _ => .init, .idle, [], 0, 0#u64, [], [], 0#u64⟩

def Sys.setPc (s : Sys) (x : U64) (p : TPc) : Sys := { s with pc := Function.update s.pc x p }

/-- The places that hold the commit lock. -/
def holdsCommit : TPc → Bool
  | .active true | .preparing true _ | .locked _ | .appended _ => true
  | _ => false

/-- The places from the begin to the end of a transaction. Without `passive`,
the transaction holds the read lock of the checkpoint lock there. -/
def holdsRead : TPc → Bool
  | .active _ | .preparing _ _ | .locked _ | .appended _ | .logged _ | .committed _ => true
  | _ => false

/-- The places where the state of the transaction is `Preparing e`. -/
def preparingAt : TPc → Option U64
  | .preparing _ e | .locked e | .appended e | .logged e => some e
  | _ => none

/-- `f` is the minimum of the `Preparing` timestamps, or `u64::MAX` when no
transaction prepares: the scan of `checkpoint_snapshot_ts`, under the clock
lock. -/
@[rust "core/mvcc/database/mod.rs:8337-8353 inflight_floor"]
def floorOf (ids : List U64) (s : Sys) (f : U64) : Prop :=
  (∀ x ∈ ids, ∀ e, preparingAt (s.pc x) = some e → f ≤ e) ∧
  (f.val = U64.max ∨ ∃ x ∈ ids, preparingAt (s.pc x) = some f)

/-! ## Leaves -/

/-- The begin of a transaction: without `passive`, it takes the read lock of
the checkpoint lock. An exclusive transaction also takes the commit lock. Under
the clock lock, it takes the clock as its begin timestamp. So each commit
timestamp is above 0, the initial `persistent_tx_ts_max`. -/
leaf beginTx (rust := "core/mvcc/database/mod.rs:7053-7057 blocking_checkpoint_lock" "core/mvcc/database/mod.rs:7085-7114 get_timestamp"
    "core/mvcc/database/mod.rs:6798-6799 acquires_checkpoint_guard"
    "core/mvcc/database/mod.rs:6808-6814 blocking_checkpoint_lock" "core/mvcc/database/mod.rs:6922-6940 pager_commit_lock" "core/mvcc/clock.rs:101-107 get_timestamp")
    (s : Sys) (x : U64) (excl : Bool) (next ck cm : U64) : Sys :=
  { s.setPc x (.active excl) with clock := next, ckLock := ck, cmLock := cm }

/-- Prepare: under the clock lock, the transaction takes the clock as its
commit timestamp and stores `Preparing`. -/
leaf prepareTx (rust := "core/mvcc/database/mod.rs:3972 get_commit_timestamp" "core/mvcc/database/mod.rs:4042-4043 Preparing")
    (s : Sys) (x : U64) (excl : Bool) (next : U64) : Sys :=
  { s.setPc x (.preparing excl s.clock) with clock := next }

/-- The commit takes the commit lock. An exclusive transaction holds it. -/
leaf lockCommit (rust := "core/mvcc/database/mod.rs:3489-3501 pager_commit_lock")
    (s : Sys) (x e cm : U64) : Sys :=
  { s.setPc x (.locked e) with cmLock := cm }

/-- The commit writes its record at the end of the log. -/
leaf appendRec (rust := "core/mvcc/database/mod.rs:3566-3571 log_tx"
    "core/mvcc/persistent_storage/logical_log.rs:719-720 max_appended_commit_ts")
    (s : Sys) (x e : U64) : Sys :=
  { s.setPc x (.appended e) with
    log := s.log ++ [(x, e)]
    maxAppended := if s.maxAppended.val < e.val then e else s.maxAppended }

/-- A sync of the log file. It also makes each truncate durable. -/
leaf syncLog (rust := "core/mvcc/database/mod.rs:3627-3635 sync")
    (s : Sys) : Sys :=
  { s with durable := s.log.length, olds := [] }

/-- `unlock_commit_lock_if_held` after the log write. -/
leaf unlockCommit (rust := "core/mvcc/database/mod.rs:3641-3648 unlock_commit_lock_if_held" "core/mvcc/database/mod.rs:7860-7866 unlock_pager_commit_lock")
    (s : Sys) (x e cm : U64) : Sys :=
  { s.setPc x (.logged e) with cmLock := cm }

/-- The end of the commit stores `Committed` and raises
`last_committed_tx_ts`. -/
leaf commitEnd (rust := "core/mvcc/database/mod.rs:4155 Committed" "core/mvcc/database/mod.rs:7739-7755 fetch_max")
    (s : Sys) (x e : U64) : Sys :=
  { s.setPc x (.committed e) with
    lastCommitted := if s.lastCommitted.val < e.val then e else s.lastCommitted }

/-- The transaction gives back the read lock of the checkpoint lock, if it
holds it: only without `passive`. -/
leaf finishTx (rust := "core/mvcc/database/mod.rs:7211-7214 blocking_checkpoint_lock"
    "core/mvcc/database/mod.rs:7124-7131 holds_blocking_checkpoint_read" "core/mvcc/database/mod.rs:7151-7155 holds_blocking_checkpoint_read")
    (s : Sys) (x e ck : U64) : Sys :=
  { s.setPc x (.done e) with ckLock := ck }

/-- A rollback before the log write. It gives back the commit lock that an
exclusive transaction holds and the read lock, if it holds it. -/
leaf abortTx (rust := "core/mvcc/database/mod.rs:7545-7549 release_exclusive_tx" "core/mvcc/database/mod.rs:7602-7602 remove_tx" "core/mvcc/database/mod.rs:7814-7817 unlock_commit_lock_if_held")
    (s : Sys) (x ck cm : U64) : Sys :=
  { s.setPc x .aborted with ckLock := ck, cmLock := cm }

/-- Without `passive`, the checkpoint takes the write lock, and then the
snapshot under the clock lock. With `passive`, it takes only the snapshot. -/
leaf ckStart (rust := "core/mvcc/database/checkpoint.rs:2500-2510 checkpoint_lock" "core/mvcc/database/mod.rs:8337-8353 checkpoint_snapshot_ts"
    "core/mvcc/database/checkpoint.rs:2482-2483 checkpoint_snapshot_ts")
    (s : Sys) (trunc : Bool) (snap ck : U64) : Sys :=
  { s with ck := .locked trunc snap, ckLock := ck }

/-- The records of the `Committed` transactions at or below the snapshot. -/
@[rust "core/mvcc/database/checkpoint.rs:1756-1767 committed_ts" "core/mvcc/database/checkpoint.rs:3579-3585 snapshot_ts"]
def collect (ids : List U64) (s : Sys) (snap : U64) : List Rec :=
  ids.filterMap fun x => match s.pc x with
    | .committed e | .done e => if e.val ≤ snap.val then some (x, e) else none
    | _ => none

/-- The checkpoint writes the rows of the snapshot to the database file, and
`persistent_tx_ts_max := max(old, snapshot)` in the same pager transaction. -/
leaf ckWrite (rust := "core/mvcc/database/checkpoint.rs:2394-2446 maybe_stage_mvcc_metadata_write" "core/mvcc/database/checkpoint.rs:2622-2623 durable_txid_max_new")
    (ids : List U64) (s : Sys) (trunc : Bool) (snap : U64) : Sys :=
  { s with
    ck := .written trunc
    ckpt := s.ckpt ++ collect ids s snap
    metaTs := if s.metaTs.val < snap.val then snap else s.metaTs }

/-- The boundary of the truncate of the log: `u64::MAX` in the TRUNCATE mode
without `passive`, and `persistent_tx_ts_max` otherwise. -/
leaf truncBoundary (rust := "core/mvcc/database/checkpoint.rs:1843-1849 clears_whole_logical_log"
    "core/mvcc/database/checkpoint.rs:1866-1868 uses_passive_checkpoint")
    (s : Sys) (trunc passive : Bool) : U64 :=
  if trunc && !passive then core.num.U64.MAX else s.metaTs

/-- The truncate of the log, when the core allows it. -/
leaf ckTrunc (rust := "core/mvcc/database/checkpoint.rs:1843-1858 truncate_logical_log"
    "core/mvcc/persistent_storage/logical_log.rs:1116-1136 log_truncate_ok" "core/mvcc/persistent_storage/logical_log.rs:1205-1209 max_appended_commit_ts")
    (s : Sys) (ok : Bool) : Sys :=
  if ok then
    { s with ck := .truncated, olds := s.log :: s.olds, log := [], durable := 0, maxAppended := 0#u64 }
  else { s with ck := .truncated }

/-- The checkpoint gives back the write lock, if it holds it. -/
leaf ckEnd (rust := "core/mvcc/database/checkpoint.rs:1049-1054 release_checkpoint_locks_if_needed")
    (s : Sys) (ck : U64) : Sys :=
  { s with ck := .idle, ckLock := ck }

/-! ## Crash and recovery -/

/-- The log files that a crash can leave. -/
def Survivor (s : Sys) (surv : List Rec) : Prop :=
  (∃ n, s.durable ≤ n ∧ n ≤ s.log.length ∧ surv = s.log.take n) ∨
  (∃ old ∈ s.olds, ∃ n, surv = old.take n)

/-- Put the write of the record `r` on the key `k` into `acc` when it is newer
than the value that `acc` holds. -/
def merge (W : U64 → Nat → Option Nat) (acc : Nat → Option (U64 × Nat)) (r : Rec) :
    Nat → Option (U64 × Nat) := fun k =>
  match W r.1 k with
  | none => acc k
  | some v => match acc k with
    | some (e', v') => if r.2.val ≤ e'.val then some (e', v') else some (r.2, v)
    | none => some (r.2, v)

/-- For each key, the commit timestamp and the value of the newest record of
`rs` that wrote the key. -/
def image (W : U64 → Nat → Option Nat) (rs : List Rec) : Nat → Option (U64 × Nat) :=
  rs.foldl (merge W) fun _ => none

/-- A result of a core as a bool: a failure is false. -/
def okTrue (r : Result Bool) : Bool :=
  match r.match with
  | .ok b => b
  | _ => false

/-- The recovery: it replays each record that the core accepts, in the order of
the log. A replayed value replaces the value of the B-tree. -/
leaf recovered (rust := "core/mvcc/database/mod.rs:9911-9915 maybe_recover_logical_log" "core/mvcc/database/mod.rs:10284-10286 replay_frame")
    (W : U64 → Nat → Option Nat) (s : Sys) (surv : List Rec) : Nat → Option Nat := fun k =>
  let replay := image W (surv.filter fun r => okTrue (mvcc_durability.replay_frame r.2 s.metaTs))
  match replay k with
  | some (_, v) => some v
  | none => (image W s.ckpt k).map Prod.snd

/-! ## Steps -/

/-- A step. Without `passive`, the begin, the end and the rollback of a
transaction, and the start and the end of the checkpoint, change
`blocking_checkpoint_lock` with the core of `rw_lock.rs`. With `passive`, they
do not change it. -/
inductive Step (ids : List U64) (W : U64 → Nat → Option Nat) (syncMode passive : Bool) :
    Sys → Sys → Prop where
  | begin (s : Sys) (x next ck : U64) :
      x ∈ ids → s.pc x = .init → s.clock.val + 1 = next.val →
      (passive = false → rw_lock.try_read s.ckLock = ok (some ck)) → (passive = true → ck = s.ckLock) →
      Step ids W syncMode passive s (beginTx s x false next ck s.cmLock)
  | beginExcl (s : Sys) (x next ck cm : U64) :
      x ∈ ids → s.pc x = .init → s.clock.val + 1 = next.val →
      (passive = false → rw_lock.try_read s.ckLock = ok (some ck)) → (passive = true → ck = s.ckLock) →
      rw_lock.try_write s.cmLock = ok (some cm) →
      Step ids W syncMode passive s (beginTx s x true next ck cm)
  | prepare (s : Sys) (x next : U64) (excl : Bool) :
      s.pc x = .active excl → s.clock.val + 1 = next.val →
      Step ids W syncMode passive s (prepareTx s x excl next)
  | lock (s : Sys) (x e cm : U64) :
      s.pc x = .preparing false e → rw_lock.try_write s.cmLock = ok (some cm) →
      Step ids W syncMode passive s (lockCommit s x e cm)
  | lockExcl (s : Sys) (x e : U64) :
      s.pc x = .preparing true e → Step ids W syncMode passive s (lockCommit s x e s.cmLock)
  | append (s : Sys) (x e : U64) :
      s.pc x = .locked e → Step ids W syncMode passive s (appendRec s x e)
  | sync (s : Sys) : Step ids W syncMode passive s (syncLog s)
  | unlock (s : Sys) (x e cm : U64) :
      s.pc x = .appended e → (syncMode = true → (x, e) ∈ s.log.take s.durable) →
      rw_lock.unlock s.cmLock = ok cm → Step ids W syncMode passive s (unlockCommit s x e cm)
  | commit (s : Sys) (x e : U64) :
      s.pc x = .logged e → Step ids W syncMode passive s (commitEnd s x e)
  | finish (s : Sys) (x e ck : U64) :
      s.pc x = .committed e →
      (passive = false → rw_lock.unlock s.ckLock = ok ck) → (passive = true → ck = s.ckLock) →
      Step ids W syncMode passive s (finishTx s x e ck)
  | abort (s : Sys) (x ck : U64) :
      (s.pc x = .active false ∨ ∃ e, s.pc x = .preparing false e) →
      (passive = false → rw_lock.unlock s.ckLock = ok ck) → (passive = true → ck = s.ckLock) →
      Step ids W syncMode passive s (abortTx s x ck s.cmLock)
  | abortExcl (s : Sys) (x ck cm : U64) :
      (s.pc x = .active true ∨ ∃ e, s.pc x = .preparing true e) →
      rw_lock.unlock s.cmLock = ok cm →
      (passive = false → rw_lock.unlock s.ckLock = ok ck) → (passive = true → ck = s.ckLock) →
      Step ids W syncMode passive s (abortTx s x ck cm)
  | ckStart (s : Sys) (trunc : Bool) (f snap ck : U64) :
      s.ck = .idle →
      (passive = false → rw_lock.try_write s.ckLock = ok (some ck)) → (passive = true → ck = s.ckLock) →
      floorOf ids s f → mvcc_durability.checkpoint_snapshot_ts s.lastCommitted f = ok snap →
      Step ids W syncMode passive s (ckStart s trunc snap ck)
  | ckWrite (s : Sys) (trunc : Bool) (snap : U64) :
      s.ck = .locked trunc snap → Step ids W syncMode passive s (ckWrite ids s trunc snap)
  | ckTrunc (s : Sys) (trunc ok' : Bool) :
      s.ck = .written trunc →
      mvcc_durability.log_truncate_ok s.maxAppended (truncBoundary s trunc passive) = ok ok' →
      Step ids W syncMode passive s (ckTrunc s ok')
  | ckEnd (s : Sys) (ck : U64) :
      s.ck = .truncated →
      (passive = false → rw_lock.unlock s.ckLock = ok ck) → (passive = true → ck = s.ckLock) →
      Step ids W syncMode passive s (ckEnd s ck)

/-- The states that the system reaches from `Sys.init`. -/
def Reach (ids : List U64) (W : U64 → Nat → Option Nat) (syncMode passive : Bool) (s : Sys) : Prop :=
  Relation.ReflTransGen (Step ids W syncMode passive) Sys.init s

end TursoProtocols.MvccDur
