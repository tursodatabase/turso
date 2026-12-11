import TursoProtocols.Extracted.Funs
import TursoProtocols.Trusted.Dsl
import TursoProtocols.Trusted.MvccModel
import TursoProtocols.Trusted.MvccTxnModel
import Mathlib.Logic.Relation

/-! # The MVCC version store

The cores of `protocols/src/mvcc_visibility.rs` and
`protocols/src/mvcc_versions.rs` decide. The shell in
`core/mvcc/database/mod.rs` runs their effects on the clock, on the map of
transactions, on the cache of finalized states and on the version chains of the
keys. This file models that memory and how one effect changes it.

The order of the commit comes from the commit core in
`protocols/src/mvcc_commit.rs`. At each point of a commit, the model runs that
core (`drive`) on the shell `inst`, and `commitOut` maps the phase or the
effect where the core stops to the next `Pc`. This file does not code the order
of the commit.

The system is a set of transactions with the IDs `ids`. In one `Step`, the
scheduler picks one transaction and runs one effect. The step is atomic. A scan
over the chain is one step for each state lookup: the chain lock keeps the chain
fixed during the scan, but the states of the transactions change between two
lookups.

Each `panic!`, `unreachable!`, failed `expect` and failed assertion of the
shell, and each failure of a core function, is a step to `Pc.panicked`.

## Abstractions

- One lookup reads the live map and then the finalized cache. The model reads
  both at one instant. This is the same: `remove_tx` inserts a committed state
  in the cache before it removes the entry from the map
  (protocols/src/mvcc_txn.rs:551-608), and a rollback clears each reference to
  the transaction under the chain lock before it removes the entry.
- The commit dependency protocol: a check that gives a dependency on `a` sets
  `deps x a`, and the commit of `x` needs each such `a` to be committed. The
  model `MvccTxnModel.lean` proves that the wait gives `Proceed` only then
  (`MvccTxnProps.proceed_only_after_dep_resolved`). A rollback can start at
  each place where the shell can roll back.
- Each chain has a read-write lock. A transaction holds the lock of a chain
  while its pc is at a scan of that chain (`readerAt`, `writerAt`). An atomic
  write step needs a free lock of its chain.
- The conflict check, the rewrite and the rollback go over the write set one
  key at a time, with the lock of that key only
  (core/mvcc/database/mod.rs:3451-3457, core/mvcc/database/mod.rs:3367-3375,
  core/mvcc/database/mod.rs:7555-7572). The rewrite and the rollback of one
  chain are one step each.
- A statement that gets a write-write conflict leaves the transaction idle. The
  shell then rolls back (core/vdbe/mod.rs:4283-4300); the model also lets it
  go on.
- The garbage collection is one more actor (`Sys.gc`). It samples the low-water
  mark under the clock lock, collects the chain of each key in one step under
  the write lock of that chain, and then prunes the finalized cache one entry at
  a time. `compute_lwm` reads the map of transactions in one instant. The
  passive mode of the checkpoint is a free choice at each collection. The keys
  that a collection visits are a free choice: rows can come and go during the
  scan of the row map. `dropped` is the ghost list of the versions that the
  collection removed from each chain.
- `acquire_exclusive_tx` (core/mvcc/database/mod.rs:8197-8298) checks the map
  and `last_committed_tx_ts` before the CAS. These checks only give `Busy`
  and change no state, so the model leaves them out. The CAS is under the
  clock lock and takes a timestamp, as in the Rust code. After the CAS, the
  scan of the map looks at one entry in each step, in any order.
- The end of a commit raises `last_committed_tx_ts` and then releases
  `exclusive_tx` (core/mvcc/database/mod.rs:4173,
  core/mvcc/database/mod.rs:4182-4184). The rollback stores `Aborted` and then
  releases `exclusive_tx` (core/mvcc/database/mod.rs:7545-7549). The model
  does each pair in one step. In the state between the two effects, another
  transaction sees `exclusive_tx` held: its CAS or its prepare then fails,
  takes a timestamp, and changes nothing else. A `skip` step has the same
  effect, so the model has the same reachable states.

## Not modeled

- Memory orderings. The model is sequentially consistent. No tool in the
  repository checks the weak orderings of the Rust atomics. The clock is a
  mutex (core/mvcc/clock.rs:89), so the model applies to it. A manual audit
  of each atomic in core/mvcc (37 atomics) found three that the model uses and
  that had weaker orderings: the transaction state
  (core/mvcc/database/mod.rs:1738), `commit_dep_counter`
  (core/mvcc/database/mod.rs:1322) and `abort_now`
  (core/mvcc/database/mod.rs:1362). Now each access of these three uses
  SeqCst, so the model applies to them. The transaction state loads and stores
  only in `AtomicTransactionState` (core/mvcc/database/mod.rs:1751,
  core/mvcc/database/mod.rs:1777, core/mvcc/database/mod.rs:1781). The
  counter changes at core/mvcc/database/mod.rs:7825 and
  core/mvcc/database/mod.rs:11694-11696, and loads at
  core/mvcc/database/mod.rs:7932 and core/mvcc/database/mod.rs:11662. The
  abort flag stores at core/mvcc/database/mod.rs:7805 and
  core/mvcc/database/mod.rs:11709, and loads at core/mvcc/database/mod.rs:1409,
  core/mvcc/database/mod.rs:7933, core/mvcc/database/mod.rs:11157,
  core/mvcc/database/mod.rs:11659 and core/mvcc/cursor.rs:775. The audit did
  not check the orderings in the crossbeam skip maps. Other tools cover parts
  of this gap:
  - Shuttle (testing/stress/tests/shuttle_mvcc.rs,
    core/mvcc/database/tests.rs:4553-4554) explores the thread interleavings
    of the real code, but it runs each atomic operation as sequentially
    consistent.
  - ThreadSanitizer (.claude/skills/debugging/SKILL.md:35) finds data races on
    non-atomic memory. It is not in CI.
  - The debug-build shadow checker (core/mvcc/database/shadow.rs) checks unique
    timestamps, first committer wins and speculative commit at run time, on
    the real hardware memory model.
- The B-tree, tombstones, the checkpoint and the logical log. So the garbage
  collection sees no version in the B-tree, `ckpt_max` is 0, and no root page
  is protected.
- The fast path `is_visible_at` of the read (core/mvcc/database/mod.rs:11557-11577).
- Schema conflicts: the model never refuses a prepare for them. The pager
  commit lock and the checkpoint lock.
- The abandoned commit paths and savepoints.
- A clock that wraps: `begin` and `prepare` need a clock below `U64.max`.
- Liveness: the properties say what cannot happen. -/

open Aeneas Aeneas.Std Result
open turso_protocols

namespace TursoProtocols.MvccSys

abbrev TxState := mvcc_visibility.TxState
abbrev Out := MvccTxn.Out

/-- A row version of the chain. `id` is the ID of the version; the read logs
it. -/
abbrev Ver := mvcc_versions.Ver Nat Mvcc.Field

/-- The begin and end fields as the visibility model reads them. -/
def Ver.rv (v : Ver) : Mvcc.RowVersion := ⟨v.begin, v.end⟩

/-- The memory of one transaction. Its write set holds the keys. -/
abbrev Tx := mvcc_versions.Tx (List Nat)

def Tx.empty : Tx := ⟨0#u64, none, .Active, []⟩

/-- Where a transaction is. `k` in a scan is the key of the chain. `i` in a
scan is the number of versions that the scan did not check yet: the scan goes
from the newest version (the end of the list) to the oldest. `ks` is the part
of the write set that the conflict check, the rewrite or the rollback did not
do yet; its head is the current key. -/
inductive Pc where
  | init
  /-- The transaction runs statements, or waits for its next commit attempt. -/
  | idle
  /-- The read checks the begin field of version `i - 1`. -/
  | read (k i : Nat)
  /-- The read checks the end field of version `i`. -/
  | readEnd (k i : Nat)
  /-- The delete checks the begin field of version `i - 1`. -/
  | delBegin (k i : Nat)
  /-- The delete checks the end field of version `i`. -/
  | delEnd (k i : Nat)
  /-- The delete decides on version `i`; `vis` is true when `i` is visible. -/
  | delDecide (k i : Nat) (vis : Bool)
  /-- Prepare is done; the commit takes the read lock for the conflict check. -/
  | prepared
  /-- The conflict check checks the end field of version `i - 1`. -/
  | chk (ks : List Nat) (i : Nat)
  /-- The conflict check checks the begin field of version `i`. -/
  | chkBegin (ks : List Nat) (i : Nat)
  /-- The commit waits for its dependencies. -/
  | waitDeps
  /-- The commit stored `Committed`; it rewrites its IDs in the chains. -/
  | rewrite (ks : List Nat)
  /-- The rollback stored `Aborted`; it rolls back the chains. -/
  | rbChain (ks : List Nat)
  /-- The rollback stores `Terminated`. -/
  | terminate
  /-- After the CAS, the acquire of `exclusive_tx` did not check the entries
  `rest` of the map yet. -/
  | exclScan (rest : List U64)
  /-- The acquire of `exclusive_tx` gives `Busy`; it releases the lock. -/
  | exclBusy
  /-- The transaction calls `remove_tx`. -/
  | finishing
  | gone
  | panicked

/-- The ghost log of events, for the properties. `read x k r w`: a read of `x`
on the key `k` found the version `r`, or no version; `w` is true when `x` wrote
the key before the read. `conflict x`: the conflict check of `x` found a
conflict. -/
inductive Ev where
  | read (x : U64) (k : Nat) (r : Option Nat) (w : Bool)
  | conflict (x : U64)

/-- Where the garbage collection is. `lwm` is the low-water mark that it
sampled, `passive` is the passive mode of the checkpoint, `ks` are the keys that
it did not collect yet, and `refs` are the transaction IDs that the collected
chains name. -/
inductive GcPc where
  | idle
  | scan (lwm : U64) (passive : Bool) (ks : List Nat) (refs : List U64)
  | prune (refs : List U64)
  | panicked

/-- The system. `clock`, `tx`, `live` (the map `txs`), `fin` (the cache
`finalized_tx_states`) and `chain` (the chain of each key) are the shared
memory. `tx x` stays after
`remove_tx`: it is the memory that a removed transaction had. `gc` is the
place of the garbage collection. `excl` is `exclusive_tx`, and
`lastCommitted` is `last_committed_tx_ts`. `nextVid`, `deps`, `log`,
`dropped` and `exclPrep` are ghost: `exclPrep x` is true when `x` held
`exclusive_tx` at its prepare. -/
@[rust "core/mvcc/clock.rs:88-90 MvccClock" "core/mvcc/database/mod.rs:4833-5010 MvStore"]
structure Sys where
  clock : U64
  tx : U64 → Tx
  live : U64 → Bool
  fin : U64 → Option TxState
  chain : Nat → List Ver
  nextVid : Nat
  deps : U64 → U64 → Bool
  pc : U64 → Pc
  log : List Ev
  gc : GcPc
  dropped : Nat → List Ver
  excl : U64
  lastCommitted : U64
  exclPrep : U64 → Bool

/-- The clock is 0, the memory is empty, and no transaction began. -/
def Sys.init : Sys :=
  ⟨0#u64, fun _ => Tx.empty, fun _ => false, fun _ => none, fun _ => [], 0, fun _ _ => false,
    fun _ => .init, [], .idle, fun _ => [], mvcc_exclusive.NO_EXCLUSIVE_TX, 0#u64, fun _ => false⟩

def Sys.setPc (s : Sys) (x : U64) (p : Pc) : Sys := { s with pc := Function.update s.pc x p }

def Sys.modTx (s : Sys) (x : U64) (f : Tx → Tx) : Sys :=
  { s with tx := Function.update s.tx x (f (s.tx x)) }

def Sys.note (s : Sys) (e : Ev) : Sys := { s with log := s.log ++ [e] }

/-- The two maps of states that the visibility checks read. -/
def Sys.table (s : Sys) : Mvcc.Table :=
  ⟨fun id => if s.live id then some (s.tx id).state else none, s.fin⟩

/-- The reader that `x` gives to the visibility core. -/
@[rust "core/mvcc/database/mod.rs:11840-11845 core_reader"]
def Sys.reader (s : Sys) (x : U64) : mvcc_visibility.Reader := ⟨x, (s.tx x).begin⟩

/-! ## Locks -/

/-- The places that hold the read lock of the chain of `k`. The conflict check
takes the lock of a key before its newest version and gives it back after its
oldest version (core/mvcc/database/mod.rs:2472-2477). -/
def readerAt (k : Nat) : Pc → Bool
  | .read k' _ | .readEnd k' _ => k' == k
  | .chk (k' :: _) (_ + 1) | .chkBegin (k' :: _) _ => k' == k
  | _ => false

/-- The places that hold the write lock of the chain of `k`. -/
def writerAt (k : Nat) : Pc → Bool
  | .delBegin k' _ | .delEnd k' _ | .delDecide k' _ _ => k' == k
  | _ => false

def noWriter (s : Sys) (k : Nat) : Prop := ∀ y, writerAt k (s.pc y) = false
def lockFree (s : Sys) (k : Nat) : Prop :=
  ∀ y, readerAt k (s.pc y) = false ∧ writerAt k (s.pc y) = false

/-! ## Leaves -/

/-- `core_field`: a field as the version core reads it. -/
leaf coreField (rust := "core/mvcc/database/mod.rs:11847-11853 core_field") :
    Option Mvcc.Field → mvcc_versions.Field
  | none => .Unset
  | some (.ts t) => .Ts t
  | some (.tx id) => .Tx id

/-- `shell_field`: a field of the version core as the shell stores it. -/
leaf shellField (rust := "core/mvcc/database/mod.rs:11855-11861 shell_field") :
    mvcc_versions.Field → Option Mvcc.Field
  | .Unset => none
  | .Ts t => some (.ts t)
  | .Tx id => some (.tx id)

/-- `begin_tx`: under the clock lock, the transaction takes the clock as its
begin timestamp, the clock goes up by 1, and the transaction goes in the map. -/
leaf beginTx (rust := "core/mvcc/clock.rs:101-107 get_timestamp" "core/mvcc/database/mod.rs:7085-7113 get_timestamp")
    (s : Sys) (x : U64) (next : U64) : Sys :=
  { s with
    clock := next
    tx := Function.update s.tx x ⟨s.clock, none, .Active, []⟩
    live := Function.update s.live x true
    pc := Function.update s.pc x .idle }

/-- `begin_tx` can take a timestamp and then stop when the schema changed. The
clock goes up and no transaction begins. -/
leaf skipTs (rust := "core/mvcc/database/mod.rs:7093-7106 schema_stale") (s : Sys) (next : U64) : Sys :=
  { s with clock := next }

/-- `run_verdict`: a verdict with a dependency on `a` registers the dependency.
An impossible verdict panics. -/
leaf runVerdict (rust := "core/mvcc/database/mod.rs:11808-11838 run_verdict")
    (s : Sys) (x : U64) : mvcc_visibility.Verdict → Out (Sys × Bool)
  | .Visible => .go (s, true)
  | .Hidden => .go (s, false)
  | .VisibleWithDependency a =>
    .go ({ s with deps := Function.update s.deps x (Function.update (s.deps x) a true) }, true)
  | .HiddenWithDependency a =>
    .go ({ s with deps := Function.update s.deps x (Function.update (s.deps x) a true) }, false)
  | .Impossible _ => .panic

/-- `is_begin_visible` on version `v`. -/
leaf beginVisible (rust := "core/mvcc/database/mod.rs:11752-11766 is_begin_visible")
    (s : Sys) (x : U64) (v : Ver) : Out (Sys × Bool) :=
  match mvcc_visibility.begin_visible (s.reader x) (Mvcc.markOf s.table v.begin) v.end.isNone |>.match with
  | .ok vd => runVerdict s x vd
  | _ => .panic

/-- `is_end_visible` on version `v`. -/
leaf endVisible (rust := "core/mvcc/database/mod.rs:11768-11782 is_end_visible")
    (s : Sys) (x : U64) (v : Ver) : Out (Sys × Bool) :=
  match mvcc_visibility.end_visible (s.reader x) (Mvcc.markOf s.table v.end) |>.match with
  | .ok vd => runVerdict s x vd
  | _ => .panic

/-- `commit_conflict_mark`: the own ID gives `Gone` without a lookup; another ID
gives the state from the live map, else from the cache, as `Live`. -/
leaf commitMark (rust := "core/mvcc/database/mod.rs:2612-2633 commit_conflict_mark")
    (s : Sys) (x : U64) : Option Mvcc.Field → mvcc_visibility.Mark
  | none => .Unset
  | some (.ts c) => .Ts c
  | some (.tx id) =>
    if id = x then .Tx id .Gone
    else .Tx id <| match Mvcc.stateOf s.table id with
      | some st => .Live st
      | none => .Gone

/-- `resolve_begin_timestamp`: a timestamp, the begin timestamp of a
transaction in the map, or 0 for an unset field. The `expect` panics when the
transaction is not in the map. -/
leaf resolveBegin (rust := "core/mvcc/database/mod.rs:9213-9234 resolve_begin_timestamp")
    (s : Sys) : Option Mvcc.Field → Option U64
  | some (.ts t) => some t
  | some (.tx id) => if s.live id then some (s.tx id).begin else none
  | none => some 0#u64

/-- The walk of `insert_version_raw` from the newest version, with `i`
versions left. It gives the new chain. -/
leaf insertWalk (rust := "core/mvcc/database/mod.rs:9395-9435 insert_scan")
    (s : Sys) (k : Nat) (nv : Ver) : Nat → Out (List Ver)
  | 0 => .go ((s.chain k).insertIdx 0 nv)
  | i + 1 =>
    match (s.chain k)[i]? with
    | none => .panic
    | some v =>
      match resolveBegin s v.begin, resolveBegin s nv.begin with
      | some eb, some nb =>
        match mvcc_versions.insert_scan eb nb (coreField v.begin) (coreField nv.begin) |>.match with
        | .ok .Next => insertWalk s k nv i
        | .ok .InsertAfter => .go ((s.chain k).insertIdx (i + 1) nv)
        | .ok .Replace => .go ((s.chain k).set i nv)
        | _ => .panic
      | _, _ => .panic

/-- `add_to_write_set`: the key goes at the end of the write set when the
write set does not hold it. -/
leaf addKey (rust := "core/mvcc/database/mod.rs:1412-1419 add_to_write_set" "core/mvcc/database/mod.rs:5971-5973 chain_in_write_set")
    (t : Tx) (k : Nat) : Tx :=
  if k ∈ t.ws then t else { t with ws := t.ws ++ [k] }

/-- `insert_row_version`: under the write lock of the chain of `k`, the
transaction inserts a version that it created, and the key goes in its write
set. The insert checks no conflict. -/
leaf insertVer (rust := "core/mvcc/database/mod.rs:5918-5977 insert_row_version")
    (s : Sys) (x : U64) (k : Nat) : Out Sys :=
  let nv : Ver := ⟨s.nextVid, some (.tx x), none⟩
  match insertWalk s k nv (s.chain k).length with
  | .go c =>
    .go ({ (s.modTx x fun t => addKey t k) with
      chain := Function.update s.chain k c, nextVid := s.nextVid + 1 })
  | .block => .block
  | .panic => .panic

/-- `rewrite_txid_to_timestamp` on one field. -/
leaf rewriteField (rust := "core/mvcc/database/mod.rs:11500-11511 rewrite_field")
    (x e : U64) (f : Option Mvcc.Field) : Out (Option Mvcc.Field) :=
  match mvcc_versions.rewrite_field x e (coreField f) |>.match with
  | .ok g => .go (shellField g)
  | _ => .panic

/-- The rewrite of each version of the chain. -/
leaf rewriteChain (rust := "core/mvcc/database/mod.rs:3370-3372 rewrite_txid_to_timestamp")
    (x e : U64) : List Ver → Out (List Ver)
  | [] => .go []
  | v :: vs =>
    match rewriteField x e v.begin, rewriteField x e v.end, rewriteChain x e vs with
    | .go b, .go en, .go vs' => .go (⟨v.id, b, en⟩ :: vs')
    | _, _, _ => .panic

/-- `rollback_version_chain`: each version keeps or loses its end field, and
stays or leaves the chain, as `rollback_action` decides. No version of the
model is in the B-tree. -/
leaf rollbackChain (rust := "core/mvcc/database/mod.rs:7631-7643 rollback_version_chain" "core/mvcc/database/mod.rs:11168-11175 rollback_action")
    (x : U64) : List Ver → Out (List Ver)
  | [] => .go []
  | v :: vs =>
    match (mvcc_versions.rollback_action x (coreField v.begin) (coreField v.end) false).match,
      rollbackChain x vs with
    | .ok a, .go vs' =>
      .go (if a.keep then (if a.clear_end then { v with «end» := none } else v) :: vs' else vs')
    | _, _ => .panic

/-- The CAS of `exclusive_tx` from no holder to `x`, under the clock lock. The
clock goes up. When the CAS fails, the acquire gives `Busy` and `x` stays idle.
After a CAS that succeeds, the scan of the map starts with the entries `ids`. -/
leaf casExcl (rust := "core/mvcc/database/mod.rs:8249-8257 compare_exchange" "core/mvcc/database/mod.rs:8258-8263 has_committing_tx_other_than")
    (ids : List U64) (s : Sys) (x : U64) (next : U64) : Sys :=
  if s.excl = mvcc_exclusive.NO_EXCLUSIVE_TX then
    { s with clock := next, excl := x }.setPc x (.exclScan ids)
  else { s with clock := next }

/-- `release_exclusive_tx`: `exclusive_tx` goes back to no holder. The
assertion panics when `x` does not hold it. -/
leaf releaseExcl (rust := "core/mvcc/database/mod.rs:8301-8305 release_exclusive_tx") (s : Sys) (x : U64) : Out Sys :=
  if s.excl = x then .go { s with excl := mvcc_exclusive.NO_EXCLUSIVE_TX } else .panic

/-- The end of a commit or a rollback releases `exclusive_tx` when `x` holds
it. -/
leaf releaseIfHolder (rust := "core/mvcc/database/mod.rs:4182-4183 is_exclusive_tx"
    "core/mvcc/database/mod.rs:7547-7549 is_exclusive_tx" "core/mvcc/database/mod.rs:8159-8161 is_holder")
    (s : Sys) (x : U64) : Out Sys :=
  match mvcc_exclusive.is_holder s.excl x |>.match with
  | .ok true => releaseExcl s x
  | .ok false => .go s
  | _ => .panic

/-- `publish_committed_tx`: `last_committed_tx_ts` goes up to the end timestamp
`e`. The commit of a transaction with no writes does not call it
(protocols/src/mvcc_commit.rs:240-243). -/
leaf publishTx (rust := "core/mvcc/database/mod.rs:7739-7755 publish_committed_tx" "core/mvcc/database/mod.rs:4173 publish_committed_tx")
    (s : Sys) (x e : U64) : Sys :=
  if (s.tx x).ws = [] ∨ e ≤ s.lastCommitted then s else { s with lastCommitted := e }

/-- `remove_tx`: a committed transaction with writes puts its state in the
cache, and then the transaction leaves the map. -/
leaf removeTx (rust := "core/mvcc/database/mod.rs:7137-7228 remove_tx" "protocols/src/mvcc_txn.rs:517-615 InsertFinalized")
    (s : Sys) (x : U64) : Sys :=
  let fin := match (s.tx x).state with
    | .Committed c =>
      if (s.tx x).ws = [] then s.fin else Function.update s.fin x (some (.Committed c))
    | _ => s.fin
  { s with fin := fin, live := Function.update s.live x false, pc := Function.update s.pc x .gone }

/-- `compute_lwm`: the smallest begin timestamp of the transactions in the map
that are active or preparing, or `u64::MAX` when there is none. -/
leaf lwmOf (rust := "core/mvcc/database/mod.rs:8475-8487 compute_lwm") (s : Sys) (l : U64) : Prop :=
  let inLwm : U64 → Prop := fun x => s.live x = true ∧
    ((s.tx x).state = .Active ∨ ∃ e, (s.tx x).state = .Preparing e)
  (∀ x, inLwm x → l ≤ (s.tx x).begin) ∧
  ((∃ x, inLwm x ∧ (s.tx x).begin = l) ∨ (l = core.num.U64.MAX ∧ ∀ x, ¬ inLwm x))

/-- `sample_gc_lwm`: under the clock lock, the collection takes a timestamp and
computes the low-water mark. It then scans the keys `ks`. -/
leaf sampleLwm (rust := "core/mvcc/database/mod.rs:8687-8693 sample_gc_lwm" "core/mvcc/database/mod.rs:8986-9003 next_entry")
    (s : Sys) (next lwm : U64) (passive : Bool) (ks : List Nat) : Sys :=
  { s with clock := next, gc := .scan lwm passive ks [] }

/-- `gc_chain_now`: a sampled mark of `u64::MAX` is computed again, under the
lock of the chain. -/
leaf chainLwm (rust := "core/mvcc/database/mod.rs:8703-8722 gc_chain_now") (s : Sys) (lwm l : U64) : Prop :=
  if lwm = core.num.U64.MAX then lwmOf s l else l = lwm

/-- `has_current`: a version of the chain has a timestamp begin and no end. -/
leaf hasCurrent (rust := "core/mvcc/database/mod.rs:9117-9119 has_current") (vs : List Ver) : Bool :=
  vs.any fun v => (match v.begin with | some (.ts _) => true | _ => false) && v.end.isNone

/-- The `retain` of the rules 1 and 2 of `gc_version_chain`. No version of the
model is in the B-tree or materialized, and `ckpt_max` is 0. It gives the
versions that stay and the versions that leave. -/
leaf gcRetain (rust := "core/mvcc/database/mod.rs:9128-9139 gc_keep")
    (lwm : U64) (passive hc : Bool) : List Ver → Out (List Ver × List Ver)
  | [] => .go ([], [])
  | v :: vs =>
    match (mvcc_versions.gc_keep lwm 0#u64 passive (coreField v.begin) (coreField v.end)
        false false hc).match, gcRetain lwm passive hc vs with
    | .ok true, .go (kept, gone) => .go (v :: kept, gone)
    | .ok false, .go (kept, gone) => .go (kept, v :: gone)
    | _, _ => .panic

/-- `gc_version_chain`: the rules 1 and 2, and then the rule 3 on a chain of
one version. It gives the versions that stay and the versions that leave. -/
leaf gcVersionChain (rust := "core/mvcc/database/mod.rs:9106-9158 gc_version_chain")
    (lwm : U64) (passive : Bool) (vs : List Ver) : Out (List Ver × List Ver) :=
  match gcRetain lwm passive (hasCurrent vs) vs with
  | .go ([v], gone) =>
    match (mvcc_versions.gc_drop_last lwm 0#u64 passive (coreField v.begin) (coreField v.end)
        false).match with
    | .ok true => .go ([], v :: gone)
    | .ok false => .go ([v], gone)
    | _ => .panic
  | o => o

/-- `collect_referenced_txids`: the transaction IDs in the begin and end fields
of the chain. -/
leaf txIds (rust := "core/mvcc/database/mod.rs:9049-9058 collect_referenced_txids") : List Ver → List U64
  | [] => []
  | v :: vs =>
    let ids : Option Mvcc.Field → List U64 := fun
      | some (.tx t) => [t]
      | _ => []
    ids v.begin ++ ids v.end ++ txIds vs

/-- `gc_table_row_versions` on the key `k`: under the write lock, the chain
becomes `kept`, the versions `gone` leave it, and the IDs of `kept` go in the
references. -/
leaf gcKey (rust := "core/mvcc/database/mod.rs:8996-8998 collect_referenced_txids")
    (s : Sys) (lwm : U64) (passive : Bool) (k : Nat) (ks : List Nat) (refs : List U64)
    (kept gone : List Ver) : Sys :=
  { s with
    chain := Function.update s.chain k kept
    dropped := Function.update s.dropped k (s.dropped k ++ gone)
    gc := .scan lwm passive ks (refs ++ txIds kept) }

/-- `prune_finalized_tx_states` drops the entry of `t` from the cache: no
collected chain names `t`, and `t` is not in the map. -/
leaf pruneDrops (rust := "core/mvcc/database/mod.rs:9060-9083 prune_keep")
    (s : Sys) (refs : List U64) (t : U64) : Prop :=
  mvcc_versions.prune_keep (decide (t ∈ refs)) (s.live t) = .ok false

/-! ## One effect of a scan -/

/-- The conflict check of the keys `ks`: it starts at the newest version of the
first key, or waits for the dependencies when no key is left. -/
def chkFrom (s : Sys) : List Nat → Pc
  | [] => .waitDeps
  | k :: ks => .chk (k :: ks) (s.chain k).length

/-- The committer that the conflict check gives to the core. -/
def committer (s : Sys) (x : U64) : mvcc_versions.Committer :=
  ⟨x, (s.tx x).begin, ((s.tx x).end_ts.getD 0#u64)⟩

/-- Applies the step that the walk core gives at the version `v`, which is the
version `i` of the chain of `k`. `own` tells if `k` is in the write set of `x`. -/
def walkTo (s : Sys) (x : U64) (w : mvcc_versions.Walk) (k i : Nat) (v : Ver) (own : Bool)
    (r : Result mvcc_versions.WalkStep) : Out Sys :=
  match r.match with
  | .ok .CheckEnd => .go (s.setPc x (match w with | .Read => .readEnd k i | .Delete => .delEnd k i))
  | .ok .Found => .go ((s.note (.read x k (some v.id) own)).setPc x .idle)
  | .ok .Next => .go (s.setPc x (match w with | .Read => .read k i | .Delete => .delBegin k i))
  | .ok (.Decide b) => .go (s.setPc x (.delDecide k i b))
  | _ => .panic

/-! ## The commit core -/

open Classical in
/-- The shell of the commit core for the transaction `x`. Each method changes
the system as the method of `CommitShell` changes the memory. `next` is the
clock after the prepare. The prepare panics when the end timestamp is not above
the begin timestamp. When another transaction holds `exclusive_tx`, the conflict
is `Exclusive`, and a transaction with writes does not store `Preparing`. The
wait gives `Proceed` when each dependency committed. -/
@[rust "protocols/src/mvcc_commit.rs:76-95 MvccCommitShared"
  "core/mvcc/database/mod.rs:3945-3951 read_only" "core/mvcc/database/mod.rs:3953-4054 prepare"
  "core/mvcc/database/mod.rs:4138-4145 wait_dependencies" "core/mvcc/database/mod.rs:4147-4158 store_committed"
  "core/mvcc/database/mod.rs:4171-4179 publish_committed" "core/mvcc/database/mod.rs:4181-4185 release_exclusive_if_held"
  "core/mvcc/database/mod.rs:4187-4193 finish" "core/mvcc/database/mod.rs:4195-4197 should_checkpoint"]
noncomputable def inst (x next : U64) : mvcc_commit.MvccCommitShared Sys where
  read_only s := ok (decide ((s.tx x).ws = []), s)
  prepare s ro :=
    if s.clock ≤ (s.tx x).begin then fail .panic
    else do
      let c ← mvcc_exclusive.commit_conflict s.excl x
      let conflict := if c then mvcc_commit.Conflict.Exclusive else .None
      let store ← mvcc_commit.prepare_stores conflict ro
      if store then
        ok (conflict, { (s.modTx x fun t => { t with end_ts := some s.clock, state := .Preparing s.clock })
          with clock := next, exclPrep := Function.update s.exclPrep x (decide (s.excl = x)) })
      else ok (conflict, { s with clock := next })
  wait_dependencies s :=
    ok (if ∀ a, s.deps x a = true → ∃ c, (s.tx a).state = .Committed c then .Proceed else .Yield, s)
  store_committed s := match (s.tx x).state with
    | .Preparing e => ok (s.modTx x fun t => { t with state := .Committed e })
    | _ => fail .panic
  notify_dependents s := ok s
  unlock_commit_lock_if_held s := ok s
  publish_committed s := match (s.tx x).state with
    | .Committed e => ok (publishTx s x e)
    | _ => fail .panic
  release_exclusive_if_held s := match releaseIfHolder s x with
    | .go s' => ok s'
    | _ => fail .panic
  finish s := ok (removeTx s x)
  should_checkpoint s := ok (false, s)
  collect_garbage s := ok s

/-- Runs the commit core `c` on the system `s` for at most `n` steps. The write
of the logical log completes with `Ok` at once: the model has no log. The run
stops at each other effect, at `Done` or `Failed`, and after a step with no
effect that goes to a phase where `stop` is true. -/
noncomputable def drive (x next : U64) (stop : mvcc_commit.Phase → Bool) :
    Nat → mvcc_commit.MvccCommitCore → Sys →
      Result (Option mvcc_commit.Step × mvcc_commit.MvccCommitCore × Sys)
  | 0, c, s => ok (none, c, s)
  | n + 1, c, s => do
    let (o, c1, s1) ← mvcc_commit.MvccCommitCore.step_once (inst x next) c s
    match o with
    | some (.Emit .WriteLog) => do
      let c2 ← mvcc_commit.MvccCommitCore.complete c1 .Ok
      drive x next stop n c2 s1
    | none => if stop c1.phase then ok (none, c1, s1) else drive x next stop n c1 s1
    | some st => ok (some st, c1, s1)

/-- The commit core of `x` at the phase `p`, with the result `r` of the last
effect. -/
def coreAt (s : Sys) (x : U64) (p : mvcc_commit.Phase) (r : Option mvcc_commit.EffectResult) :
    mvcc_commit.MvccCommitCore :=
  { phase := p, read_only := decide ((s.tx x).ws = []), result := r }

/-- The abstraction function: the place where the run of the core stops gives
the next `Pc` of `x`. `Done` comes after `remove_tx`, which already sets the
`Pc`. A failed core panics. Each other stop is no step. -/
def commitOut (x : U64)
    (r : Result (Option mvcc_commit.Step × mvcc_commit.MvccCommitCore × Sys)) : Out Sys :=
  match r.match with
  | .ok (some .Done, _, s') => .go s'
  | .ok (some (.Failed _), _, s') => .go (s'.setPc x .idle)
  | .ok (some (.Emit .CheckConflicts), _, s') => .go (s'.setPc x (chkFrom s' (s'.tx x).ws))
  | .ok (some (.Emit .RewriteVersions), _, s') => .go (s'.setPc x (.rewrite (s'.tx x).ws))
  | .ok (none, c, s') => match c.phase with
    | .Validate => .go (s'.setPc x .prepared)
    | .WaitDeps => .go (s'.setPc x .waitDeps)
    | .Notify => .go (s'.setPc x (.rewrite []))
    | .Finish => .go (s'.setPc x .finishing)
    | _ => .block
  | .ok _ => .block
  | _ => .panic

/-- Runs the commit core `c` of `x` on `s` and gives the next system. -/
noncomputable def runCommit (x next : U64) (stop : mvcc_commit.Phase → Bool)
    (c : mvcc_commit.MvccCommitCore) (s : Sys) : Out Sys :=
  commitOut x (drive x next stop 16 c s)

/-- The prepare: a new commit core runs until it validates, waits for the
dependencies, or fails. -/
noncomputable def prepareRun (s : Sys) (x next : U64) : Out Sys :=
  commitOut x (do
    let c ← mvcc_commit.MvccCommitCore.new
    drive x next (fun | .Validate | .WaitDeps => true | _ => false) 16 c s)

/-- One effect of the transaction `x` at a scan or at the end of a commit or a
rollback. It gives the next system, waits for the lock, or panics. -/
@[rust "core/mvcc/database/mod.rs:6197-6224 end_visible_version" "core/mvcc/database/mod.rs:6300 read_finds"
  "core/mvcc/database/mod.rs:6335 read_finds" "core/mvcc/database/mod.rs:11515-11528 walk_step"
  "core/mvcc/database/mod.rs:6140-6148 chain_has_version_written_by"
  "core/mvcc/database/mod.rs:11669-11723 register_commit_dependency" "core/mvcc/database/mod.rs:2460-2478 check_rowid_for_conflicts"
  "core/mvcc/database/mod.rs:2552-2607 check_version_conflicts" "core/mvcc/database/mod.rs:3366-3375 rewrite_txid_to_timestamp"
  "core/mvcc/database/mod.rs:7526-7603 rollback_version_chain" "core/mvcc/database/mod.rs:8283-8286 committed_since_begin"]
noncomputable def tick (s : Sys) (x : U64) : Pc → Out Sys
  | .read k 0 => .go ((s.note (.read x k none (decide (k ∈ (s.tx x).ws)))).setPc x .idle)
  | .read k (i + 1) => match (s.chain k)[i]? with
    | none => .panic
    | some v => match beginVisible s x v with
      | .go (s', true) =>
        walkTo s' x .Read k i v (k ∈ (s.tx x).ws) (mvcc_versions.walk_begin .Read true)
      | .go (s', false) =>
        walkTo s' x .Read k i v (k ∈ (s.tx x).ws) (mvcc_versions.walk_begin .Read false)
      | .block => .block
      | .panic => .panic
  | .readEnd k i => match (s.chain k)[i]? with
    | none => .panic
    | some v => match endVisible s x v with
      | .go (s', true) =>
        walkTo s' x .Read k i v (k ∈ (s.tx x).ws) (mvcc_versions.walk_end .Read true)
      | .go (s', false) =>
        walkTo s' x .Read k i v (k ∈ (s.tx x).ws) (mvcc_versions.walk_end .Read false)
      | .block => .block
      | .panic => .panic
  | .delBegin _ 0 => .go (s.setPc x .idle)
  | .delBegin k (i + 1) => match (s.chain k)[i]? with
    | none => .panic
    | some v => match beginVisible s x v with
      | .go (s', true) =>
        walkTo s' x .Delete k i v (k ∈ (s.tx x).ws) (mvcc_versions.walk_begin .Delete true)
      | .go (s', false) =>
        walkTo s' x .Delete k i v (k ∈ (s.tx x).ws) (mvcc_versions.walk_begin .Delete false)
      | .block => .block
      | .panic => .panic
  | .delEnd k i => match (s.chain k)[i]? with
    | none => .panic
    | some v => match endVisible s x v with
      | .go (s', b) =>
        walkTo s' x .Delete k i v (k ∈ (s.tx x).ws) (mvcc_versions.walk_end .Delete b)
      | .block => .block
      | .panic => .panic
  | .delDecide k i vis => match (s.chain k)[i]? with
    | none => .panic
    | some v =>
      let unset := v.begin.isNone
      let cf : Result Bool := do
        let b ← mvcc_versions.delete_checks_conflict vis unset
        if b then Mvcc.conflict s.table (s.reader x) v.rv else Result.ok false
      match cf.match with
      | .ok c => match mvcc_versions.delete_step vis unset c |>.match with
        | .ok .Conflict => .go (s.setPc x .idle)
        | .ok .Mark =>
          let c := (s.chain k).set i { v with «end» := some (.tx x) }
          .go (({ s with chain := Function.update s.chain k c }.modTx x
            fun t => addKey t k).setPc x .idle)
        | .ok .Next => .go (s.setPc x (.delBegin k i))
        | _ => .panic
      | _ => .panic
  | .prepared => runCommit x s.clock (fun _ => false) (coreAt s x .Validate none) s
  | .chk [_] 0 =>
    runCommit x s.clock (fun | .WaitDeps => true | _ => false) (coreAt s x .AwaitValidate (some .Ok)) s
  | .chk (_ :: ks) 0 => .go (s.setPc x (chkFrom s ks))
  | .chk (k :: ks) (i + 1) => match (s.chain k)[i]? with
    | none => .panic
    | some v =>
      match mvcc_versions.check_end (committer s x) (commitMark s x v.end) v.begin.isNone |>.match with
      | .ok .Conflict =>
        runCommit x s.clock (fun _ => false) (coreAt s x .AwaitValidate (some .Conflict))
          (s.note (.conflict x))
      | .ok .Skip => .go (s.setPc x (.chk (k :: ks) i))
      | .ok (.SkipWithDependency a) =>
        .go ({ s with deps := Function.update s.deps x (Function.update (s.deps x) a true) }.setPc
          x (.chk (k :: ks) i))
      | .ok .CheckBegin => .go (s.setPc x (.chkBegin (k :: ks) i))
      | _ => .panic
  | .chkBegin (k :: ks) i => match (s.chain k)[i]? with
    | none => .panic
    | some v =>
      match mvcc_versions.check_begin (committer s x) (commitMark s x v.begin) |>.match with
      | .ok .Conflict =>
        runCommit x s.clock (fun _ => false) (coreAt s x .AwaitValidate (some .Conflict))
          (s.note (.conflict x))
      | .ok .Ok => .go (s.setPc x (.chk (k :: ks) i))
      | _ => .panic
  | .rewrite [] => match (s.tx x).state with
    | .Committed _ =>
      runCommit x s.clock (fun | .Finish => true | _ => false)
        (if (s.tx x).ws = [] then coreAt s x .Notify none else coreAt s x .AwaitRewrite (some .Ok)) s
    | _ => .panic
  | .exclScan [] =>
    match mvcc_exclusive.committed_since_begin (s.tx x).begin s.lastCommitted |>.match with
    | .ok b => .go (s.setPc x (if b then .exclBusy else .idle))
    | _ => .panic
  | .exclBusy => match releaseExcl s x with
    | .go s' => .go (s'.setPc x .idle)
    | _ => .panic
  | .rewrite (k :: ks) => match (s.tx x).state with
    | .Committed e => match rewriteChain x e (s.chain k) with
      | .go c => .go ({ s with chain := Function.update s.chain k c }.setPc x (.rewrite ks))
      | _ => .panic
    | _ => .panic
  | .rbChain [] => .go (s.setPc x .terminate)
  | .rbChain (k :: ks) => match rollbackChain x (s.chain k) with
    | .go c => .go ({ s with chain := Function.update s.chain k c }.setPc x (.rbChain ks))
    | _ => .panic
  | .terminate => .go ((s.modTx x fun t => { t with state := .Terminated }).setPc x .finishing)
  | .finishing => match (s.tx x).state with
    | .Committed _ => runCommit x s.clock (fun _ => false) (coreAt s x .Finish none) s
    | _ => .go (removeTx s x)
  | _ => .block

/-- The lock that an effect of `x` at `p` takes: the read lock of the next key
for the conflict check, the write lock of the current key for the rewrite and
the rollback of its chain. -/
def lockOk (s : Sys) (x : U64) : Pc → Prop
  | .prepared => match (s.tx x).ws with
    | [] => True
    | k :: _ => noWriter s k
  | .chk (_ :: k :: _) 0 => noWriter s k
  | .rewrite (k :: _) | .rbChain (k :: _) => lockFree s k
  | _ => True

/-! ## Steps -/

/-- One step of the transaction `x`. Each `= ok` premise inside a leaf is a call
of an extracted core function. -/
@[rust "core/mvcc/database/mod.rs:6922-6938 release_exclusive_tx" "core/mvcc/database/mod.rs:11653-11667 wait_for_commit_dependencies" "core/mvcc/database/mod.rs:3884-3886 RewriteLiveVersions"
  "core/mvcc/database/mod.rs:3451-3457 check_rowid_for_conflicts" "core/mvcc/database/mod.rs:5918-5977 insert_row_version"
  "core/mvcc/database/mod.rs:8184-8194 blocks_acquire" "core/mvcc/database/mod.rs:7545 drain_dependents"]
inductive Step (ids : List U64) : Sys → Sys → Prop where
  /-- A transaction with an ID of `ids` begins. -/
  | begin (s : Sys) (x next : U64) :
      x ∈ ids → s.pc x = .init → s.clock.val + 1 = next.val → Step ids s (beginTx s x next)
  /-- A `begin_tx` takes a timestamp and stops. -/
  | skip (s : Sys) (next : U64) :
      s.clock.val + 1 = next.val → Step ids s (skipTs s next)
  /-- A statement reads the key `k`: the scan takes the read lock of its
  chain. -/
  | readStart (s : Sys) (x : U64) (k : Nat) :
      s.pc x = .idle → (s.tx x).state = .Active → noWriter s k →
      Step ids s (s.setPc x (.read k (s.chain k).length))
  /-- A statement deletes the key `k`: the scan takes the write lock of its
  chain. An update is a delete and then an insert, with no lock between them. -/
  | delStart (s : Sys) (x : U64) (k : Nat) :
      s.pc x = .idle → (s.tx x).state = .Active → lockFree s k →
      Step ids s (s.setPc x (.delBegin k (s.chain k).length))
  /-- A statement inserts a version of the key `k` under the write lock of its
  chain. Before the insert, `NotExists` (core/vdbe/execute.rs:13604-13632) refuses a
  key that the transaction sees, so a transaction does not insert over a
  version that it inserted and did not delete. -/
  | insert (s s' : Sys) (x : U64) (k : Nat) :
      s.pc x = .idle → (s.tx x).state = .Active → lockFree s k →
      (∀ v ∈ s.chain k, v.begin = some (.tx x) → v.end ≠ none) → insertVer s x k = .go s' →
      Step ids s s'
  | insertPanic (s : Sys) (x : U64) (k : Nat) :
      s.pc x = .idle → (s.tx x).state = .Active → lockFree s k →
      (∀ v ∈ s.chain k, v.begin = some (.tx x) → v.end ≠ none) → insertVer s x k = .panic →
      Step ids s (s.setPc x .panicked)
  /-- Prepare: a new commit core runs. -/
  | prepare (s s' : Sys) (x next : U64) :
      s.pc x = .idle → (s.tx x).state = .Active → s.clock.val + 1 = next.val →
      prepareRun s x next = .go s' → Step ids s s'
  | preparePanic (s : Sys) (x next : U64) :
      s.pc x = .idle → (s.tx x).state = .Active → s.clock.val + 1 = next.val →
      prepareRun s x next = .panic → Step ids s (s.setPc x .panicked)
  /-- The commit core waits for the dependencies. When the wait gives `Yield`,
  there is no step. When it gives `Proceed`, the core stores `Committed` and
  stops at the rewrite of the write set. -/
  | commit (s s' : Sys) (x : U64) :
      s.pc x = .waitDeps →
      runCommit x s.clock (fun | .Notify => true | _ => false) (coreAt s x .WaitDeps none) s = .go s' →
      Step ids s s'
  /-- A rollback of an idle transaction, or of a commit that found a conflict
  or waits. The drain stores `Aborted`. -/
  | rollback (s s' : Sys) (x : U64) :
      (s.pc x = .idle ∨ s.pc x = .waitDeps) →
      (s.tx x).state ≠ .Terminated → (∀ c, (s.tx x).state ≠ .Committed c) →
      releaseIfHolder ((s.modTx x fun t => { t with state := .Aborted }).setPc x
        (.rbChain (s.tx x).ws)) x = .go s' →
      Step ids s s'
  | rollbackPanic (s : Sys) (x : U64) :
      (s.pc x = .idle ∨ s.pc x = .waitDeps) →
      (s.tx x).state ≠ .Terminated → (∀ c, (s.tx x).state ≠ .Committed c) →
      releaseIfHolder ((s.modTx x fun t => { t with state := .Aborted }).setPc x
        (.rbChain (s.tx x).ws)) x = .panic →
      Step ids s (s.setPc x .panicked)
  /-- `acquire_exclusive_tx` of an active idle transaction that does not hold
  `exclusive_tx`: the CAS under the clock lock. -/
  | exclCas (s : Sys) (x next : U64) :
      s.pc x = .idle → (s.tx x).state = .Active →
      mvcc_exclusive.is_holder s.excl x = ok false →
      s.clock.val + 1 = next.val → Step ids s (casExcl ids s x next)
  /-- The scan after the CAS looks at the entry of `y`: `y` is in the map, and
  `blocks_acquire` says that it prepares, or that it committed after the begin
  of `x`, so the acquire gives `Busy`. Otherwise the scan goes on. -/
  | exclScan (s : Sys) (x y : U64) (rest : List U64) (b : Bool) :
      s.pc x = .exclScan rest → y ∈ rest →
      mvcc_exclusive.blocks_acquire x (some (s.tx x).begin) y (s.tx y).state = ok b →
      Step ids s (s.setPc x (if s.live y ∧ b then .exclBusy else .exclScan (rest.erase y)))
  /-- `begin_exclusive_tx` holds `exclusive_tx` and then fails to take the
  pager commit lock: it releases `exclusive_tx` and gives `Busy`. -/
  | exclGiveUp (s s' : Sys) (x : U64) :
      s.pc x = .idle → (s.tx x).state = .Active → releaseExcl s x = .go s' → Step ids s s'
  /-- One effect of a scan, or of the end of a commit or a rollback. -/
  | tick (s s' : Sys) (x : U64) :
      lockOk s x (s.pc x) → tick s x (s.pc x) = .go s' → Step ids s s'
  | tickPanic (s : Sys) (x : U64) :
      lockOk s x (s.pc x) → tick s x (s.pc x) = .panic → Step ids s (s.setPc x .panicked)
  /-- The garbage collection starts. -/
  | gcStart (s : Sys) (next lwm : U64) (passive : Bool) (ks : List Nat) :
      s.gc = .idle → s.clock.val + 1 = next.val → lwmOf s lwm →
      Step ids s (sampleLwm s next lwm passive ks)
  /-- The collection of the chain of `k`, under its write lock. -/
  | gcChain (s : Sys) (lwm l : U64) (passive : Bool) (k : Nat) (ks : List Nat)
      (refs : List U64) (kept gone : List Ver) :
      s.gc = .scan lwm passive (k :: ks) refs → lockFree s k → chainLwm s lwm l →
      gcVersionChain l passive (s.chain k) = .go (kept, gone) →
      Step ids s (gcKey s lwm passive k ks refs kept gone)
  | gcChainPanic (s : Sys) (lwm l : U64) (passive : Bool) (k : Nat) (ks : List Nat)
      (refs : List U64) :
      s.gc = .scan lwm passive (k :: ks) refs → lockFree s k → chainLwm s lwm l →
      gcVersionChain l passive (s.chain k) = .panic → Step ids s { s with gc := .panicked }
  /-- The scan of the keys is done; the prune starts. -/
  | gcScanEnd (s : Sys) (lwm : U64) (passive : Bool) (refs : List U64) :
      s.gc = .scan lwm passive [] refs → Step ids s { s with gc := .prune refs }
  /-- `prune_finalized_tx_states` removes the entry of `t` from the cache. -/
  | gcPrune (s : Sys) (refs : List U64) (t : U64) :
      s.gc = .prune refs → pruneDrops s refs t →
      Step ids s { s with fin := Function.update s.fin t none }
  | gcEnd (s : Sys) (refs : List U64) :
      s.gc = .prune refs → Step ids s { s with gc := .idle }

/-- The states that the system reaches from `Sys.init`. -/
def Reach (ids : List U64) (s : Sys) : Prop := Relation.ReflTransGen (Step ids) Sys.init s

end TursoProtocols.MvccSys
