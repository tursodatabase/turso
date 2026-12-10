import TursoProtocols.Trusted.MvccSysModel

/-! # The hand-written commit order of the MVCC version store

This file is not trusted. It keeps the commit order of `MvccSysModel.lean` as it
was before the model took it from the extracted core of
`protocols/src/mvcc_commit.rs`. The proofs use these definitions.
`SysSpecEq.lean` proves that `Step` and `Reach` here are equal to the
trusted `Step` and `Reach`. -/

open Aeneas Aeneas.Std Result
open turso_protocols TursoProtocols.MvccSys

namespace TursoProtocols.Proofs.MvccSys

/-- Prepare: under the clock lock, the transaction takes the clock as its end
timestamp and stores `Preparing`. The assertion panics when the end timestamp is
not above the begin timestamp. When another transaction holds `exclusive_tx`, a
transaction with writes does not store `Preparing`; the prepare gives
`WriteWriteConflict` and the transaction stays idle. -/
def prepareTx (s : Sys) (x : U64) (next : U64) : Out Sys :=
  if s.clock ≤ (s.tx x).begin then .panic
  else match mvcc_exclusive.commit_conflict s.excl x |>.match with
  | .ok c =>
    if c ∧ (s.tx x).ws ≠ [] then .go ({ s with clock := next }.setPc x .idle)
    else .go ({ (s.modTx x fun t => { t with end_ts := some s.clock, state := .Preparing s.clock })
      with clock := next, exclPrep := Function.update s.exclPrep x (decide (s.excl = x)) }.setPc x
      (if (s.tx x).ws = [] then .waitDeps else .prepared))
  | _ => .panic

/-- One effect of the transaction `x` at a scan or at the end of a commit or a
rollback. It gives the next system, waits for the lock, or panics. -/
def tick (s : Sys) (x : U64) : Pc → Out Sys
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
  | .prepared => .go (s.setPc x (chkFrom s (s.tx x).ws))
  | .chk (_ :: ks) 0 => .go (s.setPc x (chkFrom s ks))
  | .chk (k :: ks) (i + 1) => match (s.chain k)[i]? with
    | none => .panic
    | some v =>
      match mvcc_versions.check_end (committer s x) (commitMark s x v.end) v.begin.isNone |>.match with
      | .ok .Conflict => .go ((s.note (.conflict x)).setPc x .idle)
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
      | .ok .Conflict => .go ((s.note (.conflict x)).setPc x .idle)
      | .ok .Ok => .go (s.setPc x (.chk (k :: ks) i))
      | _ => .panic
  | .rewrite [] => match (s.tx x).state with
    | .Committed e => match releaseIfHolder (publishTx s x e) x with
      | .go s' => .go (s'.setPc x .finishing)
      | _ => .panic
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
  | .finishing => .go (removeTx s x)
  | _ => .block

/-- One step of the transaction `x`. Each `= ok` premise inside a leaf is a call
of an extracted core function. -/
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
  chain. Before the insert, `NotExists` (core/vdbe/execute.rs:13705) refuses a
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
  /-- Prepare. -/
  | prepare (s s' : Sys) (x next : U64) :
      s.pc x = .idle → (s.tx x).state = .Active → s.clock.val + 1 = next.val →
      prepareTx s x next = .go s' → Step ids s s'
  | preparePanic (s : Sys) (x next : U64) :
      s.pc x = .idle → (s.tx x).state = .Active → s.clock.val + 1 = next.val →
      prepareTx s x next = .panic → Step ids s (s.setPc x .panicked)
  /-- The wait gives `Proceed`: each dependency committed. The commit stores
  `Committed`. It then rewrites the chain of each key of its write set. -/
  | commit (s : Sys) (x e : U64) :
      s.pc x = .waitDeps → (s.tx x).state = .Preparing e →
      (∀ a, s.deps x a = true → ∃ c, (s.tx a).state = .Committed c) →
      Step ids s ((s.modTx x fun t => { t with state := .Committed e }).setPc x
        (.rewrite (s.tx x).ws))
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

end TursoProtocols.Proofs.MvccSys
