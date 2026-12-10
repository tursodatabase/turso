import TursoProtocols.Trusted.Model
import Std.Data.HashMap

/-! # Bounded search (BFS) over `succs`

Checks `durableOk` (a crash at the state), `readersOk` and the absence of core
panics at every reachable state, and `viewsOk` at every new step. Prints the first counterexample trace. -/

open TursoProtocols.System

namespace TursoProtocols.System

/-- The durability property at a state, for a crash at that state: the
recovered database is the result of some subsequence of the transactions that
wrote a commit frame, in write order, that contains every acked one. Only the
search uses it; the proved claim is `Props.DurableReach`. -/
def durableOk (txs : List Tx) (pages : Nat) (s : Sys) : Bool :=
  let rec subs : List Nat → List (List Nat)
    | [] => [[]]
    | x :: xs => let r := subs xs; r.map (x :: ·) ++ r
  let rec_ := recover s
  (subs s.written).any fun S =>
    s.acked.all (S.contains ·) &&
    applyTxs (List.replicate pages 0) (S.filterMap fun i => txs.find? (·.id == i)) == rec_

structure Config where
  title : String
  opts : Opts
  scripts : List (List Tx)
  pages : Nat
  errs : Nat
  ckpts : Nat
  reads : List Nat := []

def phaseStr (k : Conn) : String :=
  match k.job with
  | .idle => "idle"
  | .core tx sp c w => s!"tx{tx.id}{if sp then "/spill" else ""}:{reprStr c.phase}{if w then " (fsync in flight)" else ""}"
  | .wck c w _ => s!"wck {reprStr c.cfg.mode}:{reprStr c.phase}{if w then " (fsync in flight)" else ""}"
  | .pck c _ => s!"pck {reprStr c.cfg.mode}:{reprStr c.phase}"

def showWal (w : List Frame) : String :=
  String.intercalate " " (w.map fun f =>
    s!"[p{f.page}={f.val}{if f.commit then "C" else ""} {reprStr f.st}]")

def showSys (s : Sys) : String :=
  s!"  conns: {(s.conns.map phaseStr)}\n  wal: {showWal s.wal}\n  db durable: {s.dbDur} maxFrame={s.maxFrame.bv.toNat} nbackfill={s.nbackfill} syncFailed={s.syncFailed} errPending={s.errPending} ops={reprStr s.ops}\n  written={s.written} acked={s.acked} recovered={recover s}\n  marks={s.marks.map (·.val)} slotW={s.slotW} slotR={s.slotR} ckptLock={s.ckptLock} readers={reprStr (s.rdrs.map (·.st))}"

/-- The reader-safety rule of SQLite: a reader on slot `k ≥ 1` with mark `m` reads
WAL frames up to `m` and the DB file for other pages, so its mark stays in the
slot, a checkpoint that holds the guard backfills no frame after `m`, and the
WAL is not reset under it. A reader on slot 0 reads only the DB file, so no
checkpoint holds the guard (which takes slot 0 exclusively). -/
def readersOk (s : Sys) : Bool :=
  s.rdrs.all fun d => match d.st with
  | .idle => true
  | .loaded _ _ _ => true
  | .active 0 _ _ => !s.ckptLock
  | .active k m snap =>
    (s.marks.getD k turso_protocols.wal_read.READMARK_NOT_USED).val == m && s.nbackfill ≤ m && m ≤ snap &&
    snap ≤ s.maxFrame.val &&
    s.conns.all fun c => match c.job with
      | .wck w _ _ =>
        !w.guard_held || w.phase matches .Start || w.max_frame.val ≤ m
      | .pck p _ => !(p.wal.restart_held && m > 0)
      | _ => true

/-- The data that a reader with snapshot `sn` sees: the database file (durable
pages under the page cache) with the WAL frames `1..sn` applied. Same as `view`
(Trusted/Model.lean). -/
def viewOf (s : Sys) (sn : Nat) : List Nat :=
  (s.wal.take sn).foldl (fun d f => d.set f.page f.val)
    (List.zipWith (fun d v => v.getD d) s.dbDur s.dbVol)

/-- The rules of `view_stable` and `view0_stable` (Proofs/System/EndToEnd/View.lean)
for one step `s → s'`: a reader that keeps its slot, mark and snapshot sees the
same data before and after the step. A reader on slot `k ≥ 1` sees the database
file with the WAL frames `1..snapshot`. A reader on slot 0 reads only the
database file (`ReadSlot::DbFile`, protocols/src/wal_read.rs:74). -/
def viewsOk (s s' : Sys) : Bool :=
  (List.range s.rdrs.length).all fun r =>
    match (s.rdr r).st, (s'.rdr r).st with
    | .active k m sn, .active k' m' sn' =>
      let n := if k == 0 then 0 else sn
      k != k' || m != m' || sn != sn' || viewOf s n == viewOf s' n
    | _, _ => true

def bad (c : Config) (l : Label) (s : Sys) : Bool :=
  (l matches .panic _) || (l matches .rpanic _) || !durableOk (c.scripts.flatten) c.pages s ||
  !readersOk s

/-- BFS. Returns (states, counterexample trace). -/
def bfs (c : Config) (limit : Nat := 5000000) : Nat × Option (List (Label × Sys)) := Id.run do
  let s0 := init c.scripts c.pages c.errs c.ckpts c.reads
  let mut parent : Std.HashMap Sys (Option (Sys × Label)) := {}
  parent := parent.insert s0 none
  let mut frontier : Array Sys := #[s0]
  let mut found : Option Sys := none
  let mut lastEdge : Option (Sys × Label) := none
  while !frontier.isEmpty && found.isNone && parent.size < limit do
    let mut next : Array Sys := #[]
    for s in frontier do
      if found.isSome then break
      for (l, s') in succs c.opts s do
        if !parent.contains s' then
          parent := parent.insert s' (some (s, l))
          if bad c l s' || !viewsOk s s' then
            found := some s'
            break
          next := next.push s'
        else if !viewsOk s s' then
          -- An edge to a seen state: the trace ends at `s` and appends this step.
          found := some s'
          lastEdge := some (s, l)
          break
    frontier := next
  match found with
  | none => return (parent.size, none)
  | some s =>
    let mut tr : List (Label × Sys) := []
    let mut cur := s
    if let some (p, l) := lastEdge then
      tr := [(l, s)]; cur := p
    for _ in [0:10000] do
      match parent.getD cur none with
      | none => break
      | some (p, l) => tr := (l, cur) :: tr; cur := p
    return (parent.size, some tr)

def labelStr : Label → String
  | .begin i => s!"conn{i}: begin write tx"
  | .core i e => s!"conn{i}: step_once {e}"
  | .ckptStart i m => s!"conn{i}: start checkpoint {reprStr m}"
  | .kfail j => s!"kernel: writeback of in-flight WAL fsync #{j} fails, volatile WAL frames dropped"
  | .kcheck j => s!"kernel: fsync #{j} checks the errseq and returns"
  | .deliver j => s!"shell: completion of WAL fsync #{j} delivered (callback)"
  | .wck i e => s!"conn{i}: WalCkptCore.step_once {e}"
  | .pck i e => s!"conn{i}: PagerCkptCore.step_once {e}"
  | .ckDb i ok => s!"conn{i}: checkpoint DB fsync {if ok then "Ok" else "Err"}"
  | .panic i => s!"conn{i}: CORE PANIC"
  | .rload r => s!"reader{r}: load snapshot"
  | .rbegin r => s!"reader{r}: claim_read_slot"
  | .rend r => s!"reader{r}: end read tx"
  | .rpanic r => s!"reader{r}: READ CORE PANIC"

def runOne (c : Config) : IO Bool := do
  let (n, r) := bfs c
  match r with
  | none =>
    IO.println s!"{c.title}: no counterexample, {n} states"
    return true
  | some tr =>
    IO.println s!"{c.title}: COUNTEREXAMPLE after {n} states, {tr.length} steps"
    for (l, s) in tr do
      IO.println (labelStr l)
      IO.println (showSys s)
    return false

/-- conn0: tx1 spills page 0, commits page 1; tx3 commits page 0.
conn1: tx2 commits page 0. -/
def scripts3 : List (List Tx) :=
  [[⟨1, [0], [1], false, []⟩, ⟨3, [], [0], false, []⟩], [⟨2, [], [0], false, []⟩]]

def scripts2 : List (List Tx) := [[⟨1, [], [0], false, []⟩], [⟨2, [], [1], false, []⟩]]

def configs : List Config :=
  [ { title := "turso, no errors", opts := {}, scripts := scripts3, pages := 2, errs := 0, ckpts := 1 },
    { title := "turso, 1 error", opts := {}, scripts := scripts2, pages := 2, errs := 1, ckpts := 1 },
    { title := "turso, 1 error, atomic check", opts := { splitCheck := false }, scripts := scripts2, pages := 2, errs := 1, ckpts := 1 },
    { title := "fix gate, 1 error", opts := { serialSync := true }, scripts := scripts2, pages := 2, errs := 1, ckpts := 1 },
    { title := "fix gate, 1 error, 3 tx", opts := { serialSync := true }, scripts := scripts3, pages := 2, errs := 1, ckpts := 1 },
    { title := "fix gate, 2 errors, 3 tx, 2 ckpt", opts := { serialSync := true }, scripts := scripts3, pages := 2, errs := 2, ckpts := 2 },
    { title := "mutation restartEarly, gate", opts := { serialSync := true, restartEarly := true }, scripts := scripts2, pages := 2, errs := 0, ckpts := 1 },
    { title := "mutation ckptMarks=false, gate", opts := { serialSync := true, ckptMarks := false }, scripts := scripts2, pages := 2, errs := 1, ckpts := 1 },
    { title := "mutation ckptMarks=false, gate, 3 tx", opts := { serialSync := true, ckptMarks := false }, scripts := scripts3, pages := 2, errs := 1, ckpts := 1 },
    { title := "fix gate, 1 reader, 2 ckpt", opts := { serialSync := true }, scripts := scripts2, pages := 2, errs := 0, ckpts := 2, reads := [2] },
    { title := "fix gate, 2 readers, 1 error", opts := { serialSync := true }, scripts := scripts2, pages := 2, errs := 1, ckpts := 1, reads := [1, 1] } ]

end TursoProtocols.System

def main (args : List String) : IO UInt32 := do
  let sel := args.headD ""
  let mut ok := true
  for c in configs do
    if sel == "" || (c.title.splitOn sel).length > 1 then
      ok := (← runOne c) && ok
  return if ok then 0 else 1
