import TursoProtocols.Trusted.MvccTxnModel

/-! # The properties of the MVCC commit dependency protocol

`MvccCheck.lean` fails the build unless each `Prop` definition in the namespace
`TursoProtocols.MvccTxnProps` has a proof that uses only `propext`,
`Classical.choice` and `Quot.sound`. `ids` are the IDs of the transactions: no
ID repeats, and there are fewer IDs than the values of a `u64`. -/

open Aeneas Aeneas.Std Result
open turso_protocols TursoProtocols.MvccTxn

namespace TursoProtocols.MvccTxnProps

/-- A dependent of an aborted transaction never proceeds to commit on that
dependency. -/
property dependent_of_aborted_never_proceeds (ids : List U64) (s : Sys) (b a : U64)
  requires
    Reach ids s
    s.regs b a = true
    s.everAborted a = true
  ensures
    s.proceeded b a = false

/-- A wait gives `Proceed` only when each transaction that the waiter depends
on committed. -/
property proceed_only_after_dep_resolved (ids : List U64) (s : Sys) (b a : U64)
  requires
    Reach ids s
    s.proceeded b a = true
  ensures
    ∃ ts, (s.cell a).state = .Committed ts

/-- The counter of a live transaction `b` is the number of transactions that
hold `b` in their set, or took `b` and did not decrement the counter of `b`
yet. So each decrement finds a counter above 0, and the counter does not wrap
below 0. -/
property counter_never_underflows (ids : List U64) (s : Sys) (a b : U64) (c : mvcc_txn.DrainCore)
    (t : List U64) (pos : Nat) (h : Bool) (idx : Usize)
  requires
    ids.Nodup
    ids.length ≤ U64.max
    Reach ids s
  ensures
    s.live b = true → (s.cell b).counter.val = ids.countP (fun a => decide (pending s a b))
    s.pc a = .drain c (.walk t pos h) (.DecrementCounter idx) → t[walk pos idx]? = some b →
      s.live b = true → (s.cell b).counter.val ≠ 0

/-- The cache of finalized states holds only `Committed` states, and the same
state as the transaction. So the visibility core never sees a live state in the
cache (`LiveStateInFinalizedCache`). -/
property finalized_cache_only_committed (ids : List U64) (s : Sys) (x : U64) (st : TxState)
  requires
    Reach ids s
    s.fin x = some st
  ensures
    (s.cell x).state = st
    ∃ ts, st = .Committed ts

/-- No step of a transaction panics: no `Impossible` decision of a core, no
failed core call, no failed `expect` or assertion of the shell. -/
property no_panic (ids : List U64) (s : Sys) (x : U64)
  requires
    ids.Nodup
    ids.length ≤ U64.max
    Reach ids s
  ensures
    s.pc x ≠ .panicked

/-- The assumptions are not always false. With the transactions 1 and 2: a
check of 2 finds a version that the preparing 1 deleted, 2 registers on 1, 1
commits and drains, and the wait of 2 gives `Proceed`. In a second run 1 aborts and the wait of 2 gives `Abort`. -/
property nonvacuous
  ensures
    ∃ s, Reach [1#u64, 2#u64] s ∧ Ev.registered 2#u64 1#u64 ∈ s.log ∧
      s.pc 1#u64 = .finishing ∧ Ev.waited 2#u64 .Proceed ∈ s.log ∧ s.proceeded 2#u64 1#u64 = true
    ∃ s, Reach [1#u64, 2#u64] s ∧ Ev.registered 2#u64 1#u64 ∈ s.log ∧
      s.everAborted 1#u64 = true ∧ Ev.waited 2#u64 .Abort ∈ s.log

end TursoProtocols.MvccTxnProps
