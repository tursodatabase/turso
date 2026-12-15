import TursoProtocols.Trusted.MvccExclModel

/-! # The properties of the exclusive transaction model -/

namespace TursoProtocols.MvccExclProps
open Aeneas Aeneas.Std turso_protocols TursoProtocols.MvccExcl

/-- An exclusive transaction runs alone among the writers. When `x` held
`exclusive_tx` at its commit prepare and committed at `ex`, each other
transaction with writes that committed at `ey` committed before `x` began or
after `x` committed. This holds over each interleaving of the transactions
`ids`, with the CAS under the clock lock. -/
property exclusive_serial (ids : List U64) (s : Sys) (x y ex ey : U64)
  requires
    Reach ids true s
    x ≠ y
    s.exclPrep x = true
    (s.tx x).state = .Committed ex
    (s.tx y).state = .Committed ey
    (s.tx y).has_writes = true
  ensures
    ey < (s.tx x).begin_ts ∨ ex < ey

/-- The assumptions of `exclusive_serial` are not always false: 1 takes
`exclusive_tx` and commits, and then 2 writes and commits. -/
property nonvacuous_exclusive
  ensures
    ∃ s, Reach [1#u64, 2#u64] true s ∧ s.exclPrep 1#u64 = true ∧
      (∃ c, (s.tx 1#u64).state = .Committed c) ∧
      (∃ c, (s.tx 2#u64).state = .Committed c) ∧ (s.tx 2#u64).has_writes = true

/-- Without the clock lock around the CAS, `exclusive_serial` is false: 2
checks `exclusive_tx` in its commit prepare, then 1 does the CAS, the scan and
the check, and then 2 stores `Preparing` and commits between the begin and the
commit of 1. -/
property cas_outside_lock_breaks_serial
  ensures
    ∃ s ex ey, Reach [1#u64, 2#u64] false s ∧ s.exclPrep 1#u64 = true ∧
      (s.tx 1#u64).state = .Committed ex ∧ (s.tx 2#u64).state = .Committed ey ∧
      (s.tx 2#u64).has_writes = true ∧ ¬ (ey < (s.tx 1#u64).begin_ts ∨ ex < ey)

end TursoProtocols.MvccExclProps
