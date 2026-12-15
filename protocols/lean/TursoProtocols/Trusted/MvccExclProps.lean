import TursoProtocols.Trusted.MvccExclModel

/-! # The properties of the exclusive transaction model

These properties are true only for the model in `MvccExclModel.lean`, which
looks at `exclusive_tx` only. Read its section "Scope" before you use them.
They are not properties of all of MVCC. -/

namespace TursoProtocols.MvccExclProps
open Aeneas Aeneas.Std turso_protocols TursoProtocols.MvccExcl TursoProtocols.Mvcc

/-- When `acquire_exclusive_tx` of `x` returns `Ok`, each other transaction with
writes that committed at `ey` committed before `x` began. When such a commit is
at the begin of `x` or later, the call returns `Busy`. This holds over each
interleaving of the transactions `txIds`. -/
property acquire_ok (txIds : List U64) (s s' : Sys) (x y ey : U64)
  requires
    Reach txIds s
    Step txIds s s'
    acquireOk s s' x
    x ≠ y
    (s'.tx y).state = .Committed ey
    (s'.tx y).has_writes = true
  ensures
    ey < (s'.tx x).begin_ts

/-- An exclusive transaction runs alone among the writers. While `x` holds
`exclusive_tx`, each other transaction with writes that committed at `ey`
committed before `x` began. Thus no other writer commits from the `Ok` of
`acquire_exclusive_tx` until `x` releases `exclusive_tx`: such a commit is after
the begin of `x`. `x` can be in a phase after its commit, because `x` releases
`exclusive_tx` after it. This holds over each interleaving of the transactions
`txIds`. -/
property exclusive_alone (txIds : List U64) (s : Sys) (x y ey : U64)
  requires
    Reach txIds s
    holdsExclusive s x
    x ≠ y
    (s.tx y).state = .Committed ey
    (s.tx y).has_writes = true
  ensures
    ey < (s.tx x).begin_ts

/-- The assumptions of `acquire_ok` and `exclusive_alone` are not always false:
2 writes and commits, and then `acquire_exclusive_tx` of 1 returns `Ok`. -/
property nonvacuous_exclusive
  ensures
    ∃ s s', Reach [1#u64, 2#u64] s ∧ Step [1#u64, 2#u64] s s' ∧ acquireOk s s' 1#u64 ∧
      holdsExclusive s' 1#u64 ∧
      (∃ c, (s'.tx 2#u64).state = .Committed c) ∧ (s'.tx 2#u64).has_writes = true

end TursoProtocols.MvccExclProps
