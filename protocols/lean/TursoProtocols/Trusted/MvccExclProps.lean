import TursoProtocols.Trusted.MvccExclModel

/-! # The properties of the exclusive transaction model

These properties are true only for the model in `MvccExclModel.lean`, which
looks at `exclusive_tx` only. Read its section "Scope" before you use them.
They are not properties of all of MVCC. -/

namespace TursoProtocols.MvccExclProps
open Aeneas Aeneas.Std turso_protocols TursoProtocols.MvccExcl TursoProtocols.Mvcc

/-- An exclusive transaction runs alone among the writers. When `x` holds
`exclusive_tx` and its acquire scan is done, each other transaction with writes
that committed at `ey` committed before `x` began. The scan makes sure that no
such commit is after the begin of `x`. After the scan, no other writer can
commit while `x` holds `exclusive_tx`, because its commit prepare sees the
conflict. This holds over each interleaving of the transactions `txIds`.

`x` can be in a phase after its commit: `exclusive_tx` stays `x` until its
release. During the scan the property is false, because the scan did not yet
look at all the transactions. -/
property exclusive_serial (txIds : List U64) (s : Sys) (x y ey : U64)
  requires
    Reach txIds s
    x ≠ y
    x ≠ mvcc.NO_EXCLUSIVE_TX
    s.shared.exclusive_tx = x
    ∀ next, (s.tx x).phase ≠ .AcquireScan next
    (s.tx y).state = .Committed ey
    (s.tx y).has_writes = true
  ensures
    ey < (s.tx x).begin_ts

/-- The assumptions of `exclusive_serial` are not always false: 2 writes and
commits, and then 1 takes `exclusive_tx` and finishes its scan. -/
property nonvacuous_exclusive
  ensures
    ∃ s, Reach [1#u64, 2#u64] s ∧ s.shared.exclusive_tx = 1#u64 ∧
      (∀ next, (s.tx 1#u64).phase ≠ .AcquireScan next) ∧
      (∃ c, (s.tx 2#u64).state = .Committed c) ∧ (s.tx 2#u64).has_writes = true

end TursoProtocols.MvccExclProps
