import TursoProtocols.Trusted.MvccExclModel

/-! # The properties of the exclusive transaction model

These properties are true only for the model in `MvccExclModel.lean`, which
looks at `exclusive_tx` only. Read its section "Scope" before you use them.
They are not properties of all of MVCC. -/

namespace TursoProtocols.MvccExclProps
open Aeneas Aeneas.Std turso_protocols TursoProtocols.MvccExcl TursoProtocols.Mvcc

/-- An exclusive transaction runs alone among the writers. When `x` committed at
`ex` and still holds `exclusive_tx`, each other transaction with writes that
committed at `ey` committed before `x` began. No other writer can commit while
`x` holds `exclusive_tx`, because its commit prepare sees the conflict. This
holds over each interleaving of the transactions `txIds`.

`x` can check `exclusive_tx` at its commit prepare only from `Active` or
`Holding`, and only the acquire of `x` sets `exclusive_tx` to `x`. Thus when
`x` committed and holds `exclusive_tx`, it held `exclusive_tx` at its commit
prepare. -/
property exclusive_serial (txIds : List U64) (s : Sys) (x y ex ey : U64)
  requires
    Reach txIds s
    x ≠ y
    s.shared.exclusive_tx = x
    (s.tx x).state = .Committed ex
    (s.tx y).state = .Committed ey
    (s.tx y).has_writes = true
  ensures
    ey < (s.tx x).begin_ts

/-- The assumptions of `exclusive_serial` are not always false: 2 writes and
commits, and then 1 takes `exclusive_tx` and commits. -/
property nonvacuous_exclusive
  ensures
    ∃ s, Reach [1#u64, 2#u64] s ∧ s.shared.exclusive_tx = 1#u64 ∧
      (∃ c, (s.tx 1#u64).state = .Committed c) ∧
      (∃ c, (s.tx 2#u64).state = .Committed c) ∧ (s.tx 2#u64).has_writes = true

end TursoProtocols.MvccExclProps
