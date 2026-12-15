import TursoProtocols.Trusted.MvccExclModel

/-! # The properties of the exclusive transaction model

These properties are true only for the model in `MvccExclModel.lean`, which
looks at `exclusive_tx` only. Read its section "Scope" before you use them.
They are not properties of all of MVCC. -/

namespace TursoProtocols.MvccExclProps
open Aeneas Aeneas.Std turso_protocols TursoProtocols.MvccExcl TursoProtocols.Mvcc

/-- An exclusive transaction runs alone among the writers. `x` calls
`acquire_exclusive_tx` at step `a` (the event `CallAcquireExclusiveTx`), and this call returns
`Ok` at step `i`: the first reply of `x` after the call. After this, and until `x` gives up
or releases `exclusive_tx`, each commit with writes of another transaction `y`
at step `k` has a commit timestamp `ey` below the begin timestamp of `x`. The
commit can be before or after the `Ok`. Thus no other writer commits after the
begin of `x` while `x` has exclusive access. This holds over each run. -/
property exclusive_alone (run : Run) (x y ey : U64) (a i k : Nat)
  requires
    run.txId a = x
    run.event a = .CallAcquireExclusiveTx
    a ≤ i
    i < run.len
    run.txId i = x
    run.reply i = some .Ok
    ∀ j, a ≤ j → j < i → run.txId j = x → run.reply j = none
    k < run.len
    run.txId k = y
    run.event k = .CommitMarkCommitted
    ((run.state (k + 1)).tx y).state = .Committed ey
    ((run.state (k + 1)).tx y).has_writes = true
    x ≠ y
    ∀ j, i < j → j < k → ¬(run.txId j = x ∧ (run.event j = .GiveUpExclusiveTx ∨ run.event j = .ReleaseExclusiveTx))
  ensures
    ey < ((run.state i).tx x).begin_ts

/-- The assumptions of `exclusive_alone` are not always false: 2 writes and
commits, and then 1 calls `acquire_exclusive_tx` and the call returns `Ok`. -/
property nonvacuous_exclusive
  ensures
    ∃ (run : Run) (a i k : Nat) (ey : U64),
      run.txId a = 1#u64 ∧ run.event a = .CallAcquireExclusiveTx ∧ a ≤ i ∧
      i < run.len ∧ run.txId i = 1#u64 ∧ run.reply i = some .Ok ∧
      (∀ j, a ≤ j → j < i → run.txId j = 1#u64 → run.reply j = none) ∧
      k < run.len ∧ run.txId k = 2#u64 ∧ run.event k = .CommitMarkCommitted ∧
      ((run.state (k + 1)).tx 2#u64).state = .Committed ey ∧
      ((run.state (k + 1)).tx 2#u64).has_writes = true

end TursoProtocols.MvccExclProps
