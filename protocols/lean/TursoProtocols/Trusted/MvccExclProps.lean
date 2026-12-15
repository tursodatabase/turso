import TursoProtocols.Trusted.MvccExclModel

/-! # The properties of the exclusive transaction model

These properties are true only for the model in `MvccExclModel.lean`, which
looks at `exclusive_tx` only. Read its section "Scope" before you use them.
They are not properties of all of MVCC. -/

namespace TursoProtocols.MvccExclProps
open Aeneas Aeneas.Std turso_protocols TursoProtocols.MvccExcl TursoProtocols.Mvcc

/-- An exclusive transaction runs alone among the writers. The transaction
`holder` calls `acquire_exclusive_tx` at step `callStep`, and the call returns `Ok`
at step `okStep`. After this, and until `holder` gives up or releases
`exclusive_tx`, each commit with writes of another transaction `writer` at step
`commitStep` has a commit timestamp `writerCommitTs` below the begin timestamp of
`holder`. The commit can be before or after the `Ok`. Thus no other writer
commits after the begin of `holder` while `holder` has exclusive access. This
holds over each run. -/
property exclusive_alone (run : Run) (holder writer writerCommitTs : U64)
    (callStep okStep commitStep : Nat)
  requires
    run.acquireReturns holder callStep okStep .Ok
    run.writeCommit writer commitStep writerCommitTs
    holder ≠ writer
    run.keepsExclusive holder okStep commitStep
  ensures
    writerCommitTs < ((run.state okStep).tx holder).begin_ts

/-- The assumptions of `exclusive_alone` are not always false: 2 writes and
commits, and then 1 calls `acquire_exclusive_tx` and the call returns `Ok`. -/
property nonvacuous_exclusive
  ensures
    ∃ (run : Run) (callStep okStep commitStep : Nat) (writerCommitTs : U64),
      run.acquireReturns 1#u64 callStep okStep .Ok ∧
        run.writeCommit 2#u64 commitStep writerCommitTs

end TursoProtocols.MvccExclProps
