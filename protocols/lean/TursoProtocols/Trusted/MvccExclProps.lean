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

/-- Only one transaction at a time gets `exclusive_tx`. The transaction
`holder` gets `Ok` from `acquire_exclusive_tx` at step `okStep`. After this,
`holder` does not give up or release `exclusive_tx`. Then a call of
`acquire_exclusive_tx` by another transaction `other` that returns after
`okStep` returns `Busy`. -/
property mutual_exclusion (run : Run) (holder other : U64)
    (callStep okStep otherCallStep otherReplyStep : Nat) (otherResult : mvcc.AcquireResult)
  requires
    run.acquireReturns holder callStep okStep .Ok
    run.acquireReturns other otherCallStep otherReplyStep otherResult
    holder ≠ other
    okStep < otherReplyStep
    run.keepsExclusive holder okStep otherReplyStep
  ensures
    otherResult = .Busy

/-- When the holder releases `exclusive_tx`, the next caller gets it. The
transaction `holder` gets `Ok` from `acquire_exclusive_tx` at step `okStep`,
keeps `exclusive_tx`, and then releases or gives up `exclusive_tx` at step
`releaseStep`. The next call of `acquire_exclusive_tx` after this, by any
transaction `caller` at step `callStep`, does not return `Busy` at that step,
and `exclusive_tx` is `caller` after the step. -/
property release_frees_lock (run : Run) (holder caller : U64)
    (holderCallStep okStep releaseStep callStep : Nat)
  requires
    run.acquireReturns holder holderCallStep okStep .Ok
    okStep < releaseStep
    run.keepsExclusive holder okStep releaseStep
    run.releasesExclusive holder releaseStep
    releaseStep < callStep
    run.noAcquireCallBetween releaseStep callStep
    run.does callStep caller .CallAcquireExclusiveTx
  ensures
    run.reply callStep ≠ some .Busy ∧
      (run.state (callStep + 1)).shared.exclusive_tx = caller

/-- `exclusive_tx` does not stop a commit without writes. The transaction `tx`
takes its commit timestamp for a read-only commit at step `takeStep`. Its next
step `storeStep` stores the result of the commit prepare, with no schema
conflict. Then the state of `tx` is `Preparing` after `storeStep`: the commit
goes on. This is also true when another transaction holds `exclusive_tx`. -/
property read_only_commit_goes_on (run : Run) (tx : U64) (takeStep storeStep : Nat)
  requires
    run.does takeStep tx (.CommitTakeTimestamp true)
    run.nextStepOf tx takeStep storeStep
    run.does storeStep tx (.CommitStoreState false)
  ensures
    ∃ commitTs, ((run.state (storeStep + 1)).tx tx).state = .Preparing commitTs

/-- `exclusive_tx` does not stop the commit of its own holder. The transaction
`holder` gets `Ok` from `acquire_exclusive_tx` at step `okStep`, and keeps
`exclusive_tx` until it takes its commit timestamp for a commit with writes at
step `takeStep`. Its next step `storeStep` stores the result of the commit
prepare, with no schema conflict. Then the state of `holder` is `Preparing`
after `storeStep`: the commit goes on. -/
property holder_commit_goes_on (run : Run) (holder : U64)
    (callStep okStep takeStep storeStep : Nat)
  requires
    run.acquireReturns holder callStep okStep .Ok
    okStep < takeStep
    run.keepsExclusive holder okStep takeStep
    run.does takeStep holder (.CommitTakeTimestamp false)
    run.nextStepOf holder takeStep storeStep
    run.does storeStep holder (.CommitStoreState false)
  ensures
    ∃ commitTs, ((run.state (storeStep + 1)).tx holder).state = .Preparing commitTs

/-- Begin timestamps grow. The transaction `first` begins at step `firstBegin`,
and the transaction `second` begins at a later step `secondBegin`. Then the
begin timestamp of `first` is less than the begin timestamp of `second`. -/
property begin_timestamps_grow (run : Run) (first second : U64)
    (firstBegin secondBegin : Nat)
  requires
    run.does firstBegin first .BeginTx
    run.does secondBegin second .BeginTx
    firstBegin < secondBegin
  ensures
    ((run.state (firstBegin + 1)).tx first).begin_ts <
      ((run.state (secondBegin + 1)).tx second).begin_ts

/-- The assumptions of the 5 properties above are not always false. In one run,
1 and 2 begin. 1 gets `exclusive_tx` at step 5. The acquire of 2 returns `Busy`
at step 6. 2 commits without writes while 1 holds `exclusive_tx`. 1 commits with
writes and releases `exclusive_tx` at step 13. 3 begins, and its acquire at step
15 takes `exclusive_tx`. -/
property nonvacuous_lock_and_commit
  ensures
    ∃ run : Run,
      run.acquireReturns 1#u64 2 5 .Ok ∧
      run.acquireReturns 2#u64 6 6 .Busy ∧ run.keepsExclusive 1#u64 5 6 ∧
      run.does 7 2#u64 (.CommitTakeTimestamp true) ∧ run.nextStepOf 2#u64 7 8 ∧
        run.does 8 2#u64 (.CommitStoreState false) ∧
      run.keepsExclusive 1#u64 5 9 ∧ run.does 9 1#u64 (.CommitTakeTimestamp false) ∧
        run.nextStepOf 1#u64 9 10 ∧ run.does 10 1#u64 (.CommitStoreState false) ∧
      run.keepsExclusive 1#u64 5 13 ∧ run.releasesExclusive 1#u64 13 ∧
        run.noAcquireCallBetween 13 15 ∧ run.does 15 3#u64 .CallAcquireExclusiveTx ∧
      run.does 0 1#u64 .BeginTx ∧ run.does 1 2#u64 .BeginTx

/-- `acquire_exclusive_tx` returns `Busy` only for a reason. The call of `tx`
returns `Busy` at step `busyStep`. Then, in the state before `busyStep`, one of
these is true:
- another transaction `holder` holds `exclusive_tx`;
- another transaction `other` in the map prepares to commit, or committed after
  the begin of `tx`. The commit of `other` can be read-only;
- a transaction `writer` committed with writes at an earlier step, after the
  begin of `tx`. -/
property busy_has_reason (run : Run) (tx : U64) (callStep busyStep : Nat)
  requires
    run.acquireReturns tx callStep busyStep .Busy
  ensures
    (∃ holder, holder ≠ tx ∧ holder ≠ mvcc.NO_EXCLUSIVE_TX ∧
        (run.state busyStep).shared.exclusive_tx = holder) ∨
      (∃ other, other ≠ tx ∧ (run.state busyStep).inMap other ∧
        ((∃ commitTs, ((run.state busyStep).tx other).state = .Preparing commitTs) ∨
          (∃ commitTs, ((run.state busyStep).tx other).state = .Committed commitTs ∧
            ((run.state busyStep).tx tx).begin_ts < commitTs))) ∨
      (∃ writer commitStep commitTs, commitStep < busyStep ∧
        run.writeCommit writer commitStep commitTs ∧
        ((run.state busyStep).tx tx).begin_ts < commitTs)

/-- While a transaction holds `exclusive_tx`, the commit with writes of another
transaction fails. The transaction `holder` gets `Ok` from
`acquire_exclusive_tx` at step `okStep`, and keeps `exclusive_tx` until the
transaction `writer` takes its commit timestamp for a commit with writes at step
`takeStep`. The next step `storeStep` of `writer` stores the result of the commit
prepare. Then the state of `writer` after `storeStep` is `Active`: the commit
fails. -/
property writer_commit_fails_while_held (run : Run) (holder writer : U64)
    (callStep okStep takeStep storeStep : Nat) (schemaConflict : Bool)
  requires
    run.acquireReturns holder callStep okStep .Ok
    holder ≠ writer
    okStep < takeStep
    run.keepsExclusive holder okStep takeStep
    run.does takeStep writer (.CommitTakeTimestamp false)
    run.nextStepOf writer takeStep storeStep
    run.does storeStep writer (.CommitStoreState schemaConflict)
  ensures
    ((run.state (storeStep + 1)).tx writer).state = .Active

/-- The assumptions of `writer_commit_fails_while_held` are not always false. 1
and 2 begin. 1 gets `exclusive_tx` at step 5. 2 takes its commit timestamp for a
commit with writes at step 6, and stores the result at step 7. The assumption of
`busy_has_reason` is in `nonvacuous_lock_and_commit` (step 6). -/
property nonvacuous_writer_fails
  ensures
    ∃ run : Run,
      run.acquireReturns 1#u64 2 5 .Ok ∧ run.keepsExclusive 1#u64 5 6 ∧
      run.does 6 2#u64 (.CommitTakeTimestamp false) ∧ run.nextStepOf 2#u64 6 7 ∧
      run.does 7 2#u64 (.CommitStoreState false)

end TursoProtocols.MvccExclProps
