import TursoProtocols.Proofs.MvccExclLock

/-! # The proofs of the Busy and the failed commit properties

The proofs of `busy_has_reason`, `writer_commit_fails_while_held` and
`nonvacuous_writer_fails` for each run of the model. -/

namespace TursoProtocols.MvccExclBusy
open Aeneas Aeneas.Std Result turso_protocols TursoProtocols.MvccExcl TursoProtocols.Mvcc
open TursoProtocols.MvccExclRefine TursoProtocols.MvccExclLock
open TursoProtocols.MvccExclProofs (commit_conflict_ok noex_val committed_since_begin_ok)

/-- A step agrees with the map. -/
theorem step_agrees {s s' : Sys} {z : U64} {ev : mvcc.Event}
    {r : Option mvcc.AcquireResult} (hs : Step s z ev r s') : scanAgreesWithMap s z ev := by
  cases hs; assumption

/-- Only `CommitPublishTimestamp` changes `last_committed_tx_ts`, and it stores the
commit timestamp of the transaction. -/
theorem last_committed_step {sh sh' : mvcc.Shared} {x : U64} {t t' : mvcc.Tx}
    {ev : mvcc.Event} {r : Option mvcc.AcquireResult}
    (h : mvcc.step sh x t ev = ok (some (sh', t', r))) :
    sh'.last_committed = sh.last_committed ∨
      ∃ commitTs, t.phase = .Publishing commitTs ∧ sh'.last_committed = commitTs := by
  cases ev <;> cases hp : t.phase <;> simp [mvcc.step, hp] at h
  all_goals try (cases hl : sh.clock_lock <;> simp [hl] at h)
  all_goals
    repeat' (first | (split at h) | (rw [bind_eq_ok'] at h; obtain ⟨_, _, h⟩ := h))
  all_goals simp (failIfUnchanged := false) at h
  all_goals obtain ⟨rfl, -⟩ := h
  all_goals simp_all [MvccExclProofs.publish_ok]

/-- Only `CommitMarkCommitted` of a commit with writes moves a transaction to
`Publishing`. -/
theorem to_publishing {sh sh' : mvcc.Shared} {x : U64} {t t' : mvcc.Tx}
    {ev : mvcc.Event} {r : Option mvcc.AcquireResult} {commitTs : U64}
    (h : mvcc.step sh x t ev = ok (some (sh', t', r))) (hp' : t'.phase = .Publishing commitTs) :
    ev = .CommitMarkCommitted ∧ t'.state = .Committed commitTs ∧ t'.has_writes = true := by
  cases ev <;> cases hp : t.phase <;> simp [mvcc.step, hp] at h
  all_goals try (cases hl : sh.clock_lock <;> simp [hl] at h)
  all_goals
    repeat' (first | (split at h) | (rw [bind_eq_ok'] at h; obtain ⟨_, _, h⟩ := h))
  all_goals simp (failIfUnchanged := false) at h
  all_goals obtain ⟨-, rfl, -⟩ := h
  all_goals simp_all

/-- `last_committed_tx_ts` is 0 or the commit timestamp of an earlier commit with
writes, and a transaction in `Publishing` committed with writes at an earlier
step. -/
theorem commit_witness (run : Run) : ∀ k ≤ run.len,
    ((run.state k).shared.last_committed = 0#u64 ∨
      ∃ writer commitStep, commitStep < k ∧
        run.writeCommit writer commitStep (run.state k).shared.last_committed) ∧
    ∀ writer commitTs, ((run.state k).tx writer).phase = .Publishing commitTs →
      ∃ commitStep, commitStep < k ∧ run.writeCommit writer commitStep commitTs
  | 0, _ => by
    rw [run.start]
    refine ⟨Or.inl ?_, fun writer commitTs hp => ?_⟩
    · simp [init, mvcc.INITIAL_SHARED]
    · simp [init, mvcc.INITIAL_TX] at hp
  | k + 1, hk => by
    obtain ⟨ihl, ihp⟩ := commit_witness run k (by omega)
    have hs := run.step k (by omega)
    have hr := step_result hs
    refine ⟨?_, fun writer commitTs hp => ?_⟩
    · rcases last_committed_step hr with he | ⟨commitTs, hp, he⟩
      · rw [he]
        rcases ihl with h | ⟨writer, j, hj, hw⟩
        · exact Or.inl h
        · exact Or.inr ⟨writer, j, by omega, hw⟩
      · obtain ⟨j, hj, hw⟩ := ihp _ commitTs hp
        exact Or.inr ⟨_, j, by omega, he ▸ hw⟩
    · by_cases hz : run.txId k = writer
      · subst hz
        obtain ⟨hev, hst, hws⟩ := to_publishing hr hp
        exact ⟨k, by omega, ⟨by omega, rfl, hev⟩, hst, hws⟩
      · rw [step_other hs hz] at hp
        obtain ⟨j, hj, hw⟩ := ihp writer commitTs hp
        exact ⟨j, by omega, hw⟩

/-- The three steps that return `Busy`. -/
theorem busy_cause {sh sh' : mvcc.Shared} {x : U64} {t t' : mvcc.Tx} {ev : mvcc.Event}
    (h : mvcc.step sh x t ev = ok (some (sh', t', some .Busy))) :
    (ev = .CallAcquireExclusiveTx ∧ t.phase = .Active ∧
        sh.exclusive_tx ≠ mvcc.NO_EXCLUSIVE_TX) ∨
      (∃ other st, ev = .AcquireScanTx other (some st) ∧
        mvcc.blocks_acquire x (some t.begin_ts) other st = ok true) ∨
      (ev = .AcquireCheckLastCommit ∧ t.begin_ts.val < sh.last_committed.val) := by
  cases ev <;> cases hp : t.phase <;> simp [mvcc.step, hp] at h
  all_goals try (cases hl : sh.clock_lock <;> simp [hl] at h)
  all_goals
    repeat' (first | (split at h) | (rw [bind_eq_ok'] at h; obtain ⟨_, _, h⟩ := h))
  all_goals simp (failIfUnchanged := false) at h
  all_goals simp_all [MvccExclProofs.acquire_ok]

/-- `blocks_acquire` gives true only for another transaction that prepares, or
that committed after `b`. -/
theorem blocks_true {x b y : U64} {st : mvcc.TransactionState}
    (h : mvcc.blocks_acquire x (some b) y st = ok true) :
    y ≠ x ∧ ((∃ commitTs, st = .Preparing commitTs) ∨
      (∃ commitTs, st = .Committed commitTs ∧ b < commitTs)) := by
  unfold mvcc.blocks_acquire at h
  by_cases hy : y = x <;> cases st <;> simp_all

theorem busy_has_reason_holds : MvccExclProps.busy_has_reason := by
  intro run tx callStep busyStep hacq
  obtain ⟨-, -, hb, hbx, hrep, -⟩ := hacq
  have hs := run.step busyStep hb
  have hagree := step_agrees hs
  have hr := step_result hs
  rw [hbx, hrep] at hr
  rw [hbx] at hagree
  have hinv := MvccExclProofs.reach_inv (reach_refines (run_reach run busyStep (by omega)))
  rcases busy_cause hr with ⟨hev, hp, hex⟩ | ⟨other, st, hev, hblk⟩ | ⟨hev, hlt⟩
  · refine Or.inl ⟨_, fun heq => ?_, hex, rfl⟩
    have hne0 : tx ≠ mvcc.NO_EXCLUSIVE_TX := heq ▸ hex
    exact (hinv.exclPc tx heq hne0).2 (by simp [MvccExclRefine.abs, absTx, absPc, hp])
  · rw [hev] at hagree
    obtain ⟨hentry, -⟩ := hagree
    unfold Sys.mapEntry at hentry
    split at hentry
    · next hin =>
      simp at hentry
      subst hentry
      obtain ⟨hne, hcase⟩ := blocks_true hblk
      exact Or.inr (Or.inl ⟨other, hne, hin, hcase⟩)
    · simp at hentry
  · obtain ⟨hl, -⟩ := commit_witness run busyStep (by omega)
    rcases hl with h0 | ⟨writer, j, hj, hw⟩
    · rw [h0] at hlt; simp at hlt
    · exact Or.inr (Or.inr ⟨writer, j, _, hj, hw, hlt⟩)

/-- The commit prepare of a transaction with writes fails on a conflict with
`exclusive_tx`. The transaction goes back to `Active` or `Holding`. -/
theorem store_fails {sh sh' : mvcc.Shared} {x : U64} {t t' : mvcc.Tx} {sc : Bool}
    {ts : U64} {r : Option mvcc.AcquireResult}
    (h : mvcc.step sh x t (.CommitStoreState sc) = ok (some (sh', t', r)))
    (hp : t.phase = .Prepared true ts) (hw : t.has_writes = true) :
    t'.phase = .Active ∨ t'.phase = .Holding := by
  simp [mvcc.step, hp, mvcc.prepare_state, hw, mvcc.is_holder] at h
  split_ifs at h <;> simp at h <;> obtain ⟨-, rfl, -⟩ := h <;> simp

theorem writer_commit_fails_while_held_holds :
    MvccExclProps.writer_commit_fails_while_held := by
  intro run holder writer _ okStep takeStep storeStep sc hacq hne hlt hkeep htake hnext hstore
  obtain ⟨ht, htx, hev⟩ := htake
  obtain ⟨hs, hsx, hsev⟩ := hstore
  have hord := hnext.1
  obtain ⟨hex, hx0⟩ := held_through hacq hkeep hlt (by omega)
  have h1 := step_result (run.step takeStep ht)
  rw [htx, hev] at h1
  obtain ⟨c, hc, hph, hw⟩ := take_prepared h1
  have hct : c = true :=
    ((commit_conflict_ok _ _ _).1 hc).2 ⟨by rw [hex]; exact hne, by rw [hex]; exact hx0⟩
  rw [hct] at hph
  have e := unchanged_between (run := run) (tx := writer) (fromStep := takeStep + 1)
    (toStep := storeStep) (by omega) (by omega)
    (fun j h1 h2 => hnext.2 j (by omega) h2)
  have h2 := step_result (run.step storeStep hs)
  rw [hsx, hsev, e] at h2
  have hph' := store_fails h2 hph (by simp [hw])
  have hinv := MvccExclProofs.reach_inv (reach_refines (run_reach run (storeStep + 1) (by omega)))
  have := hinv.early writer (by
    rcases hph' with h | h <;>
      simp [MvccExclRefine.abs, absTx, absPc, h, MvccExclProofs.Pc.early])
  simpa [MvccExclRefine.abs, absTx] using this

/-- 1 and 2 begin. 1 gets `exclusive_tx`. 2 takes its commit timestamp for a
commit with writes and stores the result. -/
theorem nonvacuous_writer_fails_holds : MvccExclProps.nonvacuous_writer_fails := by
  have h0 := Step.step init 1#u64 .BeginTx _ _ none trivial (by step_ok8)
  have h1 := Step.step h0.target 2#u64 .BeginTx _ _ none trivial (by step_ok8)
  have h2 := Step.step h1.target 1#u64 .CallAcquireExclusiveTx _ _ none trivial (by step_ok8)
  have h3 := Step.step h2.target 1#u64 (.AcquireScanTx 1#u64 _) _ _ none
    ⟨rfl, by scan_ok⟩ (by step_ok8)
  have h4 := Step.step h3.target 1#u64 (.AcquireScanTx 2#u64 _) _ _ none
    ⟨rfl, by scan_ok⟩ (by step_ok8)
  have h5 := Step.step h4.target 1#u64 .AcquireCheckLastCommit _ _ (some .Ok)
    (by scan_ok) (by step_ok8)
  have h6 := Step.step h5.target 2#u64 (.CommitTakeTimestamp false) _ _ none
    trivial (by step_ok8)
  have h7 := Step.step h6.target 2#u64 (.CommitStoreState false) _ _ none
    trivial (by step_ok8)
  refine ⟨⟨8,
    fun j => [init, h0.target, h1.target, h2.target, h3.target, h4.target, h5.target,
      h6.target, h7.target].getD j init,
    fun j => [1#u64, 2#u64, 1#u64, 1#u64, 1#u64, 1#u64, 2#u64, 2#u64].getD j 0#u64,
    fun j => ([.BeginTx, .BeginTx, .CallAcquireExclusiveTx,
      .AcquireScanTx 1#u64 (some .Active), .AcquireScanTx 2#u64 (some .Active),
      .AcquireCheckLastCommit, .CommitTakeTimestamp false,
      .CommitStoreState false] : List mvcc.Event).getD j .BeginTx,
    fun j => if j = 5 then some .Ok else none, rfl,
    fun k hk => match k, hk with
      | 0, _ => h0 | 1, _ => h1 | 2, _ => h2 | 3, _ => h3 | 4, _ => h4 | 5, _ => h5
      | 6, _ => h6 | 7, _ => h7
      | n + 8, h => absurd h (by omega)⟩, ?_⟩
  exact ⟨⟨⟨by simp, rfl, rfl⟩, by simp, by simp, rfl, rfl, fun j _ hj _ => by
      simp [show j ≠ 5 by omega]⟩,
    fun j h1 h2 => by omega, ⟨by simp, rfl, rfl⟩, ⟨by omega, fun j h1 h2 => by omega⟩,
    ⟨by simp, rfl, rfl⟩⟩

end TursoProtocols.MvccExclBusy
