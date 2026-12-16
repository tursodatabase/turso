import TursoProtocols.Proofs.MvccExclRefine

/-! # The proofs of the lock, commit and begin timestamp properties

The proofs of `mutual_exclusion`, `release_frees_lock`,
`read_only_commit_goes_on`, `holder_commit_goes_on`, `begin_timestamps_grow`
and `nonvacuous_lock_and_commit` for each run of the model. -/

namespace TursoProtocols.MvccExclLock
open Aeneas Aeneas.Std Result turso_protocols TursoProtocols.MvccExcl TursoProtocols.Mvcc
open TursoProtocols.MvccExclRefine
open TursoProtocols.MvccExclProofs (commit_conflict_ok noex_val)

/-- A step gives the shared state and the transaction that `step` returns. -/
theorem step_result {s s' : Sys} {z : U64} {ev : mvcc.Event}
    {r : Option mvcc.AcquireResult} (hs : Step s z ev r s') :
    mvcc.step s.shared z (s.tx z) ev = ok (some (s'.shared, s'.tx z, r)) := by
  cases hs with
  | step sh t _ _ h => simpa [Sys.after] using h

theorem released_noex (x : U64) :
    mvcc.released mvcc.NO_EXCLUSIVE_TX x = ok mvcc.NO_EXCLUSIVE_TX := by
  unfold mvcc.released mvcc.release; split <;> simp

theorem released_self (x : U64) : mvcc.released x x = ok mvcc.NO_EXCLUSIVE_TX := by
  simp [mvcc.released, mvcc.release]

/-- Only the end of the scan returns `Ok`. -/
theorem reply_ok_scan {sh sh' : mvcc.Shared} {x : U64} {t t' : mvcc.Tx} {ev : mvcc.Event}
    (h : mvcc.step sh x t ev = ok (some (sh', t', some .Ok))) :
    ∃ next, t.phase = .AcquireScan next := by
  cases ev <;> cases hp : t.phase <;> simp [mvcc.step, hp] at h
  all_goals try exact ⟨_, rfl⟩
  all_goals try (cases hl : sh.clock_lock <;> simp [hl] at h)
  all_goals
    repeat' (first | (split at h) | (rw [bind_eq_ok'] at h; obtain ⟨_, _, h⟩ := h))
  all_goals simp at h

/-- The release and the give up of the holder free `exclusive_tx`. -/
theorem release_frees {sh sh' : mvcc.Shared} {x : U64} {t t' : mvcc.Tx} {ev : mvcc.Event}
    {r : Option mvcc.AcquireResult} (h : mvcc.step sh x t ev = ok (some (sh', t', r)))
    (hev : ev = .ReleaseExclusiveTx ∨ ev = .GiveUpExclusiveTx) (hx : sh.exclusive_tx = x) :
    sh'.exclusive_tx = mvcc.NO_EXCLUSIVE_TX := by
  rcases hev with rfl | rfl <;> cases hp : t.phase <;>
    simp [mvcc.step, hp, hx, released_self] at h <;>
    obtain ⟨rfl, -⟩ := h <;> rfl

/-- Only a call of `acquire_exclusive_tx` takes a free `exclusive_tx`. -/
theorem free_stays_free {sh sh' : mvcc.Shared} {x : U64} {t t' : mvcc.Tx} {ev : mvcc.Event}
    {r : Option mvcc.AcquireResult} (h : mvcc.step sh x t ev = ok (some (sh', t', r)))
    (hev : ev ≠ .CallAcquireExclusiveTx) (he : sh.exclusive_tx = mvcc.NO_EXCLUSIVE_TX) :
    sh'.exclusive_tx = mvcc.NO_EXCLUSIVE_TX := by
  cases ev
  case CallAcquireExclusiveTx => exact absurd rfl hev
  all_goals cases hp : t.phase <;> simp [mvcc.step, hp, he, released_noex] at h
  all_goals try (cases hl : sh.clock_lock <;> simp [hl] at h)
  all_goals
    repeat' (first | (split at h) | (rw [bind_eq_ok'] at h; obtain ⟨_, _, h⟩ := h))
  all_goals (try simp at h)
  all_goals obtain ⟨rfl, -⟩ := h
  all_goals simp_all

/-- A call of `acquire_exclusive_tx` when `exclusive_tx` is free takes it. -/
theorem acquire_free {sh sh' : mvcc.Shared} {x : U64} {t t' : mvcc.Tx}
    {r : Option mvcc.AcquireResult}
    (h : mvcc.step sh x t .CallAcquireExclusiveTx = ok (some (sh', t', r)))
    (he : sh.exclusive_tx = mvcc.NO_EXCLUSIVE_TX) :
    r = none ∧ sh'.exclusive_tx = x := by
  cases hp : t.phase <;> simp [mvcc.step, hp] at h
  cases hl : sh.clock_lock <;> simp [hl] at h
  obtain ⟨i, _, h⟩ := add_one_bind h
  simp [mvcc.acquire, he] at h
  obtain ⟨rfl, -, rfl⟩ := h
  simp

/-- The step that takes the commit timestamp. -/
theorem take_prepared {sh sh' : mvcc.Shared} {x : U64} {t t' : mvcc.Tx} {ro : Bool}
    {r : Option mvcc.AcquireResult}
    (h : mvcc.step sh x t (.CommitTakeTimestamp ro) = ok (some (sh', t', r))) :
    ∃ c, mvcc.commit_conflict sh.exclusive_tx x = ok c ∧
      t'.phase = .Prepared c sh.clock ∧ t'.has_writes = !ro := by
  obtain ⟨c, hc⟩ : ∃ c, mvcc.commit_conflict sh.exclusive_tx x = ok c := by
    unfold mvcc.commit_conflict; split <;> simp
  refine ⟨c, hc, ?_⟩
  cases hp : t.phase <;> simp [mvcc.step, hp] at h
  all_goals
    cases hl : sh.clock_lock <;> simp [hl, hc] at h
    obtain ⟨i, _, h⟩ := add_one_bind h
    simp at h
    obtain ⟨rfl, rfl, rfl⟩ := h
    simp

/-- The step that stores the result of the commit prepare stores `Preparing`
when `prepare_state` accepts the commit. -/
theorem store_preparing {sh sh' : mvcc.Shared} {x : U64} {t t' : mvcc.Tx}
    {c sc : Bool} {ts : U64} {r : Option mvcc.AcquireResult}
    (h : mvcc.step sh x t (.CommitStoreState sc) = ok (some (sh', t', r)))
    (hp : t.phase = .Prepared c ts) (hacc : ((!(c || sc)) || !t.has_writes) = true) :
    t'.state = .Preparing ts := by
  simp [mvcc.step, hp] at h
  cases c <;> cases sc <;> cases hw : t.has_writes <;>
    simp [hw] at hacc <;>
    simp [mvcc.prepare_state, hw] at h <;>
    obtain ⟨-, rfl, -⟩ := h <;> rfl

/-- `BeginTx` stores the clock as the begin timestamp and moves the clock. -/
theorem begin_clock {sh sh' : mvcc.Shared} {x : U64} {t t' : mvcc.Tx}
    {r : Option mvcc.AcquireResult}
    (h : mvcc.step sh x t .BeginTx = ok (some (sh', t', r))) :
    t'.begin_ts = sh.clock ∧ sh.clock.val + 1 = sh'.clock.val := by
  cases hp : t.phase <;> simp [mvcc.step, hp] at h
  cases hl : sh.clock_lock <;> simp [hl] at h
  split_ifs at h <;> try (simp at h; done)
  obtain ⟨i, hi, h⟩ := add_one_bind h
  simp at h
  obtain ⟨rfl, rfl, rfl⟩ := h
  exact ⟨rfl, hi⟩

/-- No step moves the clock back. -/
theorem spec_clock_mono {s s' : MvccExclSpec.Sys} (hs : MvccExclSpec.Step s s') :
    s.clock.val ≤ s'.clock.val := by
  cases hs <;> (try split) <;> simp [MvccExclSpec.Sys.set] <;> omega

/-- The holder keeps `exclusive_tx` from its `Ok` until it gives up or releases
`exclusive_tx`. -/
theorem held_through {run : Run} {holder : U64} {callStep okStep toStep : Nat}
    (hacq : run.acquireReturns holder callStep okStep .Ok)
    (hkeep : run.keepsExclusive holder okStep toStep) (hlt : okStep < toStep)
    (hle : toStep ≤ run.len) :
    (run.state toStep).shared.exclusive_tx = holder ∧ holder ≠ mvcc.NO_EXCLUSIVE_TX := by
  obtain ⟨_, _, hi, hxi, hok, _⟩ := hacq
  have hreach : ∀ j ≤ run.len, MvccExclSpec.Reach (MvccExclRefine.abs (run.state j)) :=
    fun j hj => reach_refines (run_reach run j hj)
  have hstep : ∀ j < run.len,
      MvccExclSpec.Step (MvccExclRefine.abs (run.state j))
        (MvccExclRefine.abs (run.state (j + 1))) :=
    fun j hj => step_refines (run.step j hj)
  obtain ⟨sh, hsx⟩ := step_self (run.step okStep hi)
  rw [hxi, hok] at hsx
  have hh : ((MvccExclRefine.abs (run.state (okStep + 1))).tx holder).pc = .holding := by
    simp [MvccExclRefine.abs, absTx, absPc, reply_ok hsx]
  obtain ⟨hex, hx0, -⟩ := MvccExclProofs.spec_holding (hreach (okStep + 1) (by omega)) hh
  have hheld := interval_ind (P := fun j => (MvccExclRefine.abs (run.state j)).excl = holder ∧
      MvccExclProofs.Pc.held ((MvccExclRefine.abs (run.state j)).tx holder).pc = true)
    (a := okStep + 1) (b := toStep) (by omega) ⟨hex, by simp [hh, MvccExclProofs.Pc.held]⟩
    (fun j hj1 hj2 ⟨hexj, hhj⟩ => by
      rcases MvccExclProofs.held_step (hstep j (by omega)) hexj hx0 hhj with
        h | ⟨h1, h2⟩ | ⟨h1, h2⟩
      · exact ⟨h.1, h.2.1⟩
      all_goals
        exfalso
        by_cases hz : run.txId j = holder
        · obtain ⟨sh', hs'⟩ := step_self (run.step j (by omega))
          rw [hz] at hs'
          have hk := hkeep j (by omega) hj2
          cases hp : ((run.state j).tx holder).phase <;>
            simp [MvccExclRefine.abs, absTx, absPc, hp] at h1
          cases hp' : ((run.state (j + 1)).tx holder).phase <;>
            simp [MvccExclRefine.abs, absTx, absPc, hp'] at h2
          first
            | exact hk.1 ⟨by omega, hz, holding_active hs' hp hp'⟩
            | exact hk.2 ⟨by omega, hz, releasing_finished hs' hp⟩
        · have e := step_other (run.step j (by omega)) hz
          have e' : ((MvccExclRefine.abs (run.state (j + 1))).tx holder).pc =
              ((MvccExclRefine.abs (run.state j)).tx holder).pc := by
            simp [MvccExclRefine.abs, absTx, e]
          rw [e', h1] at h2
          cases h2)
  exact ⟨hheld.1, hx0⟩

/-- A transaction that does no step keeps its state. -/
theorem unchanged_between {run : Run} {tx : U64} {fromStep toStep : Nat}
    (hle : fromStep ≤ toStep) (hlen : toStep ≤ run.len)
    (hno : ∀ step, fromStep ≤ step → step < toStep → run.txId step ≠ tx) :
    (run.state toStep).tx tx = (run.state fromStep).tx tx :=
  interval_ind (P := fun j => (run.state j).tx tx = (run.state fromStep).tx tx) hle rfl
    (fun j hj1 hj2 ih => (step_other (run.step j (by omega)) (hno j hj1 hj2)).trans ih)

/-- The commit prepare of `tx` stores `Preparing` at the next step of `tx` after
it takes the commit timestamp at `takeStep`, when `prepare_state` accepts it. -/
theorem commit_goes_on {run : Run} {tx : U64} {takeStep storeStep : Nat} {ro : Bool}
    (htake : run.does takeStep tx (.CommitTakeTimestamp ro))
    (hnext : run.nextStepOf tx takeStep storeStep)
    (hstore : run.does storeStep tx (.CommitStoreState false))
    (hacc : ro = true ∨ (run.state takeStep).shared.exclusive_tx = tx) :
    ∃ commitTs, ((run.state (storeStep + 1)).tx tx).state = .Preparing commitTs := by
  obtain ⟨ht, htx, hev⟩ := htake
  obtain ⟨hs, hsx, hsev⟩ := hstore
  have hord := hnext.1
  have h1 := step_result (run.step takeStep ht)
  rw [htx, hev] at h1
  obtain ⟨c, hc, hph, hw⟩ := take_prepared h1
  have e := unchanged_between (run := run) (tx := tx) (fromStep := takeStep + 1)
    (toStep := storeStep) (by omega) (by omega)
    (fun j h1 h2 => hnext.2 j (by omega) h2)
  have h2 := step_result (run.step storeStep hs)
  rw [hsx, hsev, e] at h2
  refine ⟨_, store_preparing h2 hph ?_⟩
  rw [hw]
  rcases hacc with rfl | hx
  · simp
  · have : c = false := by
      cases c
      · rfl
      · have := (commit_conflict_ok _ _ _).1 hc; simp_all
    simp [this]

theorem mutual_exclusion_holds : MvccExclProps.mutual_exclusion := by
  intro run holder other _ okStep _ otherReplyStep otherResult hacq hother hne hlt hkeep
  obtain ⟨_, _, hr, hrx, hrep, _⟩ := hother
  obtain ⟨hex, -⟩ := held_through hacq hkeep hlt (by omega)
  cases otherResult
  · exfalso
    have h := step_result (run.step otherReplyStep hr)
    rw [hrx, hrep] at h
    obtain ⟨next, hp⟩ := reply_ok_scan h
    have hinv := MvccExclProofs.reach_inv (reach_refines (run_reach run otherReplyStep (by omega)))
    have := hinv.holderScan other next.val (by simp [MvccExclRefine.abs, absTx, absPc, hp])
    exact hne (hex.symm.trans this)
  · rfl

theorem release_frees_lock_holds : MvccExclProps.release_frees_lock := by
  intro run holder caller _ okStep releaseStep callStep hacq hlt hkeep hrel hcall hnone hdoes
  have hrs : releaseStep < run.len := by rcases hrel with h | h <;> exact h.1
  obtain ⟨hex, -⟩ := held_through hacq hkeep hlt (by omega)
  have hfree : (run.state (releaseStep + 1)).shared.exclusive_tx = mvcc.NO_EXCLUSIVE_TX := by
    have h := step_result (run.step releaseStep hrs)
    have hx : run.txId releaseStep = holder := by rcases hrel with h | h <;> exact h.2.1
    rw [hx] at h
    exact release_frees h (by rcases hrel with h | h <;> simp [h.2.2]) hex
  obtain ⟨hc, hcx, hcev⟩ := hdoes
  have hfree' := interval_ind
    (P := fun j => (run.state j).shared.exclusive_tx = mvcc.NO_EXCLUSIVE_TX)
    (a := releaseStep + 1) (b := callStep) (by omega) hfree
    (fun j hj1 hj2 ih => free_stays_free (step_result (run.step j (by omega)))
      (hnone j (by omega) hj2) ih)
  have h := step_result (run.step callStep hc)
  rw [hcx, hcev] at h
  obtain ⟨hr, hx⟩ := acquire_free h hfree'
  exact ⟨by simp [hr], hx⟩

theorem read_only_commit_goes_on_holds : MvccExclProps.read_only_commit_goes_on := by
  intro run tx takeStep storeStep htake hnext hstore
  exact commit_goes_on htake hnext hstore (Or.inl rfl)

theorem holder_commit_goes_on_holds : MvccExclProps.holder_commit_goes_on := by
  intro run holder _ okStep takeStep storeStep hacq hlt hkeep htake hnext hstore
  obtain ⟨hex, -⟩ := held_through hacq hkeep hlt (by have := htake.1; omega)
  exact commit_goes_on htake hnext hstore (Or.inr hex)

theorem begin_timestamps_grow_holds : MvccExclProps.begin_timestamps_grow := by
  intro run first second firstBegin secondBegin hfirst hsecond hlt
  obtain ⟨h1, h1x, h1ev⟩ := hfirst
  obtain ⟨h2, h2x, h2ev⟩ := hsecond
  have s1 := step_result (run.step firstBegin h1)
  rw [h1x, h1ev] at s1
  have s2 := step_result (run.step secondBegin h2)
  rw [h2x, h2ev] at s2
  obtain ⟨b1, c1⟩ := begin_clock s1
  obtain ⟨b2, -⟩ := begin_clock s2
  have hmono := interval_ind
    (P := fun j => (run.state (firstBegin + 1)).shared.clock.val ≤ (run.state j).shared.clock.val)
    (a := firstBegin + 1) (b := secondBegin) (by omega) (Nat.le_refl _)
    (fun j _ hj2 ih => Nat.le_trans ih
      (spec_clock_mono (step_refines (run.step j (by omega)))))
  rw [b1, b2]
  show (run.state firstBegin).shared.clock.val < (run.state secondBegin).shared.clock.val
  omega

theorem add_5 : 5#u64 + 1#u64 = ok 6#u64 := add_one_ok (by decide)
theorem add_6 : 6#u64 + 1#u64 = ok 7#u64 := add_one_ok (by decide)
theorem add_7 : 7#u64 + 1#u64 = ok 8#u64 := add_one_ok (by decide)

/-- Computes one step of a concrete trace with a clock up to 8. -/
macro "step_ok8" : tactic => `(tactic| (
  simp [Step.target, mvcc.step, Sys.after, Sys.mapEntry, Sys.inMap, init,
    mvcc.INITIAL_SHARED, mvcc.INITIAL_TX, noex_val,
    add_0, add_1, add_2, add_3, add_4, add_5, add_6, add_7, mvcc.acquire, mvcc.release,
    mvcc.released, mvcc.commit_conflict, mvcc.prepare_state,
    mvcc.publish, mvcc.blocks_acquire, mvcc.is_holder,
    mvcc.committed_since_begin, Function.update]
  first | exact ⟨rfl, rfl, rfl⟩ | exact ⟨rfl, rfl⟩))

/-- 1 and 2 begin. 1 gets `exclusive_tx`, and the acquire of 2 returns `Busy`.
2 commits without writes, 1 commits with writes and releases `exclusive_tx`.
3 begins, and its acquire takes `exclusive_tx`. -/
theorem nonvacuous_lock_and_commit_holds : MvccExclProps.nonvacuous_lock_and_commit := by
  have h0 := Step.step init 1#u64 .BeginTx _ _ none trivial (by step_ok8)
  have h1 := Step.step h0.target 2#u64 .BeginTx _ _ none trivial (by step_ok8)
  have h2 := Step.step h1.target 1#u64 .CallAcquireExclusiveTx _ _ none trivial (by step_ok8)
  have h3 := Step.step h2.target 1#u64 (.AcquireScanTx 1#u64 _) _ _ none
    ⟨rfl, by scan_ok⟩ (by step_ok8)
  have h4 := Step.step h3.target 1#u64 (.AcquireScanTx 2#u64 _) _ _ none
    ⟨rfl, by scan_ok⟩ (by step_ok8)
  have h5 := Step.step h4.target 1#u64 .AcquireCheckLastCommit _ _ (some .Ok)
    (by scan_ok) (by step_ok8)
  have h6 := Step.step h5.target 2#u64 .CallAcquireExclusiveTx _ _ (some .Busy)
    trivial (by step_ok8)
  have h7 := Step.step h6.target 2#u64 (.CommitTakeTimestamp true) _ _ none
    trivial (by step_ok8)
  have h8 := Step.step h7.target 2#u64 (.CommitStoreState false) _ _ none
    trivial (by step_ok8)
  have h9 := Step.step h8.target 1#u64 (.CommitTakeTimestamp false) _ _ none
    trivial (by step_ok8)
  have h10 := Step.step h9.target 1#u64 (.CommitStoreState false) _ _ none
    trivial (by step_ok8)
  have h11 := Step.step h10.target 1#u64 .CommitMarkCommitted _ _ none
    trivial (by step_ok8)
  have h12 := Step.step h11.target 1#u64 .CommitPublishTimestamp _ _ none
    trivial (by step_ok8)
  have h13 := Step.step h12.target 1#u64 .ReleaseExclusiveTx _ _ none
    trivial (by step_ok8)
  have h14 := Step.step h13.target 3#u64 .BeginTx _ _ none trivial (by step_ok8)
  have h15 := Step.step h14.target 3#u64 .CallAcquireExclusiveTx _ _ none
    trivial (by step_ok8)
  refine ⟨⟨16,
    fun j => [init, h0.target, h1.target, h2.target, h3.target, h4.target, h5.target,
      h6.target, h7.target, h8.target, h9.target, h10.target, h11.target, h12.target,
      h13.target, h14.target, h15.target].getD j init,
    fun j => [1#u64, 2#u64, 1#u64, 1#u64, 1#u64, 1#u64, 2#u64, 2#u64, 2#u64, 1#u64,
      1#u64, 1#u64, 1#u64, 1#u64, 3#u64, 3#u64].getD j 0#u64,
    fun j => ([.BeginTx, .BeginTx, .CallAcquireExclusiveTx,
      .AcquireScanTx 1#u64 (some .Active), .AcquireScanTx 2#u64 (some .Active),
      .AcquireCheckLastCommit, .CallAcquireExclusiveTx, .CommitTakeTimestamp true,
      .CommitStoreState false, .CommitTakeTimestamp false, .CommitStoreState false,
      .CommitMarkCommitted, .CommitPublishTimestamp, .ReleaseExclusiveTx, .BeginTx,
      .CallAcquireExclusiveTx] : List mvcc.Event).getD j .BeginTx,
    fun j => if j = 5 then some .Ok else if j = 6 then some .Busy else none, rfl,
    fun k hk => match k, hk with
      | 0, _ => h0 | 1, _ => h1 | 2, _ => h2 | 3, _ => h3 | 4, _ => h4 | 5, _ => h5
      | 6, _ => h6 | 7, _ => h7 | 8, _ => h8 | 9, _ => h9 | 10, _ => h10 | 11, _ => h11
      | 12, _ => h12 | 13, _ => h13 | 14, _ => h14 | 15, _ => h15
      | n + 16, h => absurd h (by omega)⟩, ?_⟩
  refine ⟨⟨⟨by simp, rfl, rfl⟩, by simp, by simp, rfl, rfl, fun j _ hj _ => by
      simp [show j ≠ 5 by omega, show j ≠ 6 by omega]⟩,
    ⟨⟨by simp, rfl, rfl⟩, le_refl _, by simp, rfl, rfl, fun j h1 h2 _ => by omega⟩,
    ?_, ⟨by simp, rfl, rfl⟩, ⟨by simp, ?_⟩, ⟨by simp, rfl, rfl⟩, ?_,
    ⟨by simp, rfl, rfl⟩, ⟨by simp, ?_⟩, ⟨by simp, rfl, rfl⟩, ?_,
    Or.inl ⟨by simp, rfl, rfl⟩, ?_, ⟨by simp, rfl, rfl⟩, ⟨by simp, rfl, rfl⟩,
    ⟨by simp, rfl, rfl⟩⟩
  all_goals intro j h1 h2
  all_goals rcases j with _|_|_|_|_|_|_|_|_|_|_|_|_|_|_|j
  all_goals first | omega | simp [Run.does]

end TursoProtocols.MvccExclLock
