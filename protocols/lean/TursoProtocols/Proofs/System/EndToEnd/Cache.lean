import TursoProtocols.Proofs.System.EndToEnd.RestartComplete

/-! # The frame cache agrees with the WAL

`CacheOk` says that the frame cache holds exactly the frames `1 .. cacheHw` of
the WAL, with their pages, and that `cacheHw` is the end of the frames of the
writer, or the max frame when no connection writes. -/

open Aeneas Aeneas.Std Result
open turso_protocols turso_protocols.wal_commit

namespace TursoProtocols.System.EndToEnd

open TursoProtocols.System TursoProtocols.System.Durability

/-- The cache entries of the frames `1 .. k` of a WAL with the pages `w`. -/
def canon (w : List Nat) (k : Nat) : List (Nat × Nat) :=
  (List.range k).map fun n => (w.getD n 0, n + 1)

/-- The frame cache invariant. -/
structure CacheOk (s : Sys) : Prop where
  eq : s.cache = canon (s.wal.map (·.page)) s.cacheHw
  ge : mf s ≤ s.cacheHw
  top : ∀ w, s.writer = some w → s.cacheHw = wtop (s.conn w)
  none : s.writer = none → s.cacheHw = mf s
  pub : ∀ w tx sp c b, s.writer = some w → (s.conn w).job = .core tx sp c b →
    c.phase = .PublishCommit → s.cacheHw = lmx s w
  rel : ∀ w tx sp c b, s.writer = some w → (s.conn w).job = .core tx sp c b →
    c.phase = .ReleaseLocks → s.cacheHw = mf s
  app : ∀ w tx c b, s.writer = some w → (s.conn w).job = .core tx true c b →
    (c.phase = .AwaitMarkSpilled ∨ c.phase = .Done .Appended) → s.cacheHw = lmx s w

theorem CacheOk_init (sc : List (List Tx)) (pages errs ckpts : Nat) (reads : List Nat) :
    CacheOk (init sc pages errs ckpts reads) where
  eq := rfl
  ge := Nat.le_refl _
  top := by intro w h; cases h
  none := fun _ => rfl
  pub := by intro w _ _ _ _ h; cases h
  rel := by intro w _ _ _ _ h; cases h
  app := by intro w _ _ _ h; cases h

/-- A step that keeps the WAL pages, the frame cache, the max frame, the writer,
and the end of the frames of the writer keeps `CacheOk`. A writer job in phase
`PublishCommit` or `ReleaseLocks` after the step was in the same phase before
the step. -/
theorem CacheOk.congr {s s' : Sys} (h : CacheOk s) (hw : s'.wal.map (·.page) = s.wal.map (·.page))
    (hc : s'.cache = s.cache) (hh : s'.cacheHw = s.cacheHw) (hm : s'.maxFrame = s.maxFrame)
    (hwr : s'.writer = s.writer)
    (hj : ∀ w, s.writer = some w → wtop (s'.conn w) = wtop (s.conn w) ∧
      (s'.conn w).localMax = (s.conn w).localMax ∧
      ∀ tx sp c b, (s'.conn w).job = .core tx sp c b →
        (c.phase = .PublishCommit ∨ c.phase = .ReleaseLocks ∨ c.phase = .AwaitMarkSpilled ∨
          c.phase = .Done .Appended) →
        ∃ c' b', (s.conn w).job = .core tx sp c' b' ∧ c'.phase = c.phase) :
    CacheOk s' where
  eq := by rw [hc, hh, hw]; exact h.eq
  ge := by simp only [mf, hm, hh]; exact h.ge
  top := by
    intro w hw'; rw [hwr] at hw'; rw [hh, (hj w hw').1]; exact h.top w hw'
  none := by intro hn; rw [hwr] at hn; simp only [mf, hm, hh]; exact h.none hn
  pub := by
    intro w tx sp c b hw' hjb hp; rw [hwr] at hw'
    obtain ⟨c', b', hj', hp'⟩ := (hj w hw').2.2 tx sp c b hjb (.inl hp)
    rw [hh, lmx, (hj w hw').2.1]; exact h.pub w tx sp c' b' hw' hj' (hp'.trans hp)
  rel := by
    intro w tx sp c b hw' hjb hp; rw [hwr] at hw'
    obtain ⟨c', b', hj', hp'⟩ := (hj w hw').2.2 tx sp c b hjb (.inr (.inl hp))
    simp only [mf, hm, hh]; exact h.rel w tx sp c' b' hw' hj' (hp'.trans hp)
  app := by
    intro w tx c b hw' hjb hp; rw [hwr] at hw'
    obtain ⟨c', b', hj', hp'⟩ := (hj w hw').2.2 tx true c b hjb (.inr (.inr hp))
    rw [hh, lmx, (hj w hw').2.1]; exact h.app w tx c' b' hw' hj' (hp' ▸ hp)

theorem canon_succ (w : List Nat) (k : Nat) :
    canon w (k + 1) = canon w k ++ [(w.getD k 0, k + 1)] := by
  simp [canon, List.range_succ]

theorem canon_congr {w w' : List Nat} {k : Nat} (h : ∀ n < k, w.getD n 0 = w'.getD n 0) :
    canon w k = canon w' k := by
  unfold canon
  apply List.map_congr_left
  intro n hn
  rw [h n (List.mem_range.1 hn)]

theorem canon_filter_le (w : List Nat) (m : Nat) :
    ∀ k, m ≤ k → (canon w k).filter (fun e => decide (e.2 ≤ m)) = canon w m := by
  intro k hk
  induction k with
  | zero => have : m = 0 := by omega
            subst this; rfl
  | succ k ih =>
    rcases Nat.eq_or_lt_of_le hk with rfl | hk'
    · rw [List.filter_eq_self.2]; intro e he
      simp only [canon, List.mem_map, List.mem_range] at he
      obtain ⟨n, hn, rfl⟩ := he; simp; omega
    · rw [canon_succ, List.filter_append, ih (by omega)]
      simp; omega

theorem canon_filter_lt (w : List Nat) (f k : Nat) (h1 : 1 ≤ f) (hf : f ≤ k + 1) :
    (canon w k).filter (fun e => decide (e.2 < f)) = canon w (f - 1) := by
  rw [← canon_filter_le w (f - 1) k (by omega)]
  congr 1; funext e; simp only [decide_eq_decide]; omega

theorem rollbackCache_ok (s : Sys) (m : Nat) (hc : s.cache = canon (s.wal.map (·.page)) s.cacheHw)
    (hm : m ≤ s.cacheHw) :
    (rollbackCache s m).cache = canon (s.wal.map (·.page)) m ∧ (rollbackCache s m).cacheHw = m := by
  unfold rollbackCache
  split
  · have : s.cacheHw = m := by omega
    exact ⟨by rw [hc, this], this⟩
  · exact ⟨by simp only [hc]; exact canon_filter_le _ _ _ hm, rfl⟩

/-- One `cacheFrame` that adds frame `f` of the WAL `w'`, which agrees with `w`
below `f - 1`, keeps the cache canonical. -/
theorem cacheFrame_canon (s : Sys) (w w' : List Nat) (f : Nat)
    (hc : s.cache = canon w s.cacheHw) (h1 : 1 ≤ f) (hf : f ≤ s.cacheHw + 1)
    (hw : ∀ n < f - 1, w.getD n 0 = w'.getD n 0) :
    (cacheFrame s (w'.getD (f - 1) 0) f).cache = canon w' f ∧
      (cacheFrame s (w'.getD (f - 1) 0) f).cacheHw = f := by
  unfold cacheFrame
  refine ⟨?_, rfl⟩
  have e : f = (f - 1) + 1 := by omega
  dsimp only
  split
  · rw [hc, canon_filter_lt w f _ h1 hf, canon_congr hw, e, canon_succ]; simp
  · have : f = s.cacheHw + 1 := by omega
    rw [hc, this, canon_succ, Nat.add_sub_cancel, canon_congr (k := s.cacheHw) (by
      intro n hn; exact hw n (by omega))]

/-- The frames `a + 1 .. a + ps.length` that `effect` adds to the cache, when the
new WAL `w'` holds `ps` at `a ..` and agrees with `w` below `a`. -/
theorem cacheFold_canon (w w' : List Nat) (a : Nat) (ps : List Nat)
    (hp : ∀ j < ps.length, w'.getD (a + j) 0 = ps.getD j 0)
    (hw : ∀ n < a, w.getD n 0 = w'.getD n 0) :
    ∀ m, 1 ≤ m → m ≤ ps.length → ∀ s : Sys, s.cache = canon w s.cacheHw → a ≤ s.cacheHw →
      ((List.range m).foldl (fun s j => cacheFrame s (ps.getD j 0) (a + 1 + j)) s).cache =
        canon w' (a + m) ∧
      ((List.range m).foldl (fun s j => cacheFrame s (ps.getD j 0) (a + 1 + j)) s).cacheHw = a + m := by
  intro m h1 hm s hc ha
  induction m with
  | zero => omega
  | succ m ih =>
    simp only [List.range_succ, List.foldl_append, List.foldl_cons, List.foldl_nil]
    rcases Nat.eq_zero_or_pos m with rfl | hm0
    · simp only [List.range_zero, List.foldl_nil]
      have := cacheFrame_canon s w w' (a + 1 + 0) hc (by omega) (by omega)
        (by intro n hn; exact hw n (by omega))
      rw [show a + 1 + 0 - 1 = a + 0 by omega, hp 0 (by omega)] at this
      simpa using this
    · obtain ⟨ihc, ihh⟩ := ih hm0 (by omega)
      have := cacheFrame_canon ((List.range m).foldl (fun s j => cacheFrame s (ps.getD j 0) (a + 1 + j)) s)
        w' w' (a + 1 + m) (by rw [ihh]; exact ihc) (by omega) (by omega) (fun _ _ => rfl)
      rw [show a + 1 + m - 1 = a + m by omega, hp m (by omega)] at this
      exact ⟨by rw [this.1]; congr 1; omega, by rw [this.2]; omega⟩

/-! ## The checkpoint cores keep the frame cache -/

/-- `k'` has the max frame, the frame cache and the writer of `k`. -/
def CkC (k k' : CkSh) : Prop :=
  k'.maxFrame = k.maxFrame ∧ k'.cache = k.cache ∧ k'.cacheHw = k.cacheHw ∧ k'.writer = k.writer

attribute [local simp] ite_bind' PC.bind_iff PC.ret_iff PC.fail_iff PC.ite_iff

/-- A step of the pager checkpoint core that does not finish a restart keeps the
max frame, the frame cache and the writer. It emits `TruncateWal` only in phase
`TruncateWal`. -/
theorem pck_once_c (c : wal_checkpoint.PagerCkptCore) (k : CkSh)
    (hn : ¬(c.wal.restart_held = true ∧ (c.phase = wal_checkpoint.PagerCkptPhase.TruncateWal ∨
      c.phase = wal_checkpoint.PagerCkptPhase.Finalize))) :
    PC (wal_checkpoint.PagerCkptCore.step_once pagerCkInst c k) fun x =>
      CkC k x.2.2 ∧ (x.1 = some (.Emit .TruncateWal) → c.phase = .TruncateWal) := by
  rcases c with ⟨ph, cfg, w, res⟩
  rcases res with _ | (_ | _) <;> cases ph <;>
    simp_all [wal_checkpoint.PagerCkptCore.step_once, wal_checkpoint.PagerCkptCore.take_result,
      wal_checkpoint.PagerCkptCore.emit, wal_checkpoint.PagerCkptCore.fail_with,
      wal_checkpoint.PagerCkptCore.finish_restart, wal_checkpoint.PagerCkptCore.after_publish,
      is_truncate_eq, restarts_log_eq, pagerCkInst, releaseGuard, unlockRestart, massert,
      core.option.Option.expect, CkC]
  all_goals (repeat' (first | (refine ⟨?_, ?_⟩) | intro _))
  all_goals first
    | done
    | (have h' := lr_fr ‹wal_checkpoint.lock_restart _ _ = ok _›
       simp only [CkFr] at h'; simp_all)
    | simp_all

/-- A step of the pager checkpoint core that finishes a restart empties the frame
cache and sets the max frame to 0. -/
theorem pck_once_rst (c : wal_checkpoint.PagerCkptCore) (k : CkSh) (hr : c.wal.restart_held = true)
    (hp : c.phase = wal_checkpoint.PagerCkptPhase.TruncateWal ∨ c.phase = wal_checkpoint.PagerCkptPhase.Finalize) :
    PC (wal_checkpoint.PagerCkptCore.step_once pagerCkInst c k) fun x =>
      x.2.2.maxFrame.val = 0 ∧ x.2.2.cache = [] ∧ x.2.2.cacheHw = 0 ∧ x.2.2.writer = k.writer := by
  rcases c with ⟨ph, cfg, w, res⟩
  simp only at hr hp
  rcases hp with rfl | rfl <;>
    simp_all [wal_checkpoint.PagerCkptCore.step_once, wal_checkpoint.PagerCkptCore.take_result,
      wal_checkpoint.PagerCkptCore.emit, wal_checkpoint.PagerCkptCore.fail_with,
      wal_checkpoint.PagerCkptCore.finish_restart, wal_checkpoint.finish_restart, restartInst, applyRestart,
      PC, pagerCkInst, releaseGuard, unlockRestart]
  all_goals first
    | rfl
    | (intro _ _ _ h; split at h <;> (simp only [Result.ok.injEq, Prod.mk.injEq] at h; obtain ⟨-, -, rfl⟩ := h; exact ⟨rfl, rfl, rfl, rfl⟩))

end TursoProtocols.System.EndToEnd
