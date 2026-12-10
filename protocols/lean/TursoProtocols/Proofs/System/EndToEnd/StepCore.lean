import TursoProtocols.Proofs.System.EndToEnd.StepSys

/-! # One `step_once` of a commit core

Equations for `coreStep` in each stage of `WSt` and `Post`. -/

open Aeneas Aeneas.Std Result
open turso_protocols turso_protocols.wal_commit

namespace TursoProtocols.System.EndToEnd
open TursoProtocols.System TursoProtocols.System.Durability

attribute [local simp] CommitCore.step_once CommitCore.emit CommitCore.take_result
  CommitCore.after_sync CommitCore.after_header CommitCore.sync_error CommitCore.committed_range
  CommitCore.complete core.option.Option.expect core.option.Option.take
  core.option.Option.is_some core.option.Option.is_none System.inst lift bind_tc_eq

abbrev setJ (s : Sys) (i : Nat) (tx : Tx) (sp : Bool) (c : CommitCore) (w : Bool) : Sys :=
  s.updConn i fun k => { k with job := .core tx sp c w }

theorem u32_val {n : Nat} (h : n < 2 ^ 32) : (u32 n).val = n := by
  show (BitVec.ofNat 32 n).toNat = n
  rw [BitVec.toNat_ofNat]; exact Nat.mod_eq_of_lt h

theorem u32_ne0 {n : Nat} (h0 : n ≠ 0) (h : n < 2 ^ 32) : u32 n ≠ 0#u32 := by
  intro he
  have := congrArg UScalar.val he
  rw [u32_val h] at this
  simp at this; exact h0 this

theorem so_s2 (x : U32) (sh : Sys) (h : x ≠ 0#u32) :
    CommitCore.step_once inst ⟨.AwaitPages 0#u32, appendCfg, none, 0#u32, some (.Pages x)⟩ sh =
      ok (none, ⟨.CheckHeader, appendCfg, none, x, none⟩, sh) := by
  simp [appendCfg]
  split
  · exact absurd rfl h
  · rfl

theorem so_c4 (x : U32) (sh : Sys) (h : x ≠ 0#u32) :
    CommitCore.step_once inst ⟨.AwaitPages (u32 1), commitCfg, none, 0#u32, some (.Pages x)⟩ sh =
      ok (none, ⟨.ReserveRange (u32 1) x, commitCfg, none, 0#u32, none⟩, sh) := by
  simp [commitCfg]
  split
  · exact absurd rfl h
  · rfl

/-- The pages of the append run of the writer `i`. -/
abbrev runQ (s : Sys) (i : Nat) (tx : Tx) : List Nat :=
  if (s.conn i).svp.isSome then tx.undone else tx.spill

theorem e_s1 (s : Sys) (i : Nat) (tx : Tx) {Q : List Nat} (hQ : runQ s i tx = Q) :
    (coreStep gateOpts s i tx true ⟨.LoadPages, appendCfg, none, 0#u32, none⟩).2 =
      setJ { s with cur := i } i tx true
        ⟨.AwaitPages 0#u32, appendCfg, none, 0#u32, some (.Pages (u32 Q.length))⟩ false := by
  subst hQ
  simp only [runQ]
  split <;> simp_all [coreStep, effect, appendCfg, complete, Sys.conn]

theorem e_s2 (s : Sys) (i : Nat) (tx : Tx) {x : U32} (h : x ≠ 0#u32) :
    (coreStep gateOpts s i tx true ⟨.AwaitPages 0#u32, appendCfg, none, 0#u32, some (.Pages x)⟩).2 =
      setJ { s with cur := i } i tx true ⟨.CheckHeader, appendCfg, none, x, none⟩ false := by
  simp only [coreStep, so_s2 _ _ h]
  simp

theorem e_s3 (s : Sys) (i : Nat) (tx : Tx) (x : U32) :
    (coreStep gateOpts s i tx true ⟨.CheckHeader, appendCfg, none, x, none⟩).2 =
      setJ { s with cur := i } i tx true ⟨.ReserveRange 0#u32 x, appendCfg, none, x, none⟩ false := by
  simp [coreStep, effect, appendCfg, complete]

theorem e_s5 (s : Sys) (i : Nat) (tx : Tx) r (x : U32) :
    (coreStep gateOpts s i tx true ⟨.AwaitWrites, appendCfg, some r, x, some .Ok⟩).2 =
      setJ { s with cur := i } i tx true ⟨.PublishFrames, appendCfg, some r, x, none⟩ false := by
  simp [coreStep, effect, appendCfg, complete]

theorem e_s6 (s : Sys) (i : Nat) (tx : Tx) r (x : U32) :
    (coreStep gateOpts s i tx true ⟨.PublishFrames, appendCfg, some r, x, none⟩).2 =
      setJ ({ s with cur := i }.updConn i fun k => { k with localMax := r.last }) i tx true
        ⟨.AwaitMarkSpilled, appendCfg, some r, x, some .Ok⟩ false := by
  simp [coreStep, effect, appendCfg, complete]

theorem e_s7 (s : Sys) (i : Nat) (tx : Tx) r (x : U32) :
    (coreStep gateOpts s i tx true ⟨.AwaitMarkSpilled, appendCfg, some r, x, some .Ok⟩).2 =
      setJ { s with cur := i } i tx true ⟨.Done .Appended, appendCfg, some r, x, none⟩ false := by
  simp [coreStep, effect, appendCfg, complete]

theorem e_s8 (s : Sys) (i : Nat) (tx : Tx) r x (hsv : (s.conn i).svp = none) (hu : tx.undo = false)
    (hd : tx.undone = []) :
    (coreStep gateOpts s i tx true ⟨.Done .Appended, appendCfg, some r, x, none⟩).2 =
      setJ { s with cur := i } i tx false ⟨.CheckHeader, commitCfg, none, 0#u32, none⟩ false := by
  have hsv' : ({ s with cur := i }.conn i).svp = none := hsv
  simp [coreStep, appendCfg, newCore_commit, hu, hd, hsv']

/-- After its spill, the writer takes a savepoint and starts the append run of
the pages that the rollback to the savepoint drops. -/
theorem e_s8v (s : Sys) (i : Nat) (tx : Tx) r x (hsv : (s.conn i).svp = none) (hu : tx.undo = false)
    (hd : tx.undone ≠ []) :
    (coreStep gateOpts s i tx true ⟨.Done .Appended, appendCfg, some r, x, none⟩).2 =
      setJ ({ s with cur := i }.updConn i fun k => { k with svp := some (k.localMax, u32 s.gen) })
        i tx true ⟨.LoadPages, appendCfg, none, 0#u32, none⟩ false := by
  have hsv' : ({ s with cur := i }.conn i).svp = none := hsv
  have hd' : tx.undone.isEmpty = false := by simpa using hd
  rw [← newCore_append]
  simp [coreStep, appendCfg, hu, hd', hsv', savepointPos]

theorem e_s8u (s : Sys) (i : Nat) (tx : Tx) r x (hsv : (s.conn i).svp = none) (hu : tx.undo = true) :
    (coreStep gateOpts s i tx true ⟨.Done .Appended, appendCfg, some r, x, none⟩).2 =
      { s with cur := i, writer := none, cache := (rollbackCache s s.maxFrame.val).cache,
               cacheHw := (rollbackCache s s.maxFrame.val).cacheHw }.updConn i fun k =>
        { k with job := .idle, script := k.script.drop 1, localMax := s.maxFrame } := by
  have hsv' : ({ s with cur := i }.conn i).svp = none := hsv
  simp [coreStep, appendCfg, hu, rollbackTx_eq, hsv']

theorem rollbackSavepoint_eq (s : Sys) (i : Nat) (tx : Tx) (m : U64)
    (hm : s.maxFrame.val ≤ m.val) (hl : m.val ≤ (s.conn i).localMax.val) :
    rollbackSavepoint s i tx (m, u32 s.gen) = (.core i "rollback to savepoint",
      setJ (Sys.updConn { s with cache := (rollbackCache s m.val).cache, cacheHw := (rollbackCache s m.val).cacheHw }
          i fun k => { k with localMax := m, svp := none })
        i tx false (newCore commitCfg) false) := by
  have hlt : ¬ ((s.conn i).localMax.val < m.val) := by omega
  have hlt' : ¬ (m < s.maxFrame) := by
    intro h; have : m.val < s.maxFrame.val := h; omega
  unfold rollbackSavepoint
  rw [if_neg hlt]
  simp [wal_rollback.plan, hlt']
  by_cases h : s.cacheHw ≤ m.val <;> simp [rollbackCache, h]

/-- At the end of the append run after a savepoint, the writer rolls back to
the savepoint and starts the commit run. -/
theorem e_s8r (s : Sys) (i : Nat) (tx : Tx) r x (m : U64) (hsv : (s.conn i).svp = some (m, u32 s.gen))
    (hm : s.maxFrame.val ≤ m.val) (hl : m.val ≤ (s.conn i).localMax.val) :
    (coreStep gateOpts s i tx true ⟨.Done .Appended, appendCfg, some r, x, none⟩).2 =
      setJ (Sys.updConn
          { s with cur := i, cache := (rollbackCache s m.val).cache, cacheHw := (rollbackCache s m.val).cacheHw }
          i fun k => { k with localMax := m, svp := none })
        i tx false ⟨.CheckHeader, commitCfg, none, 0#u32, none⟩ false := by
  have hsv' : ({ s with cur := i }.conn i).svp = some (m, u32 s.gen) := hsv
  have e := rollbackSavepoint_eq { s with cur := i } i tx m hm hl
  simp [coreStep, appendCfg, hsv', e, newCore_commit]

theorem e_c1 (s : Sys) (i : Nat) (tx : Tx) :
    (coreStep gateOpts s i tx false ⟨.CheckHeader, commitCfg, none, 0#u32, none⟩).2 =
      setJ { s with cur := i } i tx false ⟨.GetDbSize, commitCfg, none, 0#u32, none⟩ false := by
  simp [coreStep, effect, commitCfg]

theorem e_c2 (s : Sys) (i : Nat) (tx : Tx) :
    (coreStep gateOpts s i tx false ⟨.GetDbSize, commitCfg, none, 0#u32, none⟩).2 =
      setJ { s with cur := i } i tx false ⟨.AwaitDbSize, commitCfg, none, 0#u32, some (.DbSize (u32 1))⟩ false := by
  simp [coreStep, effect, commitCfg, complete]

theorem e_c3 (s : Sys) (i : Nat) (tx : Tx) :
    (coreStep gateOpts s i tx false ⟨.AwaitDbSize, commitCfg, none, 0#u32, some (.DbSize (u32 1))⟩).2 =
      setJ { s with cur := i } i tx false ⟨.AwaitPages (u32 1), commitCfg, none, 0#u32, some (.Pages (u32 tx.pages.length))⟩ false := by
  simp [coreStep, effect, commitCfg, complete]

theorem e_c4 (s : Sys) (i : Nat) (tx : Tx) (h : u32 tx.pages.length ≠ 0#u32) :
    (coreStep gateOpts s i tx false ⟨.AwaitPages (u32 1), commitCfg, none, 0#u32, some (.Pages (u32 tx.pages.length))⟩).2 =
      setJ { s with cur := i } i tx false ⟨.ReserveRange (u32 1) (u32 tx.pages.length), commitCfg, none, 0#u32, none⟩ false := by
  simp only [coreStep, so_c4 _ _ h]
  simp

theorem e_c6 (s : Sys) (i : Nat) (tx : Tx) r :
    (coreStep gateOpts s i tx false ⟨.AwaitWrites, commitCfg, some r, 0#u32, some .Ok⟩).2 =
      setJ { s with cur := i } i tx false ⟨.CheckSync, commitCfg, some r, 0#u32, none⟩ false := by
  simp [coreStep, effect, commitCfg]

theorem e_c7f (s : Sys) (i : Nat) (tx : Tx) r (h : s.syncFailed = true) :
    (coreStep gateOpts s i tx false ⟨.CheckSync, commitCfg, some r, 0#u32, none⟩).2 =
      setJ { s with cur := i } i tx false ⟨.Failed (.Sync .SyncFailed), commitCfg, some r, 0#u32, none⟩ false := by
  simp [coreStep, effect, commitCfg, h]

theorem e_c7 (s : Sys) (i : Nat) (tx : Tx) r (h : s.syncFailed = false) :
    (coreStep gateOpts s i tx false ⟨.CheckSync, commitCfg, some r, 0#u32, none⟩).2 =
      setJ { s with cur := i, ops := s.ops ++ [⟨i, s.wal.length, none⟩] } i tx false
        ⟨.AwaitSync, commitCfg, some r, 0#u32, none⟩ true := by
  simp [coreStep, effect, commitCfg, h, submitSync]

theorem e_c9 (s : Sys) (i : Nat) (tx : Tx) r :
    (coreStep gateOpts s i tx false ⟨.AwaitSync, commitCfg, some r, 0#u32, some .Ok⟩).2 =
      setJ ({ s with cur := i }.updConn i fun k => { k with dirty := false }) i tx false
        ⟨.PublishFrames, commitCfg, some r, 0#u32, none⟩ false := by
  simp [coreStep, effect, commitCfg]

theorem e_c10 (s : Sys) (i : Nat) (tx : Tx) r e :
    (coreStep gateOpts s i tx false ⟨.AwaitSync, commitCfg, some r, 0#u32, some (.Err e)⟩).2 =
      setJ { s with cur := i, syncFailed := true } i tx false ⟨.Failed (.Sync e), commitCfg, some r, 0#u32, none⟩ false := by
  simp [coreStep, effect, commitCfg]

theorem e_c11 (s : Sys) (i : Nat) (tx : Tx) r :
    (coreStep gateOpts s i tx false ⟨.PublishFrames, commitCfg, some r, 0#u32, none⟩).2 =
      setJ ({ s with cur := i }.updConn i fun k => { k with localMax := r.last }) i tx false
        ⟨.PublishCommit, commitCfg, some r, 0#u32, none⟩ false := by
  simp [coreStep, effect, commitCfg]

theorem e_c12 (s : Sys) (i : Nat) (tx : Tx) r :
    (coreStep gateOpts s i tx false ⟨.PublishCommit, commitCfg, some r, 0#u32, none⟩).2 =
      setJ { s with cur := i, maxFrame := (s.conn i).localMax } i tx false
        ⟨.ReleaseLocks, commitCfg, some r, 0#u32, some .Ok⟩ false := by
  simp [coreStep, effect, commitCfg, complete, Sys.conn]

theorem e_c13 (s : Sys) (i : Nat) (tx : Tx) r e :
    (coreStep gateOpts s i tx false ⟨.Failed e, commitCfg, some r, 0#u32, none⟩).2 =
      { s with cur := i, writer := none, cache := (rollbackCache s s.maxFrame.val).cache,
               cacheHw := (rollbackCache s s.maxFrame.val).cacheHw }.updConn i fun k =>
        { k with job := .idle, script := k.script.drop 1, localMax := s.maxFrame } := by
  simp [coreStep, rollbackTx_eq]

theorem e_c14 (s : Sys) (i : Nat) (tx : Tx) r :
    (coreStep gateOpts s i tx false ⟨.ReleaseLocks, commitCfg, some r, 0#u32, some .Ok⟩).2 =
      setJ { s with cur := i, writer := none } i tx false ⟨.CheckCheckpoint, commitCfg, some r, 0#u32, none⟩ false := by
  simp [coreStep, commitCfg]

theorem e_d3 (s : Sys) (i : Nat) (tx : Tx) o rg pg r :
    (coreStep gateOpts s i tx false ⟨.Done o, commitCfg, rg, pg, r⟩).2 =
      { s with cur := i, acked := s.acked ++ [tx.id] }.updConn i fun k => { k with job := .idle, script := k.script.drop 1 } := by
  simp [coreStep]


theorem add_cases (x y : U64) : (∃ z, x + y = ok z ∧ z.val = x.val + y.val) ∨ ∀ z, x + y ≠ ok z := by
  have h := UScalar.add_equiv x y
  split at h
  · rename_i z hz
    exact .inl ⟨z, Result.match.isOk.1 hz, h.2.1⟩
  · rename_i hz
    right; intro z he
    rw [he] at hz; simp at hz
  · exact h.elim

theorem so_rr (cfg : CommitCfg) (d : DbSize) (p pg : U32) (sh : Sys) :
    (∃ r : FrameRange, r.first.val = (sh.conn sh.cur).localMax.val + 1 ∧
      r.last.val = (sh.conn sh.cur).localMax.val + p.val ∧
      CommitCore.step_once inst ⟨.ReserveRange d p, cfg, none, pg, none⟩ sh =
        ok (some (.Emit (.WriteFrames r d)), ⟨.AwaitWrites, cfg, some r, pg, none⟩, sh)) ∨
    ∀ v, CommitCore.step_once inst ⟨.ReserveRange d p, cfg, none, pg, none⟩ sh ≠ ok v := by
  rcases add_cases (sh.conn sh.cur).localMax 1#u64 with ⟨a, ha, hav⟩ | ha
  · rcases add_cases (sh.conn sh.cur).localMax (core.convert.num.FromU64U32.from p) with ⟨b, hb, hbv⟩ | hb
    · left
      refine ⟨⟨a, b⟩, by simpa using hav, by rw [hbv, core.convert.num.FromU64U32.from_val_eq], ?_⟩
      simp [ha, hb]
    · right; intro v he
      simp [ha] at he
      obtain ⟨b, hb', _⟩ := (TursoProtocols.Proofs.bind_eq_ok _ _ _).1 he
      exact hb b hb'
  · right; intro v he
    simp at he
    obtain ⟨a, ha', _⟩ := (TursoProtocols.Proofs.bind_eq_ok _ _ _).1 he
    exact ha a ha'

theorem coreStep_fail (o : Opts) (s : Sys) (i : Nat) (tx : Tx) (sp : Bool) (c : CommitCore)
    (h : ∀ v, CommitCore.step_once inst c { s with cur := i } ≠ ok v) : (coreStep o s i tx sp c).2 = s := by
  unfold coreStep
  split
  all_goals first
    | rfl
    | (rename_i hm; exact absurd (Result.match.isOk.1 hm) (h _))

theorem coreStep_emit (o : Opts) (s : Sys) (i : Nat) (tx : Tx) (sp : Bool) (c c' : CommitCore) (s' : Sys) e
    (h : CommitCore.step_once inst c { s with cur := i } = ok (some (.Emit e), c', s')) :
    (coreStep o s i tx sp c).2 = effect s' i tx sp c' e := by
  rw [coreStep, h]; rfl

theorem e_d2 (s : Sys) (i : Nat) (tx : Tx) rg pg r :
    (coreStep gateOpts s i tx false ⟨.AwaitCheckpoint, commitCfg, rg, pg, r⟩).2 = s ∨
    ∃ o, (coreStep gateOpts s i tx false ⟨.AwaitCheckpoint, commitCfg, rg, pg, r⟩).2 =
      setJ { s with cur := i } i tx false ⟨.Done o, commitCfg, rg, pg, none⟩ false := by
  rcases r with _ | (_ | _ | _ | _) <;> simp [coreStep, commitCfg] <;> exact .inr ⟨_, rfl⟩

theorem e_d1 (s : Sys) (i : Nat) (tx : Tx) rg pg :
    (coreStep gateOpts s i tx false ⟨.CheckCheckpoint, commitCfg, rg, pg, none⟩).2 =
      ckptStart { s with cur := i } i (.Passive none) (some (tx, ⟨.AwaitCheckpoint, commitCfg, rg, pg, none⟩)) ∨
    (coreStep gateOpts s i tx false ⟨.CheckCheckpoint, commitCfg, rg, pg, none⟩).2 =
      setJ { s with cur := i } i tx false ⟨.Done .Committed, commitCfg, rg, pg, none⟩ false := by
  by_cases h : 0 < (u32 1).val ∧ (u32 1).val + s.nbackfill < s.maxFrame.val
  · left; simp [coreStep, commitCfg, effect, h]
  · right; simp [coreStep, commitCfg, h]
end TursoProtocols.System.EndToEnd
