import TursoProtocols.Proofs.System.EndToEnd.Main
import TursoProtocols.Proofs.System.EndToEnd.Cache

/-! # Each step of the gated system keeps the frame cache invariant -/

open Aeneas Aeneas.Std Result
open turso_protocols turso_protocols.wal_commit

namespace TursoProtocols.System.EndToEnd
open TursoProtocols.System TursoProtocols.System.Durability

attribute [local simp] ite_bind' PC.bind_iff PC.ret_iff PC.fail_iff PC.ite_iff

theorem pages_sameF {w w' : List Frame} (h : List.Forall₂ SameF w w') :
    w'.map (·.page) = w.map (·.page) := by
  induction h with
  | nil => rfl
  | cons h _ ih =>
    simp only [List.map_cons, ih, List.cons.injEq, and_true]
    have e := congrArg Frame.page h.1
    exact e

/-- `complete` keeps the range of the core, and it keeps the phase or fails the core. -/
theorem complete_rp (c : CommitCore) (r : EffectResult) :
    (complete c r).range = c.range ∧
      ((complete c r).phase = c.phase ∨ (complete c r).phase = .Failed .Aborted) := by
  unfold complete
  split
  · rename_i c' h
    have h' := Result.match.isOk.1 h
    rcases c with ⟨ph, cfg, rg, pg, res⟩
    cases res <;> simp [CommitCore.complete, massert] at h' <;> subst h' <;> simp
  · exact ⟨rfl, .inr rfl⟩

theorem lt_of_job {s : Sys} {i : Nat} (h : (s.conn i).job ≠ .idle) : i < s.conns.length := by
  by_contra hl
  simp [Sys.conn, List.getD_eq_getElem?_getD, Nat.le_of_not_lt hl] at h

/-- A step that keeps the WAL pages, the frame cache, the max frame, the writer,
and the connection of the writer keeps `CacheOk`. -/
theorem CacheOk.same_conn {s s' : Sys} (h : CacheOk s) (hw : s'.wal.map (·.page) = s.wal.map (·.page))
    (hc : s'.cache = s.cache) (hh : s'.cacheHw = s.cacheHw) (hm : s'.maxFrame = s.maxFrame)
    (hwr : s'.writer = s.writer) (hcn : ∀ w, s.writer = some w → s'.conn w = s.conn w) :
    CacheOk s' :=
  h.congr hw hc hh hm hwr fun w hw' => by
    rw [hcn w hw']; exact ⟨rfl, rfl, fun tx sp c b hj _ => ⟨c, b, hj, rfl⟩⟩

/-- `t` has the WAL pages, the frame cache, the max frame and the writer of `s`,
and only connection `i` changes. -/
def Fr (i : Nat) (s t : Sys) : Prop :=
  t.wal.map (·.page) = s.wal.map (·.page) ∧ t.cache = s.cache ∧ t.cacheHw = s.cacheHw ∧
    t.maxFrame = s.maxFrame ∧ t.writer = s.writer ∧ ∀ w, i ≠ w → t.conns[w]? = s.conns[w]?

theorem Fr.refl (i : Nat) (s : Sys) : Fr i s s := ⟨rfl, rfl, rfl, rfl, rfl, fun _ _ => rfl⟩

theorem CacheOk.fr {s t : Sys} {i : Nat} (h : CacheOk s) (hw : s.writer ≠ some i) (hf : Fr i s t) :
    CacheOk t :=
  h.same_conn hf.1 hf.2.1 hf.2.2.1 hf.2.2.2.1 hf.2.2.2.2.1 fun w hw' => by
    have := hf.2.2.2.2.2 w fun e => hw (e ▸ hw')
    simp only [Sys.conn, List.getD_eq_getElem?_getD, this]

/-- The frame cache is empty and no connection writes. -/
theorem CacheOk.empty {t : Sys} (hw : t.writer = Option.none) (hc : t.cache = []) (hh : t.cacheHw = 0)
    (hm : t.maxFrame.val = 0) : CacheOk t where
  eq := by rw [hc, hh]; rfl
  ge := by simp only [mf, hm, hh]; exact Nat.le_refl _
  top := by intro w h; rw [hw] at h; cases h
  none := fun _ => by simp only [mf, hm, hh]
  pub := by intro w _ _ _ _ h; rw [hw] at h; cases h
  rel := by intro w _ _ _ _ h; rw [hw] at h; cases h
  app := by intro w _ _ _ h; rw [hw] at h; cases h

macro "fr_tac" : tactic => `(tactic|
  (refine ⟨?_, ?_, ?_, ?_, ?_, ?_⟩ <;> (try intro _ _) <;>
   simp_all [Sys.setCk, Sys.updConn, setAt, List.getElem?_modify, ckptEnd, ckptStart,
     syncDbFail, releaseGuard, unlockRestart, Sys.ck]))

/-! ## The readers and the fsyncs -/

theorem cache_rload {s : Sys} (h : CacheOk s) (r : Nat) : CacheOk (rloadStep s r) :=
  h.same_conn rfl rfl rfl rfl rfl fun _ _ => rfl

theorem cache_rend {s : Sys} (h : CacheOk s) (r slot : Nat) : CacheOk (rendStep s r slot) :=
  h.same_conn rfl rfl rfl rfl rfl fun _ _ => rfl

theorem cache_rbegin {s : Sys} (h : CacheOk s) (hg : Guard s) (r mf nb ls : Nat) :
    CacheOk (rbeginStep s r mf nb ls).2 := by
  unfold rbeginStep
  dsimp only
  split
  all_goals first
    | (rename_i hm
       have hk := CkLoops.claim_read_slot_spec _ _ _ _ _ _ hg.len.1 hg.len.2 (Result.match.isOk.1 hm)
       obtain ⟨h1, -, -, -, -, -, -, -, h9, h10, -⟩ := hk
       exact h.same_conn rfl h9 h10 h1 rfl fun _ _ => rfl)
    | exact h

theorem cache_dlvTail {s : Sys} (h : CacheOk s) (w : Nat) (ok : Bool) : CacheOk (dlvTail s w ok) := by
  unfold dlvTail
  split
  · rename_i tx sp c b hj
    have hlt := lt_of_job (s := s) (i := w) (by rw [hj]; simp)
    refine h.congr rfl rfl rfl rfl rfl fun v _ => ?_
    by_cases hvw : v = w
    · subst hvw
      rw [conn_upd_self _ _ _ hlt]
      obtain ⟨hr, hp⟩ := complete_rp c (if ok then .Ok else .Err .Effect)
      refine ⟨by simp only [wtop, hj, hr], rfl, fun tx' sp' c' b' hj' hph => ?_⟩
      simp only [Job.core.injEq] at hj'
      obtain ⟨rfl, rfl, rfl, -⟩ := hj'
      refine ⟨c, b, hj, ?_⟩
      rcases hp with hp | hp
      · exact hp.symm
      · rw [hp] at hph; simp at hph
    · rw [conn_upd_ne _ _ _ _ hvw]; exact ⟨rfl, rfl, fun tx sp c b hj _ => ⟨c, b, hj, rfl⟩⟩
  · rename_i c ret hj
    have hlt := lt_of_job (s := s) (i := w) (by rw [hj]; simp)
    refine h.congr rfl rfl rfl rfl rfl fun v _ => ?_
    by_cases hvw : v = w
    · subst hvw
      rw [conn_upd_self _ _ _ hlt]
      refine ⟨by simp only [wtop, hj], rfl, fun tx' sp' c' b' hj' _ => ?_⟩
      simp at hj'
    · rw [conn_upd_ne _ _ _ _ hvw]; exact ⟨rfl, rfl, fun tx sp c b hj _ => ⟨c, b, hj, rfl⟩⟩
  · exact h

theorem cache_dlv {s : Sys} (h : CacheOk s) (j : Nat) (op : Op) (ok : Bool) : CacheOk (dlv s j op ok) := by
  unfold dlv
  refine cache_dlvTail ?_ _ _
  dsimp only
  split <;> exact h.same_conn rfl rfl rfl rfl rfl fun _ _ => rfl

/-! ## The connections that do not write -/

theorem cache_begin {s : Sys} (h : CacheOk s) {i : Nat} (tx : Tx) (hi : i < s.conns.length)
    (hw : s.writer = Option.none) : CacheOk (beginTx s i tx) := by
  have hn := h.none hw
  have hj : ((beginTx s i tx).conn i).job =
      .core tx (!(tx.spill.isEmpty && tx.undone.isEmpty)) (newCore (if tx.spill.isEmpty && tx.undone.isEmpty then commitCfg else appendCfg)) false := by
    simp only [beginTx]
    rw [show ∀ (t : Sys) w, Sys.conn { t with writer := w } i = t.conn i from fun _ _ => rfl,
      conn_upd_self _ _ _ hi]
  have hl : ((beginTx s i tx).conn i).localMax = s.maxFrame := by
    simp only [beginTx]
    rw [show ∀ (t : Sys) w, Sys.conn { t with writer := w } i = t.conn i from fun _ _ => rfl,
      conn_upd_self _ _ _ hi]
  have hr : (newCore (if tx.spill.isEmpty && tx.undone.isEmpty then commitCfg else appendCfg)).range = Option.none := by
    split <;> simp [newCore_commit, newCore_append]
  have hp : (newCore (if tx.spill.isEmpty && tx.undone.isEmpty then commitCfg else appendCfg)).phase ≠ .PublishCommit ∧
      (newCore (if tx.spill.isEmpty && tx.undone.isEmpty then commitCfg else appendCfg)).phase ≠ .ReleaseLocks ∧
      (newCore (if tx.spill.isEmpty && tx.undone.isEmpty then commitCfg else appendCfg)).phase ≠ .AwaitMarkSpilled ∧
      (newCore (if tx.spill.isEmpty && tx.undone.isEmpty then commitCfg else appendCfg)).phase ≠ .Done .Appended := by
    split <;> simp [newCore_commit, newCore_append]
  have hwr : (beginTx s i tx).writer = some i := rfl
  refine ⟨h.eq, h.ge, ?_, ?_, ?_, ?_, ?_⟩
  · intro w hw'
    rw [hwr, Option.some.injEq] at hw'
    subst hw'
    show s.cacheHw = wtop ((beginTx s i tx).conn i)
    simp only [wtop, hj, hl, hr, hn, mf, Option.map_none, Option.getD_none, Nat.max_def]
    split <;> omega
  · intro h'; rw [hwr] at h'; cases h'
  · intro w tx' sp' c b hw' hj' hph
    rw [hwr, Option.some.injEq] at hw'
    subst hw'
    rw [hj, Job.core.injEq] at hj'
    obtain ⟨-, -, rfl, -⟩ := hj'
    exact absurd hph hp.1
  · intro w tx' sp' c b hw' hj' hph
    rw [hwr, Option.some.injEq] at hw'
    subst hw'
    rw [hj, Job.core.injEq] at hj'
    obtain ⟨-, -, rfl, -⟩ := hj'
    exact absurd hph hp.2.1
  · intro w tx' c b hw' hj' hph
    rw [hwr, Option.some.injEq] at hw'
    subst hw'
    rw [hj, Job.core.injEq] at hj'
    obtain ⟨-, -, rfl, -⟩ := hj'
    rcases hph with hph | hph
    · exact absurd hph hp.2.2.1
    · exact absurd hph hp.2.2.2

theorem fr_ckptStart (s : Sys) (i : Nat) (m) (ret) : Fr i s (ckptStart s i m ret) := by
  fr_tac

theorem fr_ncore {sc z} {s : Sys} {B g P} {i tx sp c} (hG : G sc z s B g P) (hi : i < s.conns.length)
    (hw : s.writer ≠ some i) (hj : (s.conn i).job = .core tx sp c false) :
    Fr i s (coreStep gateOpts s i tx sp c).2 := by
  have hN : NJ B P (s.conn i).job := hG.oth i hi hw
  rw [hj] at hN
  obtain ⟨-, rfl, -, hpost⟩ := hN
  cases hpost with
  | d1 rg pg => rcases e_d1 s i tx rg pg with e | e <;> rw [e] <;> fr_tac
  | d2 rg pg r =>
    rcases e_d2 s i tx rg pg r with e | ⟨o, e⟩ <;> rw [e]
    · exact Fr.refl i s
    · fr_tac
  | d3 o rg pg r => rw [e_d3]; fr_tac

theorem fr_wck (s : Sys) (i c ret) : Fr i s (wckStep gateOpts s i c ret).2 := by
  unfold wckStep
  split
  all_goals first
    | (rename_i h
       have hk := wck_once_fr _ _ _ (Result.match.isOk.1 h)
       simp only [CkFr, Sys.ck] at hk
       simp only [wckEffect, ckptEnd, gateOpts, Bool.false_and, Bool.false_eq_true, ite_false]
       repeat' split
       all_goals first
         | (rename_i h2; unfold submitSync at h2; split at h2 <;> cases h2; fr_tac)
         | fr_tac)
    | exact Fr.refl i s

/-- A pager checkpoint step that does not finish a restart changes only connection
`i` and the parts of the state that `CacheOk` does not read. -/
theorem fr_pck {s : Sys} {i c ret}
    (hn : ¬(c.wal.restart_held = true ∧ (c.phase = wal_checkpoint.PagerCkptPhase.TruncateWal ∨
      c.phase = wal_checkpoint.PagerCkptPhase.Finalize)))
    (ht : c.phase = wal_checkpoint.PagerCkptPhase.TruncateWal → c.wal.restart_held = true) :
    ∀ x ∈ pckStep s i c ret, Fr i s x.2 := by
  intro x hx
  have hk : ∀ {o c' k}, wal_checkpoint.PagerCkptCore.step_once pagerCkInst c s.ck = ok (o, c', k) →
      CkC s.ck k ∧ (o = some (.Emit .TruncateWal) → c.phase = .TruncateWal) :=
    fun h => pck_once_c c s.ck hn _ h
  unfold pckStep at hx
  split at hx
  · rename_i h; have := (hk (Result.match.isOk.1 h)).1; simp only [CkC, Sys.ck] at this
    simp at hx; subst hx; fr_tac
  · rename_i h; have := (hk (Result.match.isOk.1 h)).1; simp only [CkC, Sys.ck] at this
    simp only [List.mem_append, List.mem_singleton] at hx
    rcases hx with hx | hx
    · subst hx; fr_tac
    · split at hx
      · simp at hx; obtain ⟨_, _, rfl⟩ := hx; fr_tac
      · simp at hx
  · rename_i h; have := (hk (Result.match.isOk.1 h)).2 rfl
    exact absurd ⟨ht this, .inl this⟩ hn
  all_goals first
    | (rename_i h; have := (hk (Result.match.isOk.1 h)).1; simp only [CkC, Sys.ck] at this
       simp at hx; subst hx; fr_tac)
    | (simp at hx; subst hx; exact Fr.refl i s)

/-- A pager checkpoint step that finishes a restart empties the frame cache and
sets the max frame to 0. -/
theorem pck_rst {s : Sys} {i c ret} (hr : c.wal.restart_held = true)
    (hp : c.phase = wal_checkpoint.PagerCkptPhase.TruncateWal ∨
      c.phase = wal_checkpoint.PagerCkptPhase.Finalize) :
    ∀ x ∈ pckStep s i c ret, x.2 = s ∨
      (x.2.writer = s.writer ∧ x.2.cache = [] ∧ x.2.cacheHw = 0 ∧ x.2.maxFrame.val = 0) := by
  intro x hx
  have hk : ∀ {o c' k}, wal_checkpoint.PagerCkptCore.step_once pagerCkInst c s.ck = ok (o, c', k) →
      k.maxFrame.val = 0 ∧ k.cache = [] ∧ k.cacheHw = 0 ∧ k.writer = s.writer :=
    fun h => pck_once_rst c s.ck hr hp _ h
  unfold pckStep at hx
  split at hx
  · rename_i h; have := hk (Result.match.isOk.1 h)
    simp at hx; subst hx; refine .inr ?_; simp_all [Sys.setCk, Sys.updConn]
  · rename_i h; have := hk (Result.match.isOk.1 h)
    simp only [List.mem_append, List.mem_singleton] at hx
    rcases hx with hx | hx
    · subst hx; refine .inr ?_; simp_all [Sys.setCk, Sys.updConn]
    · split at hx
      · simp at hx; obtain ⟨_, _, rfl⟩ := hx; refine .inr ?_; simp_all [Sys.setCk, Sys.updConn, syncDbFail]
      · simp at hx
  all_goals first
    | (rename_i h; have := hk (Result.match.isOk.1 h)
       cases hsf : s.syncFailed <;> simp [hsf] at hx <;>
       (first | subst hx | rcases hx with rfl | ⟨-, rfl | rfl⟩) <;>
       refine .inr ?_ <;>
       simp_all [Sys.setCk, Sys.updConn, ckptEnd, releaseGuard, unlockRestart])
    | (simp at hx; subst hx; exact .inl rfl)

theorem cache_pck {sc z} {s : Sys} {B g P} {i c ret} (hG : G sc z s B g P) (h : CacheOk s)
    (hi : i < s.conns.length) (hw : s.writer ≠ some i) (hj : (s.conn i).job = .pck c ret) :
    ∀ x ∈ pckStep s i c ret, CacheOk x.2 := by
  intro x hx
  obtain ⟨k, j, -, -, -, -, -, d6⟩ := hG.db
  have hinv : PckInv s k j c := by have := d6 i hi; rw [hj] at this; exact this
  obtain ⟨-, -, -, -, a5, a6⟩ := hinv
  by_cases hn : c.wal.restart_held = true ∧ (c.phase = wal_checkpoint.PagerCkptPhase.TruncateWal ∨
      c.phase = wal_checkpoint.PagerCkptPhase.Finalize)
  · rcases pck_rst hn.1 hn.2 x hx with e | ⟨h1, h2, h3, h4⟩
    · rw [e]; exact h
    · have hgh : c.wal.guard_held = true := by
        cases hg : c.wal.guard_held
        · have := (a5 hg).2.1; rw [hn.1] at this; cases this
        · rfl
      obtain ⟨-, -, -, b4, b5, -⟩ := a6 hgh
      have hck := (b4 (b5 hn.1).1 (fun _ => hn.1)).2.1
      exact CacheOk.empty (h1.trans (hG.guard.ckw hck).2) h2 h3 h4
  · have ht : c.phase = wal_checkpoint.PagerCkptPhase.TruncateWal → c.wal.restart_held = true := by
      intro hp
      cases hg : c.wal.guard_held
      · have := (a5 hg).2.2.2; rw [hp] at this; simp at this
      · exact (a6 hg).2.2.2.2.2.2.2.2 hp
    exact h.fr hw (fr_pck hn ht x hx)

end TursoProtocols.System.EndToEnd
