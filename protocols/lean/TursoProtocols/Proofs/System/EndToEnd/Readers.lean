import TursoProtocols.Proofs.System.EndToEnd.Main

/-! # Reader safety in every reachable state

`restart_safe`: the step that starts a new WAL generation runs with no active
reader. `reader_safe`: a reader on a read slot `k ≥ 1` with read mark `m` sees
a backfill count of at most `m`, and the database file and every WAL checkpoint
hold or copy no frame after `m`. `reader0_safe`: while a reader holds read slot
0, no checkpoint holds the guard, so no checkpoint copies frames.

These theorems bound counters (the backfill count, the read marks and the copy
range of each checkpoint) and the frames that the database file holds in each
state. `view_stable` (View.lean) states that the view of a reader on a slot
`k ≥ 1` stays the same across a run. -/

open Aeneas Aeneas.Std Result
open turso_protocols

namespace TursoProtocols.System.EndToEnd
open TursoProtocols.System TursoProtocols.System.Durability

theorem conn_job_of_ne_idle {s : Sys} {i : Nat} (h : (s.conn i).job ≠ .idle) : i < s.conns.length := by
  by_contra hi
  apply h
  simp [Sys.conn, List.getD_eq_getElem?_getD, hi]

/-- The restart is safe for readers: in every reachable state, while a
connection holds the read slots 1..4 for a restart, no reader holds a read slot
(not slot 0, and not a slot `k ≥ 1` with any mark). So the step that starts a
new WAL generation begins and ends with every reader idle. -/
theorem restart_safe {scripts : List (List Tx)} {pages errs ckpts : Nat} {reads : List Nat}
    {s s' : Sys} (hgd : GoodScripts scripts) (h : Reach scripts pages errs ckpts reads s)
    (hx : RestartStep s s') :
    ∀ r k m sn, (s.rdr r).st ≠ .active k m sn ∧ (s'.rdr r).st ≠ .active k m sn := by
  obtain ⟨B, g, P, hG⟩ := G_reach (step_keeps hgd) h
  obtain ⟨i, c, ret, l, hj, hrh, -, hl⟩ := hx
  have hi : i < s.conns.length := conn_job_of_ne_idle (by rw [hj]; simp)
  have hidle := G_restart_idle hG hi (by rw [hj]; exact hrh)
  have e : s'.rdrs = s.rdrs := pckStep_rdrs s i c ret _ hl
  intro r k m sn
  exact ⟨hidle r k m sn, by simp only [Sys.rdr, e]; exact hidle r k m sn⟩

/-- A reader on read slot `k ≥ 1` with read mark `m`, in every reachable state:
the slot still has mark `m`, the backfill count is at most `m`, the database
file (durable `kd`, page cache `j`) holds the frames of this WAL generation only
up to `j ≤ m` over the earlier generations `B`, and each WAL checkpoint core
after `Start` copies the frames `nbackfill + 1 .. max_frame` with
`max_frame ≤ m` (the `Backfill` effect copies `frameRange min_frame max_frame`
of the core, see `G_bf`). -/
theorem reader_safe {scripts : List (List Tx)} {pages errs ckpts : Nat} {reads : List Nat}
    {s : Sys} (hgd : GoodScripts scripts) (h : Reach scripts pages errs ckpts reads s)
    {r k m sn : Nat} (hst : (s.rdr r).st = .active k m sn) (hk : k ≠ 0) :
    (s.marks.getD k wal_read.READMARK_NOT_USED).val = m ∧ s.nbackfill ≤ m ∧
    (∃ B, ids B <+: s.written ∧ (∀ t ∈ B, InS scripts t) ∧ ∀ p : Nat, ∃ kd j, kd ≤ j ∧ j ≤ m ∧
      s.dbDur[p]? = (applyC ((s.wal.take kd).map cnt) (applyTxs (List.replicate pages 0) B))[p]? ∧
      (merge s.dbDur s.dbVol)[p]? =
        (applyC ((s.wal.take j).map cnt) (applyTxs (List.replicate pages 0) B))[p]?) ∧
    ∀ i c w ret, (s.conn i).job = .wck c w ret → c.phase ≠ .Start →
      c.min_frame.val = s.nbackfill + 1 ∧ c.max_frame.val ≤ m := by
  obtain ⟨B, g, P, hG⟩ := G_reach (step_keeps hgd) h
  have hok := hG.rd.ok _ (rdr_mem hst)
  rw [hst] at hok
  obtain ⟨h5, -, hm⟩ := hok
  have hm := hm hk
  have hk1 : 1 ≤ k := Nat.pos_of_ne_zero hk
  obtain ⟨kd, j, d1, d2, d3, d4, d5, d6⟩ := hG.db
  have hpos := (hG.rd.held (rdr_mem hst) hst).2
  have hjm : j ≤ m := hm ▸ d3.2 k hk1 h5 hpos
  have htake : ∀ x ≤ mf s, (flat P).take x = (s.wal.take x).map cnt := fun x hx => by
    rw [← hG.shape, ← List.map_take, List.take_take, Nat.min_eq_left hx]
  have hwB : ids B <+: s.written := by
    have hw := hG.wr
    simp only [ids, List.map_append] at hw ⊢
    exact (List.prefix_append _ _).trans hw
  refine ⟨hm, by omega, ⟨B, hwB, fun t ht => hG.pin t (List.mem_append_left _ ht), fun p => ?_⟩,
    fun i c w ret hj hp => ?_⟩
  · obtain ⟨kp, jp, -, h2, h3, h4, h5⟩ := d4 p
    exact ⟨kp, jp, h2, by omega, by rw [h4, htake kp (by have := d3.1; omega)],
      by rw [h5, htake jp (by have := d3.1; omega)]⟩
  · have hi : i < s.conns.length := conn_job_of_ne_idle (by rw [hj]; simp)
    have hinv := d6 i hi
    rw [hj] at hinv
    obtain ⟨-, -, -, -, -, -, -, a8⟩ := hinv
    obtain ⟨-, b2, -, b4, -⟩ := a8 hp
    exact ⟨b2, hm ▸ b4.2 k hk1 h5 hpos⟩

/-- A reader on read slot 0 reads only the database file, with mark equal to the
backfill count. In every reachable state while it holds slot 0, the checkpoint
lock is free and no connection holds the guard, so each WAL checkpoint core is
at `Start` (it has not taken the guard, so it copies no frame) and each pager
checkpoint core has no guard and backfilled nothing. -/
theorem reader0_safe {scripts : List (List Tx)} {pages errs ckpts : Nat} {reads : List Nat}
    {s : Sys} (hgd : GoodScripts scripts) (h : Reach scripts pages errs ckpts reads s)
    {r m sn : Nat} (hst : (s.rdr r).st = .active 0 m sn) :
    m = s.nbackfill ∧ s.ckptLock = false ∧ (∀ i, guardOf (s.conn i).job = false) ∧
    (∀ i c w ret, (s.conn i).job = .wck c w ret → c.phase = .Start) ∧
    (∀ i c ret, (s.conn i).job = .pck c ret → c.wal.guard_held = false ∧ c.wal.backfilled.val = 0) := by
  obtain ⟨B, g, P, hG⟩ := G_reach (step_keeps hgd) h
  have hok := hG.rd.ok _ (rdr_mem hst)
  rw [hst] at hok
  have hpos := (hG.rd.held (rdr_mem hst) hst).2
  have hcl : s.ckptLock = false := by
    cases e : s.ckptLock
    · rfl
    · exact absurd (hG.rd.lock e) hpos
  have hng : ∀ i, guardOf (s.conn i).job = false := fun i => by
    cases e : guardOf (s.conn i).job
    · rfl
    · have hi : i < s.conns.length := conn_job_of_ne_idle (by intro h0; rw [h0] at e; cases e)
      have := hG.guard.lock.2 ⟨i, hi, e⟩
      rw [hcl] at this; cases this
  obtain ⟨_, _, -, -, -, -, -, d6⟩ := hG.db
  refine ⟨hok.2.1 rfl, hcl, hng, fun i c w ret hj => ?_, fun i c ret hj => ?_⟩
  · have hi : i < s.conns.length := conn_job_of_ne_idle (by rw [hj]; simp)
    have hinv := d6 i hi
    rw [hj] at hinv
    obtain ⟨-, -, -, -, -, -, -, a8⟩ := hinv
    by_contra hp
    have := (a8 hp).1
    have hg := hng i
    rw [hj] at hg
    simp only [guardOf] at hg
    rw [hg] at this; cases this
  · have hi : i < s.conns.length := conn_job_of_ne_idle (by rw [hj]; simp)
    have hinv := d6 i hi
    rw [hj] at hinv
    have hg := hng i
    rw [hj] at hg
    simp only [guardOf] at hg
    exact ⟨hg, (hinv.2.2.2.2.1 hg).1⟩

/-- Across every step from a reachable state in which a reader keeps its slot,
the value that its mark stands for stays: the backfill count for slot 0, the
read mark of the slot for a slot `k ≥ 1`. -/
theorem reader_pinned {scripts : List (List Tx)} {pages errs ckpts : Nat} {reads : List Nat}
    {s s' : Sys} (hgd : GoodScripts scripts) (h : Reach scripts pages errs ckpts reads s)
    (hx : Step gateOpts s s') {r k m sn : Nat} (hst : (s.rdr r).st = .active k m sn)
    (hst' : (s'.rdr r).st = .active k m sn) :
    (k = 0 → s'.nbackfill = s.nbackfill) ∧
    (k ≠ 0 → (s'.marks.getD k wal_read.READMARK_NOT_USED).val =
      (s.marks.getD k wal_read.READMARK_NOT_USED).val) := by
  obtain ⟨B, g, P, hG⟩ := G_reach (step_keeps hgd) h
  obtain ⟨B', g', P', hG'⟩ := G_reach (step_keeps hgd) (h.tail hx)
  have hok := hG.rd.ok _ (rdr_mem hst)
  have hok' := hG'.rd.ok _ (rdr_mem hst')
  rw [hst] at hok
  rw [hst'] at hok'
  exact ⟨fun h0 => (hok'.2.1 h0).symm.trans (hok.2.1 h0),
    fun h0 => (hok'.2.2 h0).trans (hok.2.2 h0).symm⟩

/-- The pager checkpoint core emits `TruncateWal` only in phase `TruncateWal`. -/
theorem pck_emit_truncWal {c c' : wal_checkpoint.PagerCkptCore} {sh k : CkSh}
    (h : wal_checkpoint.PagerCkptCore.step_once pagerCkInst c sh =
      ok (some (.Emit .TruncateWal), c', k)) :
    c.phase = .TruncateWal := by
  rcases c with ⟨ph, cfg, w, r⟩
  cases ph <;> try rfl
  case LockRestart =>
    exfalso
    simp only [wal_checkpoint.PagerCkptCore.step_once, pagerCkInst] at h
    obtain ⟨⟨b, sh1⟩, -, h⟩ := (TursoProtocols.Proofs.bind_eq_ok _ _ _).1 h
    cases b <;> simp [wal_checkpoint.PagerCkptCore.fail_with, is_truncate_eq] at h
    all_goals (split_ifs at h <;> simp at h)
  all_goals
    rcases w with ⟨wm, tot, bf, rh, gh⟩
    rcases r with _ | ⟨_ | _⟩ <;> cases rh <;> cases gh <;>
    simp [wal_checkpoint.PagerCkptCore.step_once, wal_checkpoint.PagerCkptCore.emit,
      wal_checkpoint.PagerCkptCore.take_result, wal_checkpoint.PagerCkptCore.fail_with,
      wal_checkpoint.PagerCkptCore.after_publish, core.option.Option.take,
      core.option.Option.expect, is_truncate_eq, restarts_log_eq, pagerCkInst, massert,
      wal_checkpoint.PagerCkptCore.finish_restart, wal_checkpoint.finish_restart, restartInst] at h <;>
    split_ifs at h <;> simp_all

/-- At a reachable state, no WAL fsync is in flight when the pager checkpoint
core of connection `i` emits `TruncateWal`: that core holds the restart, so it
holds the guard and keeps out the writer; the owner of an fsync is the writer
or a WAL checkpoint core that holds the guard. -/
theorem truncate_no_fsync {scripts : List (List Tx)} {pages errs ckpts : Nat} {reads : List Nat}
    {s : Sys} (hgd : GoodScripts scripts) (h : Reach scripts pages errs ckpts reads s)
    {i : Nat} {c c' : wal_checkpoint.PagerCkptCore} {ret : Option (Tx × wal_commit.CommitCore)}
    {k : CkSh} (hj : (s.conn i).job = .pck c ret)
    (he : wal_checkpoint.PagerCkptCore.step_once pagerCkInst c s.ck =
      ok (some (.Emit .TruncateWal), c', k)) :
    s.ops = [] := by
  obtain ⟨B, g, P, hG⟩ := G_reach (step_keeps hgd) h
  have hp := pck_emit_truncWal he
  have hi : i < s.conns.length := conn_job_of_ne_idle (by rw [hj]; simp)
  obtain ⟨k0, j0, -, -, -, -, -, d6⟩ := hG.db
  have hinv : PckInv s k0 j0 c := by have := d6 i hi; rw [hj] at this; exact this
  have hgh := pckInv_guard hinv (by rw [hp]; simp) (by rw [hp]; simp)
  obtain ⟨-, -, -, b4, b5, -, -, -, b9⟩ := hinv.2.2.2.2.2 hgh
  have hrh := b9 hp
  have hcw := (b4 (b5 hrh).1 (fun _ => hrh)).2.1
  have hwn := (hG.guard.ckw hcw).2
  refine List.eq_nil_iff_forall_not_mem.2 fun op hop => ?_
  obtain ⟨ho, hb⟩ := hG.ops.2 op hop
  rcases hb with ⟨hw, -⟩ | ⟨-, cw, retw, hjw⟩
  · rw [hwn] at hw; cases hw
  · have hwi := d6 op.owner ho
    rw [hjw] at hwi
    obtain ⟨-, -, -, -, -, a6, -, a8⟩ := hwi
    have hgw : guardOf (s.conn op.owner).job = true := by
      rw [hjw]; exact (a8 (by rw [(a6 rfl).1]; simp)).1
    have hgi : guardOf (s.conn i).job = true := by rw [hj]; exact hgh
    have heq := hG.guard.one _ ho _ hi hgw hgi
    rw [heq, hj] at hjw
    cases hjw

end TursoProtocols.System.EndToEnd
