import TursoProtocols.Proofs.System.EndToEnd.Readers

/-! # The view of a reader stays the same

`view_stable`: while a reader on a read slot `k ≥ 1` stays active with the same
slot and read mark, the database that it reads (the database file with the WAL
frames `1..snapshot` on top, the last write of each page wins) is the same in
each state, and it is the database after a prefix of the written transactions.

`view0_stable`: while a reader on read slot 0 stays active with the same read
mark, the database file that it reads is the same in each state. -/

open Aeneas Aeneas.Std Result
open turso_protocols turso_protocols.wal_commit

namespace TursoProtocols.System.EndToEnd
open TursoProtocols.System TursoProtocols.System.Durability

attribute [local simp] CommitCore.step_once CommitCore.emit CommitCore.take_result
  CommitCore.after_sync CommitCore.after_header CommitCore.sync_error CommitCore.committed_range
  CommitCore.complete core.option.Option.expect core.option.Option.take
  core.option.Option.is_some core.option.Option.is_none System.inst lift bind_tc_eq
  Sys.updConn

theorem step_once_rdrs {c : CommitCore} {s : Sys} {o c' s'}
    (h : CommitCore.step_once System.inst c s = ok (o, c', s')) : s'.rdrs = s.rdrs := by
  rcases c with ⟨ph, cfg, _ | rng, pg, res⟩ <;>
    cases ph <;> rcases res with _ | (_ | d | n | e) <;> crunch h <;> simp_all

/-- The commit core gives `Done` only at the phase `Done`, and then it does not
change the state. -/
theorem step_once_done {c : CommitCore} {s : Sys} {a c' s'}
    (h : CommitCore.step_once System.inst c s = ok (some (.Done a), c', s')) : s' = s := by
  rcases c with ⟨ph, cfg, _ | rng, pg, res⟩ <;>
    cases ph <;> rcases res with _ | (_ | d | n | e) <;> crunch h <;> simp_all

theorem foldl_rdrs {α : Type} (f : Sys → α → Sys) (hf : ∀ s a, (f s a).rdrs = s.rdrs) :
    ∀ (l : List α) (s : Sys), (l.foldl f s).rdrs = s.rdrs := by
  intro l
  induction l with
  | nil => intro s; rfl
  | cons a l ih => intro s; rw [List.foldl_cons, ih, hf]

theorem writeFrames_rdrs (s : Sys) (first : Nat) (pages : List Nat) (v : Nat) (commit : Bool) :
    (writeFrames s first pages v commit).rdrs = s.rdrs := by
  unfold writeFrames; dsimp only; apply foldl_rdrs; intro _ _; rfl

theorem effect_rdrs (s : Sys) (i tx sp c e) : (effect s i tx sp c e).rdrs = s.rdrs := by
  unfold effect
  split <;> (repeat' split) <;> first
    | rfl
    | (simp only [Sys.updConn]; done)
    | (simp only [Sys.updConn, writeFrames_rdrs, cacheFold_rdrs]; done)
    | (rename_i h; unfold submitSync at h; split at h <;> cases h; rfl)

theorem coreStep_rdrs (o : Opts) (s : Sys) (i tx sp c) : (coreStep o s i tx sp c).2.rdrs = s.rdrs := by
  unfold coreStep
  cases e : CommitCore.step_once System.inst c { s with cur := i } with
  | ret v =>
    obtain ⟨o', c', s'⟩ := v
    have h : s'.rdrs = s.rdrs := step_once_rdrs (s := { s with cur := i }) e
    simp only [Result.match.ok]
    split <;> first
      | rfl
      | (rename_i heq; simp only [MatchResult.ok.injEq, Prod.mk.injEq] at heq
         obtain ⟨-, -, rfl⟩ := heq; (repeat' split) <;> simp only [Sys.updConn, effect_rdrs, h, rollbackTx_eq, rollbackSavepoint_rdrs])
  | vis _ _ => simp only [Result.match.vis]
  | div => simp only [Result.match.div]

theorem ite_rdrs (c : Prop) [Decidable c] (a b : Sys) {r : List Rdr} (ha : a.rdrs = r) (hb : b.rdrs = r) :
    (if c then a else b).rdrs = r := by
  split <;> assumption

/-- Each step that is not a step of a reader connection keeps the reader
connections. -/
theorem succs_rdrs {s : Sys} {x : Label × Sys} (hx : x ∈ succs gateOpts s) :
    x ∈ rdrSuccs s ∨ x.2.rdrs = s.rdrs := by
  unfold succs at hx
  simp only [List.mem_append, List.mem_flatMap, List.mem_range] at hx
  rcases hx with (⟨i, hi, hx⟩ | ⟨j, hj, hx⟩) | hx
  · right
    split at hx
    · rcases List.mem_append.1 hx with hx | hx
      · split at hx
        · split at hx
          · rw [List.mem_singleton] at hx; subst hx; rfl
          · simp at hx
        · simp at hx
      · split at hx
        · obtain ⟨m, -, rfl⟩ := List.mem_map.1 hx; rfl
        · simp at hx
    · rw [List.mem_singleton] at hx; subst hx; exact coreStep_rdrs _ _ _ _ _ _
    · simp at hx
    · simp at hx
    · rw [List.mem_singleton] at hx; subst hx; exact wckStep_rdrs _ _ _ _ _
    · exact pckStep_rdrs _ _ _ _ _ hx
  · right
    simp only [gateOpts] at hx
    split at hx
    · rcases List.mem_append.1 hx with hx | hx
      · split at hx
        · rw [List.mem_singleton] at hx; subst hx; rfl
        · simp at hx
      · repeat' split at hx
        all_goals first
          | (simp at hx; done)
          | (rw [List.mem_singleton] at hx; subst hx; (try dsimp only) <;> (try (repeat' split)) <;> (try simp only [Sys.updConn]) <;> (try exact ite_rdrs _ _ _ rfl rfl))
    · rw [List.mem_singleton] at hx; subst hx; (try dsimp only) <;> (try (repeat' split)) <;> (try simp only [Sys.updConn]) <;> (try exact ite_rdrs _ _ _ rfl rfl)
  · left; exact hx

theorem rdr_updRdr (s : Sys) (r r' : Nat) (f : Rdr → Rdr) :
    (s.updRdr r f).rdr r' = if r = r' ∧ r' < s.rdrs.length then f (s.rdr r') else s.rdr r' := by
  by_cases h : r = r'
  · subst h
    by_cases hl : r < s.rdrs.length
    · simp [Sys.updRdr, Sys.rdr, setAt, List.getD_eq_getElem?_getD, hl]
    · simp [Sys.updRdr, Sys.rdr, setAt, List.getD_eq_getElem?_getD, hl]
  · simp [Sys.updRdr, Sys.rdr, setAt, List.getD_eq_getElem?_getD, h]

/-- After `rbeginStep s r'` on a loaded snapshot, an active reader was active
with the same state, or it is `r'`, which has just started: the claim succeeds
only on a snapshot that is still the shared one, so its snapshot is the max
frame of `s`, and the mark of a slot `k ≥ 1` is at most the snapshot
(`CrsPost`). -/
theorem rbegin_rdr {sc z} {s : Sys} {B g P} (hG : G sc z s B g P) {r' r k m sn mf0 nb0 ls0 : Nat}
    (hld : (s.rdr r').st = .loaded mf0 nb0 ls0)
    (h : ((rbeginStep s r' mf0 nb0 ls0).2.rdr r).st = .active k m sn) :
    (s.rdr r).st = .active k m sn ∨
      ((∃ a b c, (s.rdr r).st = .loaded a b c) ∧ sn = mf s ∧ (k ≠ 0 → m ≤ sn)) := by
  unfold rbeginStep at h
  dsimp only at h
  generalize hu : (s.maxFrame.val == mf0 && s.nbackfill == nb0 && lastSeq s == ls0) = u at h
  have hmf : u = true → mf0 = s.maxFrame.val := by
    intro h1
    rw [← hu] at h1
    simp only [Bool.and_eq_true, beq_iff_eq] at h1
    exact h1.1.1.symm
  cases e : wal_read.claim_read_slot (readSlotsInst u) s.ck (u64 mf0) (u64 nb0) with
  | ret v =>
    obtain ⟨res, k'⟩ := v
    have hk := CkLoops.claim_read_slot_spec u _ _ _ _ _ hG.guard.len.1 hG.guard.len.2 e
    rw [e] at h
    rcases res with _ | _ | i
    · simp only [Result.match.ok, rdr_updRdr] at h
      split at h
      · cases h
      · exact .inl h
    · obtain ⟨-, -, -, -, hut⟩ := hk.2.2.2.2.2.2.2.1
      simp only [Result.match.ok, rdr_updRdr] at h
      split at h
      · rename_i hc
        obtain ⟨rfl, rfl, rfl⟩ := RSt.active.inj h
        exact .inr ⟨⟨_, _, _, hc.1 ▸ hld⟩, hmf hut, fun h0 => absurd rfl h0⟩
      · exact .inl h
    · obtain ⟨-, -, -, -, hle, -, hut⟩ := hk.2.2.2.2.2.2.2.1
      have hv : (u64 mf0).val = mf0 := by rw [hmf hut, u64_val_self]
      simp only [Result.match.ok, rdr_updRdr] at h
      split at h
      · rename_i hc
        obtain ⟨rfl, rfl, rfl⟩ := RSt.active.inj h
        exact .inr ⟨⟨_, _, _, hc.1 ▸ hld⟩, hmf hut, fun _ => hv ▸ hle⟩
      · exact .inl h
  | vis _ _ => rw [e] at h; exact .inl h
  | div => rw [e] at h; exact .inl h

/-- After one step, an active reader was active with the same slot, mark and
snapshot, or it has just started: its snapshot is the max frame of the earlier
state, and the mark of a slot `k ≥ 1` is at most the snapshot. -/
theorem succs_rdr {sc z} {s : Sys} {B g P} (hG : G sc z s B g P) {x : Label × Sys}
    (hx : x ∈ succs gateOpts s) {r k m sn : Nat} (h : (x.2.rdr r).st = .active k m sn) :
    (s.rdr r).st = .active k m sn ∨
      ((∃ a b c, (s.rdr r).st = .loaded a b c) ∧ sn = mf s ∧ (k ≠ 0 → m ≤ sn)) := by
  rcases succs_rdrs hx with hx | e
  · simp only [rdrSuccs, List.mem_flatMap, List.mem_range] at hx
    obtain ⟨r', -, hx⟩ := hx
    split at hx
    · split at hx
      · simp at hx
      · rw [List.mem_singleton] at hx; subst hx
        left
        simp only [rloadStep, rdr_updRdr] at h
        split at h
        · cases h
        · exact h
    · rename_i hld
      rw [List.mem_singleton] at hx; subst hx; exact rbegin_rdr hG hld h
    · rw [List.mem_singleton] at hx; subst hx
      left
      simp only [rendStep, rdr_updRdr] at h
      split at h
      · cases h
      · exact h
  · left; simpa only [Sys.rdr, e] using h

/-- The snapshot invariant for the current generation `P`: an active reader on a
slot `k ≥ 1` has a read mark at most its snapshot, and the snapshot of each
active reader is the end of the frames of a prefix `Q` of `P`. -/
def SnapInv (s : Sys) (P : List Tx) : Prop :=
  ∀ r k m sn, (s.rdr r).st = .active k m sn → (k ≠ 0 → m ≤ sn) ∧ ∃ Q, Q <+: P ∧ (flat Q).length = sn

theorem snap_reach {scripts : List (List Tx)} {pages errs ckpts : Nat} {reads : List Nat}
    {s : Sys} (hgd : GoodScripts scripts) (h : Reach scripts pages errs ckpts reads s) :
    ∃ B g P, G scripts (List.replicate pages 0) s B g P ∧ SnapInv s P := by
  induction h with
  | refl =>
    refine ⟨[], 0, [], G_init scripts pages errs ckpts reads, fun r k m sn hst => ?_⟩
    have : ((init scripts pages errs ckpts reads).rdr r).st = .idle := by
      unfold Sys.rdr init
      simp only [List.getD_eq_getElem?_getD, List.getElem?_map]
      cases reads[r]? <;> rfl
    rw [this] at hst; cases hst
  | tail hr hn ih =>
    obtain ⟨B, g, P, hG, hS⟩ := ih
    obtain ⟨l, hl⟩ := hn
    obtain ⟨B', g', P', hgh, hG'⟩ := step_keeps_gh hgd _ B g P _ (gate_reach hr) hG hl
    refine ⟨B', g', P', hG', fun r k m sn hst => ?_⟩
    rcases hgh with ⟨-, hp⟩ | hid
    · rcases succs_rdr hG hl hst with h0 | ⟨-, hsn, hm⟩
      · obtain ⟨a, Q, hQ, hq⟩ := hS r k m sn h0
        exact ⟨a, Q, hQ.trans hp, hq⟩
      · exact ⟨hm, P, hp, by rw [hG.lenP, hsn]⟩
    · exact absurd hst ((hid r k m sn).2)

/-- In a state with `G`, the view of a reader on slot `k ≥ 1` with mark `m ≤ sn`,
whose snapshot `sn` ends the frames of a prefix `Q` of `P`, is the database after
the transactions `B ++ Q`. The database file holds the frames up to `j ≤ m`
(`TgtLe`), so the WAL frames `1..sn` cover each page that it changed. -/
theorem view_of_G {sc z} {s : Sys} {B g P} (hG : G sc z s B g P) {k m sn : Nat}
    (hk : k ≠ 0) (h5 : k < 5) (hpos : s.slotR.getD k 0 ≠ 0)
    (hmk : (s.marks.getD k wal_read.READMARK_NOT_USED).val = m) (hmsn : m ≤ sn) {Q : List Tx} (hQ : Q <+: P) (hsn : (flat Q).length = sn) :
    view s sn = applyTxs z (B ++ Q) := by
  obtain ⟨kd, j, d1, d2, d3, d4, d5, d6⟩ := hG.db
  have hjm : j ≤ m := hmk ▸ d3.2 k (Nat.pos_of_ne_zero hk) h5 hpos
  have hfq : flat Q <+: flat P := by
    obtain ⟨t, rfl⟩ := hQ; exact ⟨flat t, by simp [flat]⟩
  have hsnP : sn ≤ mf s := hG.lenP ▸ hsn ▸ hfq.length_le
  have htake : (flat P).take sn = (s.wal.take sn).map cnt := by
    rw [← hG.shape, ← List.map_take, List.take_take, Nat.min_eq_left hsnP]
  have hq : (flat P).take sn = flat Q := by rw [← hsn]; exact (List.prefix_iff_eq_take.1 hfq).symm
  unfold view
  rw [← htake, d4.file (by omega : j ≤ sn), hq, applyC_flat, applyTxs_append]

/-- View stability: take a reachable state `s` with a reader `r` on read slot
`k ≥ 1` with read mark `m` and snapshot `sn`, and a run from `s` to `s'` in which
`r` stays active on slot `k` with mark `m`. Then `r` keeps the snapshot `sn`, its
view (the database file with the WAL frames `1..sn` on top) is the same in `s`
and `s'`, and this view is the database after a prefix `S` of the written
transactions. -/
theorem view_stable {scripts : List (List Tx)} {pages errs ckpts : Nat} {reads : List Nat}
    {s s' : Sys} (hgd : GoodScripts scripts) (h : Reach scripts pages errs ckpts reads s)
    {r k m sn : Nat} (hst : (s.rdr r).st = .active k m sn) (hk : k ≠ 0)
    (hseg : Relation.ReflTransGen (StepA r k m) s s') :
    (s'.rdr r).st = .active k m sn ∧ view s' sn = view s sn ∧
    ∃ S, view s sn = applyTxs (List.replicate pages 0) S ∧ ids S <+: s.written ∧
      ∀ t ∈ S, InS scripts t := by
  obtain ⟨B, g, P, hG, hS⟩ := snap_reach hgd h
  obtain ⟨hmsn, Q, hQ, hsn⟩ := hS r k m sn hst
  have key : ∀ t, Relation.ReflTransGen (StepA r k m) s t →
      Reach scripts pages errs ckpts reads t ∧ (t.rdr r).st = .active k m sn ∧
      ∃ g' P', P <+: P' ∧ G scripts (List.replicate pages 0) t B g' P' := by
    intro t ht
    induction ht with
    | refl => exact ⟨h, hst, g, P, List.prefix_refl _, hG⟩
    | tail _ hn ih =>
      obtain ⟨hr, ha, g', P', hp, hG'⟩ := ih
      obtain ⟨⟨l, hl⟩, sn', ha'⟩ := hn
      have e : sn' = sn := by
        rcases succs_rdr hG' hl ha' with h0 | ⟨⟨_, _, _, h0⟩, -⟩
        · rw [ha] at h0; cases h0; rfl
        · rw [ha] at h0; cases h0
      subst e
      obtain ⟨B'', g'', P'', hgh, hG''⟩ := step_keeps_gh hgd _ B g' P' _ (gate_reach hr) hG' hl
      rcases hgh with ⟨rfl, hp'⟩ | hid
      · exact ⟨hr.tail ⟨l, hl⟩, ha', g'', P'', hp.trans hp', hG''⟩
      · exact absurd ha ((hid r k m _).1)
  have vw : ∀ t, Relation.ReflTransGen (StepA r k m) s t →
      view t sn = applyTxs (List.replicate pages 0) (B ++ Q) := fun t ht => by
    obtain ⟨-, ha, g', P', hp, hG'⟩ := key t ht
    have hok := hG'.rd.ok _ (rdr_mem ha)
    rw [ha] at hok
    obtain ⟨h5, -, hm⟩ := hok
    exact view_of_G hG' hk h5 (hG'.rd.held (rdr_mem ha) ha).2 (hm hk) (hmsn hk) (hQ.trans hp) hsn
  refine ⟨(key s' hseg).2.1, by rw [vw s' hseg, vw s .refl], B ++ Q, vw s .refl, ?_, ?_⟩
  · exact (((List.prefix_append_right_inj B).2 hQ).map _).trans hG.wr
  · exact fun t ht => hG.pin t (by
      rcases List.mem_append.1 ht with ht | ht
      · exact List.mem_append_left _ ht
      · exact List.mem_append_right _ (hQ.subset ht))

/-! ## The view of a reader on read slot 0 -/

theorem step_once_db {c : CommitCore} {s : Sys} {o c' s'}
    (h : CommitCore.step_once System.inst c s = ok (o, c', s')) :
    (s'.dbDur, s'.dbVol) = (s.dbDur, s.dbVol) := by
  rcases c with ⟨ph, cfg, _ | rng, pg, res⟩ <;>
    cases ph <;> rcases res with _ | (_ | d | n | e) <;> crunch h <;> simp_all

theorem writeFrames_db (s : Sys) (first : Nat) (pages : List Nat) (v : Nat) (commit : Bool) :
    ((writeFrames s first pages v commit).dbDur, (writeFrames s first pages v commit).dbVol) =
      (s.dbDur, s.dbVol) := by
  unfold writeFrames; dsimp only
  generalize List.range pages.length = l
  induction l generalizing s with
  | nil => rfl
  | cons a l ih => exact ih _

theorem effect_db (s : Sys) (i tx sp c e) :
    ((effect s i tx sp c e).dbDur, (effect s i tx sp c e).dbVol) = (s.dbDur, s.dbVol) := by
  unfold effect
  split <;> (repeat' split) <;> first
    | rfl
    | (simp only [Sys.updConn]; done)
    | (simp only [Sys.updConn, writeFrames_db, cacheFold_dbDur, cacheFold_dbVol]; done)
    | (rename_i h; unfold submitSync at h; split at h <;> cases h; rfl)

theorem coreStep_db (o : Opts) (s : Sys) (i tx sp c) :
    ((coreStep o s i tx sp c).2.dbDur, (coreStep o s i tx sp c).2.dbVol) = (s.dbDur, s.dbVol) := by
  unfold coreStep
  cases e : CommitCore.step_once System.inst c { s with cur := i } with
  | ret v =>
    obtain ⟨o', c', s'⟩ := v
    have h := step_once_db (s := { s with cur := i }) e
    simp only [Result.match.ok]
    split <;> first
      | rfl
      | (rename_i heq; simp only [MatchResult.ok.injEq, Prod.mk.injEq] at heq
         obtain ⟨-, -, rfl⟩ := heq; (repeat' split) <;> simp only [Sys.updConn, effect_db, h, rollbackTx_eq, rollbackSavepoint_dbDur, rollbackSavepoint_dbVol])
  | vis _ _ => simp only [Result.match.vis]
  | div => simp only [Result.match.div]

/-- Each step that is not a step of a WAL or pager checkpoint core keeps the
database file. -/
theorem succs_db {s : Sys} {x : Label × Sys} (hx : x ∈ succs gateOpts s) :
    (x.2.dbDur, x.2.dbVol) = (s.dbDur, s.dbVol) ∨
    (∃ i c ret, (s.conn i).job = .wck c false ret ∧ x = wckStep gateOpts s i c ret) ∨
    (∃ i c ret, (s.conn i).job = .pck c ret ∧ x ∈ pckStep s i c ret) := by
  unfold succs at hx
  simp only [List.mem_append, List.mem_flatMap, List.mem_range] at hx
  rcases hx with (⟨i, hi, hx⟩ | ⟨j, hj, hx⟩) | hx
  · split at hx
    · left
      rcases List.mem_append.1 hx with hx | hx
      · split at hx
        · split at hx
          · rw [List.mem_singleton] at hx; subst hx; rfl
          · simp at hx
        · simp at hx
      · split at hx
        · obtain ⟨m, -, rfl⟩ := List.mem_map.1 hx; rfl
        · simp at hx
    · left; rw [List.mem_singleton] at hx; subst hx; exact coreStep_db _ _ _ _ _ _
    · simp at hx
    · simp at hx
    · rename_i heq; right; left; rw [List.mem_singleton] at hx; exact ⟨i, _, _, heq, hx⟩
    · rename_i heq; right; right; exact ⟨i, _, _, heq, hx⟩
  · left
    simp only [gateOpts] at hx
    split at hx
    · rcases List.mem_append.1 hx with hx | hx
      · split at hx
        · rw [List.mem_singleton] at hx; subst hx; rfl
        · simp at hx
      · repeat' split at hx
        all_goals first
          | (simp at hx; done)
          | (rw [List.mem_singleton] at hx; subst hx; rfl)
    · rw [List.mem_singleton] at hx; subst hx; dsimp only
      repeat' split
      all_goals simp [Sys.updConn, apply_ite]
  · left
    simp only [rdrSuccs, List.mem_flatMap, List.mem_range] at hx
    obtain ⟨r', -, hx⟩ := hx
    split at hx
    · split at hx
      · simp at hx
      · rw [List.mem_singleton] at hx; subst hx; rfl
    · rw [List.mem_singleton] at hx; subst hx; unfold rbeginStep; dsimp only; split <;> rfl
    · rw [List.mem_singleton] at hx; subst hx; rfl

/-- A WAL checkpoint core at `Start` keeps the database file while a reader
holds read slot 0: it finishes with nothing to copy, or `acquire_guard` fails. -/
theorem wck_start_db {sc z} {s : Sys} {B g P} {i c ret} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hj : (s.conn i).job = .wck c false ret)
    (hp : c.phase = .Start) (hR : s.slotR.getD 0 0 ≠ 0) :
    ((wckStep gateOpts s i c ret).2.dbDur, (wckStep gateOpts s i c ret).2.dbVol) =
      (s.dbDur, s.dbVol) := by
  obtain ⟨k, j, d1, d2, d3, d4, d5, d6⟩ := hG.db
  have hinv := d6 i hi
  rw [hj] at hinv
  obtain ⟨a1, a2, a3, -, -, -, a7, -⟩ := hinv
  rcases c with ⟨ph, cfg, mn, mx, wm, gh, res⟩
  obtain ⟨hres, hgh⟩ := a7 hp
  simp only at hp hres hgh a1 a2 a3
  subst hp hres hgh
  have hnb : s.nbackfill ≤ s.maxFrame.val := by have := d3.1; unfold mf at this; omega
  have hNB : (u64 s.nbackfill).val = s.nbackfill := by
    have := s.maxFrame.bv.isLt
    show (BitVec.ofNat 64 s.nbackfill).toNat = _
    simp only [BitVec.toNat_ofNat]
    exact Nat.mod_eq_of_lt (by have : s.maxFrame.val = s.maxFrame.bv.toNat := rfl; omega)
  have hR0 : s.slotR[0]?.getD 0 ≠ 0 := by simpa [List.getD_eq_getElem?_getD] using hR
  by_cases hD : s.maxFrame.val ≤ s.nbackfill ∧ restarts cfg.mode = false
  · have e : wal_checkpoint.WalCkptCore.step_once walCkInst ⟨.Start, cfg, mn, mx, wm, false, none⟩ s.ck =
        ok (some (.Done ⟨s.maxFrame, u64 s.nbackfill, 0#u64, false, false⟩),
          ⟨.Done, cfg, mn, mx, wm, false, none⟩, s.ck) := by
      simp [wal_checkpoint.WalCkptCore.step_once, wal_checkpoint.WalCkptCore.start, wal_checkpoint.WalCkptCore.finish, walCkInst, Sys.ck,
        restarts_log_eq, a2, hNB, Nat.not_lt.mpr hD.1, hD.2]
    simp only [wckStep, e, Result.match.ok]
    rfl
  · have e : wal_checkpoint.WalCkptCore.step_once walCkInst ⟨.Start, cfg, mn, mx, wm, false, none⟩ s.ck =
        ok (some (.Failed .Busy), ⟨.Failed, cfg, mn, mx, wm, false, none⟩, s.ck) := by
      by_cases hle : s.maxFrame.val ≤ s.nbackfill
      · have hr : restarts cfg.mode = true := by
          cases h : restarts cfg.mode
          · exact absurd ⟨hle, h⟩ hD
          · rfl
        simp [wal_checkpoint.WalCkptCore.step_once, wal_checkpoint.WalCkptCore.start, wal_checkpoint.WalCkptCore.fail_with, walCkInst, Sys.ck,
          restarts_log_eq, requires_all_eq, a2, hr, hR0]
      · simp [wal_checkpoint.WalCkptCore.step_once, wal_checkpoint.WalCkptCore.start, wal_checkpoint.WalCkptCore.fail_with, walCkInst, Sys.ck,
          requires_all_eq, a2, hNB, hle, hR0]
    simp only [wckStep, e, Result.match.ok]
    rfl

/-- A pager checkpoint core without the guard keeps the database file: it is at
`Start` with nothing backfilled, so it goes to `Finalize` and emits no `SyncDb`,
or it is at `Finalize` and ends. -/
theorem pck_noguard_db {sc z} {s : Sys} {B g P} {i c ret} (hG : G sc z s B g P)
    (hi : i < s.conns.length) (hj : (s.conn i).job = .pck c ret) (hgh : c.wal.guard_held = false) :
    ∀ x ∈ pckStep s i c ret, (x.2.dbDur, x.2.dbVol) = (s.dbDur, s.dbVol) := by
  obtain ⟨k, j, -, -, -, -, -, d6⟩ := hG.db
  have hinv : PckInv s k j c := by have := d6 i hi; rw [hj] at this; exact this
  obtain ⟨hbf, hrh, htr, hp⟩ := hinv.2.2.2.2.1 hgh
  rcases c with ⟨ph, cfg, w, res⟩
  simp only at hbf hrh htr hp hgh
  intro x hx
  rcases hp with rfl | rfl
  · have hbf' : w.backfilled = 0#u64 := by scalar_tac
    have htr' : isTrunc cfg.mode = false := by
      cases h : isTrunc cfg.mode
      · rfl
      · have := restarts_of_isTrunc h; rw [htr] at this; cases this
    have e : wal_checkpoint.PagerCkptCore.step_once pagerCkInst ⟨.Start, cfg, w, res⟩ s.ck =
        ok (none, ⟨.Finalize, cfg, w, res⟩, s.ck) := by
      simp [wal_checkpoint.PagerCkptCore.step_once, wal_checkpoint.PagerCkptCore.after_publish,
        is_truncate_eq, restarts_log_eq, htr, htr', hbf']
    simp only [pckStep, e, Result.match.ok, List.mem_singleton] at hx
    subst hx; rfl
  · have e : wal_checkpoint.PagerCkptCore.step_once pagerCkInst ⟨.Finalize, cfg, w, res⟩ s.ck =
        ok (some .Done, ⟨.Done, cfg, w, res⟩, s.ck) := by
      simp [wal_checkpoint.PagerCkptCore.step_once, wal_checkpoint.PagerCkptCore.finish_restart, hrh, hgh]
    simp only [pckStep, e, Result.match.ok, List.mem_singleton] at hx
    subst hx; rfl

/-- View stability on read slot 0: take a reachable state `s` with a reader `r`
on read slot 0 with mark `m` and snapshot `sn`, and a run from `s` to `s'` in
which `r` stays active on slot 0 with mark `m`. Then `r` keeps the snapshot `sn`
and the database file (the view of a reader on slot 0) is the same in `s` and
`s'`. In each state of the run no checkpoint holds the guard (`reader0_safe`),
so no step writes the database file. -/
theorem view0_stable {scripts : List (List Tx)} {pages errs ckpts : Nat} {reads : List Nat}
    {s s' : Sys} (hgd : GoodScripts scripts) (h : Reach scripts pages errs ckpts reads s)
    {r m sn : Nat} (hst : (s.rdr r).st = .active 0 m sn)
    (hseg : Relation.ReflTransGen (StepA r 0 m) s s') :
    (s'.rdr r).st = .active 0 m sn ∧ merge s'.dbDur s'.dbVol = merge s.dbDur s.dbVol := by
  have key : ∀ t, Relation.ReflTransGen (StepA r 0 m) s t →
      Reach scripts pages errs ckpts reads t ∧ (t.rdr r).st = .active 0 m sn ∧
      (t.dbDur, t.dbVol) = (s.dbDur, s.dbVol) := by
    intro t ht
    induction ht with
    | refl => exact ⟨h, hst, rfl⟩
    | @tail u v _ hn ih =>
      obtain ⟨hr, ha, hd⟩ := ih
      obtain ⟨⟨l, hl⟩, sn', ha'⟩ := hn
      obtain ⟨B, g, P, hG⟩ := G_reach (step_keeps hgd) hr
      have e : sn' = sn := by
        rcases succs_rdr hG hl ha' with h0 | ⟨⟨_, _, _, h0⟩, -⟩
        · rw [ha] at h0; cases h0; rfl
        · rw [ha] at h0; cases h0
      subst e
      refine ⟨hr.tail ⟨l, hl⟩, ha', ?_⟩
      obtain ⟨-, -, -, hwck, hpck⟩ := reader0_safe hgd hr ha
      rw [← hd]
      rcases succs_db hl with e | ⟨i, c, ret, hj, hx⟩ | ⟨i, c, ret, hj, hx⟩
      · exact e
      · have e2 : v = (wckStep gateOpts u i c ret).2 := congrArg Prod.snd hx
        rw [e2]
        exact wck_start_db hG (conn_job_of_ne_idle (by rw [hj]; simp)) hj (hwck i c false ret hj)
          (hG.rd.held (rdr_mem ha) ha).2
      · exact pck_noguard_db hG (conn_job_of_ne_idle (by rw [hj]; simp)) hj (hpck i c ret hj).1 _ hx
  obtain ⟨-, ha, hd⟩ := key s' hseg
  simp only [Prod.mk.injEq] at hd
  exact ⟨ha, by rw [hd.1, hd.2]⟩

end TursoProtocols.System.EndToEnd
