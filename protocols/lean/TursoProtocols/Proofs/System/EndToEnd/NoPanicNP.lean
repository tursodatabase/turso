import TursoProtocols.Proofs.System.EndToEnd.NoPanicOk
import TursoProtocols.Proofs.System.EndToEnd.NoPanicTop
import TursoProtocols.Proofs.System.EndToEnd.View

/-! # The invariant `NP`

`NP` holds the facts beyond `G` that the steps of the cores need to give `ok`. -/

open Aeneas Aeneas.Std Result
open turso_protocols turso_protocols.wal_commit

namespace TursoProtocols.System.EndToEnd
open TursoProtocols.System TursoProtocols.System.Durability
open turso_protocols.wal_checkpoint (WalCkptCore PagerCkptCore)

/-- The commit phases before `WriteFrames` (Model.lean:319). -/
def preW : Phase → Bool
  | .LoadPages | .CheckHeader | .AwaitHeader | .AwaitHeaderSync | .GetDbSize | .AwaitDbSize
  | .AwaitPages _ | .ReserveRange _ _ => true
  | _ => false

/-- The job is past the write of the head of its script: the id of the head is
in `written`, or the job does not write it any more. -/
def wrote : Job → Bool
  | .idle => false
  | .core _ sp c _ => !sp && !preW c.phase
  | .wck _ _ ret => ret.isSome
  | .pck _ ret => ret.isSome

/-- The ids that connection `k` can still add to `written`. -/
def pend (k : Conn) : List Nat := if wrote k.job then ids (k.script.drop 1) else ids k.script

/-- The transaction that the job runs or returns to. -/
def jtx : Job → Option Tx
  | .core tx _ _ _ => some tx
  | .wck _ _ (some (tx, _)) => some tx
  | .pck _ (some (tx, _)) => some tx
  | _ => none

/-- The facts beyond `G` that make each core step give `ok`. -/
structure NP (s : Sys) : Prop where
  /-- No id is written twice, and no id that a connection can still write is
  written. -/
  pnd : (s.written ++ s.conns.flatMap pend).Nodup
  /-- A core without the write lock at `AwaitCheckpoint` holds the result of
  its checkpoint. -/
  d2 : ∀ i tx sp c, (s.conn i).job = .core tx sp c false → s.writer ≠ some i →
    c.phase = .AwaitCheckpoint → c.result = some .Ok ∨ ∃ e, c.result = some (.Err e)
  /-- A WAL checkpoint core that does not wait holds a result of the kind that
  its phase takes. In `Finalize` its max frame is not above the max frame
  that it read in `DetermineResult`. -/
  wres : ∀ i c ret, (s.conn i).job = .wck c false ret →
    (c.phase = .AwaitPages → ∃ n, c.result = some (.Pages n)) ∧
    (c.phase = .AwaitSyncWal ∨ c.phase = .AwaitBackfill →
      c.result = some .Ok ∨ c.result = some .Err) ∧
    (c.phase = .Finalize → c.max_frame.val ≤ c.wal_max.val)
  /-- A pager checkpoint core holds a result in the phases that take one. While
  it holds the guard, the proof that it publishes is in `nbackfill .. wal_max`. -/
  pres : ∀ i c ret, (s.conn i).job = .pck c ret →
    (c.phase = .AwaitTruncateDb ∨ c.phase = .AwaitSyncDb ∨ c.phase = .AwaitProof ∨
      c.phase = .AwaitTruncateWal → c.result = some .Ok ∨ c.result = some .Err) ∧
    (c.wal.guard_held = true →
      c.wal.total.val ≤ c.wal.wal_max.val ∧ s.nbackfill ≤ c.wal.total.val)
  /-- A loaded reader snapshot fits in a `u32`. -/
  rd : ∀ r mf nb ls, (s.rdr r).st = .loaded mf nb ls → mf ≤ 4294967295
  /-- The transaction of a job is the head of the script of its connection. -/
  hd : ∀ i tx, jtx (s.conn i).job = some tx → (s.conn i).script.head? = some tx

theorem NP.nd {s : Sys} (h : NP s) : s.written.Nodup :=
  h.pnd.sublist (List.sublist_append_left _ _)

theorem Run.fits {s : Sys} {i tx Q L X0} (hR : Run s i tx Q L X0) (hl : L ≤ lmx s i) {sv : U64 × U32}
    (hs : (s.conn i).svp = some sv) : SvFits s i sv := by
  rcases hR with ⟨h0, -⟩ | ⟨m, h0, hm, hL, -⟩
  · rw [h0] at hs; cases hs
  · rw [h0] at hs; cases hs
    simp only [mf, lmx] at hL hl
    exact ⟨by show _ ≤ m.val; omega, by show m.val ≤ _; omega, rfl⟩

/-- The savepoint of the writer fits during its append run. -/
theorem WSt.fits {s : Sys} {B g P i tx c b} (h : WSt s B g P i tx true c b) {sv : U64 × U32}
    (hs : (s.conn i).svp = some sv) : SvFits s i sv := by
  cases h
  all_goals (rename_i hR; exact hR.fits (by omega) hs)

theorem stepsOk_of {sc z} {s : Sys} {B g P} (hG : G sc z s B g P) (hgd : GoodScripts sc)
    (hb : ((sc.flatMap id).map fun t => t.pages.length + t.spill.length).sum < 2 ^ 32)
    (hN : NP s) : StepsOk s := by
  have hmf := mf_lt hG hgd hb hN.nd
  obtain ⟨k, j, -, d2, d3, -, -, d6⟩ := hG.db
  refine ⟨fun i tx sp c hj => ?_, fun i c ret hj => ?_, fun i c ret hj => ?_, hN.rd,
    fun i tx c sv hj hs => ?_⟩
  · have hi : i < s.conns.length := lt_of_job (by rw [hj]; simp)
    by_cases hw : s.writer = some i
    · obtain ⟨-, tx', sp', c', b', hj', hin, hst⟩ := hG.wtr i hw
      rw [hj] at hj'
      cases hj'
      exact wst_ok hst (gs_of hgd hin) hmf
    · have h := hG.oth i hi hw
      unfold NJob NJ at h
      rw [hj] at h
      exact post_ok h.2.2.2 (hN.d2 i tx sp c hj hw)
  · have hi : i < s.conns.length := lt_of_job (by rw [hj]; simp)
    have hinv : WckInv s k j c false := by have := d6 i hi; rw [hj] at this; exact this
    have hw := hN.wres i c ret hj
    cases hp : c.phase
    · exact wck_start_ok hG hi hj hp (by unfold mf at hmf; omega)
    · exact wck_await_ok s c (.inl ⟨hp, hw.1 hp⟩)
    · exact wck_await_ok s c (.inr ⟨.inl hp, hw.2.1 (.inl hp)⟩)
    · exact wck_await_ok s c (.inr ⟨.inr hp, hw.2.1 (.inr hp)⟩)
    · have h := wck_det_ok s c
      rcases c with ⟨ph, cfg, mn, mx, wm, gh, res⟩
      simp only at hp
      subst hp
      exact h
    · exact wck_fin_ok hG hi hj hp
    · exact absurd hp hinv.2.2.2.1
    · exact absurd hp hinv.2.2.2.2.1
  · have hi : i < s.conns.length := lt_of_job (by rw [hj]; simp)
    have hinv : PckInv s k j c := by have := d6 i hi; rw [hj] at this; exact this
    have hp := hN.pres i c ret hj
    have hgh : c.phase = .AwaitProof → c.wal.guard_held = true := fun h => by
      cases e : c.wal.guard_held
      · have := (hinv.2.2.2.2.1 e).2.2.2
        rw [h] at this; simp at this
      · rfl
    refine pck_ok s c hinv.2.2.1 hinv.2.2.2.1 hp.1 (fun h => (hp.2 (hgh h)).1) (fun h => ?_)
      (fun h => (hp.2 (hgh h)).2) (lock_restart_ok hG)
    have := (hinv.2.2.2.2.2 (hgh h)).2.2.1 h
    have := d3.1
    unfold mf at this
    omega
  · have hi : i < s.conns.length := lt_of_job (by rw [hj]; simp)
    by_cases hw : s.writer = some i
    · obtain ⟨-, tx', sp', c', b', hj', -, hst⟩ := hG.wtr i hw
      rw [hj] at hj'
      cases hj'
      exact hst.fits hs
    · have h := hG.oth i hi hw
      unfold NJob NJ at h
      rw [hj] at h
      exact absurd h.2.1 (by simp)

theorem NP_init (sc : List (List Tx)) (pages errs ckpts : Nat) (reads : List Nat) (hgd : GoodScripts sc) :
    NP (init sc pages errs ckpts reads) := by
  have hj := init_job sc pages errs ckpts reads
  refine ⟨?_, fun i tx sp c h => by simp [hj i] at h, fun i c ret h => by simp [hj i] at h,
    fun i c ret h => by simp [hj i] at h, fun r mf nb ls h => ?_, fun i tx h => by simp [hj i, jtx] at h⟩
  · have e : (init sc pages errs ckpts reads).conns.flatMap pend = sc.flatMap ids := by
      simp [init, List.flatMap_map, pend, wrote]
    rw [e, show (init sc pages errs ckpts reads).written = [] from rfl, List.nil_append]
    exact hgd.2.1
  · simp [init, Sys.rdr, List.getD_eq_getElem?_getD] at h

/-- Each step keeps `NP` in a state of `G`. -/
def StepKeepsNP (sc : List (List Tx)) (z : List Nat) : Prop :=
  ∀ (s : Sys) (B : List Tx) (g : Nat) (P : List Tx) (x : Label × Sys), GateInv s →
    G sc z s B g P → NP s → x ∈ succs gateOpts s → NP x.2

theorem NP_reach {sc : List (List Tx)} {pages errs ckpts : Nat} {reads : List Nat} {s : Sys}
    (hgd : GoodScripts sc) (hstep : StepKeepsNP sc (List.replicate pages 0))
    (h : Reach sc pages errs ckpts reads s) : NP s := by
  induction h with
  | refl => exact NP_init sc pages errs ckpts reads hgd
  | tail hr hn ih =>
    obtain ⟨B, g, P, hP⟩ := G_reach (step_keeps hgd) hr
    obtain ⟨l, hl⟩ := hn
    exact hstep _ B g P _ (gate_reach hr) hP ih hl

/-- `NoPanicP` follows when each step keeps `NP`. -/
theorem no_panic_of_keepsNP
    (h : ∀ sc pages, GoodScripts sc →
      ((sc.flatMap id).map fun t => t.pages.length + t.spill.length).sum < 2 ^ 32 →
      StepKeepsNP sc (List.replicate pages 0)) : NoPanicP :=
  no_panic_of_stepsOk fun sc pages _ _ _ _ hgd hb hr =>
    let ⟨_, _, _, hG⟩ := G_reach (step_keeps hgd) hr
    stepsOk_of hG hgd hb (NP_reach hgd (h sc pages hgd hb) hr)


/-! ## The steps that change at most one connection -/

theorem flatMap_modify_sub {α β} (g : α → List β) (f : α → α) :
    ∀ (l : List α) (i : Nat), (∀ h : i < l.length, List.Sublist (g (f l[i])) (g l[i])) →
      List.Sublist ((l.modify i f).flatMap g) (l.flatMap g)
  | [], _, _ => by simp
  | a :: t, 0, h => by
    have e : (a :: t).modify 0 f = f a :: t := rfl
    rw [e, List.flatMap_cons, List.flatMap_cons]
    exact List.Sublist.append (by simpa only [List.getElem_cons_zero] using h (Nat.zero_lt_succ _))
      (List.Sublist.refl _)
  | a :: t, n + 1, h => by
    have e : (a :: t).modify (n + 1) f = a :: t.modify n f := rfl
    rw [e, List.flatMap_cons, List.flatMap_cons]
    exact (List.Sublist.refl _).append
      (flatMap_modify_sub g f t n fun hn => by
        simpa only [List.getElem_cons_succ] using h (Nat.succ_lt_succ hn))

theorem conn_getElem {s : Sys} {i : Nat} (h : i < s.conns.length) : s.conn i = s.conns[i] := by
  simp [Sys.conn, List.getD_eq_getElem?_getD, h]

/-- `NP` holds after a step that changes no connection, no id and no reader. -/
theorem NP_same {s s' : Sys} (hN : NP s) (hc : s'.conns = s.conns) (hw : s'.written = s.written)
    (hnb : s'.nbackfill = s.nbackfill) (hwr : s'.writer = s.writer)
    (hrd : ∀ r mf nb ls, (s'.rdr r).st = .loaded mf nb ls → mf ≤ 4294967295) : NP s' := by
  have hcj : ∀ j, s'.conn j = s.conn j := fun j => by simp only [Sys.conn, hc]
  refine ⟨?_, fun j tx sp c hj hw' hph => ?_, fun j c ret hj => ?_, fun j c ret hj => ?_, hrd,
    fun j tx hj => ?_⟩
  · rw [hw, hc]; exact hN.pnd
  · rw [hcj] at hj; rw [hwr] at hw'; exact hN.d2 j tx sp c hj hw' hph
  · rw [hcj] at hj; exact hN.wres j c ret hj
  · rw [hcj] at hj; rw [hnb]; exact hN.pres j c ret hj
  · rw [hcj] at hj ⊢; exact hN.hd j tx hj

/-- `NP` holds after a step that changes connection `i` by `f`. -/
theorem NP_upd {s s' : Sys} {i : Nat} {f : Conn → Conn} (hN : NP s) (hi : i < s.conns.length)
    (hc : s'.conns = setAt s.conns i f) (hw : s'.written = s.written)
    (hnb : ∀ j, j ≠ i → ∀ c ret, (s.conn j).job = .pck c ret → c.wal.guard_held = true →
      s'.nbackfill = s.nbackfill) (hr : s'.rdrs = s.rdrs)
    (hwr : ∀ j, j ≠ i → s.writer = some j → s'.writer = some j)
    (hp : List.Sublist (pend (f (s.conn i))) (pend (s.conn i)))
    (hhd : ∀ tx, jtx (f (s.conn i)).job = some tx → (f (s.conn i)).script.head? = some tx)
    (hd2 : ∀ tx sp c, (f (s.conn i)).job = .core tx sp c false → s'.writer ≠ some i →
      c.phase = .AwaitCheckpoint → c.result = some .Ok ∨ ∃ e, c.result = some (.Err e))
    (hwres : ∀ c ret, (f (s.conn i)).job = .wck c false ret →
      (c.phase = .AwaitPages → ∃ n, c.result = some (.Pages n)) ∧
      (c.phase = .AwaitSyncWal ∨ c.phase = .AwaitBackfill →
        c.result = some .Ok ∨ c.result = some .Err) ∧
      (c.phase = .Finalize → c.max_frame.val ≤ c.wal_max.val))
    (hpres : ∀ c ret, (f (s.conn i)).job = .pck c ret →
      (c.phase = .AwaitTruncateDb ∨ c.phase = .AwaitSyncDb ∨ c.phase = .AwaitProof ∨
        c.phase = .AwaitTruncateWal → c.result = some .Ok ∨ c.result = some .Err) ∧
      (c.wal.guard_held = true → c.wal.total.val ≤ c.wal.wal_max.val ∧
        s'.nbackfill ≤ c.wal.total.val)) :
    NP s' := by
  have hcj : ∀ j, s'.conn j = if j = i then f (s.conn i) else s.conn j := by
    intro j
    have e : s'.conn j = (s.updConn i f).conn j := by simp only [Sys.conn, Sys.updConn, hc]
    rw [e]
    by_cases h : j = i
    · subst h; rw [if_pos rfl]; exact conn_upd_self s j f hi
    · rw [if_neg h]; exact conn_upd_ne s i j f h
  refine ⟨?_, fun j tx sp c hj hw' hph => ?_, fun j c ret hj => ?_, fun j c ret hj => ?_,
    fun r mf nb ls h => ?_, fun j tx hj => ?_⟩
  · rw [hw, hc]
    have hs : List.Sublist ((setAt s.conns i f).flatMap pend) (s.conns.flatMap pend) :=
      flatMap_modify_sub pend f s.conns i fun h => by rw [← conn_getElem h]; exact hp
    exact hN.pnd.sublist ((List.Sublist.refl _).append hs)
  · rw [hcj] at hj
    by_cases h : j = i
    · subst h; rw [if_pos rfl] at hj; exact hd2 tx sp c hj hw' hph
    · rw [if_neg h] at hj; exact hN.d2 j tx sp c hj (fun e => hw' (hwr j h e)) hph
  · rw [hcj] at hj
    by_cases h : j = i
    · rw [if_pos h] at hj; exact hwres c ret hj
    · rw [if_neg h] at hj; exact hN.wres j c ret hj
  · rw [hcj] at hj
    by_cases h : j = i
    · rw [if_pos h] at hj; exact hpres c ret hj
    · rw [if_neg h] at hj
      obtain ⟨h1, h2⟩ := hN.pres j c ret hj
      exact ⟨h1, fun hg => by rw [hnb j h c ret hj hg]; exact h2 hg⟩
  · have e : s'.rdr r = s.rdr r := by simp only [Sys.rdr, hr]
    rw [e] at h; exact hN.rd r mf nb ls h
  · rw [hcj] at hj ⊢
    by_cases h : j = i
    · rw [if_pos h] at hj ⊢; exact hhd tx hj
    · rw [if_neg h] at hj ⊢; exact hN.hd j tx hj

theorem NP_rdr {sc z} {s : Sys} {B g P} {x : Label × Sys} (hG : G sc z s B g P)
    (hgd : GoodScripts sc)
    (hb : ((sc.flatMap id).map fun t => t.pages.length + t.spill.length).sum < 2 ^ 32)
    (hN : NP s) (hx : x ∈ rdrSuccs s) : NP x.2 := by
  simp only [rdrSuccs, List.mem_flatMap, List.mem_range] at hx
  obtain ⟨r, hr, hx⟩ := hx
  split at hx
  · split at hx
    · simp at hx
    · rw [List.mem_singleton] at hx; subst hx
      refine NP_same hN rfl rfl rfl rfl fun r' mf nb ls h => ?_
      simp only [rloadStep, rdr_updRdr] at h
      split at h
      · simp only [RSt.loaded.injEq] at h
        obtain ⟨rfl, -, -⟩ := h
        have := mf_lt hG hgd hb hN.nd
        unfold mf at this; omega
      · exact hN.rd r' mf nb ls h
  · rw [List.mem_singleton] at hx; subst hx
    rename_i mf0 nb0 ls0 _
    unfold rbeginStep
    dsimp only
    cases e : wal_read.claim_read_slot _ s.ck (u64 mf0) (u64 nb0) with
    | ret v =>
      obtain ⟨res, k⟩ := v
      have hk := CkLoops.claim_read_slot_spec _ _ _ _ _ _ hG.guard.len.1 hG.guard.len.2 e
      rcases res with _ | _ | i <;> simp only [Result.match.ok] <;>
        refine NP_same hN rfl rfl hk.2.1 rfl fun r' mf nb ls h => ?_ <;>
        simp only [rdr_updRdr] at h <;> split at h <;>
        first | (simp at h) | exact hN.rd r' mf nb ls h
    | vis _ _ => simp only [Result.match.vis]; exact hN
    | div => simp only [Result.match.div]; exact hN
  · rw [List.mem_singleton] at hx; subst hx
    refine NP_same hN rfl rfl rfl rfl fun r' mf nb ls h => ?_
    simp only [rendStep, rdr_updRdr] at h
    split at h
    · simp at h
    · exact hN.rd r' mf nb ls h

theorem NP_dlvTail {s : Sys} {w : Nat} (ok : Bool) (hN : NP s) (hw : w < s.conns.length)
    (hcase : (s.writer = some w ∧ ∃ tx c, (s.conn w).job = .core tx false c true ∧
        c.phase = .AwaitSync ∧ c.result = none) ∨
      (∃ c ret, (s.conn w).job = .wck c true ret ∧ c.phase = .AwaitSyncWal ∧ c.result = none)) :
    NP (dlvTail s w ok) := by
  unfold dlvTail
  rcases hcase with ⟨hwr, tx, c, hjob, hph, hres⟩ | ⟨c, ret, hjob, hph, hres⟩
  · rw [hjob]; dsimp only
    rw [complete_none _ hres]
    exact NP_upd hN hw (by rfl) (by rfl) (fun _ _ _ _ _ _ => rfl) (by rfl) (fun _ _ h => h) (by simp [pend, wrote, hjob, hph, preW])
      (fun t h => by
        have := hN.hd w tx (by rw [hjob]; rfl)
        simp only [jtx, Option.some.injEq] at h; subst h; exact this)
      (fun _ _ _ _ hw' => absurd hwr hw') (fun _ _ h => by simp at h) (fun _ _ h => by simp at h)
  · rw [hjob]; dsimp only
    rw [completeW_none _ hres]
    refine NP_upd hN hw (by rfl) (by rfl) (fun _ _ _ _ _ _ => rfl) (by rfl) (fun _ _ h => h) (by simp [pend, wrote, hjob])
      (fun t h => by
        have := hN.hd w t; rw [hjob] at this; apply this; rcases ret with _ | ⟨_, _⟩ <;> exact h)
      (fun _ _ _ h => by simp at h) (fun c' ret' h => ?_) (fun _ _ h => by simp at h)
    simp only [Job.wck.injEq] at h
    obtain ⟨rfl, -, rfl⟩ := h
    refine ⟨fun h => by simp [hph] at h, fun _ => by cases ok <;> simp, fun h => by simp [hph] at h⟩

theorem NP_dlv {sc z} {s : Sys} {B g P} {j : Nat} {op : Op} (ok : Bool) (hG : G sc z s B g P)
    (hN : NP s) (hj : j < s.ops.length) (hop : s.ops.getD j ⟨0, 0, none⟩ = op) :
    NP (dlv s j op ok) := by
  have hop' : op ∈ s.ops := by rw [← hop]; simp [List.getD_eq_getElem?_getD, hj]
  obtain ⟨hlt, hcase⟩ := hG.ops.2 op hop'
  have hcase' : (s.writer = some op.owner ∧ ∃ tx c, (s.conn op.owner).job = .core tx false c true ∧
        c.phase = .AwaitSync ∧ c.result = none) ∨
      (∃ c ret, (s.conn op.owner).job = .wck c true ret ∧ c.phase = .AwaitSyncWal ∧
        c.result = none) := by
    rcases hcase with ⟨hwr, ⟨tx, c, hjob⟩, -⟩ | ⟨-, c, ret, hjob⟩
    · obtain ⟨-, tx', sp', c', b', hj', -, hst⟩ := hG.wtr op.owner hwr
      rw [hjob] at hj'
      cases hj'
      cases hst
      exact .inl ⟨hwr, _, _, hjob, rfl, rfl⟩
    · obtain ⟨k, j', -, -, -, -, -, d6⟩ := hG.db
      have h := d6 op.owner hlt
      rw [hjob] at h
      obtain ⟨hp, hres⟩ := h.2.2.2.2.2.1 rfl
      exact .inr ⟨c, ret, hjob, hp, hres⟩
  unfold dlv
  dsimp only
  split
  · exact NP_dlvTail ok (NP_same hN rfl rfl rfl rfl hN.rd) hlt hcase'
  · exact NP_dlvTail ok (NP_same hN rfl rfl rfl rfl hN.rd) hlt hcase'

theorem NP_begin {s : Sys} {i : Nat} {tx : Tx} {rest : List Tx} (hN : NP s)
    (hi : i < s.conns.length) (hj : (s.conn i).job = .idle) (hs : (s.conn i).script = tx :: rest)
    (hw : s.writer = none) : NP (beginTx s i tx) := by
  unfold beginTx
  dsimp only
  refine NP_upd hN hi (by rfl) (by rfl) (fun _ _ _ _ _ _ => rfl) (by rfl) (fun j _ h => by rw [hw] at h; cases h) ?_
    (fun t h => by simp only [jtx, Option.some.injEq] at h; subst h; simp [hs])
    (fun _ _ _ _ hw' => absurd rfl hw') (fun _ _ h => by simp at h) (fun _ _ h => by simp at h)
  simp only [pend, hj, wrote, Bool.false_eq_true, ite_false]
  split <;> split <;>
    first | exact (List.drop_sublist 1 _).map _ | exact List.Sublist.refl _

theorem NP_ckptStart {s : Sys} {i : Nat} {m} (hN : NP s) (hi : i < s.conns.length)
    (hj : (s.conn i).job = .idle) : NP (ckptStart { s with ckpts := s.ckpts - 1 } i m none) := by
  have hN0 : NP { s with ckpts := s.ckpts - 1 } := NP_same hN rfl rfl rfl rfl hN.rd
  unfold ckptStart
  refine NP_upd hN0 hi (by rfl) (by rfl) (fun _ _ _ _ _ _ => rfl) (by rfl) (fun _ _ h => h)
    (by show List.Sublist (ids (s.conn i).script) (pend (s.conn i)); simp only [pend, hj, wrote]; exact List.Sublist.refl _)
    (fun t h => by simp [jtx] at h) (fun _ _ _ h => by simp at h) (fun c ret h => ?_)
    (fun _ _ h => by simp at h)
  simp only [Job.wck.injEq] at h
  obtain ⟨rfl, -, -⟩ := h
  simp [newWck]

/-- A step of a commit core keeps `NP`. -/
def CoreKeepsNP (sc : List (List Tx)) (z : List Nat) : Prop :=
  ∀ (s : Sys) (B : List Tx) (g : Nat) (P : List Tx) (i : Nat) (tx : Tx) (sp : Bool) (c : CommitCore),
    GateInv s → G sc z s B g P → NP s → i < s.conns.length →
    (s.conn i).job = .core tx sp c false → NP (coreStep gateOpts s i tx sp c).2

/-- A step of a WAL checkpoint core keeps `NP`. -/
def WckKeepsNP (sc : List (List Tx)) (z : List Nat) : Prop :=
  ∀ (s : Sys) (B : List Tx) (g : Nat) (P : List Tx) (i : Nat) (c : WalCkptCore) ret,
    GateInv s → G sc z s B g P → NP s → i < s.conns.length →
    (s.conn i).job = .wck c false ret → NP (wckStep gateOpts s i c ret).2

/-- A step of a pager checkpoint core keeps `NP`. -/
def PckKeepsNP (sc : List (List Tx)) (z : List Nat) : Prop :=
  ∀ (s : Sys) (B : List Tx) (g : Nat) (P : List Tx) (i : Nat) (c : PagerCkptCore) ret x,
    GateInv s → G sc z s B g P → NP s → i < s.conns.length →
    (s.conn i).job = .pck c ret → x ∈ pckStep s i c ret → NP x.2

/-- `StepKeepsNP` from the steps of the cores. The reader steps, the fsync
steps, `begin` and the start of a checkpoint keep `NP` here. -/
theorem step_keeps_np_of {sc : List (List Tx)} {z : List Nat} (hgd : GoodScripts sc)
    (hb : ((sc.flatMap id).map fun t => t.pages.length + t.spill.length).sum < 2 ^ 32)
    (hcore : CoreKeepsNP sc z) (hwck : WckKeepsNP sc z) (hpck : PckKeepsNP sc z) :
    StepKeepsNP sc z := by
  intro s B g P x hg hG hN hx
  unfold succs at hx
  simp only [List.mem_append, List.mem_flatMap, List.mem_range] at hx
  rcases hx with (⟨i, hi, hx⟩ | ⟨j, hj, hx⟩) | hx
  rotate_right
  · exact NP_rdr hG hgd hb hN hx
  swap
  · generalize hop : s.ops.getD j ⟨0, 0, none⟩ = op at hx
    simp only [gateOpts] at hx
    split at hx
    · rcases List.mem_append.1 hx with hx | hx
      · by_cases he : s.errs > 0
        · simp only [he, ite_true, List.mem_singleton] at hx
          subst hx
          exact NP_same hN rfl rfl rfl rfl hN.rd
        · simp [he] at hx
      · by_cases hgf : (s.ops.all fun x => x.res.isNone) = true
        · by_cases hsf : s.syncFailed = true
          · simp only [syncRefused_eq, hgf, hsf, Bool.not_true, Bool.false_eq_true, ite_false, ite_true,
              List.mem_singleton] at hx
            subst hx
            exact NP_dlv false hG hN hj hop
          · by_cases hep : s.errPending = true
            · simp only [syncRefused_eq, hgf, hsf, hep, Bool.not_true, Bool.false_eq_true, ite_false, ite_true,
                List.mem_singleton] at hx
              subst hx
              exact NP_same hN rfl rfl rfl rfl hN.rd
            · simp only [syncRefused_eq, hgf, hsf, hep, Bool.not_true, Bool.false_eq_true, ite_false, ite_true,
                List.mem_singleton] at hx
              subst hx
              exact NP_same hN rfl rfl rfl rfl hN.rd
        · simp [hgf] at hx
    · rw [List.mem_singleton] at hx
      subst hx
      exact NP_dlv _ hG hN hj hop
  rcases hjob : (s.conn i).job with _ | ⟨tx, sp, c, _ | _⟩ | ⟨c, _ | _, ret⟩ | ⟨c, ret⟩ <;>
    simp only [hjob] at hx
  · rcases List.mem_append.1 hx with hx | hx
    · rcases hscr : (s.conn i).script with _ | ⟨tx, rest⟩ <;> rw [hscr] at hx
      · simp at hx
      · cases hwn : s.writer <;> cases hck : s.ckW <;> simp [hwn, hck] at hx
        subst hx
        exact NP_begin hN hi hjob hscr hwn
    · by_cases hc : s.ckpts > 0
      · simp only [hc, ite_true] at hx
        obtain ⟨m, -, rfl⟩ := List.mem_map.1 hx
        exact NP_ckptStart hN hi hjob
      · simp [hc] at hx
  · rw [List.mem_singleton] at hx
    subst hx
    exact hcore s B g P i tx sp c hg hG hN hi hjob
  · simp at hx
  · rw [List.mem_singleton] at hx
    subst hx
    exact hwck s B g P i c ret hg hG hN hi hjob
  · simp at hx
  · exact hpck s B g P i c ret x hg hG hN hi hjob hx

end TursoProtocols.System.EndToEnd
