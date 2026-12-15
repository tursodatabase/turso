import TursoProtocols.Proofs.System.EndToEnd.StepCore
import TursoProtocols.Proofs.System.EndToEnd.CoreW
import TursoProtocols.Proofs.System.EndToEnd.Base
import TursoProtocols.Proofs.System.EndToEnd.CkLoops

/-! # Witness runs

Three concrete runs of the system model. In `wit_a` and `wit_c`, one writer
commits one transaction. In `wit_d`, the writer commits two transactions, and the
second commit runs a checkpoint while a reader holds read slot 1. `Proofs/Top.lean` uses them to prove the reachability properties of
`Trusted/Props.lean`. -/

open Aeneas Aeneas.Std Result
open turso_protocols turso_protocols.wal_commit

namespace TursoProtocols.System.Witness
open TursoProtocols.System TursoProtocols.System.EndToEnd TursoProtocols.System.CkLoops
open turso_protocols.wal_checkpoint (WalCkptCore PagerCkptCore CkptMode)
open TursoProtocols.System.Durability (cacheFrames cacheFrames_eq)

abbrev NU := wal_read.READMARK_NOT_USED

attribute [local simp] CommitCore.step_once CommitCore.emit CommitCore.take_result
  CommitCore.after_sync CommitCore.after_header CommitCore.sync_error CommitCore.committed_range
  CommitCore.complete core.option.Option.expect core.option.Option.take
  core.option.Option.is_some core.option.Option.is_none System.inst lift bind_tc_eq

theorem step_of {o : Opts} {s t : Sys} {i : Nat} (x : Label × Sys) (ht : x.2 = t)
    (hx : (succs o s)[i]? = some x) : Step o s t :=
  ⟨x.1, ht ▸ List.mem_of_getElem? hx⟩

theorem step0 {o : Opts} {s t : Sys} (x : Label × Sys) (ht : x.2 = t)
    (hx : (succs o s)[0]? = some x) : Step o s t :=
  step_of x ht hx

def tx1 : Tx := ⟨1, [], [0], false, []⟩
def r1 : FrameRange := ⟨1#u64, 1#u64⟩

theorem e_begin (s : Sys) (i : Nat) (tx : Tx) (h : tx.spill = []) (hd : tx.undone = []) :
    (Label.begin i, beginTx s i tx).2 =
      { (s.updConn i fun k => { k with localMax := s.maxFrame, job := .core tx false ⟨.CheckHeader, commitCfg, none, 0#u32, none⟩ false, svp := none }) with writer := some i } := by
  simp [beginTx, h, hd, newCore_commit]

theorem add01 : (0#u64 : U64) + 1#u64 = ok 1#u64 := rfl
theorem add01' : (0#u64 : U64) + core.convert.num.FromU64U32.from (u32 1) = ok 1#u64 := rfl

theorem e_rr (s : Sys) (i : Nat) (tx : Tx) (h : (s.conn i).localMax = 0#u64) :
    (coreStep gateOpts s i tx false ⟨.ReserveRange (u32 1) (u32 1), commitCfg, none, 0#u32, none⟩).2 =
      setJ (({ writeFrames { s with cur := i } 1 tx.pages tx.id true with
          written := (writeFrames { s with cur := i } 1 tx.pages tx.id true).written ++ [tx.id],
          cache := (cacheFrames (writeFrames { s with cur := i } 1 tx.pages tx.id true) 1 tx.pages).cache,
          cacheHw := (cacheFrames (writeFrames { s with cur := i } 1 tx.pages tx.id true) 1 tx.pages).cacheHw }).updConn i
          fun k => { k with dirty := true })
        i tx false ⟨.AwaitWrites, commitCfg, some r1, 0#u32, some .Ok⟩ false := by
  have hl : ({ s with cur := i }.conn { s with cur := i }.cur).localMax = 0#u64 := h
  rw [coreStep_emit gateOpts s i tx false _ ⟨.AwaitWrites, commitCfg, some r1, 0#u32, none⟩ { s with cur := i }
    (.WriteFrames r1 (u32 1)) (by simp [hl, add01, add01', r1])]
  rw [e_wc _ _ _ _ _ _ rfl]
  rfl

/-- The state after the kernel check of the first WAL fsync in flight. -/
def kc (s : Sys) : Sys :=
  { s with wal := makeDurable s.wal (s.ops.getD 0 ⟨0, 0, none⟩).upto,
           ops := s.ops.set 0 { s.ops.getD 0 ⟨0, 0, none⟩ with res := some true } }

theorem step_kcheck {s : Sys} (h : (succs gateOpts s)[0]? = some (.kcheck 0, kc s)) :
    Step gateOpts s (kc s) :=
  step_of _ rfl h

theorem step_deliver {s : Sys} {tx : Tx} {c c' : CommitCore} (hc : complete c .Ok = c')
    (h : (succs gateOpts s)[0]? = some (.deliver 0, setJ { s with ops := s.ops.eraseIdx 0 } 0 tx false (complete c .Ok) false)) :
    Step gateOpts s (setJ { s with ops := s.ops.eraseIdx 0 } 0 tx false c' false) :=
  step_of _ (by rw [hc]) h

theorem complete_sync (r : FrameRange) :
    complete ⟨.AwaitSync, commitCfg, some r, 0#u32, none⟩ .Ok = ⟨.AwaitSync, commitCfg, some r, 0#u32, some .Ok⟩ := by
  simp [complete]

theorem e_d1' (s : Sys) (i : Nat) (tx : Tx) rg pg
    (h : ¬(0 < (u32 1).val ∧ (u32 1).val + s.nbackfill < s.maxFrame.val)) :
    (coreStep gateOpts s i tx false ⟨.CheckCheckpoint, commitCfg, rg, pg, none⟩).2 =
      setJ { s with cur := i } i tx false ⟨.Done .Committed, commitCfg, rg, pg, none⟩ false := by
  simp [coreStep, commitCfg, h]

theorem wit_a : ∃ s, Reach [[tx1]] 1 0 0 [] s ∧ s.acked ≠ [] := by
  refine ⟨?s, ?h, ?p⟩
  case h =>
    refine .head (step0 _ (e_begin _ 0 tx1 rfl rfl) rfl) ?_
    refine .head (step0 _ (e_c1 _ 0 tx1) rfl) ?_
    refine .head (step0 _ (e_c2 _ 0 tx1) rfl) ?_
    refine .head (step0 _ (e_c3 _ 0 tx1) rfl) ?_
    refine .head (step0 _ (e_c4 _ 0 tx1 (u32_ne0 (by decide) (by decide))) rfl) ?_
    refine .head (step0 _ (e_rr _ 0 tx1 rfl) rfl) ?_
    refine .head (step0 _ (e_c6 _ 0 tx1 r1) rfl) ?_
    refine .head (step0 _ (e_c7 _ 0 tx1 r1 rfl) rfl) ?_
    refine .head (step_kcheck rfl) ?_
    refine .head (step_deliver (tx := tx1) (complete_sync r1) rfl) ?_
    refine .head (step0 _ (e_c9 _ 0 tx1 r1) rfl) ?_
    refine .head (step0 _ (e_c11 _ 0 tx1 r1) rfl) ?_
    refine .head (step0 _ (e_c12 _ 0 tx1 r1) rfl) ?_
    refine .head (step0 _ (e_c14 _ 0 tx1 r1) rfl) ?_
    refine .head (step0 _ (e_d1' _ 0 tx1 _ _ (by decide)) rfl) ?_
    refine .head (step0 _ (e_d3 _ 0 tx1 _ _ _ _) rfl) ?_
    exact .refl
  case p => decide

theorem crs_db0 (c : CkSh) (hw : c.slotW.getD 0 false = false) (hl : c.ckptLock = false) :
    wal_read.claim_read_slot (readSlotsInst true) c 0#u64 0#u64 =
      ok (some .DbFile, { c with slotR := c.slotR.modify 0 (· + 1) }) := by
  have hw' : c.slotW[0]?.getD false = false := by simpa [List.getD_eq_getElem?_getD] using hw
  unfold wal_read.claim_read_slot
  simp [lift, massert, readSlotsInst, slotsInst, hw', hl]

theorem step_rload {s : Sys} {i r : Nat}
    (h : (succs gateOpts s)[i]? = some (.rload r, rloadStep s r)) :
    Step gateOpts s (rloadStep s r) :=
  step_of _ rfl h

theorem e_rb0 (s : Sys) (r : Nat) (hm : s.maxFrame = 0#u64) (hn : s.nbackfill = 0)
    (hw : s.slotW.getD 0 false = false) (hl : s.ckptLock = false) :
    rbeginStep s r 0 0 0 = (.rbegin r, (s.setCk { s.ck with slotR := s.slotR.modify 0 (· + 1) }).updRdr r
      fun d => { d with st := .active 0 0 0 }) := by
  have hls : lastSeq s = 0 := by simp [lastSeq, hm]
  unfold rbeginStep
  rw [show s.ck = { s.ck with maxFrame := 0#u64 } by simp [Sys.ck, hm]]
  rw [hm, hn, hls, show ((0#u64 : U64).val == 0 && (0 : Nat) == 0 && (0 : Nat) == 0) = true from rfl,
    show u64 0 = 0#u64 from rfl]
  dsimp only
  rw [crs_db0 _ hw hl]
  simp [Sys.ck]

theorem stepA_of {r k m sn : Nat} {s t : Sys} (h : Step gateOpts s t)
    (hr : (t.rdr r).st = .active k m sn) : StepA r k m s t :=
  ⟨h, sn, hr⟩

theorem wit_c : ∃ s s', Reach [[tx1]] 1 0 0 [1] s ∧ s.readerState 0 = .active 0 0 0 ∧
    ActiveRun 0 0 0 s s' ∧ s.written.length < s'.written.length := by
  refine ⟨?s, ?s', ?h, ?a, ?r, ?p⟩
  case h =>
    refine .head (step_rload (i := 1) (r := 0) rfl) ?_
    refine .head (step_of (i := 1) _ (congrArg Prod.snd (e_rb0 _ 0 rfl rfl rfl rfl)) rfl) ?_
    exact .refl
  case a => rfl
  case r =>
    refine .head (stepA_of (step0 _ (e_begin _ 0 tx1 rfl rfl) rfl) rfl) ?_
    refine .head (stepA_of (step0 _ (e_c1 _ 0 tx1) rfl) rfl) ?_
    refine .head (stepA_of (step0 _ (e_c2 _ 0 tx1) rfl) rfl) ?_
    refine .head (stepA_of (step0 _ (e_c3 _ 0 tx1) rfl) rfl) ?_
    refine .head (stepA_of (step0 _ (e_c4 _ 0 tx1 (u32_ne0 (by decide) (by decide))) rfl) rfl) ?_
    refine .head (stepA_of (step0 _ (e_rr _ 0 tx1 rfl) rfl) rfl) ?_
    exact .refl
  case p => decide

theorem u32_0 : u32 0 = 0#u32 := rfl
theorem u32_1 : u32 1 = 1#u32 := rfl
theorem u64_0 : u64 0 = 0#u64 := rfl
theorem c32_1 : UScalar.cast .U32 1#u64 = 1#u32 := rfl
theorem c32_2 : UScalar.cast .U32 2#u64 = 2#u32 := rfl
theorem c64_0 : UScalar.cast .U64 0#u32 = 0#u64 := rfl
theorem c64_1 : UScalar.cast .U64 1#u32 = 1#u64 := rfl
theorem c64_NU : UScalar.cast .U64 wal_read.READMARK_NOT_USED = 4294967295#u64 := by
  unfold wal_read.READMARK_NOT_USED; rfl
theorem u64_1 : u64 1 = 1#u64 := rfl
theorem sub11 : (1#u64 : U64) - 1#u64 = ok 0#u64 := rfl
theorem sub10 : (1#u64 : U64) - 0#u64 = ok 1#u64 := rfl
attribute [local simp] u32_0 u32_1 u64_0 U32.rMax NU_val c32_1 c32_2 c64_0 c64_1 c64_NU u64_1



theorem crs_mark1 (w : Option Nat) (ca : List (Nat × Nat)) (ch gn : Nat) :
    wal_read.claim_read_slot (readSlotsInst true)
      ⟨1#u64, 0, w, false, false, restartMarks, List.replicate 5 false, List.replicate 5 0, ca, ch, gn⟩ 1#u64 (u64 0) =
      ok (some (.Mark 1#usize),
        ⟨1#u64, 0, w, false, false, [u32 0, u32 1, NU, NU, NU], List.replicate 5 false, [0, 1, 0, 0, 0], ca, ch, gn⟩) := by
  unfold wal_read.claim_read_slot
  simp [lift, massert, wal_read.claim_read_slot_loop3, wal_read.claim_read_slot_loop4]
  repeat
    rw [loop]
    simp [wal_read.claim_read_slot_loop3.body, wal_read.claim_read_slot_loop4.body, readSlotsInst, slotsInst,
      wal_read.READ_SLOTS, restartMarks, add_1_1, add_2_1, add_3_1, add_4_1]



theorem e_rb1 (s : Sys) (r ls : Nat)
    (hck : s.ck = ⟨1#u64, 0, s.writer, false, false, restartMarks, List.replicate 5 false, List.replicate 5 0,
      [(0, 1)], 1, 0⟩)
    (hm : s.maxFrame = 1#u64) (hn : s.nbackfill = 0) (hls : lastSeq s = ls) :
    rbeginStep s r 1 0 ls = (.rbegin r, (s.setCk ⟨1#u64, 0, s.writer, false, false, [u32 0, u32 1, NU, NU, NU],
      List.replicate 5 false, [0, 1, 0, 0, 0], [(0, 1)], 1, 0⟩).updRdr r fun d => { d with st := .active 1 1 1 }) := by
  unfold rbeginStep
  rw [hck, hm, hn, hls, show u64 1 = 1#u64 from rfl]
  simp only [show ((1#u64 : U64).val == 1) = true from rfl, beq_self_eq_true, Bool.and_self]
  rw [crs_mark1]
  simp

def tx2 : Tx := ⟨2, [], [0], false, []⟩
def r2 : FrameRange := ⟨2#u64, 2#u64⟩

theorem add11 : (1#u64 : U64) + 1#u64 = ok 2#u64 := rfl
theorem add11' : (1#u64 : U64) + core.convert.num.FromU64U32.from (u32 1) = ok 2#u64 := rfl

theorem add11'' : (1#u64 : U64) + core.convert.num.FromU64U32.from 1#u32 = ok 2#u64 := rfl

theorem e_rr2 (s : Sys) (i : Nat) (tx : Tx) (h : (s.conn i).localMax = 1#u64) :
    (coreStep gateOpts s i tx false ⟨.ReserveRange (u32 1) (u32 1), commitCfg, none, 0#u32, none⟩).2 =
      setJ (({ writeFrames { s with cur := i } 2 tx.pages tx.id true with
          written := (writeFrames { s with cur := i } 2 tx.pages tx.id true).written ++ [tx.id],
          cache := (cacheFrames (writeFrames { s with cur := i } 2 tx.pages tx.id true) 2 tx.pages).cache,
          cacheHw := (cacheFrames (writeFrames { s with cur := i } 2 tx.pages tx.id true) 2 tx.pages).cacheHw }).updConn i
          fun k => { k with dirty := true })
        i tx false ⟨.AwaitWrites, commitCfg, some r2, 0#u32, some .Ok⟩ false := by
  have hl : ({ s with cur := i }.conn { s with cur := i }.cur).localMax = 1#u64 := h
  rw [coreStep_emit gateOpts s i tx false _ ⟨.AwaitWrites, commitCfg, some r2, 0#u32, none⟩ { s with cur := i }
    (.WriteFrames r2 (u32 1)) (by simp [hl, add11, add11'', r2])]
  rw [e_wc _ _ _ _ _ _ rfl]
  rfl

theorem e_d1t (s : Sys) (i : Nat) (tx : Tx) rg pg
    (h : 0 < (u32 1).val ∧ (u32 1).val + s.nbackfill < s.maxFrame.val) :
    (coreStep gateOpts s i tx false ⟨.CheckCheckpoint, commitCfg, rg, pg, none⟩).2 =
      ckptStart { s with cur := i } i (.Passive none) (some (tx, ⟨.AwaitCheckpoint, commitCfg, rg, pg, none⟩)) := by
  obtain ⟨-, h2⟩ := h
  simp at h2
  simp [coreStep, commitCfg, effect, h2]

/-- Evaluates one `step_once` of a checkpoint core on a concrete `CkSh`. -/
local macro "ck_eval" : tactic => `(tactic| (
  simp [WalCkptCore.step_once, WalCkptCore.start, WalCkptCore.emit, WalCkptCore.take_result,
    WalCkptCore.finish, WalCkptCore.finalize, WalCkptCore.determine_result,
    PagerCkptCore.step_once, PagerCkptCore.emit, PagerCkptCore.take_result, PagerCkptCore.after_publish,
    wal_checkpoint.max_safe_frame, wal_checkpoint.max_safe_frame_loop,
    wal_checkpoint.restarts_log, wal_checkpoint.requires_all, wal_checkpoint.is_truncate,
    walCkInst, ckSlotsInst, pagerCkInst, massert, lift, core.option.Option.take,
    add01, sub10, sub11]
  repeat
    rw [loop]
    simp [wal_checkpoint.max_safe_frame_loop.body, slotsInst, lift, massert, wal_read.READ_SLOTS,
      add_1_1, add_2_1, add_3_1, add_4_1, add01]))

def K1 : CkSh := ⟨2#u64, 0, none, false, false, [u32 0, u32 1, NU, NU, NU], List.replicate 5 false, [0, 1, 0, 0, 0],
  [(0, 1), (0, 2)], 2, 0⟩
def K1L : CkSh := { K1 with ckptLock := true }
def cfgP : wal_checkpoint.WalCkptCfg := { mode := .Passive none, sync_off := false, held_lock := false }
def wc (ph : wal_checkpoint.WalCkptPhase) (wm : U64) (r : Option wal_checkpoint.WalCkptEffectResult) :
    WalCkptCore := ⟨ph, cfgP, 1#u64, 1#u64, wm, true, r⟩
def rr : wal_checkpoint.CkptResult :=
  { wal_max := 2#u64, total := 1#u64, backfilled := 1#u64, restart_held := false, guard_held := true }
def cfgPP : wal_checkpoint.PagerCkptCfg := { mode := .Passive none, sync_off := false }
def pc (ph : wal_checkpoint.PagerCkptPhase) (r : Option wal_checkpoint.PagerCkptEffectResult) :
    PagerCkptCore := ⟨ph, cfgPP, rr, r⟩

theorem w1 : WalCkptCore.step_once walCkInst (newWck (.Passive none)) K1 =
    ok (some (.Emit (.PrepareBackfill 1#u64 1#u64)), wc .AwaitPages 0#u64 none, K1L) := by
  simp [newWck, K1, K1L, wc, cfgP]
  ck_eval
theorem w2 : WalCkptCore.step_once walCkInst (wc .AwaitPages 0#u64 (some (.Pages 1#u64))) K1L =
    ok (some (.Emit .SyncWal), wc .AwaitSyncWal 0#u64 none, K1L) := by
  simp [wc, cfgP]; ck_eval
theorem w5 : WalCkptCore.step_once walCkInst (wc .AwaitSyncWal 0#u64 (some .Ok)) K1L =
    ok (some (.Emit .Backfill), wc .AwaitBackfill 0#u64 none, K1L) := by
  simp [wc, cfgP]; ck_eval
theorem w6 : WalCkptCore.step_once walCkInst (wc .AwaitBackfill 0#u64 (some .Ok)) K1L =
    ok (none, wc .DetermineResult 0#u64 none, K1L) := by
  simp [wc, cfgP]; ck_eval
theorem w7 : WalCkptCore.step_once walCkInst (wc .DetermineResult 0#u64 none) K1L =
    ok (none, wc .Finalize 2#u64 none, K1L) := by
  simp [wc, cfgP, K1L, K1]; ck_eval
theorem w8 : WalCkptCore.step_once walCkInst (wc .Finalize 2#u64 none) K1L =
    ok (some (.Done rr), wc .Done 2#u64 none, K1L) := by
  simp [wc, cfgP, rr]; ck_eval
theorem p1 : PagerCkptCore.step_once pagerCkInst (newPck (.Passive none) rr) K1L =
    ok (some (.Emit .SyncDb), pc .AwaitSyncDb none, K1L) := by
  simp [newPck, pc, cfgPP, rr]; ck_eval
theorem p2 : PagerCkptCore.step_once pagerCkInst (pc .AwaitSyncDb (some .Ok)) K1L =
    ok (some (.Emit (.PublishProof 1#u64)), pc .AwaitProof none, K1L) := by
  simp [pc, cfgPP, rr]; ck_eval
theorem p3 : PagerCkptCore.step_once pagerCkInst (pc .AwaitProof (some .Ok)) K1L =
    ok (none, pc .Finalize none, { K1L with nbackfill := 1 }) := by
  simp [pc, cfgPP, rr, K1L, K1]; ck_eval

theorem cw (ph : wal_checkpoint.WalCkptPhase) wm x : completeW (wc ph wm none) x = wc ph wm (some x) := by
  simp [completeW, WalCkptCore.complete, wc, massert, core.option.Option.is_none]

theorem cp (ph : wal_checkpoint.PagerCkptPhase) x : completeP (pc ph none) x = pc ph (some x) := by
  simp [completeP, PagerCkptCore.complete, pc, massert, core.option.Option.is_none]

theorem e_w1 (s : Sys) (i : Nat) ret (hck : s.ck = K1) :
    (wckStep gateOpts s i (newWck (.Passive none)) ret).2 = setJob (s.setCk K1L) i
      (.wck (wc .AwaitPages 0#u64 (some (.Pages (u64 ((frameRange (s.setCk K1L) 1 1).map (·.page)).eraseDups.length)))) false ret) := by
  simp only [wckStep, hck, w1, Result.match.ok, wckEffect, cw]
  rfl

theorem e_w2 (s : Sys) (i : Nat) ret p (hck : s.ck = K1L) (hp : p = u64 1) (hsf : s.syncFailed = false) :
    (wckStep gateOpts s i (wc .AwaitPages 0#u64 (some (.Pages p))) ret).2 =
      setJob { s.setCk K1L with ops := s.ops ++ [(⟨i, s.wal.length, none⟩ : Op)] } i (.wck (wc .AwaitSyncWal 0#u64 none) true ret) := by
  subst hp
  simp only [u64_1, wckStep, hck, w2, Result.match.ok, wckEffect, submitSync]
  simp [Sys.setCk, hsf]

theorem step_deliverW {s : Sys} {ret} {c c' : WalCkptCore} (hc : completeW c .Ok = c')
    (h : (succs gateOpts s)[0]? = some (.deliver 0, setJob { s with ops := s.ops.eraseIdx 0 } 0 (.wck (completeW c .Ok) false ret))) :
    Step gateOpts s (setJob { s with ops := s.ops.eraseIdx 0 } 0 (.wck c' false ret)) :=
  step_of _ (by rw [hc]) h

theorem e_w5 (s : Sys) (i : Nat) ret (hck : s.ck = K1L) :
    (wckStep gateOpts s i (wc .AwaitSyncWal 0#u64 (some .Ok)) ret).2 =
      setJob { s.setCk K1L with dbVol := (frameRange (s.setCk K1L) 1 1).foldl (fun (db : List (Option Nat)) (f : Frame) => db.set f.page (some f.val)) (s.setCk K1L).dbVol }
        i (.wck (wc .AwaitBackfill 0#u64 (some .Ok)) false ret) := by
  simp only [wckStep, hck, w5, Result.match.ok, wckEffect, cw]
  rfl

theorem e_w6 (s : Sys) (i : Nat) ret (hck : s.ck = K1L) :
    (wckStep gateOpts s i (wc .AwaitBackfill 0#u64 (some .Ok)) ret).2 =
      setJob (s.setCk K1L) i (.wck (wc .DetermineResult 0#u64 none) false ret) := by
  simp only [wckStep, hck, w6, Result.match.ok]

theorem e_w7 (s : Sys) (i : Nat) ret (hck : s.ck = K1L) :
    (wckStep gateOpts s i (wc .DetermineResult 0#u64 none) ret).2 =
      setJob (s.setCk K1L) i (.wck (wc .Finalize 2#u64 none) false ret) := by
  simp only [wckStep, hck, w7, Result.match.ok]

theorem e_w8 (s : Sys) (i : Nat) ret (hck : s.ck = K1L) :
    (wckStep gateOpts s i (wc .Finalize 2#u64 none) ret).2 =
      setJob (s.setCk K1L) i (.pck (newPck (.Passive none) rr) ret) := by
  simp only [wckStep, hck, w8, Result.match.ok]
  rfl

theorem step_pck {o : Opts} {s t : Sys} {i : Nat} {c ret} (hi : i < s.conns.length)
    (hj : (s.conn i).job = .pck c ret) (h : ∃ l, (l, t) ∈ pckStep s i c ret) : Step o s t := by
  obtain ⟨l, h⟩ := h
  refine ⟨l, ?_⟩
  simp only [succs, List.mem_append, List.mem_flatMap, List.mem_range]
  exact .inl (.inl ⟨i, hi, by rw [hj]; exact h⟩)

/-- The state after a database fsync that succeeds. -/
def okS (s : Sys) : Sys :=
  { s with dbDur := s.dbDur.zipWith (fun d v => v.getD d) s.dbVol, dbVol := s.dbVol.map fun _ => none }

theorem e_p1 (s : Sys) (i : Nat) ret (hck : s.ck = K1L) :
    ∃ l, (l, setJob (okS (s.setCk K1L)) i (.pck (pc .AwaitSyncDb (some .Ok)) ret)) ∈
      pckStep s i (newPck (.Passive none) rr) ret := by
  simp only [pckStep, hck, p1, Result.match.ok, cp]
  exact ⟨_, List.mem_append_left _ (List.mem_singleton_self _)⟩

theorem e_p2 (s : Sys) (i : Nat) ret (hck : s.ck = K1L) :
    ∃ l, (l, setJob (s.setCk K1L) i (.pck (pc .AwaitProof (some .Ok)) ret)) ∈
      pckStep s i (pc .AwaitSyncDb (some .Ok)) ret := by
  simp only [pckStep, hck, p2, Result.match.ok, cp]
  exact ⟨_, List.mem_singleton_self _⟩

theorem e_p3 (s : Sys) (i : Nat) ret (hck : s.ck = K1L) :
    ∃ l, (l, setJob (s.setCk { K1L with nbackfill := 1 }) i (.pck (pc .Finalize none) ret)) ∈
      pckStep s i (pc .AwaitProof (some .Ok)) ret := by
  simp only [pckStep, hck, p3, Result.match.ok]
  exact ⟨_, List.mem_singleton_self _⟩

theorem wit_d : ∃ s s', Reach [[tx1, tx2]] 1 0 0 [1] s ∧ s.readerState 0 = .active 1 1 1 ∧
    ActiveRun 0 1 1 s s' ∧ s.written.length < s'.written.length ∧ s.nbackfill < s'.nbackfill := by
  refine ⟨?s, ?s', ?h, ?a, ?r, ?p⟩
  case h =>
    refine .head (step0 _ (e_begin _ 0 tx1 rfl rfl) rfl) ?_
    refine .head (step0 _ (e_c1 _ 0 tx1) rfl) ?_
    refine .head (step0 _ (e_c2 _ 0 tx1) rfl) ?_
    refine .head (step0 _ (e_c3 _ 0 tx1) rfl) ?_
    refine .head (step0 _ (e_c4 _ 0 tx1 (u32_ne0 (by decide) (by decide))) rfl) ?_
    refine .head (step0 _ (e_rr _ 0 tx1 rfl) rfl) ?_
    refine .head (step0 _ (e_c6 _ 0 tx1 r1) rfl) ?_
    refine .head (step0 _ (e_c7 _ 0 tx1 r1 rfl) rfl) ?_
    refine .head (step_kcheck rfl) ?_
    refine .head (step_deliver (tx := tx1) (complete_sync r1) rfl) ?_
    refine .head (step0 _ (e_c9 _ 0 tx1 r1) rfl) ?_
    refine .head (step0 _ (e_c11 _ 0 tx1 r1) rfl) ?_
    refine .head (step0 _ (e_c12 _ 0 tx1 r1) rfl) ?_
    refine .head (step0 _ (e_c14 _ 0 tx1 r1) rfl) ?_
    refine .head (step0 _ (e_d1' _ 0 tx1 _ _ (by decide)) rfl) ?_
    refine .head (step0 _ (e_d3 _ 0 tx1 _ _ _ _) rfl) ?_
    refine .head (step_rload (i := 1) (r := 0) rfl) ?_
    refine .head (step_of (i := 1) _ (congrArg Prod.snd (e_rb1 _ 0 _ (by rfl) (by rfl) (by rfl) (by rfl))) rfl) ?_
    exact .refl
  case a => rfl
  case r =>
    refine .head (stepA_of (step0 _ (e_begin _ 0 tx2 rfl rfl) rfl) rfl) ?_
    refine .head (stepA_of (step0 _ (e_c1 _ 0 tx2) rfl) rfl) ?_
    refine .head (stepA_of (step0 _ (e_c2 _ 0 tx2) rfl) rfl) ?_
    refine .head (stepA_of (step0 _ (e_c3 _ 0 tx2) rfl) rfl) ?_
    refine .head (stepA_of (step0 _ (e_c4 _ 0 tx2 (u32_ne0 (by decide) (by decide))) rfl) rfl) ?_
    refine .head (stepA_of (step0 _ (e_rr2 _ 0 tx2 rfl) rfl) rfl) ?_
    refine .head (stepA_of (step0 _ (e_c6 _ 0 tx2 r2) rfl) rfl) ?_
    refine .head (stepA_of (step0 _ (e_c7 _ 0 tx2 r2 rfl) rfl) rfl) ?_
    refine .head (stepA_of (step_kcheck rfl) rfl) ?_
    refine .head (stepA_of (step_deliver (tx := tx2) (complete_sync r2) rfl) rfl) ?_
    refine .head (stepA_of (step0 _ (e_c9 _ 0 tx2 r2) rfl) rfl) ?_
    refine .head (stepA_of (step0 _ (e_c11 _ 0 tx2 r2) rfl) rfl) ?_
    refine .head (stepA_of (step0 _ (e_c12 _ 0 tx2 r2) rfl) rfl) ?_
    refine .head (stepA_of (step0 _ (e_c14 _ 0 tx2 r2) rfl) rfl) ?_
    refine .head (stepA_of (step0 _ (e_d1t _ 0 tx2 _ _ (by decide)) rfl) rfl) ?_
    refine .head (stepA_of (step0 _ (e_w1 _ 0 _ (by rfl)) rfl) rfl) ?_
    refine .head (stepA_of (step0 _ (e_w2 _ 0 _ _ (by rfl) (by rfl) (by rfl)) rfl) rfl) ?_
    refine .head (stepA_of (step_kcheck rfl) rfl) ?_
    refine .head (stepA_of (step_deliverW (cw _ _ _) rfl) rfl) ?_
    refine .head (stepA_of (step0 _ (e_w5 _ 0 _ (by rfl)) rfl) rfl) ?_
    refine .head (stepA_of (step0 _ (e_w6 _ 0 _ (by rfl)) rfl) rfl) ?_
    refine .head (stepA_of (step0 _ (e_w7 _ 0 _ (by rfl)) rfl) rfl) ?_
    refine .head (stepA_of (step0 _ (e_w8 _ 0 _ (by rfl)) rfl) rfl) ?_
    refine .head (stepA_of (step_pck (i := 0) (by decide) rfl (e_p1 _ 0 _ (by rfl))) rfl) ?_
    refine .head (stepA_of (step_pck (i := 0) (by decide) rfl (e_p2 _ 0 _ (by rfl))) rfl) ?_
    refine .head (stepA_of (step_pck (i := 0) (by decide) rfl (e_p3 _ 0 _ (by rfl))) rfl) ?_
    exact .refl
  case p => decide

end TursoProtocols.System.Witness
