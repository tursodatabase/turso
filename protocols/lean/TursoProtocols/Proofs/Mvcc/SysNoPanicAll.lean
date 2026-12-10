import TursoProtocols.Proofs.Mvcc.SysTheorems
import TursoProtocols.Proofs.Mvcc.SysNoPanicCore
import TursoProtocols.Proofs.Mvcc.SysNoPanicScan

/-! # No step of the version store panics

The proof is an induction on the steps. A step that is not a panic step sets
no pc and not the garbage collection to `panicked`. Each panic step has a
premise that the lemmas of `SysNoPanicCore.lean`, `SysNoPanicScan.lean` and
`SysNoPanic.lean` refute in a reachable state. -/

open Aeneas Aeneas.Std Result
open turso_protocols TursoProtocols.MvccSys TursoProtocols.MvccSysProps

namespace TursoProtocols.Proofs.MvccSys

/-- No transaction and not the garbage collection is at `panicked`. -/
def NoPanicked (s : Sys) : Prop := (∀ y, s.pc y ≠ .panicked) ∧ s.gc ≠ .panicked

theorem runVerdict_pc_gc {s s' : Sys} {x : U64} {vd : mvcc_visibility.Verdict} {b : Bool}
    (h : runVerdict s x vd = .go (s', b)) : s'.pc = s.pc ∧ s'.gc = s.gc := by
  cases vd <;> simp [runVerdict] at h <;> obtain ⟨rfl, -⟩ := h <;> exact ⟨rfl, rfl⟩

theorem beginVisible_pc_gc {s s' : Sys} {x : U64} {v : Ver} {b : Bool}
    (h : beginVisible s x v = .go (s', b)) : s'.pc = s.pc ∧ s'.gc = s.gc := by
  unfold beginVisible at h; split at h
  · exact runVerdict_pc_gc h
  · cases h

theorem endVisible_pc_gc {s s' : Sys} {x : U64} {v : Ver} {b : Bool}
    (h : endVisible s x v = .go (s', b)) : s'.pc = s.pc ∧ s'.gc = s.gc := by
  unfold endVisible at h; split at h
  · exact runVerdict_pc_gc h
  · cases h

theorem chkFrom_ne_panicked (s : Sys) (ks : List Nat) : chkFrom s ks ≠ .panicked := by
  cases ks <;> simp [chkFrom]

theorem NoPanicked.setPc {s : Sys} {x : U64} {p : Pc} (h : NoPanicked s) (hp : p ≠ .panicked) :
    NoPanicked (s.setPc x p) := by
  refine ⟨fun y => ?_, h.2⟩
  by_cases hxy : y = x
  · subst hxy; simpa [Sys.setPc] using hp
  · simpa [Sys.setPc, hxy] using h.1 y

theorem NoPanicked.of_eq {s t : Sys} (h : NoPanicked s) (hp : t.pc = s.pc) (hg : t.gc = s.gc) :
    NoPanicked t := ⟨fun y => hp ▸ h.1 y, hg ▸ h.2⟩

theorem NoPanicked.upd {s t : Sys} {x : U64} {p : Pc} (h : NoPanicked s)
    (hp : t.pc = Function.update s.pc x p) (hg : t.gc = s.gc) (hne : p ≠ .panicked) : NoPanicked t :=
  (h.setPc (x := x) hne).of_eq hp hg

theorem NoPanicked.visible {s s' : Sys} {x : U64} {p : Pc} (hs : NoPanicked s)
    (h : s'.pc = s.pc ∧ s'.gc = s.gc) (hp : p ≠ .panicked) : NoPanicked (s'.setPc x p) :=
  (hs.of_eq h.1 h.2).setPc hp

theorem NoPanicked.visibleNote {s s' : Sys} {x : U64} {p : Pc} {e : Ev} (hs : NoPanicked s)
    (h : s'.pc = s.pc ∧ s'.gc = s.gc) (hp : p ≠ .panicked) : NoPanicked ((s'.note e).setPc x p) :=
  (hs.of_eq (t := s'.note e) h.1 h.2).setPc hp

/-- An effect of `tick` sets no pc and not the garbage collection to
`panicked`. -/
theorem tick_noPanicked {s t : Sys} {x : U64} {p : Pc} (hs : NoPanicked s)
    (h : tick s x p = .go t) : NoPanicked t := by
  cases p <;> simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at h
  all_goals (repeat' split at h)
  all_goals cases h
  all_goals first
    | (refine (hs.of_eq rfl rfl).setPc ?_; simp [chkFrom_ne_panicked])
    | (refine hs.visible (beginVisible_pc_gc ‹_›) ?_; simp)
    | (refine hs.visible (endVisible_pc_gc ‹_›) ?_; simp)
    | (refine hs.visibleNote (endVisible_pc_gc ‹_›) ?_; simp)
    | (obtain ⟨_, _, _, hq⟩ := pub_ex ‹_›; subst hq; exact (hs.of_eq rfl rfl).setPc (by simp))
    | (obtain ⟨-, hq⟩ := releaseExcl_go ‹_›; subst hq; exact (hs.of_eq rfl rfl).setPc (by simp))
    | (refine (hs.of_eq rfl rfl).setPc ?_; split <;> simp)

/-- A panic of `tick` does not occur in a reachable state. -/
theorem tick_ne_panic {ids : List U64} {s : Sys} {x : U64} (hr : Reach ids s) :
    tick s x (s.pc x) ≠ .panic := by
  intro ht
  rcases tick_panic_core hr ht with ⟨k, i, hq | hq | hq | hq⟩ | ⟨k, i, hn, ⟨vis, hq⟩ | ⟨ks, hq⟩ | ⟨ks, hq⟩⟩
  · rcases i with _ | i
    · rw [hq] at ht; simp [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht
    obtain ⟨v, hv⟩ := scan_read_some hr hq
    have hb := read_begin_no_panic hr hq hv
    rw [hq] at ht; simp only [tick, hv, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht
    rcases hvis : beginVisible s x v with ⟨s', _ | _⟩ | _ | _ <;> simp_all
  · obtain ⟨v, hv⟩ := scan_readEnd_some hr hq
    have hb := read_end_no_panic hr hq hv
    rw [hq] at ht; simp only [tick, hv, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht
    rcases hvis : endVisible s x v with ⟨s', _ | _⟩ | _ | _ <;> simp_all
  · rcases i with _ | i
    · rw [hq] at ht; simp [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht
    obtain ⟨v, hv⟩ := scan_delBegin_some hr hq
    have hb := del_begin_no_panic hr hq hv
    rw [hq] at ht; simp only [tick, hv, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht
    rcases hvis : beginVisible s x v with ⟨s', _ | _⟩ | _ | _ <;> simp_all
  · obtain ⟨v, hv⟩ := scan_delEnd_some hr hq
    have hb := del_end_no_panic hr hq hv
    rw [hq] at ht; simp only [tick, hv, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht
    rcases hvis : endVisible s x v with ⟨s', _⟩ | _ | _ <;> simp_all
  · obtain ⟨v, hv⟩ := scan_delDecide_some hr hq; rw [hn] at hv; cases hv
  · obtain ⟨v, hv⟩ := scan_chk_some hr hq; rw [hn] at hv; cases hv
  · obtain ⟨v, hv⟩ := scan_chkBegin_some hr hq; rw [hn] at hv; cases hv

theorem NoPanicked.reach {ids : List U64} {s : Sys} (h : Reach ids s) : NoPanicked s := by
  induction h with
  | refl => exact ⟨fun _ => by simp [Sys.init], by simp [Sys.init]⟩
  | tail hr hs ih =>
    cases hs with
    | begin x =>
      refine ⟨fun y => ?_, ih.2⟩
      by_cases hxy : y = x
      · subst hxy; simp [beginTx]
      · simpa [beginTx, Function.update_of_ne hxy] using ih.1 y
    | skip => exact ih
    | readStart => exact ih.setPc (by simp)
    | delStart => exact ih.setPc (by simp)
    | insert _ x k _ _ _ _ hins =>
      unfold insertVer at hins; simp only at hins
      split at hins
      · cases hins; exact ih.of_eq rfl rfl
      all_goals cases hins
    | insertPanic x k hx _ _ _ hins => exact absurd hins (insertVer_no_panic hr hx)
    | prepare _ x next hx _ _ hp =>
      rcases (prepareTx_go hx hp).2 with ⟨-, -, -, rfl⟩ | ⟨-, hq, -, -, -⟩
      · exact ih.of_eq rfl rfl
      · obtain ⟨_, _, _, rfl⟩ := hq.ex
        exact ih.upd rfl rfl (by split <;> simp)
    | preparePanic x next hx _ _ hp => exact absurd hp (prepare_no_panic hr hx)
    | commit => exact ih.setPc (by simp)
    | rollback _ x _ _ _ hr =>
      obtain ⟨_, _, _, rfl⟩ := (releaseIfHolder_xeq hr).ex
      exact ih.upd rfl rfl (by simp)
    | rollbackPanic x _ _ _ hr => exact (releaseIfHolder_ne_panic hr).elim
    | exclCas x next =>
      unfold casExcl; split
      · exact ih.upd rfl rfl (by simp)
      · exact ih.of_eq rfl rfl
    | exclScan x y rest b' => exact ih.setPc (by split <;> simp)
    | exclGiveUp _ x _ _ hr =>
      obtain ⟨-, rfl⟩ := releaseExcl_go hr
      exact ih.of_eq rfl rfl
    | tick _ x _ ht => exact tick_noPanicked ih ht
    | tickPanic x _ ht => exact absurd ht (tick_ne_panic hr)
    | gcStart => exact ⟨ih.1, by simp [sampleLwm]⟩
    | gcChain => exact ⟨ih.1, by simp [gcKey]⟩
    | gcChainPanic _ l p _ _ _ _ _ _ hg => exact absurd hg (gcVersionChain_no_panic l p _)
    | gcScanEnd => exact ⟨ih.1, by simp⟩
    | gcPrune => exact ih
    | gcEnd => exact ⟨ih.1, by simp⟩

theorem no_panic_holds : no_panic := by
  intro ids s hr
  replace hr := (reach_iff _ _).1 hr
  exact NoPanicked.reach hr


/-! ## A transaction that prepares with `exclusive_tx` is serial

`XInv` follows the holder of `exclusive_tx`. During the scan of the acquire,
each transaction that the scan passed and that has writes does not prepare, and
committed at or before the begin of the holder or at or before
`last_committed_tx_ts`. After the scan, it committed at or before the begin of
the holder. While a transaction holds `exclusive_tx`, the prepare of each other
transaction with writes stops. So when the holder prepares, each other
transaction with writes committed before its begin, or prepares later with a
larger end timestamp. -/

/-- A state that does not prepare and did not commit. -/
def Quiet (st : TxState) : Prop := st = .Active ∨ st = .Aborted ∨ st = .Terminated

/-- The transaction prepares or committed with the end timestamp `e`. -/
def PCe (st : TxState) (e : U64) : Prop := st = .Preparing e ∨ st = .Committed e

theorem Quiet.not_pc {st : TxState} {e : U64} (h : Quiet st) : ¬ PCe st e := by
  rcases h with rfl | rfl | rfl <;> simp [PCe]

/-- The scan of the acquire passed a transaction in the state `st`: it does not
prepare, and it committed at or before `b` or at or before `l`. -/
def C1 (st : TxState) (b l : U64) : Prop :=
  (∀ e, st ≠ .Preparing e) ∧ ∀ e, st = .Committed e → e.val ≤ b.val ∨ e.val ≤ l.val

/-- A transaction in the state `st` does not prepare, and it committed at or
before `b`. -/
def C2 (st : TxState) (b : U64) : Prop :=
  (∀ e, st ≠ .Preparing e) ∧ ∀ e, st = .Committed e → e.val ≤ b.val

theorem C1.quiet {st : TxState} {b l : U64} (h : Quiet st) : C1 st b l := by
  rcases h with rfl | rfl | rfl <;> simp [C1]

theorem C2.quiet {st : TxState} {b : U64} (h : Quiet st) : C2 st b := by
  rcases h with rfl | rfl | rfl <;> simp [C2]

theorem C1.mono {st : TxState} {b l b' l' : U64} (h : C1 st b l) (hb : b.val ≤ b'.val)
    (hl : l.val ≤ l'.val) : C1 st b' l' :=
  ⟨h.1, fun e he => (h.2 e he).imp (fun h1 => h1.trans hb) (fun h1 => h1.trans hl)⟩

theorem C2.mono {st : TxState} {b b' : U64} (h : C2 st b) (hb : b.val ≤ b'.val) : C2 st b' :=
  ⟨h.1, fun e he => (h.2 e he).trans hb⟩

/-- A transaction at `finishing` or `gone` ended, and a commit with writes is at
or before `last_committed_tx_ts`. -/
def LcOk (s : Sys) (y : U64) : Prop :=
  (s.tx y).state = .Terminated ∨
    ∃ e, (s.tx y).state = .Committed e ∧ ((s.tx y).ws ≠ [] → e.val ≤ s.lastCommitted.val)

/-- How a step changes a transaction: no change, a change to a quiet state with
a begin that does not go down, or the commit of a prepared transaction. -/
def TxR (a b : Tx) : Prop :=
  b = a ∨ (a.begin.val ≤ b.begin.val ∧ Quiet b.state) ∨
    ∃ e, a.state = .Preparing e ∧ b = { a with state := .Committed e }

theorem TxR.pc {a b : Tx} {e : U64} (h : TxR a b) (hp : PCe b.state e) :
    PCe a.state e ∧ a.begin = b.begin ∧ a.ws = b.ws := by
  rcases h with rfl | ⟨-, hq⟩ | ⟨e', he, rfl⟩
  · exact ⟨hp, rfl, rfl⟩
  · exact absurd hp hq.not_pc
  · refine ⟨?_, rfl, rfl⟩
    rcases hp with h | h <;> simp at h
    subst h; exact Or.inl he

structure XInv (ids : List U64) (s : Sys) : Prop where
  idsInit : ∀ y, y ∉ ids → s.pc y = .init
  lcP : ∀ y, (s.pc y = .finishing ∨ s.pc y = .gone) → LcOk s y
  scan : ∀ x y rest, x ≠ y → x ≠ mvcc_exclusive.NO_EXCLUSIVE_TX → s.excl = x →
    s.pc x = .exclScan rest → y ∉ rest → (s.tx y).ws ≠ [] →
    C1 (s.tx y).state (s.tx x).begin s.lastCommitted
  held : ∀ x y, x ≠ y → x ≠ mvcc_exclusive.NO_EXCLUSIVE_TX → s.excl = x → ¬ ES (s.pc x) →
    (s.tx y).ws ≠ [] → C2 (s.tx y).state (s.tx x).begin
  ser : ∀ x y ex ey, x ≠ y → x ≠ mvcc_exclusive.NO_EXCLUSIVE_TX → s.exclPrep x = true →
    PCe (s.tx x).state ex → (s.tx y).ws ≠ [] → PCe (s.tx y).state ey →
    ey.val ≤ (s.tx x).begin.val ∨ ex.val < ey.val

theorem XInv.init (ids : List U64) : XInv ids Sys.init where
  idsInit _ _ := rfl
  lcP _ h := by simp [Sys.init] at h
  scan _ _ _ _ _ _ h := by simp [Sys.init] at h
  held _ _ _ _ _ _ h := by simp [Sys.init, Tx.empty] at h
  ser _ _ _ _ _ _ h := by simp [Sys.init] at h

theorem excl_back {s t : Sys} {x : U64}
    (hex : t.excl = s.excl ∨ t.excl = mvcc_exclusive.NO_EXCLUSIVE_TX)
    (hxn : x ≠ mvcc_exclusive.NO_EXCLUSIVE_TX) (h : t.excl = x) : s.excl = x := by
  rcases hex with h1 | h1
  · rw [← h1]; exact h
  · exact absurd (h.symm.trans h1) hxn

theorem XInv.same {ids : List U64} {s t : Sys} (g : XInv ids s) (hp : t.pc = s.pc)
    (hex : t.excl = s.excl ∨ t.excl = mvcc_exclusive.NO_EXCLUSIVE_TX)
    (hlc : t.lastCommitted = s.lastCommitted)
    (hep : t.exclPrep = s.exclPrep) (htx : t.tx = s.tx) : XInv ids t := by
  refine ⟨fun y hy => ?_, fun y hy => ?_, fun x y rest hxy hxn hx hpx hyr hws => ?_,
    fun x y hxy hxn hx hnes hws => ?_, fun x y ex ey hxy hxn hpx hPx hws hPy => ?_⟩
  · rw [hp]; exact g.idsInit y hy
  · rw [hp] at hy; unfold LcOk; rw [htx, hlc]; exact g.lcP y hy
  · rw [hp] at hpx; rw [htx] at hws ⊢; rw [hlc]
    exact g.scan x y rest hxy hxn (excl_back hex hxn hx) hpx hyr hws
  · rw [hp] at hnes; rw [htx] at hws ⊢
    exact g.held x y hxy hxn (excl_back hex hxn hx) hnes hws
  · rw [hep] at hpx; rw [htx] at hPx hws hPy ⊢
    exact g.ser x y ex ey hxy hxn hpx hPx hws hPy

/-- A step that moves `z` to `p` and changes only the transaction `z`. -/
theorem XInv.upd {ids : List U64} {s t : Sys} {z : U64} {p : Pc} (g : XInv ids s)
    (hp : t.pc = Function.update s.pc z p) (hin : s.pc z ≠ .init ∨ z ∈ ids)
    (hes : ¬ ES (s.pc z) ∨ t.excl = mvcc_exclusive.NO_EXCLUSIVE_TX) (hnp : ¬ ES p)
    (hlcp : p = .finishing ∨ p = .gone → LcOk t z)
    (hex : t.excl = s.excl ∨ t.excl = mvcc_exclusive.NO_EXCLUSIVE_TX)
    (hlc : s.lastCommitted.val ≤ t.lastCommitted.val) (hep : t.exclPrep = s.exclPrep)
    (htx : ∀ y, y ≠ z → t.tx y = s.tx y) (htz : TxR (s.tx z) (t.tx z)) : XInv ids t := by
  have hpy : ∀ y, y ≠ z → t.pc y = s.pc y := fun y hy => by rw [hp, Function.update_of_ne hy]
  have hr : ∀ y, TxR (s.tx y) (t.tx y) := fun y => by
    by_cases hy : y = z
    · subst hy; exact htz
    · exact Or.inl (htx y hy)
  have hbeg : ∀ y, (s.tx y).begin.val ≤ (t.tx y).begin.val := fun y => by
    rcases hr y with h | ⟨h, -⟩ | ⟨e, -, h⟩
    · rw [h]
    · exact h
    · rw [h]
  refine ⟨?_, ?_, ?_, ?_, ?_⟩
  · intro y hy
    by_cases hyz : y = z
    · subst hyz; rcases hin with h | h
      · exact absurd (g.idsInit _ hy) h
      · exact absurd h hy
    · rw [hpy y hyz]; exact g.idsInit y hy
  · intro y hy
    by_cases hyz : y = z
    · subst hyz; rw [hp, Function.update_self] at hy; exact hlcp hy
    · rw [hpy y hyz] at hy
      rcases g.lcP y hy with h | ⟨e, h1, h2⟩
      · left; rw [htx y hyz]; exact h
      · right; refine ⟨e, by rw [htx y hyz]; exact h1, fun hw => ?_⟩
        rw [htx y hyz] at hw; exact (h2 hw).trans hlc
  · intro x y rest hxy hxn hx hpx hyr hws
    have hxz : x ≠ z := by
      rintro rfl; rw [hp, Function.update_self] at hpx; exact hnp (by rw [hpx]; trivial)
    rw [hpy x hxz] at hpx
    rw [htx x hxz]
    rcases hr y with h | ⟨-, h⟩ | ⟨e, he, h⟩
    · rw [h] at hws ⊢
      exact (g.scan x y rest hxy hxn (excl_back hex hxn hx) hpx hyr hws).mono le_rfl hlc
    · exact C1.quiet h
    · rw [h] at hws
      exact absurd he ((g.scan x y rest hxy hxn (excl_back hex hxn hx) hpx hyr hws).1 e)
  · intro x y hxy hxn hx hnes hws
    have hsx := excl_back hex hxn hx
    have hnes' : ¬ ES (s.pc x) := by
      by_cases hxz : x = z
      · subst hxz; rcases hes with h | h
        · exact h
        · exact absurd (hx.symm.trans h) hxn
      · rw [hpy x hxz] at hnes; exact hnes
    rcases hr y with h | ⟨-, h⟩ | ⟨e, he, h⟩
    · rw [h] at hws ⊢
      exact (g.held x y hxy hxn hsx hnes' hws).mono (hbeg x)
    · exact C2.quiet h
    · rw [h] at hws
      exact absurd he ((g.held x y hxy hxn hsx hnes' hws).1 e)
  · intro x y ex ey hxy hxn hpx hPx hws hPy
    rw [hep] at hpx
    obtain ⟨hsx, hbx, -⟩ := (hr x).pc hPx
    obtain ⟨hsy, -, hwy⟩ := (hr y).pc hPy
    rw [← hbx]
    exact g.ser x y ex ey hxy hxn hpx hsx (by rw [hwy]; exact hws) hsy

theorem XInv.move {ids : List U64} {s t : Sys} {z : U64} {p : Pc} (g : XInv ids s)
    (m : Move s t z p) (hlx : t.lastCommitted = s.lastCommitted ∧ t.exclPrep = s.exclPrep)
    (hin : s.pc z ≠ .init ∨ z ∈ ids)
    (hes : ¬ ES (s.pc z) ∨ t.excl = mvcc_exclusive.NO_EXCLUSIVE_TX) (hnp : ¬ ES p)
    (hlcp : p = .finishing ∨ p = .gone → LcOk t z) : XInv ids t :=
  g.upd m.pc hin hes hnp hlcp (Or.inl m.excl) (le_of_eq (congrArg UScalar.val hlx.1.symm)) hlx.2
    (fun y _ => congrFun m.tx y) (Or.inl (congrFun m.tx z))

theorem runVerdict_lx {s s' : Sys} {x : U64} {vd : mvcc_visibility.Verdict} {b : Bool}
    (h : runVerdict s x vd = .go (s', b)) :
    s'.lastCommitted = s.lastCommitted ∧ s'.exclPrep = s.exclPrep := by
  cases vd <;> simp [runVerdict] at h <;> obtain ⟨rfl, -⟩ := h <;> exact ⟨rfl, rfl⟩

theorem beginVisible_lx {s s' : Sys} {x : U64} {v : Ver} {b : Bool}
    (h : beginVisible s x v = .go (s', b)) :
    s'.lastCommitted = s.lastCommitted ∧ s'.exclPrep = s.exclPrep := by
  unfold beginVisible at h; split at h
  · exact runVerdict_lx h
  · cases h

theorem endVisible_lx {s s' : Sys} {x : U64} {v : Ver} {b : Bool}
    (h : endVisible s x v = .go (s', b)) :
    s'.lastCommitted = s.lastCommitted ∧ s'.exclPrep = s.exclPrep := by
  unfold endVisible at h; split at h
  · exact runVerdict_lx h
  · cases h

theorem chkFrom_nfg (s : Sys) (ks : List Nat) :
    ¬ (chkFrom s ks = .finishing ∨ chkFrom s ks = .gone) := by
  cases ks <;> simp [chkFrom]

theorem publishTx_lc_ge (s : Sys) (x e : U64) :
    s.lastCommitted.val ≤ (publishTx s x e).lastCommitted.val ∧
      ((s.tx x).ws ≠ [] → e.val ≤ (publishTx s x e).lastCommitted.val) := by
  unfold publishTx; split_ifs with hc
  · refine ⟨le_rfl, fun hw => ?_⟩
    have := hc.resolve_left hw
    simpa using this
  · simp only [not_or] at hc
    have := hc.2
    simp at this
    exact ⟨by simp; omega, fun _ => by simp⟩

/-- The prepare of `x`. -/
theorem XInv.prep {ids : List U64} {s t : Sys} {x : U64} {q : Pc} (g : XInv ids s) (I : Inv s)
    (hx : s.pc x = .idle) (hp : t.pc = Function.update s.pc x q) (hq : ¬ ES q)
    (hqf : q ≠ .finishing ∧ q ≠ .gone)
    (htx : ∀ y, y ≠ x → t.tx y = s.tx y) (htb : (t.tx x).begin = (s.tx x).begin)
    (htw : (t.tx x).ws = (s.tx x).ws) (hts : (t.tx x).state = .Preparing s.clock)
    (hex : t.excl = s.excl) (hlc : t.lastCommitted = s.lastCommitted)
    (hep : t.exclPrep = Function.update s.exclPrep x (decide (s.excl = x)))
    (hnot : ¬ (s.excl ≠ x ∧ s.excl ≠ mvcc_exclusive.NO_EXCLUSIVE_TX ∧ (s.tx x).ws ≠ [])) :
    XInv ids t := by
  have hpy : ∀ y, y ≠ x → t.pc y = s.pc y := fun y hy => by rw [hp, Function.update_of_ne hy]
  have hpx : t.pc x = q := by rw [hp, Function.update_self]
  have hblk : ∀ w, w ≠ x → w ≠ mvcc_exclusive.NO_EXCLUSIVE_TX → s.excl = w →
      (s.tx x).ws = [] := fun w hw hwn he => by
    by_contra hne; exact hnot ⟨by rw [he]; exact hw, by rw [he]; exact hwn, hne⟩
  refine ⟨?_, ?_, ?_, ?_, ?_⟩
  · intro y hy
    by_cases hyx : y = x
    · subst hyx; exact absurd (g.idsInit _ hy) (by rw [hx]; simp)
    · rw [hpy y hyx]; exact g.idsInit y hy
  · intro y hy
    by_cases hyx : y = x
    · subst hyx; rw [hpx] at hy; exact (hy.elim hqf.1 hqf.2).elim
    · rw [hpy y hyx] at hy; unfold LcOk; rw [htx y hyx, hlc]; exact g.lcP y hy
  · intro w y rest hwy hwn hw hpw hyr hws
    have hwx : w ≠ x := by rintro rfl; rw [hpx] at hpw; exact hq (by rw [hpw]; trivial)
    rw [hex] at hw; rw [hpy w hwx] at hpw
    by_cases hyx : y = x
    · subst hyx; rw [htw] at hws; exact absurd (hblk w hwx hwn hw) hws
    · rw [htx y hyx] at hws ⊢; rw [htx w hwx, hlc]; exact g.scan w y rest hwy hwn hw hpw hyr hws
  · intro w y hwy hwn hw hnes hws
    rw [hex] at hw
    by_cases hyx : y = x
    · subst hyx; rw [htw] at hws; exact absurd (hblk w hwy hwn hw) hws
    · rw [htx y hyx] at hws ⊢
      by_cases hwx : w = x
      · subst hwx; rw [htb]; exact g.held w y hwy hwn hw (by rw [hx]; simp [ES]) hws
      · rw [htx w hwx]; rw [hpy w hwx] at hnes; exact g.held w y hwy hwn hw hnes hws
  · intro w y ew ey hwy hwn hpw hPw hws hPy
    rw [hep] at hpw
    by_cases hwx : w = x
    · subst hwx
      rw [Function.update_self, decide_eq_true_eq] at hpw
      have hyx : y ≠ w := fun h => hwy h.symm
      rw [htx y hyx] at hws hPy
      have hc := g.held w y hwy hwn hpw (by rw [hx]; simp [ES]) hws
      left; rw [htb]
      rcases hPy with h | h
      · exact absurd h (hc.1 ey)
      · exact hc.2 ey h
    · rw [Function.update_of_ne hwx] at hpw
      rw [htx w hwx] at hPw ⊢
      by_cases hyx : y = x
      · subst hyx
        right
        rw [hts] at hPy
        have hey : s.clock = ey := by rcases hPy with h | h <;> simp at h; exact h
        rw [← hey]
        have hend : (s.tx w).end_ts = some ew := by
          rcases hPw with h | h
          · exact (I.b4 w).2.1 ew h
          · exact (I.b4 w).2.2 ew h
        exact (I.tu.endLt w ew hend).2
      · rw [htx y hyx] at hws hPy
        exact g.ser w y ew ey hwy hwn hpw hPw hws hPy

/-- The CAS of `x` that takes `exclusive_tx`. -/
theorem XInv.cas {ids : List U64} {s : Sys} {x next : U64} (g : XInv ids s) (I : Inv s)
    (hx : s.pc x = .idle) :
    XInv ids ({ s with clock := next, excl := x }.setPc x (.exclScan ids)) := by
  have hxi : x ∈ ids := by
    by_contra h; have := g.idsInit x h; rw [hx] at this; cases this
  refine ⟨?_, ?_, ?_, ?_, ?_⟩
  · intro y hy
    have hyx : y ≠ x := fun h => hy (h ▸ hxi)
    simp only [Sys.setPc, Function.update_of_ne hyx]; exact g.idsInit y hy
  · intro y hy
    by_cases hyx : y = x
    · subst hyx; simp [Sys.setPc] at hy
    · simp only [Sys.setPc, Function.update_of_ne hyx] at hy; exact g.lcP y hy
  · intro w y rest hwy hwn hw hpw hyr hws
    change x = w at hw; subst hw
    simp [Sys.setPc] at hpw
    subst hpw
    have h2 := I.initTx y (g.idsInit y hyr)
    exact (hws (by show (s.tx y).ws = []; rw [h2]; rfl)).elim
  · intro w y hwy hwn hw hnes hws
    change x = w at hw; subst hw
    simp [Sys.setPc, ES] at hnes
  · intro w y ew ey hwy hwn hpw hPw hws hPy
    exact g.ser w y ew ey hwy hwn hpw hPw hws hPy

/-- The scan of the acquire passes `y`: `y` does not prepare, and it committed
at or before the begin of `x` or at or before `last_committed_tx_ts`. -/
theorem clean_scan {ids : List U64} {s : Sys} {x y : U64} {b : Bool} (g : XInv ids s)
    (I : Inv s) (hxy : x ≠ y)
    (hb : mvcc_exclusive.blocks_acquire x (some (s.tx x).begin) y (s.tx y).state = ok b)
    (hc : ¬ (s.live y = true ∧ b = true)) (hws : (s.tx y).ws ≠ []) :
    C1 (s.tx y).state (s.tx x).begin s.lastCommitted := by
  cases hl : s.live y
  · have hnn : ¬ neutral (s.pc y) := fun h => by have := I.lv y h; rw [hl] at this; cases this
    unfold neutral at hnn
    by_cases h1 : s.pc y = .init
    · exact (hws (by rw [I.initTx y h1]; rfl)).elim
    by_cases h2 : s.pc y = .terminate
    · have := I.pcst y; rw [h2] at this
      exact C1.quiet (Or.inr (Or.inl this))
    have h3 : s.pc y = .finishing ∨ s.pc y = .gone := by
      by_contra h; push_neg at h; exact hnn ⟨h1, h2, h.1, h.2⟩
    rcases g.lcP y h3 with h | ⟨e, he, hle⟩
    · exact C1.quiet (Or.inr (Or.inr h))
    · refine ⟨fun e' => by rw [he]; simp, fun e' he' => ?_⟩
      rw [he] at he'; cases he'
      exact Or.inr (hle hws)
  · have hb' : b = false := by cases b <;> simp_all
    subst hb'
    unfold mvcc_exclusive.blocks_acquire at hb
    rw [if_neg (fun h => hxy h.symm)] at hb
    generalize (s.tx y).state = st at hb ⊢
    cases st with
    | Committed e =>
      simp at hb
      refine ⟨by simp, fun e' he' => ?_⟩
      cases he'; left; omega
    | Preparing e => simp at hb
    | _ => exact C1.quiet (by simp [Quiet])

/-- One step of the scan of the acquire. -/
theorem XInv.escan {ids : List U64} {s : Sys} {x y : U64} {rest : List U64} {b : Bool}
    (g : XInv ids s) (I : Inv s) (hx : s.pc x = .exclScan rest)
    (hb : mvcc_exclusive.blocks_acquire x (some (s.tx x).begin) y (s.tx y).state = ok b) :
    XInv ids (s.setPc x (if s.live y ∧ b then .exclBusy else .exclScan (rest.erase y))) := by
  have hpy : ∀ w, w ≠ x →
      (s.setPc x (if s.live y ∧ b then Pc.exclBusy else .exclScan (rest.erase y))).pc w = s.pc w :=
    fun w hw => by simp [Sys.setPc, Function.update_of_ne hw]
  have hxi : x ∈ ids := by
    by_contra h; have := g.idsInit x h; rw [hx] at this; cases this
  refine ⟨?_, ?_, ?_, ?_, ?_⟩
  · intro v hv
    have hvx : v ≠ x := fun h => hv (h ▸ hxi)
    rw [hpy v hvx]; exact g.idsInit v hv
  · intro v hv
    by_cases hvx : v = x
    · subst hvx; simp only [Sys.setPc, Function.update_self] at hv; split_ifs at hv <;> simp at hv
    · rw [hpy v hvx] at hv; exact g.lcP v hv
  · intro w v rest' hwv hwn hw hpw hvr hws
    by_cases hwx : w = x
    · subst hwx
      simp only [Sys.setPc, Function.update_self] at hpw
      by_cases hc : s.live y = true ∧ b = true
      · rw [if_pos hc] at hpw; cases hpw
      · rw [if_neg hc] at hpw
        cases hpw
        change C1 (s.tx v).state (s.tx w).begin s.lastCommitted
        change (s.tx v).ws ≠ [] at hws
        by_cases hvy : v = y
        · subst hvy
          exact clean_scan g I hwv hb hc hws
        · exact g.scan w v rest hwv hwn hw hx (fun h => hvr ((List.mem_erase_of_ne hvy).mpr h)) hws
    · rw [hpy w hwx] at hpw; exact g.scan w v rest' hwv hwn hw hpw hvr hws
  · intro w v hwv hwn hw hnes hws
    by_cases hwx : w = x
    · subst hwx
      simp only [Sys.setPc, Function.update_self] at hnes
      split_ifs at hnes <;> simp [ES] at hnes
    · rw [hpy w hwx] at hnes; exact g.held w v hwv hwn hw hnes hws
  · intro w v ew ev hwv hwn hpw hPw hws hPv
    exact g.ser w v ew ev hwv hwn hpw hPw hws hPv

/-- The end of the scan of the acquire. -/
theorem XInv.scanEnd {ids : List U64} {s : Sys} {x : U64} (g : XInv ids s)
    (hx : s.pc x = .exclScan []) :
    XInv ids (s.setPc x (if (s.tx x).begin < s.lastCommitted then .exclBusy else .idle)) := by
  have hpy : ∀ w, w ≠ x →
      (s.setPc x (if (s.tx x).begin < s.lastCommitted then Pc.exclBusy else .idle)).pc w = s.pc w :=
    fun w hw => by simp [Sys.setPc, Function.update_of_ne hw]
  have hxi : x ∈ ids := by
    by_contra h; have := g.idsInit x h; rw [hx] at this; cases this
  refine ⟨?_, ?_, ?_, ?_, ?_⟩
  · intro v hv
    have hvx : v ≠ x := fun h => hv (h ▸ hxi)
    rw [hpy v hvx]; exact g.idsInit v hv
  · intro v hv
    by_cases hvx : v = x
    · subst hvx; simp only [Sys.setPc, Function.update_self] at hv; split_ifs at hv <;> simp at hv
    · rw [hpy v hvx] at hv; exact g.lcP v hv
  · intro w v rest hwv hwn hw hpw hvr hws
    by_cases hwx : w = x
    · subst hwx; simp only [Sys.setPc, Function.update_self] at hpw; split_ifs at hpw <;> simp at hpw
    · rw [hpy w hwx] at hpw; exact g.scan w v rest hwv hwn hw hpw hvr hws
  · intro w v hwv hwn hw hnes hws
    by_cases hwx : w = x
    · subst hwx
      simp only [Sys.setPc, Function.update_self] at hnes
      split_ifs at hnes with hlt
      · simp [ES] at hnes
      · have c := g.scan w v [] hwv hwn hw hx (by simp) hws
        refine ⟨c.1, fun e he => ?_⟩
        rcases c.2 e he with h1 | h1
        · exact h1
        · have : ¬ (s.tx w).begin.val < s.lastCommitted.val := hlt
          change e.val ≤ (s.tx w).begin.val
          omega
    · rw [hpy w hwx] at hnes; exact g.held w v hwv hwn hw hnes hws
  · intro w v ew ev hwv hwn hpw hPw hws hPv
    exact g.ser w v ew ev hwv hwn hpw hPw hws hPv

macro "xnp" : tactic => `(tactic| first | (simp [ES]; done) | exact chkFrom_nes _ _)
macro "xlcp" : tactic => `(tactic| (intro h; first | (simp at h; done) | exact absurd h (chkFrom_nfg _ _)))

theorem XInv.ofTick {ids : List U64} {s t : Sys} {x : U64} (g : XInv ids s) (I : Inv s)
    (h : tick s x (s.pc x) = .go t) : XInv ids t := by
  generalize hq : s.pc x = q at h
  cases q with
  | rewrite ks =>
    cases ks with
    | nil =>
      obtain ⟨e, hst, hxe, hex, hlc, hep⟩ := tick_rewriteNil hq (by rw [hq]; exact h)
      have hge := publishTx_lc_ge s x e
      exact g.upd (z := x) (p := .finishing) (by rw [hxe.pc]; rfl) (Or.inl (by rw [hq]; simp))
        (Or.inl (by rw [hq]; simp [ES])) (by simp [ES])
        (fun _ => Or.inr ⟨e, by rw [hxe.tx]; exact hst, fun hw => by
          rw [hlc]; rw [hxe.tx] at hw; exact hge.2 hw⟩)
        (by rw [hex]; split_ifs
            · exact Or.inr rfl
            · exact Or.inl rfl)
        (by rw [hlc]; exact hge.1) (by rw [hep]) (fun y _ => by rw [hxe.tx]; rfl)
        (Or.inl (by rw [hxe.tx]; rfl))
    | cons k ks =>
      simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at h
      repeat' split at h
      all_goals (try cases h)
      exact g.upd rfl (Or.inl (by rw [hq]; simp)) (Or.inl (by rw [hq]; simp [ES])) (by xnp)
        (by xlcp) (Or.inl rfl) le_rfl rfl (fun _ _ => rfl) (Or.inl rfl)
  | exclScan r =>
    cases r with
    | nil =>
      rw [tick_exclScanNil (t := t) hq (by rw [hq]; exact h)]
      exact g.scanEnd hq
    | cons => simp [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at h
  | exclBusy =>
    obtain ⟨-, rfl⟩ := tick_exclBusy hq (by rw [hq]; exact h)
    exact g.upd (p := .idle) rfl (Or.inl (by rw [hq]; simp)) (Or.inr rfl) (by simp [ES])
      (by xlcp) (Or.inr rfl) le_rfl rfl (fun _ _ => rfl) (Or.inl rfl)
  | terminate =>
    simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at h; cases h
    exact g.upd rfl (Or.inl (by rw [hq]; simp)) (Or.inl (by rw [hq]; simp [ES])) (by simp [ES])
      (fun _ => Or.inl (by simp [Sys.setPc, Sys.modTx])) (Or.inl rfl) le_rfl rfl
      (fun y hy => by simp [Sys.setPc, Sys.modTx, Function.update_of_ne hy])
      (Or.inr (Or.inl ⟨by simp [Sys.setPc, Sys.modTx],
        Or.inr (Or.inr (by simp [Sys.setPc, Sys.modTx]))⟩))
  | finishing =>
    simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at h; cases h
    exact g.upd (p := .gone) rfl (Or.inl (by rw [hq]; simp)) (Or.inl (by rw [hq]; simp [ES]))
      (by simp [ES]) (fun _ => g.lcP x (Or.inl hq)) (Or.inl rfl) le_rfl rfl (fun _ _ => rfl)
      (Or.inl rfl)
  | _ =>
    have hpc := I.pcst x
    rw [hq] at hpc
    simp only [tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at h
    repeat' split at h
    all_goals (try cases h)
    all_goals (try (first | contradiction | (injections; done)))
    all_goals first
      | exact g.upd rfl (Or.inl (by rw [hq]; simp)) (Or.inl (by rw [hq]; simp [ES])) (by xnp)
          (by xlcp) (Or.inl rfl) le_rfl rfl (fun _ _ => rfl) (Or.inl rfl)
      | exact g.upd rfl (Or.inl (by rw [hq]; simp)) (Or.inl (by rw [hq]; simp [ES])) (by xnp)
          (by xlcp) (Or.inl rfl) le_rfl rfl
          (fun y hy => by simp [Sys.setPc, Sys.modTx, Function.update_of_ne hy])
          (Or.inr (Or.inl ⟨by simp [Sys.setPc, Sys.modTx],
            Or.inl (by simp [Sys.setPc, Sys.modTx]; simpa [PcSt] using hpc)⟩))
      | (have hb := ‹beginVisible _ _ _ = _›
         have hm := beginVisible_move hb
         have hl := beginVisible_lx hb
         exact g.move (hm _) hl
          (Or.inl (by rw [hq]; simp)) (Or.inl (by rw [hq]; simp [ES])) (by xnp) (by xlcp))
      | (have hb := ‹endVisible _ _ _ = _›
         have hm := endVisible_move hb
         have hl := endVisible_lx hb
         first
           | exact g.move ((hm _).1) hl
              (Or.inl (by rw [hq]; simp)) (Or.inl (by rw [hq]; simp [ES])) (by xnp) (by xlcp)
           | exact g.move ((hm _).2 _ _ _) hl
              (Or.inl (by rw [hq]; simp)) (Or.inl (by rw [hq]; simp [ES])) (by xnp) (by xlcp))

theorem XInv.step {ids : List U64} {s t : Sys} (g : XInv ids s) (I : Inv s)
    (hn : ∀ y, t.pc y ≠ .panicked) (hs : Step ids s t) : XInv ids t := by
  cases hs with
  | begin x next hxi hx _ =>
    exact g.upd (p := .idle) rfl (Or.inr hxi) (Or.inl (by rw [hx]; simp [ES])) (by simp [ES])
      (by xlcp) (Or.inl rfl) le_rfl rfl
      (fun y hy => by simp [beginTx, Function.update_of_ne hy])
      (Or.inr (Or.inl ⟨by simp [beginTx, I.initTx x hx, Tx.empty], Or.inl (by simp [beginTx])⟩))
  | skip next _ => exact g.same rfl (Or.inl rfl) rfl rfl rfl
  | readStart x k hx _ _ =>
    exact g.upd rfl (Or.inl (by rw [hx]; simp)) (Or.inl (by rw [hx]; simp [ES])) (by simp [ES])
      (by xlcp) (Or.inl rfl) le_rfl rfl (fun _ _ => rfl) (Or.inl rfl)
  | delStart x k hx _ _ =>
    exact g.upd rfl (Or.inl (by rw [hx]; simp)) (Or.inl (by rw [hx]; simp [ES])) (by simp [ES])
      (by xlcp) (Or.inl rfl) le_rfl rfl (fun _ _ => rfl) (Or.inl rfl)
  | insert _ x k hx ha _ _ hi =>
    obtain ⟨j, -, rfl⟩ := insertVer_eq hi
    exact g.upd (z := x) (p := .idle)
      (by rw [← hx]; exact (Function.update_eq_self x s.pc).symm)
      (Or.inl (by rw [hx]; simp)) (Or.inl (by rw [hx]; simp [ES])) (by simp [ES]) (by xlcp)
      (Or.inl rfl) le_rfl rfl
      (fun y hy => by simp [Sys.modTx, Function.update_of_ne hy])
      (Or.inr (Or.inl ⟨by simp [Sys.modTx], Or.inl (by simp [Sys.modTx, ha])⟩))
  | insertPanic x => exact absurd (by simp [Sys.setPc]) (hn x)
  | prepare _ x next hx _ _ hp =>
    rcases (prepareTx_go hx hp).2 with ⟨-, -, -, rfl⟩ | ⟨hnot, hq, hex, hlc, hep⟩
    · exact g.same rfl (Or.inl rfl) rfl rfl rfl
    · obtain ⟨a, b, c, rfl⟩ := hq.ex
      exact g.prep (q := if (s.tx x).ws = [] then .waitDeps else .prepared) I hx rfl
        (by split <;> simp [ES]) (by split <;> simp)
        (fun y hy => by simp [prepOld, Sys.setPc, Sys.modTx, Function.update_of_ne hy])
        (by simp [prepOld, Sys.setPc, Sys.modTx]) (by simp [prepOld, Sys.setPc, Sys.modTx])
        (by simp [prepOld, Sys.setPc, Sys.modTx]) hex hlc hep hnot
  | preparePanic x => exact absurd (by simp [Sys.setPc]) (hn x)
  | commit x e hx hst _ =>
    exact g.upd rfl (Or.inl (by rw [hx]; simp)) (Or.inl (by rw [hx]; simp [ES])) (by simp [ES])
      (by xlcp) (Or.inl rfl) le_rfl rfl
      (fun y hy => by simp [Sys.setPc, Sys.modTx, Function.update_of_ne hy])
      (Or.inr (Or.inr ⟨e, hst, by simp [Sys.setPc, Sys.modTx]⟩))
  | rollback _ x hx _ _ hr =>
    rw [releaseIfHolder_eq] at hr; cases hr
    have hin : s.pc x ≠ .init ∨ x ∈ ids := Or.inl (by rcases hx with h | h <;> rw [h] <;> simp)
    have hes : ¬ ES (s.pc x) := by rcases hx with h | h <;> rw [h] <;> simp [ES]
    split
    · exact g.upd rfl hin (Or.inl hes) (by simp [ES]) (by xlcp) (Or.inr rfl) le_rfl rfl
        (fun y hy => by simp [Sys.setPc, Sys.modTx, Function.update_of_ne hy])
        (Or.inr (Or.inl ⟨by simp [Sys.setPc, Sys.modTx],
          Or.inr (Or.inl (by simp [Sys.setPc, Sys.modTx]))⟩))
    · exact g.upd rfl hin (Or.inl hes) (by simp [ES]) (by xlcp) (Or.inl rfl) le_rfl rfl
        (fun y hy => by simp [Sys.setPc, Sys.modTx, Function.update_of_ne hy])
        (Or.inr (Or.inl ⟨by simp [Sys.setPc, Sys.modTx],
          Or.inr (Or.inl (by simp [Sys.setPc, Sys.modTx]))⟩))
  | rollbackPanic x _ _ _ hr => exact (releaseIfHolder_ne_panic hr).elim
  | exclCas x next hx _ _ _ =>
    unfold casExcl; split
    · exact g.cas I hx
    · exact g.same rfl (Or.inl rfl) rfl rfl rfl
  | exclScan x y rest b hx _ hb => exact g.escan I hx hb
  | exclGiveUp _ x _ _ hr =>
    obtain ⟨-, rfl⟩ := releaseExcl_go hr
    exact g.same rfl (Or.inr rfl) rfl rfl rfl
  | tick _ x _ ht => exact g.ofTick I ht
  | tickPanic x => exact absurd (by simp [Sys.setPc]) (hn x)
  | _ => exact g.same rfl (Or.inl rfl) rfl rfl rfl

theorem XInv.reach {ids : List U64} {s : Sys} (h : Reach ids s) : XInv ids s := by
  induction h with
  | refl => exact XInv.init ids
  | tail hr hs ih => exact ih.step (Inv.reach hr) (NoPanicked.reach (hr.tail hs)).1 hs

theorem exclusive_serial_holds : exclusive_serial := by
  intro ids s x y ex ey hr hxy hxn hep hx hy hws
  replace hr := (reach_iff _ _).1 hr
  have I := Inv.reach hr
  have hpx : s.pc x ≠ .init := fun h => by
    have := I.initTx x h; rw [this] at hx; simp [Tx.empty] at hx
  have hne : (s.tx x).begin ≠ ey := I.tu.endBegin y x ey hpx ((I.b4 y).2.2 ey hy)
  rcases (XInv.reach hr).ser x y ex ey hxy hxn hep (Or.inr hx) hws (Or.inr hy) with h | h
  · left
    show ey.val < (s.tx x).begin.val
    exact Nat.lt_of_le_of_ne h (fun e => hne (UScalar.eq_of_val_eq e).symm)
  · right; exact h

end TursoProtocols.Proofs.MvccSys
