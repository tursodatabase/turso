import TursoProtocols.Proofs.Mvcc.SysChain

/-! # The scans stay in the bounds of their chain

At a scan, `tick` looks up the version at the index of the scan, and panics
when the chain has no version at that index. Other transactions and the garbage
collection change the chains between two steps of a scan. This file proves that
in each reachable state the lookup of a scan finds a version: each step that
changes the length of a chain needs a free lock of that chain, and a scan holds
the lock of its chain. Only the conflict check at index 0 does not hold the
lock, and it looks up no version.

A visibility call or a core function of a scan can still panic. This file does
not look at those panics. -/

open Aeneas Aeneas.Std Result
open turso_protocols TursoProtocols.MvccSys

namespace TursoProtocols.Proofs.MvccSys

/-- The bound of the index of a scan at `p`. A place that looks up version `i`
needs `i` below the length of the chain. A place that looks up version `i - 1`
needs `i` at most the length of the chain. -/
def ScanIn (s : Sys) : Pc → Prop
  | .read k i | .delBegin k i => i ≤ (s.chain k).length
  | .readEnd k i | .delEnd k i | .delDecide k i _ => i < (s.chain k).length
  | .chk (k :: _) i => i ≤ (s.chain k).length
  | .chkBegin (k :: _) i => i < (s.chain k).length
  | _ => True

/-- Each transaction is in the bounds of its scan. -/
def ScanInv (s : Sys) : Prop := ∀ x, ScanIn s (s.pc x)

theorem ScanInv.init : ScanInv Sys.init := fun _ => trivial

/-- The bound at `p` reads only the lengths of the chains whose lock `p` holds. -/
theorem ScanIn.mono {s t : Sys} {p : Pc} (h : ScanIn s p)
    (hl : ∀ k, (readerAt k p || writerAt k p) = true → (t.chain k).length = (s.chain k).length) :
    ScanIn t p := by
  cases p with
  | read k i => simp only [ScanIn] at h ⊢; rw [hl k (by simp [readerAt])]; exact h
  | readEnd k i => simp only [ScanIn] at h ⊢; rw [hl k (by simp [readerAt])]; exact h
  | delBegin k i => simp only [ScanIn] at h ⊢; rw [hl k (by simp [writerAt])]; exact h
  | delEnd k i => simp only [ScanIn] at h ⊢; rw [hl k (by simp [writerAt])]; exact h
  | delDecide k i vis => simp only [ScanIn] at h ⊢; rw [hl k (by simp [writerAt])]; exact h
  | chk ks i =>
    rcases ks with _ | ⟨k, ks⟩
    · trivial
    · rcases i with _ | i
      · simp [ScanIn]
      · simp only [ScanIn] at h ⊢; rw [hl k (by simp [readerAt])]; exact h
  | chkBegin ks i =>
    rcases ks with _ | ⟨k, ks⟩
    · trivial
    · simp only [ScanIn] at h ⊢; rw [hl k (by simp [readerAt])]; exact h
  | _ => trivial

theorem pc_update_or {s t : Sys} {x : U64} {p : Pc} {P : Pc → Prop}
    (hpc : t.pc = Function.update s.pc x p) (hp : P p) : ∀ y, t.pc y = s.pc y ∨ P (t.pc y) := by
  intro y; rw [hpc]
  by_cases hy : y = x
  · subst hy; right; rw [Function.update_self]; exact hp
  · left; exact Function.update_of_ne hy _ _

/-- A step that keeps the length of each chain. -/
theorem ScanInv.keep {s t : Sys} (h : ScanInv s)
    (hl : ∀ k, (t.chain k).length = (s.chain k).length)
    (hpc : ∀ y, t.pc y = s.pc y ∨ ScanIn s (t.pc y)) : ScanInv t := by
  intro y
  rcases hpc y with e | e
  · rw [e]; exact (h y).mono fun k _ => hl k
  · exact e.mono fun k _ => hl k

/-- A step that changes only the chain of `k`, under a free lock of `k`. -/
theorem ScanInv.free {s t : Sys} {k : Nat} (h : ScanInv s) (hf : lockFree s k)
    (hc : ∀ k', k' ≠ k → t.chain k' = s.chain k')
    (hpc : ∀ y, t.pc y = s.pc y ∨ ScanIn t (t.pc y)) : ScanInv t := by
  intro y
  rcases hpc y with e | e
  · rw [e]
    refine (h y).mono fun k' hk' => ?_
    by_cases hkk : k' = k
    · subst hkk; obtain ⟨h1, h2⟩ := hf y; simp [h1, h2] at hk'
    · rw [hc k' hkk]
  · exact e

theorem ScanInv.move {s t : Sys} {x : U64} {p : Pc} (h : ScanInv s) (m : Move s t x p)
    (hp : ScanIn s p) : ScanInv t :=
  h.keep (fun k => by rw [m.chain]) (pc_update_or m.pc hp)

theorem scanIn_chkFrom (s : Sys) (ks : List Nat) : ScanIn s (chkFrom s ks) := by
  cases ks <;> simp [chkFrom, ScanIn]

theorem lt_of_get {l : List Ver} {i : Nat} {v : Ver} (h : l[i]? = some v) : i < l.length :=
  (List.getElem?_eq_some_iff.mp h).1

theorem ScanInv.xeq {s t : Sys} (h : ScanInv s) (e : XEq s t) : ScanInv t :=
  fun y => by rw [e]; exact h y

theorem ScanInv.tick {s t : Sys} {x : U64} (h : ScanInv s) (hlk : lockOk s x (s.pc x))
    (ht : tick s x (s.pc x) = .go t) : ScanInv t := by
  have hx := h x
  generalize hq : s.pc x = q at hlk ht hx
  cases q with
  | read k n =>
    cases n with
    | zero =>
      simp only [MvccSys.tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht; cases ht
      exact h.keep (fun _ => rfl) (pc_update_or rfl trivial)
    | succ i =>
      simp only [MvccSys.tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht
      split at ht
      · cases ht
      · rename_i v hv
        have hi := lt_of_get hv
        split at ht <;> cases ht
        · exact h.move (beginVisible_move (by assumption) _) (by simp [ScanIn]; omega)
        · exact h.move (beginVisible_move (by assumption) _) (by simp [ScanIn]; omega)
  | readEnd k i =>
    simp only [ScanIn] at hx
    simp only [MvccSys.tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht
    split at ht
    · cases ht
    · split at ht <;> cases ht
      · exact h.move ((endVisible_move (by assumption) _).2 _ _ _) trivial
      · exact h.move ((endVisible_move (by assumption) _).1) (by simp [ScanIn]; omega)
  | delBegin k n =>
    cases n with
    | zero =>
      simp only [MvccSys.tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht; cases ht
      exact h.keep (fun _ => rfl) (pc_update_or rfl trivial)
    | succ i =>
      simp only [MvccSys.tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht
      split at ht
      · cases ht
      · rename_i v hv
        have hi := lt_of_get hv
        split at ht <;> cases ht
        · exact h.move (beginVisible_move (by assumption) _) (by simp [ScanIn]; omega)
        · exact h.move (beginVisible_move (by assumption) _) (by simp [ScanIn]; omega)
  | delEnd k i =>
    simp only [ScanIn] at hx
    simp only [MvccSys.tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht
    split at ht
    · cases ht
    · split at ht <;> cases ht
      exact h.move ((endVisible_move (by assumption) _).1) (by simp [ScanIn]; omega)
  | delDecide k i vis =>
    simp only [ScanIn] at hx
    simp only [MvccSys.tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht
    split at ht
    · cases ht
    · split at ht
      · split at ht <;> cases ht
        · exact h.keep (fun _ => rfl) (pc_update_or rfl trivial)
        · refine h.keep (fun k' => ?_) (pc_update_or rfl trivial)
          simp only [Sys.setPc, Sys.modTx, Function.update_apply]
          split_ifs with hk
          · subst hk; simp
          · rfl
        · exact h.keep (fun _ => rfl) (pc_update_or rfl (by simp [ScanIn]; omega))
      · cases ht
  | prepared =>
    simp only [MvccSys.tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht; cases ht
    exact h.keep (fun _ => rfl) (pc_update_or rfl (scanIn_chkFrom s _))
  | chk ks n =>
    rcases ks with _ | ⟨k, ks⟩
    · simp [MvccSys.tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht
    · cases n with
      | zero =>
        simp only [MvccSys.tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht; cases ht
        exact h.keep (fun _ => rfl) (pc_update_or rfl (scanIn_chkFrom s _))
      | succ i =>
        simp only [MvccSys.tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht
        split at ht
        · cases ht
        · rename_i v hv
          have hi := lt_of_get hv
          split at ht <;> cases ht
          · exact h.keep (fun _ => rfl) (pc_update_or rfl trivial)
          · exact h.keep (fun _ => rfl) (pc_update_or rfl (by simp [ScanIn]; omega))
          · exact h.keep (fun _ => rfl) (pc_update_or rfl (by simp [ScanIn]; omega))
          · exact h.keep (fun _ => rfl) (pc_update_or rfl (by simp [ScanIn]; omega))
  | chkBegin ks i =>
    rcases ks with _ | ⟨k, ks⟩
    · simp [MvccSys.tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht
    · simp only [ScanIn] at hx
      simp only [MvccSys.tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht
      split at ht
      · cases ht
      · split at ht <;> cases ht
        · exact h.keep (fun _ => rfl) (pc_update_or rfl trivial)
        · exact h.keep (fun _ => rfl) (pc_update_or rfl (by simp [ScanIn]; omega))
  | rewrite ks =>
    rcases ks with _ | ⟨k, ks⟩
    · obtain ⟨e, -, he, -⟩ := tick_rewriteNil hq (by rw [hq]; exact ht)
      exact (h.keep (t := s.setPc x .finishing) (fun _ => rfl) (pc_update_or rfl trivial)).xeq he
    · simp only [MvccSys.tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht
      split at ht
      · simp only [rewriteChain_eq] at ht; cases ht
        refine h.keep (fun k' => ?_) (pc_update_or rfl trivial)
        simp only [Sys.setPc, Function.update_apply]
        split_ifs with hk
        · subst hk; simp [rwC]
        · rfl
      · cases ht
  | rbChain ks =>
    rcases ks with _ | ⟨k, ks⟩
    · simp only [MvccSys.tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht; cases ht
      exact h.keep (fun _ => rfl) (pc_update_or rfl trivial)
    · simp only [MvccSys.tick, rollbackChain_eq, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht; cases ht
      exact h.free (k := k) hlk (fun k' hk => by simp [Sys.setPc, Function.update_of_ne hk])
        (pc_update_or rfl trivial)
  | terminate =>
    simp only [MvccSys.tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht; cases ht
    exact h.keep (fun _ => rfl) (pc_update_or rfl trivial)
  | finishing =>
    simp only [MvccSys.tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht; cases ht
    exact h.keep (fun _ => rfl) (pc_update_or rfl trivial)
  | exclBusy =>
    obtain ⟨-, rfl⟩ := tick_exclBusy hq (by rw [hq]; exact ht)
    have h1 : ScanInv { s with excl := mvcc_exclusive.NO_EXCLUSIVE_TX } := h.xeq rfl
    exact h1.keep (fun _ => rfl) (pc_update_or rfl trivial)
  | exclScan r =>
    rcases r with _ | _
    · rw [tick_exclScanNil (t := t) hq (by rw [hq]; exact ht)]
      exact h.keep (fun _ => rfl) (pc_update_or rfl (by split <;> trivial))
    · simp [MvccSys.tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht
  | _ => simp [MvccSys.tick, walkTo, mvcc_versions.walk_begin, mvcc_versions.walk_end, Result.match.ok, ite_true, ite_false, Bool.false_eq_true] at ht

theorem ScanInv.step {ids : List U64} {s t : Sys} (h : ScanInv s) (hs : Step ids s t) :
    ScanInv t := by
  cases hs with
  | begin x next => exact h.keep (fun _ => rfl) (pc_update_or rfl trivial)
  | skip => exact h.keep (fun _ => rfl) (fun _ => Or.inl rfl)
  | readStart x k => exact h.keep (fun _ => rfl) (pc_update_or rfl (by simp [ScanIn]))
  | delStart x k => exact h.keep (fun _ => rfl) (pc_update_or rfl (by simp [ScanIn]))
  | insert _ x k _ _ hl _ hi =>
    obtain ⟨j, -, rfl⟩ := insertVer_eq hi
    exact h.free hl (fun k' hk => by simp [Function.update_of_ne hk])
      (fun _ => Or.inl rfl)
  | insertPanic x => exact h.keep (fun _ => rfl) (pc_update_or rfl trivial)
  | prepare _ x next hx _ _ hp =>
    obtain ⟨-, ⟨-, -, -, rfl⟩ | ⟨-, hq, -⟩⟩ := prepareTx_go hx hp
    · exact h.keep (fun _ => rfl) (fun _ => Or.inl rfl)
    · exact (h.keep (t := prepOld s x next) (fun _ => rfl)
        (pc_update_or rfl (by split <;> trivial))).xeq hq
  | preparePanic x => exact h.keep (fun _ => rfl) (pc_update_or rfl trivial)
  | commit x => exact h.keep (fun _ => rfl) (pc_update_or rfl trivial)
  | rollback _ x _ _ _ hr =>
    exact (h.keep (t := (s.modTx x fun t => { t with state := .Aborted }).setPc x
      (.rbChain (s.tx x).ws)) (fun _ => rfl) (pc_update_or rfl trivial)).xeq
      (releaseIfHolder_xeq hr)
  | rollbackPanic x _ _ _ hr => exact (releaseIfHolder_ne_panic hr).elim
  | exclCas x next =>
    rcases casExcl_cases ids s x next with ⟨-, hq, -⟩ | ⟨-, hq⟩
    · exact (h.keep (t := (skipTs s next).setPc x (.exclScan ids)) (fun _ => rfl)
        (pc_update_or rfl trivial)).xeq hq
    · rw [hq]; exact h.keep (fun _ => rfl) (fun _ => Or.inl rfl)
  | exclScan x => exact h.keep (fun _ => rfl) (pc_update_or rfl (by split <;> trivial))
  | exclGiveUp _ x _ _ hr => exact h.xeq (releaseExcl_xeq hr)
  | tick _ x hlk ht => exact h.tick hlk ht
  | tickPanic x => exact h.keep (fun _ => rfl) (pc_update_or rfl trivial)
  | gcStart => exact h.keep (fun _ => rfl) (fun _ => Or.inl rfl)
  | gcChain _ _ _ k _ _ _ _ _ hlf =>
    exact h.free hlf (fun k' hk => by simp [gcKey, Function.update_of_ne hk]) (fun _ => Or.inl rfl)
  | gcChainPanic => exact h.keep (fun _ => rfl) (fun _ => Or.inl rfl)
  | gcScanEnd => exact h.keep (fun _ => rfl) (fun _ => Or.inl rfl)
  | gcPrune => exact h.keep (fun _ => rfl) (fun _ => Or.inl rfl)
  | gcEnd => exact h.keep (fun _ => rfl) (fun _ => Or.inl rfl)

theorem ScanInv.reach {ids : List U64} {s : Sys} (h : Reach ids s) : ScanInv s := by
  induction h with
  | refl => exact ScanInv.init
  | tail _ hs ih => exact ih.step hs

/-! ## The lookups of the scans find a version

Each theorem names a place where `tick` looks up `(s.chain k)[i]?` and panics
on `none`. In a reachable state the lookup gives a version, so that panic does
not occur. -/

theorem scan_read_some {ids : List U64} {s : Sys} {x : U64} {k i : Nat} (h : Reach ids s)
    (hp : s.pc x = .read k (i + 1)) : ∃ v, (s.chain k)[i]? = some v := by
  have hb := (ScanInv.reach h) x; rw [hp] at hb; simp only [ScanIn] at hb
  exact ⟨_, List.getElem?_eq_getElem (by omega)⟩

theorem scan_readEnd_some {ids : List U64} {s : Sys} {x : U64} {k i : Nat} (h : Reach ids s)
    (hp : s.pc x = .readEnd k i) : ∃ v, (s.chain k)[i]? = some v := by
  have hb := (ScanInv.reach h) x; rw [hp] at hb; simp only [ScanIn] at hb
  exact ⟨_, List.getElem?_eq_getElem hb⟩

theorem scan_delBegin_some {ids : List U64} {s : Sys} {x : U64} {k i : Nat} (h : Reach ids s)
    (hp : s.pc x = .delBegin k (i + 1)) : ∃ v, (s.chain k)[i]? = some v := by
  have hb := (ScanInv.reach h) x; rw [hp] at hb; simp only [ScanIn] at hb
  exact ⟨_, List.getElem?_eq_getElem (by omega)⟩

theorem scan_delEnd_some {ids : List U64} {s : Sys} {x : U64} {k i : Nat} (h : Reach ids s)
    (hp : s.pc x = .delEnd k i) : ∃ v, (s.chain k)[i]? = some v := by
  have hb := (ScanInv.reach h) x; rw [hp] at hb; simp only [ScanIn] at hb
  exact ⟨_, List.getElem?_eq_getElem hb⟩

theorem scan_delDecide_some {ids : List U64} {s : Sys} {x : U64} {k i : Nat} {vis : Bool}
    (h : Reach ids s) (hp : s.pc x = .delDecide k i vis) : ∃ v, (s.chain k)[i]? = some v := by
  have hb := (ScanInv.reach h) x; rw [hp] at hb; simp only [ScanIn] at hb
  exact ⟨_, List.getElem?_eq_getElem hb⟩

theorem scan_chk_some {ids : List U64} {s : Sys} {x : U64} {k i : Nat} {ks : List Nat}
    (h : Reach ids s) (hp : s.pc x = .chk (k :: ks) (i + 1)) : ∃ v, (s.chain k)[i]? = some v := by
  have hb := (ScanInv.reach h) x; rw [hp] at hb; simp only [ScanIn] at hb
  exact ⟨_, List.getElem?_eq_getElem (by omega)⟩

theorem scan_chkBegin_some {ids : List U64} {s : Sys} {x : U64} {k i : Nat} {ks : List Nat}
    (h : Reach ids s) (hp : s.pc x = .chkBegin (k :: ks) i) : ∃ v, (s.chain k)[i]? = some v := by
  have hb := (ScanInv.reach h) x; rw [hp] at hb; simp only [ScanIn] at hb
  exact ⟨_, List.getElem?_eq_getElem hb⟩

end TursoProtocols.Proofs.MvccSys
