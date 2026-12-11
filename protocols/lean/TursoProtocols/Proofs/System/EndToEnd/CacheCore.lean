import TursoProtocols.Proofs.System.EndToEnd.CacheStep

/-! # Each step of the core of the writer keeps the frame cache invariant -/

open Aeneas Aeneas.Std Result
open turso_protocols turso_protocols.wal_commit

namespace TursoProtocols.System.EndToEnd
open TursoProtocols.System TursoProtocols.System.Durability

/-- `CacheOk` of a state where connection `i` writes. -/
theorem CacheOk.ofw {t : Sys} {i : Nat} (hw : t.writer = some i)
    (heq : t.cache = canon (t.wal.map (·.page)) t.cacheHw) (hge : mf t ≤ t.cacheHw)
    (htop : t.cacheHw = wtop (t.conn i))
    (hpub : ∀ tx sp c b, (t.conn i).job = .core tx sp c b → c.phase = .PublishCommit → t.cacheHw = lmx t i)
    (hrel : ∀ tx sp c b, (t.conn i).job = .core tx sp c b → c.phase = .ReleaseLocks → t.cacheHw = mf t)
    (happ : ∀ tx c b, (t.conn i).job = .core tx true c b →
      (c.phase = .AwaitMarkSpilled ∨ c.phase = .Done .Appended) → t.cacheHw = lmx t i) :
    CacheOk t where
  eq := heq
  ge := hge
  top := by intro w h; rw [hw] at h; cases h; exact htop
  none := by intro h; rw [hw] at h; cases h
  pub := by intro w tx sp c b h; rw [hw] at h; cases h; exact hpub tx sp c b
  rel := by intro w tx sp c b h; rw [hw] at h; cases h; exact hrel tx sp c b
  app := by intro w tx c b h; rw [hw] at h; cases h; exact happ tx c b

/-- `CacheOk` of a state where no connection writes. -/
theorem CacheOk.ofn {t : Sys} (hw : t.writer = Option.none)
    (heq : t.cache = canon (t.wal.map (·.page)) t.cacheHw) (hn : t.cacheHw = mf t) : CacheOk t where
  eq := heq
  ge := by rw [hn]
  top := by intro w h; rw [hw] at h; cases h
  none := fun _ => hn
  pub := by intro w _ _ _ _ h; rw [hw] at h; cases h
  rel := by intro w _ _ _ _ h; rw [hw] at h; cases h
  app := by intro w _ _ _ h; rw [hw] at h; cases h

/-- An update of connection `i` that keeps its job and its `localMax` keeps `CacheOk`. -/
theorem cache_upd {u : Sys} {i : Nat} {f : Conn → Conn} (h : CacheOk u) (hi : i < u.conns.length)
    (hf : ∀ k, (f k).localMax = k.localMax ∧ (f k).job = k.job) : CacheOk (u.updConn i f) :=
  h.congr rfl rfl rfl rfl rfl fun w _ => by
    by_cases hwi : w = i
    · subst hwi
      rw [conn_upd_self _ _ _ (by exact hi)]
      refine ⟨by simp only [wtop, (hf _).1, (hf _).2], (hf _).1, fun tx sp c b hj _ => ⟨c, b, ?_, rfl⟩⟩
      rw [← (hf _).2]; exact hj
    · rw [conn_upd_ne _ _ _ _ hwi]; exact ⟨rfl, rfl, fun tx sp c b hj _ => ⟨c, b, hj, rfl⟩⟩

/-- A new stage of the writer that keeps the range of its core keeps `CacheOk`. -/
theorem cache_setJ {u : Sys} {i tx sp c b sp' c' b'} (h : CacheOk u) (hw : u.writer = some i)
    (hi : i < u.conns.length) (hj : (u.conn i).job = .core tx sp c b) (hr : c'.range = c.range)
    (hp : c'.phase = .PublishCommit ∨ c'.phase = .ReleaseLocks ∨ c'.phase = .AwaitMarkSpilled ∨
      c'.phase = .Done .Appended → c'.phase = c.phase ∧ sp' = sp) :
    CacheOk (setJ u i tx sp' c' b') :=
  h.congr rfl rfl rfl rfl rfl fun w hw' => by
    rw [hw] at hw'; cases hw'
    rw [conn_setJ _ _ _ _ _ _ hi]
    refine ⟨by simp only [wtop, hj, hr], rfl, fun tx' sp'' c'' b'' hj' hph => ?_⟩
    simp only [Job.core.injEq] at hj'
    obtain ⟨rfl, rfl, rfl, -⟩ := hj'
    obtain ⟨e1, rfl⟩ := hp hph
    exact ⟨c, b, hj, e1.symm⟩

theorem pages_of_cnt {nf : List Frame} {ps : List Nat} {v : Nat} {cm : Bool}
    (h : nf.map cnt = seg ps v cm) : nf.map (·.page) = ps := by
  have e := congrArg (List.map Prod.fst) h
  simp only [List.map_map, seg] at e
  rw [show (Prod.fst ∘ cnt) = (·.page) from rfl] at e
  rw [e]
  apply List.ext_getElem (by simp)
  intro n h1 h2
  simp [List.getD_eq_getElem?_getD, List.getElem?_eq_getElem h2]

/-- The frame cache after `cacheFrames` of the new frames `nf` with the pages `ps`
at `a + 1 ..`. -/
theorem cache_wf_facts (s W : Sys) (a : Nat) (ps : List Nat) (nf : List Frame) (h : CacheOk s)
    (ha : a ≤ s.cacheHw) (hle : a ≤ s.wal.length) (hps : ps ≠ []) (hnp : nf.map (·.page) = ps)
    (hW : W.wal = s.wal.take a ++ nf ++ s.wal.drop (a + ps.length)) (hWc : W.cache = s.cache)
    (hWh : W.cacheHw = s.cacheHw) :
    (cacheFrames W (a + 1) ps).cache = canon (W.wal.map (·.page)) (a + ps.length) ∧
      (cacheFrames W (a + 1) ps).cacheHw = a + ps.length := by
  have hnl : nf.length = ps.length := by rw [← hnp, List.length_map]
  unfold cacheFrames
  refine cacheFold_canon (s.wal.map (·.page)) (W.wal.map (·.page)) a ps ?_ ?_ ps.length
    (by cases ps with | nil => exact absurd rfl hps | cons => simp) le_rfl W
    (by rw [hWc, hWh]; exact h.eq) (by rw [hWh]; exact ha)
  · intro j hj
    rw [hW, ← hnp]
    simp only [List.map_append, List.getD_eq_getElem?_getD]
    rw [List.getElem?_append_left (by simp [hnl]; omega),
      List.getElem?_append_right (by simp)]
    simp [Nat.min_eq_left hle]
  · intro n hn
    rw [hW]
    simp only [List.map_append, List.getD_eq_getElem?_getD]
    rw [List.getElem?_append_left (by simp [hnl]; omega),
      List.getElem?_append_left (by simp; omega)]
    simp [hn]

/-- The writer sets its `localMax` to the end of its frames. -/
theorem cache_lm {s : Sys} {i tx sp c sp' c' b'} {r : FrameRange} (h : CacheOk s)
    (hw : s.writer = some i) (hi : i < s.conns.length) (hj : (s.conn i).job = .core tx sp c false)
    (hc : c.range = some r) (hle : lmx s i ≤ r.last.val) (hr : c'.range = some r)
    (hrel : c'.phase ≠ .ReleaseLocks) :
    CacheOk (setJ ({ s with cur := i }.updConn i fun k => { k with localMax := r.last }) i tx sp' c' b') := by
  have hH : s.cacheHw = r.last.val := by
    rw [h.top i hw]; simp only [wtop, hj, hc, Option.map_some, Option.getD_some]; exact Nat.max_eq_right hle
  have hcn : (setJ ({ s with cur := i }.updConn i fun k => { k with localMax := r.last }) i tx sp' c' b').conn i =
      { s.conn i with localMax := r.last, job := .core tx sp' c' b' } := by
    simp only [setJ]; rw [upd_upd, conn_upd_self _ _ _ (by exact hi)]; rfl
  refine CacheOk.ofw (i := i) hw h.eq h.ge ?_ ?_ ?_ ?_
  · show s.cacheHw = _; rw [hcn]; simp only [wtop, hr, Option.map_some, Option.getD_some, Nat.max_self]; exact hH
  · intro _ _ _ _ _ _; show s.cacheHw = (Sys.conn _ i).localMax.val; rw [hcn]; exact hH
  · intro _ _ c2 _ hj2 hp; simp only [hcn, Job.core.injEq] at hj2; obtain ⟨-, -, rfl, -⟩ := hj2
    exact absurd hp hrel
  · intro _ _ _ _ _; show s.cacheHw = (Sys.conn _ i).localMax.val; rw [hcn]; exact hH

/-- The writer publishes its commit frame: the max frame moves to its `localMax`. -/
theorem cache_pubc {s : Sys} {i tx c c'} (h : CacheOk s) (hw : s.writer = some i)
    (hi : i < s.conns.length) (hj : (s.conn i).job = .core tx false c false) (hp : c.phase = .PublishCommit)
    (hr : c'.range = c.range) (hp' : c'.phase = .ReleaseLocks) :
    CacheOk (setJ { s with cur := i, maxFrame := (s.conn i).localMax } i tx false c' false) := by
  have hP := h.pub i tx false c false hw hj hp
  simp only [lmx] at hP
  have hcn : (setJ { s with cur := i, maxFrame := (s.conn i).localMax } i tx false c' false).conn i =
      { s.conn i with job := .core tx false c' false } := conn_setJ _ _ _ _ _ _ hi
  refine CacheOk.ofw (i := i) hw h.eq ?_ ?_ ?_ ?_ ?_
  · show (s.conn i).localMax.val ≤ s.cacheHw; omega
  · show s.cacheHw = _; rw [hcn, h.top i hw]; simp only [wtop, hj, hr]
  · intro _ _ c2 _ hj2 hp2; simp only [hcn, Job.core.injEq] at hj2; obtain ⟨-, -, rfl, -⟩ := hj2
    rw [hp'] at hp2; cases hp2
  · intro _ _ _ _ _ _; show s.cacheHw = (s.conn i).localMax.val; exact hP
  · intro _ _ _ hj2 _; simp only [hcn, Job.core.injEq] at hj2; cases hj2.2.1

/-- The writer releases the write lock after it published its commit. -/
theorem cache_relc {s : Sys} {i tx c c'} (h : CacheOk s) (hw : s.writer = some i)
    (hj : (s.conn i).job = .core tx false c false) (hp : c.phase = .ReleaseLocks) :
    CacheOk (setJ { s with cur := i, writer := Option.none } i tx false c' false) :=
  CacheOk.ofn rfl h.eq (h.rel i tx false c false hw hj hp)

/-- The writer rolls back: the cache drops the frames above the max frame. -/
theorem cache_rb {s : Sys} {i : Nat} (h : CacheOk s) (f : Conn → Conn) :
    CacheOk ({ s with cur := i, writer := Option.none, cache := (rollbackCache s s.maxFrame.val).cache,
                      cacheHw := (rollbackCache s s.maxFrame.val).cacheHw }.updConn i f) := by
  obtain ⟨e1, e2⟩ := rollbackCache_ok s s.maxFrame.val h.eq h.ge
  exact CacheOk.ofn rfl (by
    show (rollbackCache s _).cache = canon (s.wal.map (·.page)) (rollbackCache s _).cacheHw
    rw [e1, e2]) e2

/-- A step of the writer after it published its spilled frames. -/
theorem cache_appc {s : Sys} {i tx c sp' c' b'} (h : CacheOk s) (hw : s.writer = some i)
    (hi : i < s.conns.length) (hj : (s.conn i).job = .core tx true c false)
    (hp : c.phase = .AwaitMarkSpilled ∨ c.phase = .Done .Appended)
    (hr : c'.range = c.range ∨ c'.range = Option.none)
    (hp1 : c'.phase ≠ .PublishCommit) (hp2 : c'.phase ≠ .ReleaseLocks)
    (_hp3 : c'.phase = .AwaitMarkSpilled ∨ c'.phase = .Done .Appended → sp' = true) :
    CacheOk (setJ { s with cur := i } i tx sp' c' b') := by
  have hA := h.app i tx c false hw hj hp
  simp only [lmx] at hA
  have hcn : (setJ { s with cur := i } i tx sp' c' b').conn i = { s.conn i with job := .core tx sp' c' b' } :=
    conn_setJ _ _ _ _ _ _ hi
  refine CacheOk.ofw (i := i) hw h.eq h.ge ?_ ?_ ?_ ?_
  · show s.cacheHw = _; rw [hcn]
    rcases hr with hr | hr
    · rw [h.top i hw]; simp only [wtop, hj, hr]
    · simp [wtop, hr, hA]
  · intro _ _ c2 _ hj2 hp'; simp only [hcn, Job.core.injEq] at hj2; obtain ⟨-, -, rfl, -⟩ := hj2
    exact absurd hp' hp1
  · intro _ _ c2 _ hj2 hp'; simp only [hcn, Job.core.injEq] at hj2; obtain ⟨-, -, rfl, -⟩ := hj2
    exact absurd hp' hp2
  · intro _ _ _ _ _; show s.cacheHw = (Sys.conn _ i).localMax.val; rw [hcn]; exact hA

/-- The writer writes its new frames to the WAL and to the frame cache. -/
theorem cache_wft {s W t : Sys} {i tx sp} {c' : CommitCore} {r : FrameRange} {ps : List Nat}
    {nf : List Frame} (h : CacheOk s) (hw : s.writer = some i) (hm : mf s ≤ lmx s i)
    (hle : lmx s i ≤ s.wal.length) (hps : ps ≠ []) (hnp : nf.map (·.page) = ps)
    (hW : W.wal = s.wal.take (lmx s i) ++ nf ++ s.wal.drop (lmx s i + ps.length))
    (hWc : W.cache = s.cache) (hWh : W.cacheHw = s.cacheHw)
    (htw : t.writer = some i) (htwal : t.wal = W.wal) (htm : t.maxFrame = s.maxFrame)
    (htc : t.cache = (cacheFrames W (lmx s i + 1) ps).cache)
    (hth : t.cacheHw = (cacheFrames W (lmx s i + 1) ps).cacheHw)
    (hcn : t.conn i = { s.conn i with dirty := true, job := .core tx sp c' false })
    (hr : c'.range = some r) (hr2 : r.last.val = lmx s i + ps.length) (hph : c'.phase = .AwaitWrites) :
    CacheOk t := by
  have ha : lmx s i ≤ s.cacheHw := by rw [h.top i hw]; exact lmx_le_wtop _
  obtain ⟨e1, e2⟩ := cache_wf_facts s W (lmx s i) ps nf h ha hle hps hnp hW hWc hWh
  simp only [lmx, mf] at hm hr2 e1 e2 ha
  refine CacheOk.ofw htw (by rw [htc, hth, htwal, e1, e2]) (by simp only [mf, htm, hth, e2]; omega)
    ?_ ?_ ?_ ?_
  · rw [hth, e2, hcn]; simp only [wtop, hr, Option.map_some, Option.getD_some]; omega
  · intro _ _ c2 _ hj2 hp; simp only [hcn, Job.core.injEq] at hj2; obtain ⟨-, -, rfl, -⟩ := hj2
    rw [hph] at hp; cases hp
  · intro _ _ c2 _ hj2 hp; simp only [hcn, Job.core.injEq] at hj2; obtain ⟨-, -, rfl, -⟩ := hj2
    rw [hph] at hp; cases hp
  · intro _ c2 _ hj2 hp; simp only [hcn, Job.core.injEq] at hj2; obtain ⟨-, -, rfl, -⟩ := hj2
    rw [hph] at hp; simp at hp

/-- One step of the core of the writer keeps `CacheOk`. -/
theorem cache_wcore {sc z} {s : Sys} {B g P} {i tx sp c} (hgd : GoodScripts sc) (hG : G sc z s B g P)
    (h : CacheOk s) (hw : s.writer = some i) (hj : (s.conn i).job = .core tx sp c false) :
    CacheOk (coreStep gateOpts s i tx sp c).2 := by
  obtain ⟨hi, tx', sp', c', b', hj', hin, hst⟩ := hG.wtr i hw
  rw [hj] at hj'
  injection hj' with e1 e2 e3 e4
  subst e1 e2 e3 e4
  have hb := gs_of hgd hin
  have h1 : CacheOk { s with cur := i } := h.same_conn rfl rfl rfl rfl rfl fun _ _ => rfl
  cases hst with
  | s1 _ _ _ hR => rw [e_s1 _ _ _ hR.q]; exact cache_setJ h1 hw hi hj rfl (fun hp => by simp at hp)
  | s2 h1' _ _ hR =>
    rw [e_s2 _ _ _ (u32_ne0 (fun e => h1' (List.length_eq_zero_iff.1 e)) (hR.qlen hgd hin))]
    exact cache_setJ h1 hw hi hj rfl (fun hp => by simp at hp)
  | s3 => rw [e_s3]; exact cache_setJ h1 hw hi hj rfl (fun hp => by simp at hp)
  | @s4 Q L X0 h1' h2 _ hR =>
    obtain ⟨hL1, hL2, -⟩ := hR.base hG
    have hq : runQ { s with cur := i } i tx = Q := hR.q
    rcases so_rr appendCfg 0#u32 (u32 Q.length) (u32 Q.length) { s with cur := i } with
      ⟨r, hr1, hr2, hso⟩ | hf
    · rw [coreStep_emit _ _ _ _ _ _ _ _ _ hso, e_ws _ _ _ _ _ _ rfl hq]
      have hf1 : r.first.bv.toNat = lmx s i + 1 := hr1
      have hr2' : r.last.val = lmx s i + Q.length := by
        rw [hr2]; show lmx s i + (u32 Q.length).val = _; rw [u32_val (hR.qlen hgd hin)]
      have hle : lmx s i ≤ s.wal.length := by rw [h2]; exact hL2
      obtain ⟨nf, hwf, -, hnc, -⟩ := writeFrames_eq { s with cur := i } (lmx s i) Q tx.id false hle
      rw [hf1, hwf]
      exact cache_wft h hw (by rw [h2]; exact hL1) hle h1' (pages_of_cnt hnc) (by rfl) (by rfl) (by rfl) hw (by rfl) rfl rfl rfl
        (by simp only [setJ]; rw [upd_upd, conn_upd_self _ _ _ (by exact hi)]; rfl) rfl hr2' rfl
    · rw [coreStep_fail _ _ _ _ _ _ hf]; exact h
  | s5 => rw [e_s5]; exact cache_setJ h1 hw hi hj rfl (fun hp => by simp at hp)
  | s6 r _ h2 h3 =>
    rw [e_s6]
    exact cache_lm h hw hi hj rfl (by rw [h2, h3]; omega) rfl (by simp)
  | s7 => rw [e_s7]; exact cache_appc h hw hi hj (.inl rfl) (.inl rfl) (by simp) (by simp) (fun _ => rfl)
  | s8 r _ h2 _ _ hR =>
    rcases hR with ⟨hsv, -, rfl, -⟩ | ⟨m, hsv, hmL, hL, -, -, -, -⟩
    · cases hu : tx.undo
      · by_cases hd : tx.undone = []
        · rw [e_s8 _ _ _ _ _ hsv hu hd]
          exact cache_appc h hw hi hj (.inr rfl) (.inr rfl) (by simp) (by simp) (fun hp => by simp at hp)
        · rw [e_s8v _ _ _ _ _ hsv hu hd]
          have h0 := cache_appc (sp' := true) (c' := ⟨.LoadPages, appendCfg, none, 0#u32, none⟩) (b' := false)
            h hw hi hj (.inr rfl) (.inr rfl) (by simp) (by simp) (fun hp => by simp at hp)
          refine h0.congr rfl rfl rfl rfl rfl fun w hw' => ?_
          have hwi : w = i := Option.some.inj (hw'.symm.trans hw)
          subst hwi
          rw [conn_setJ _ _ _ _ _ _ (by rw [length_upd]; exact hi), conn_setJ { s with cur := w } _ _ _ _ _ hi,
            conn_upd_self _ _ _ (by exact hi)]
          exact ⟨rfl, rfl, fun _ _ _ _ hj' _ => ⟨_, _, hj', rfl⟩⟩
      · rw [e_s8u _ _ _ _ _ hsv hu]; exact cache_rb h _
    · have hml : m.val ≤ (s.conn i).localMax.val := by show m.val ≤ lmx s i; omega
      have hmm : s.maxFrame.val ≤ m.val := by show mf s ≤ m.val; omega
      rw [e_s8r _ _ _ _ _ m hsv hmm hml]
      have hA : s.cacheHw = lmx s i := h.app i tx _ false hw hj (.inr rfl)
      obtain ⟨e1, e2⟩ := rollbackCache_ok s m.val h.eq (by rw [hA]; exact hml)
      have hc : (setJ (Sys.updConn
          { s with cur := i, cache := (rollbackCache s m.val).cache, cacheHw := (rollbackCache s m.val).cacheHw }
          i fun k => { k with localMax := m, svp := none })
          i tx false ⟨.CheckHeader, commitCfg, none, 0#u32, none⟩ false).conn i =
          { (s.conn i) with localMax := m, svp := Option.none, job := Job.core tx false ⟨.CheckHeader, commitCfg, Option.none, 0#u32, Option.none⟩ false } := by
        rw [conn_setJ _ _ _ _ _ _ (by rw [length_upd]; exact hi), conn_upd_self _ _ _ (by exact hi)]; rfl
      refine CacheOk.ofw (i := i) hw ?_ ?_ ?_ ?_ ?_ ?_
      · show (rollbackCache s m.val).cache = canon (s.wal.map (·.page)) (rollbackCache s m.val).cacheHw
        rw [e1, e2]
      · show s.maxFrame.val ≤ (rollbackCache s m.val).cacheHw
        rw [e2]; exact hmm
      · rw [hc]; show (rollbackCache s m.val).cacheHw = _; rw [e2]; simp [wtop]
      all_goals
        intro _ _ _
        first
          | (intro _ hj' hp'; rw [hc, Job.core.injEq] at hj'; obtain ⟨-, -, rfl, -⟩ := hj'; simp at hp')
          | (intro hj' _; rw [hc, Job.core.injEq] at hj'; simp at hj')
  | c1 => rw [e_c1]; exact cache_setJ h1 hw hi hj rfl (fun hp => by simp at hp)
  | c2 => rw [e_c2]; exact cache_setJ h1 hw hi hj rfl (fun hp => by simp at hp)
  | c3 => rw [e_c3]; exact cache_setJ h1 hw hi hj rfl (fun hp => by simp at hp)
  | c4 =>
    rw [e_c4 _ _ _ (u32_ne0 (fun e => hb.1 (List.length_eq_zero_iff.1 e)) hb.2.2.1)]
    exact cache_setJ h1 hw hi hj rfl (fun hp => by simp at hp)
  | c5 h1' h2 =>
    rcases so_rr commitCfg (u32 1) (u32 tx.pages.length) 0#u32 { s with cur := i } with
      ⟨r, hr1, hr2, hso⟩ | hf
    · rw [coreStep_emit _ _ _ _ _ _ _ _ _ hso, e_wc _ _ _ _ _ _ rfl]
      have hf1 : r.first.bv.toNat = lmx s i + 1 := hr1
      have hr2' : r.last.val = lmx s i + tx.pages.length := by
        rw [hr2]; show lmx s i + (u32 tx.pages.length).val = _; rw [u32_val hb.2.2.1]
      have hle : lmx s i ≤ s.wal.length := by rw [h1']; exact h2
      obtain ⟨nf, hwf, -, hnc, -⟩ := writeFrames_eq { s with cur := i } (lmx s i) tx.pages tx.id true hle
      rw [hf1, hwf]
      exact cache_wft h hw (by rw [h1']; omega) hle hb.1 (pages_of_cnt hnc) (by rfl) (by rfl) (by rfl) hw (by rfl) rfl rfl rfl
        (by simp only [setJ]; rw [upd_upd, conn_upd_self _ _ _ (by exact hi)]; rfl) rfl hr2' rfl
    · rw [coreStep_fail _ _ _ _ _ _ hf]; exact h
  | c6 => rw [e_c6]; exact cache_setJ h1 hw hi hj rfl (fun hp => by simp at hp)
  | c7 r =>
    cases hsf : s.syncFailed
    · rw [e_c7 _ _ _ _ hsf]
      exact cache_setJ (u := { s with cur := i, ops := s.ops ++ [⟨i, s.wal.length, Option.none⟩] })
        (h.same_conn rfl rfl rfl rfl rfl fun _ _ => rfl) hw hi hj rfl (fun hp => by simp at hp)
    · rw [e_c7f _ _ _ _ hsf]; exact cache_setJ h1 hw hi hj rfl (fun hp => by simp at hp)
  | c9 =>
    rw [e_c9]
    exact cache_setJ (cache_upd h1 hi fun _ => ⟨rfl, rfl⟩) hw (by rw [length_upd]; exact hi)
      (by rw [conn_upd_self _ _ _ (by exact hi)]; exact hj) (by rfl) (fun hp => by simp at hp)
  | c10 =>
    rw [e_c10]
    exact cache_setJ (u := { s with cur := i, syncFailed := true })
      (h.same_conn rfl rfl rfl rfl rfl fun _ _ => rfl) hw hi hj rfl (fun hp => by simp at hp)
  | c11 r h1' h2 =>
    rw [e_c11]
    exact cache_lm h hw hi hj rfl (by rw [h1', h2]; omega) rfl (by simp)
  | c12 => rw [e_c12]; exact cache_pubc h hw hi hj rfl rfl rfl
  | c13 => rw [e_c13]; exact cache_rb h _
  | c14 => rw [e_c14]; exact cache_relc h hw hj rfl

theorem page_sameF {w w' : List Frame} (h : List.Forall₂ SameF w w') : w'.map (·.page) = w.map (·.page) := by
  have := congrArg (List.map Prod.fst) (cnt_sameF h)
  simpa [List.map_map, cnt, Function.comp_def] using this

/-- Each step of the gated system keeps `CacheOk`. -/
theorem cache_step {sc z} {s : Sys} {B g P} (hgd : GoodScripts sc) (hG : G sc z s B g P) (h : CacheOk s) :
    ∀ x ∈ succs gateOpts s, CacheOk x.2 := by
  intro x hx
  unfold succs at hx
  simp only [List.mem_append, List.mem_flatMap, List.mem_range] at hx
  rcases hx with (⟨i, hi, hx⟩ | ⟨j, hj, hx⟩) | hx
  rotate_right
  · simp only [rdrSuccs, List.mem_flatMap, List.mem_range] at hx
    obtain ⟨r, hr, hx⟩ := hx
    split at hx
    · split at hx
      · simp at hx
      · rw [List.mem_singleton] at hx; subst hx; exact cache_rload h r
    · rw [List.mem_singleton] at hx; subst hx; exact cache_rbegin h hG.guard r _ _ _
    · rw [List.mem_singleton] at hx; subst hx; exact cache_rend h r _
  swap
  · generalize hop : s.ops.getD j ⟨0, 0, none⟩ = op at hx
    simp only [gateOpts] at hx
    split at hx
    · rcases List.mem_append.1 hx with hx | hx
      · by_cases he : s.errs > 0
        · simp only [he, ite_true, List.mem_singleton] at hx
          subst hx
          exact h.same_conn (page_sameF (sameF_dropVolatile s.wal)) rfl rfl rfl rfl fun _ _ => rfl
        · simp [he] at hx
      · by_cases hgf : (s.ops.all fun x => x.res.isNone) = true
        · by_cases hsf : s.syncFailed = true
          · simp only [syncRefused_eq, hgf, hsf, Bool.not_true, Bool.false_eq_true, ite_false, ite_true, List.mem_singleton] at hx
            subst hx
            exact cache_dlv h j op false
          · by_cases hep : s.errPending = true
            · simp only [syncRefused_eq, hgf, hsf, hep, Bool.not_true, Bool.false_eq_true, ite_false, ite_true,
                List.mem_singleton] at hx
              subst hx
              exact h.same_conn rfl rfl rfl rfl rfl fun _ _ => rfl
            · simp only [syncRefused_eq, hgf, hsf, hep, Bool.not_true, Bool.false_eq_true, ite_false, ite_true,
                List.mem_singleton] at hx
              subst hx
              exact h.same_conn (page_sameF (sameF_makeDurable s.wal op.upto)) rfl rfl rfl rfl fun _ _ => rfl
        · simp [hgf] at hx
    · rw [List.mem_singleton] at hx
      subst hx
      exact cache_dlv h j op _
  rcases hjob : (s.conn i).job with _ | ⟨tx, sp, c, _ | _⟩ | ⟨c, _ | _, ret⟩ | ⟨c, ret⟩ <;>
    simp only [hjob] at hx
  · have hw : s.writer ≠ some i := not_writer_of_job hG (by simp [hjob])
    rcases List.mem_append.1 hx with hx | hx
    · rcases hscr : (s.conn i).script with _ | ⟨tx, rest⟩ <;> rw [hscr] at hx
      · simp at hx
      · cases hwn : s.writer <;> cases hck : s.ckW <;> simp [hwn, hck] at hx
        subst hx
        exact cache_begin h tx hi hwn
    · by_cases hc : s.ckpts > 0
      · simp only [hc, ite_true] at hx
        obtain ⟨m, hm, rfl⟩ := List.mem_map.1 hx
        exact (h.same_conn (s' := { s with ckpts := s.ckpts - 1 }) rfl rfl rfl rfl rfl fun _ _ => rfl).fr hw
          (fr_ckptStart _ i m none)
      · simp [hc] at hx
  · rw [List.mem_singleton] at hx
    subst hx
    by_cases hw : s.writer = some i
    · exact cache_wcore hgd hG h hw hjob
    · exact h.fr hw (fr_ncore hG hi hw hjob)
  · simp at hx
  · rw [List.mem_singleton] at hx
    subst hx
    exact h.fr (not_writer_of_job hG (by simp [hjob])) (fr_wck s i c ret)
  · simp at hx
  · exact cache_pck hG h hi (not_writer_of_job hG (by simp [hjob])) hjob x hx

/-- Each reachable state of the gated system satisfies `CacheOk`. -/
theorem cache_reach {scripts : List (List Tx)} {pages errs ckpts : Nat} {reads : List Nat} {s : Sys}
    (hgd : GoodScripts scripts)
    (h : Relation.ReflTransGen (Step gateOpts) (init scripts pages errs ckpts reads) s) :
    CacheOk s ∧ ∃ B g P, G scripts (List.replicate pages 0) s B g P := by
  induction h with
  | refl => exact ⟨CacheOk_init scripts pages errs ckpts reads, [], 0, [], G_init scripts pages errs ckpts reads⟩
  | tail hr hn ih =>
    obtain ⟨hc, B, g, P, hP⟩ := ih
    obtain ⟨l, hl⟩ := hn
    exact ⟨cache_step hgd hP hc _ hl, step_keeps hgd _ B g P _ (gate_reach hr) hP hl⟩

end TursoProtocols.System.EndToEnd
