import TursoProtocols.Proofs.Mvcc.DurInv

/-! # Each step keeps the invariants of the durability model -/

open Aeneas Aeneas.Std Result
open turso_protocols TursoProtocols.MvccDur

namespace TursoProtocols.Proofs.MvccDur

variable {ids : List U64} {sm pv : Bool} {s : Sys}

theorem inv_begin (I : Inv ids sm pv s) {x next ck cm : U64} {b : Bool}
    (hx : x ∈ ids) (hpc : s.pc x = .init) (hn : s.clock.val + 1 = next.val)
    (ht : pv = false → rw_lock.try_read s.ckLock = ok (some ck)) :
    Inv ids sm pv (beginTx s x b next ck cm) := by
  have hR := fun hpv => ck_read (p := .active b) (I.ckw hpv) (ht hpv) hx (by simp [hpc, holdsRead]) rfl
  unfold beginTx Sys.setPc
  constructor <;> dsimp only
  case dom => upd_split x
              · intro h; exact absurd hx h
              · exact I.dom y
  case ckw => exact fun hpv => (hR hpv).2
  case excl => intro hpv h; exact absurd (hR hpv).1 h
  case clk => intro _ _; omega
  case lcClk => rcases I.lcClk with h | h <;> [exact Or.inl h; (right; omega)]
  case tsClk => upd_split x
                · simp [tsOf]
                · intro e h; have := I.tsClk y e h; omega
  case tsUniq => exact uniq_same I.tsUniq (Or.inr rfl)
  case tsMeta => upd_split x
                 · simp [tsOf]
                 · exact I.tsMeta y
  case lcDone => upd_split x
                 · simp
                 · exact I.lcDone y
  case metaLc => exact I.metaLc
  case snapOk =>
    intro t sn h
    obtain ⟨h1, h2, h3⟩ := I.snapOk t sn h
    refine ⟨h1, h2, ?_⟩
    upd_split x
    · simp [tsOf]
    · exact h3 y
  case ckDone => intro hpv; upd_split x
                 · simp
                 · exact I.ckDone hpv y
  case recs => exact recs_upd I.recs (by simp [hpc, recOf])
  case ckptMeta => exact I.ckptMeta
  case logMeta => exact I.logMeta
  case sync => intro hs; upd_split x
               · simp
               · exact I.sync hs y
  case maxLog => exact I.maxLog

theorem inv_prepare (I : Inv ids sm pv s) {x next : U64} {b : Bool}
    (hpc : s.pc x = .active b) (hn : s.clock.val + 1 = next.val) :
    Inv ids sm pv (prepareTx s x b next) := by
  have hr : holdsRead (s.pc x) = true := by simp [hpc, holdsRead]
  have hx := mem_ids I (x := x) (by simp [hpc])
  have hc := I.clk x (by simp [hpc])
  unfold prepareTx Sys.setPc
  constructor <;> dsimp only
  case dom => upd_split x
              · intro h; exact absurd hx h
              · exact I.dom y
  case ckw => exact fun hpv => ck_same (I.ckw hpv) (by simp [hpc, holdsRead])
  case excl => intro hpv h; exact absurd (idle_of I hpv hr) h
  case clk => intro _ _; omega
  case lcClk => rcases I.lcClk with h | h <;> [exact Or.inl h; (right; omega)]
  case tsClk => upd_split x
                · simp only [tsOf, Option.some.injEq]; intro e h; subst h; omega
                · intro e h; have := I.tsClk y e h; omega
  case tsUniq =>
    intro a c e ha hc'
    by_cases hax : a = x <;> by_cases hcx : c = x
    · rw [hax, hcx]
    · rw [hax, Function.update_self] at ha; rw [Function.update_of_ne hcx] at hc'
      simp only [tsOf, Option.some.injEq] at ha; subst ha
      have := I.tsClk c _ hc'; omega
    · rw [hcx, Function.update_self] at hc'; rw [Function.update_of_ne hax] at ha
      simp only [tsOf, Option.some.injEq] at hc'; subst hc'
      have := I.tsClk a _ ha; omega
    · rw [Function.update_of_ne hax] at ha; rw [Function.update_of_ne hcx] at hc'
      exact I.tsUniq a c e ha hc'
  case tsMeta => upd_split x
                 · simp only [tsOf, Option.some.injEq]; intro e h hle; subst h
                   exfalso; have := I.metaLc; rcases I.lcClk with h | h <;> omega
                 · exact I.tsMeta y
  case lcDone => upd_split x
                 · simp
                 · exact I.lcDone y
  case metaLc => exact I.metaLc
  case snapOk =>
    intro t sn h
    obtain ⟨h1, h2, h3⟩ := I.snapOk t sn h
    refine ⟨h1, h2, ?_⟩
    upd_split x
    · simp only [tsOf, Option.some.injEq]; intro e h hle; subst h
      exfalso; rcases I.lcClk with h | h <;> omega
    · exact h3 y
  case ckDone => intro hpv; upd_split x
                 · simp
                 · exact I.ckDone hpv y
  case recs => exact recs_upd I.recs (by simp [hpc, recOf])
  case ckptMeta => exact I.ckptMeta
  case logMeta => exact I.logMeta
  case sync => intro hs; upd_split x
               · simp
               · exact I.sync hs y
  case maxLog => exact I.maxLog

theorem inv_lock (I : Inv ids sm pv s) {x e cm : U64} {b : Bool}
    (hpc : s.pc x = .preparing b e) : Inv ids sm pv (lockCommit s x e cm) := by
  have hr : holdsRead (s.pc x) = true := by simp [hpc, holdsRead]
  have hx := mem_ids I (x := x) (by simp [hpc])
  unfold lockCommit Sys.setPc
  constructor <;> dsimp only
  case dom => upd_split x
              · intro h; exact absurd hx h
              · exact I.dom y
  case ckw => exact fun hpv => ck_same (I.ckw hpv) (by simp [hpc, holdsRead])
  case excl => intro hpv h; exact absurd (idle_of I hpv hr) h
  case clk => exact fun _ _ => I.clk x (by simp [hpc])
  case lcClk => exact I.lcClk
  case tsClk => upd_split x
                · exact fun e' h => I.tsClk x e' (by simpa [hpc, tsOf] using h)
                · exact I.tsClk y
  case tsUniq => exact uniq_same I.tsUniq (Or.inl (by simp [hpc, tsOf]))
  case tsMeta => upd_split x
                 · intro e' h hle
                   exact absurd (I.tsMeta x e' (by simpa [hpc, tsOf] using h) hle) (by simp [hpc])
                 · exact I.tsMeta y
  case lcDone => upd_split x
                 · simp
                 · exact I.lcDone y
  case metaLc => exact I.metaLc
  case snapOk =>
    intro t sn h
    obtain ⟨h1, h2, h3⟩ := I.snapOk t sn h
    refine ⟨h1, h2, ?_⟩
    upd_split x
    · intro e' h hle
      exact absurd (h3 x e' (by simpa [hpc, tsOf] using h) hle) (by simp [hpc])
    · exact h3 y
  case ckDone => intro hpv; upd_split x
                 · simp
                 · exact I.ckDone hpv y
  case recs => exact recs_upd I.recs (by simp [hpc, recOf])
  case ckptMeta => exact I.ckptMeta
  case logMeta => exact I.logMeta
  case sync => intro hs; upd_split x
               · simp
               · exact I.sync hs y
  case maxLog => exact I.maxLog

theorem inv_append (I : Inv ids sm pv s) {x e : U64}
    (hpc : s.pc x = .locked e) : Inv ids sm pv (appendRec s x e) := by
  have hr : holdsRead (s.pc x) = true := by simp [hpc, holdsRead]
  have hx := mem_ids I (x := x) (by simp [hpc])
  have hm : s.metaTs.val < e.val := by
    by_contra hle
    have := I.tsMeta x e (by simp [hpc, tsOf]) (by omega)
    simp [hpc] at this
  unfold appendRec Sys.setPc
  constructor <;> dsimp only
  case dom => upd_split x
              · intro h; exact absurd hx h
              · exact I.dom y
  case ckw => exact fun hpv => ck_same (I.ckw hpv) (by simp [hpc, holdsRead])
  case excl => intro hpv h; exact absurd (idle_of I hpv hr) h
  case clk => exact fun _ _ => I.clk x (by simp [hpc])
  case lcClk => exact I.lcClk
  case tsClk => upd_split x
                · exact fun e' h => I.tsClk x e' (by simpa [hpc, tsOf] using h)
                · exact I.tsClk y
  case tsUniq => exact uniq_same I.tsUniq (Or.inl (by simp [hpc, tsOf]))
  case tsMeta => upd_split x
                 · intro e' h hle
                   exact absurd (I.tsMeta x e' (by simpa [hpc, tsOf] using h) hle) (by simp [hpc])
                 · exact I.tsMeta y
  case lcDone => upd_split x
                 · simp
                 · exact I.lcDone y
  case metaLc => exact I.metaLc
  case snapOk =>
    intro t sn h
    obtain ⟨h1, h2, h3⟩ := I.snapOk t sn h
    refine ⟨h1, h2, ?_⟩
    upd_split x
    · intro e' h hle
      exact absurd (h3 x e' (by simpa [hpc, tsOf] using h) hle) (by simp [hpc])
    · exact h3 y
  case ckDone => intro hpv; upd_split x
                 · simp
                 · exact I.ckDone hpv y
  case recs =>
    intro r hr
    by_cases hnew : r = (x, e)
    · subst hnew; simp [recOf]
    · refine recs_upd (M := fun r => r ∈ s.ckpt ∨ InL s r) I.recs (by simp [hpc, recOf]) r ?_
      rcases hr with hr | (hr | ⟨old, ho, hr⟩)
      · exact Or.inl hr
      · simp only [List.mem_append, List.mem_singleton] at hr
        rcases hr with hr | hr
        · exact Or.inr (Or.inl hr)
        · exact absurd hr hnew
      · exact Or.inr (Or.inr ⟨old, ho, hr⟩)
  case ckptMeta => exact I.ckptMeta
  case logMeta =>
    intro r hr hle
    rcases hr with hr | hr
    · simp only [List.mem_append, List.mem_singleton] at hr
      rcases hr with hr | hr
      · exact I.logMeta r (Or.inl hr) hle
      · subst hr; dsimp only at hle; omega
    · exact I.logMeta r (Or.inr hr) hle
  case sync =>
    intro hs; upd_split x
    · simp
    · intro e' h
      rcases I.sync hs y e' h with h | h
      · left; rw [List.take_append]; exact List.mem_append_left _ h
      · exact Or.inr h
  case maxLog =>
    intro r hr
    rcases List.mem_append.1 hr with hr | hr
    · have := I.maxLog r hr; split_ifs <;> omega
    · simp only [List.mem_singleton] at hr; subst hr; dsimp only; split_ifs <;> omega

theorem inv_sync (I : Inv ids sm pv s) : Inv ids sm pv (syncLog s) := by
  unfold syncLog
  have hL : ∀ r, InL { s with durable := s.log.length, olds := [] } r → InL s r := by
    intro r hr; rcases hr with hr | ⟨_, ho, _⟩
    · exact Or.inl hr
    · simp at ho
  constructor <;> dsimp only
  case dom => exact I.dom
  case ckw => exact I.ckw
  case excl => exact I.excl
  case clk => exact I.clk
  case lcClk => exact I.lcClk
  case tsClk => exact I.tsClk
  case tsUniq => exact I.tsUniq
  case tsMeta => exact I.tsMeta
  case lcDone => exact I.lcDone
  case metaLc => exact I.metaLc
  case snapOk => exact I.snapOk
  case ckDone => exact I.ckDone
  case recs => exact fun r hr => I.recs r (hr.imp_right (hL r))
  case ckptMeta => exact I.ckptMeta
  case logMeta => exact fun r hr => I.logMeta r (hL r hr)
  case sync =>
    intro hs y e h
    rcases I.sync hs y e h with h | h
    · left; rw [List.take_length]; exact List.mem_of_mem_take h
    · exact Or.inr h
  case maxLog => exact I.maxLog

theorem inv_unlock (I : Inv ids sm pv s) {x e cm : U64} (hpc : s.pc x = .appended e)
    (hsy : sm = true → (x, e) ∈ s.log.take s.durable) : Inv ids sm pv (unlockCommit s x e cm) := by
  have hr : holdsRead (s.pc x) = true := by simp [hpc, holdsRead]
  have hx := mem_ids I (x := x) (by simp [hpc])
  unfold unlockCommit Sys.setPc
  constructor <;> dsimp only
  case dom => upd_split x
              · intro h; exact absurd hx h
              · exact I.dom y
  case ckw => exact fun hpv => ck_same (I.ckw hpv) (by simp [hpc, holdsRead])
  case excl => intro hpv h; exact absurd (idle_of I hpv hr) h
  case clk => exact fun _ _ => I.clk x (by simp [hpc])
  case lcClk => exact I.lcClk
  case tsClk => upd_split x
                · exact fun e' h => I.tsClk x e' (by simpa [hpc, tsOf] using h)
                · exact I.tsClk y
  case tsUniq => exact uniq_same I.tsUniq (Or.inl (by simp [hpc, tsOf]))
  case tsMeta => upd_split x
                 · intro e' h hle
                   exact absurd (I.tsMeta x e' (by simpa [hpc, tsOf] using h) hle) (by simp [hpc])
                 · exact I.tsMeta y
  case lcDone => upd_split x
                 · simp
                 · exact I.lcDone y
  case metaLc => exact I.metaLc
  case snapOk =>
    intro t sn h
    obtain ⟨h1, h2, h3⟩ := I.snapOk t sn h
    refine ⟨h1, h2, ?_⟩
    upd_split x
    · intro e' h hle
      exact absurd (h3 x e' (by simpa [hpc, tsOf] using h) hle) (by simp [hpc])
    · exact h3 y
  case ckDone => intro hpv; upd_split x
                 · simp
                 · exact I.ckDone hpv y
  case recs => exact recs_upd I.recs (by simp [hpc, recOf])
  case ckptMeta => exact I.ckptMeta
  case logMeta => exact I.logMeta
  case sync => intro hs; upd_split x
               · simp only [TPc.logged.injEq, reduceCtorEq, or_false]
                 intro e' h; subst h; exact Or.inl (hsy hs)
               · exact I.sync hs y
  case maxLog => exact I.maxLog

theorem inv_commit (I : Inv ids sm pv s) {x e : U64} (hpc : s.pc x = .logged e) :
    Inv ids sm pv (commitEnd s x e) := by
  have hr : holdsRead (s.pc x) = true := by simp [hpc, holdsRead]
  have hx := mem_ids I (x := x) (by simp [hpc])
  have he := I.tsClk x e (by simp [hpc, tsOf])
  unfold commitEnd Sys.setPc
  constructor <;> dsimp only
  case dom => upd_split x
              · intro h; exact absurd hx h
              · exact I.dom y
  case ckw => exact fun hpv => ck_same (I.ckw hpv) (by simp [hpc, holdsRead])
  case excl => intro hpv h; exact absurd (idle_of I hpv hr) h
  case clk => exact fun _ _ => I.clk x (by simp [hpc])
  case lcClk => split_ifs <;> rcases I.lcClk with h | h <;> omega
  case tsClk => upd_split x
                · exact fun e' h => I.tsClk x e' (by simpa [hpc, tsOf] using h)
                · exact I.tsClk y
  case tsUniq => exact uniq_same I.tsUniq (Or.inl (by simp [hpc, tsOf]))
  case tsMeta => upd_split x
                 · intro e' h _; simp only [tsOf, Option.some.injEq] at h; subst h; exact Or.inl rfl
                 · exact I.tsMeta y
  case lcDone => upd_split x
                 · simp only [TPc.committed.injEq, reduceCtorEq, or_false]
                   intro e' h; subst h; split_ifs <;> omega
                 · intro e' h; have := I.lcDone y e' h; split_ifs <;> omega
  case metaLc => have := I.metaLc; split_ifs <;> omega
  case snapOk =>
    intro t sn h
    obtain ⟨h1, -, h3⟩ := I.snapOk t sn h
    refine ⟨by split_ifs <;> omega, fun hpv => (by rw [idle_of I hpv hr] at h; cases h), ?_⟩
    upd_split x
    · intro e' h' _; simp only [tsOf, Option.some.injEq] at h'; subst h'; exact Or.inl rfl
    · exact h3 y
  case ckDone => intro hpv; upd_split x
                 · simp
                 · exact I.ckDone hpv y
  case recs => exact recs_upd I.recs (by simp [hpc, recOf])
  case ckptMeta => exact I.ckptMeta
  case logMeta => exact I.logMeta
  case sync => intro hs; upd_split x
               · simp only [TPc.committed.injEq, reduceCtorEq, or_false, false_or]
                 intro e' h; subst h; exact I.sync hs x e (Or.inl hpc)
               · exact I.sync hs y
  case maxLog => exact I.maxLog

theorem inv_finish (I : Inv ids sm pv s) {x e ck : U64} (hpc : s.pc x = .committed e)
    (hu : pv = false → rw_lock.unlock s.ckLock = ok ck) : Inv ids sm pv (finishTx s x e ck) := by
  have hr : holdsRead (s.pc x) = true := by simp [hpc, holdsRead]
  have hx := mem_ids I (x := x) (by simp [hpc])
  unfold finishTx Sys.setPc
  constructor <;> dsimp only
  case dom => upd_split x
              · intro h; exact absurd hx h
              · exact I.dom y
  case ckw => exact fun hpv => ck_unlockR (I.ckw hpv) (idle_of I hpv hr) (hu hpv) hx hr (by simp [holdsRead])
  case excl => intro hpv h; exact absurd (idle_of I hpv hr) h
  case clk => exact fun _ _ => I.clk x (by simp [hpc])
  case lcClk => exact I.lcClk
  case tsClk => upd_split x
                · exact fun e' h => I.tsClk x e' (by simpa [hpc, tsOf] using h)
                · exact I.tsClk y
  case tsUniq => exact uniq_same I.tsUniq (Or.inl (by simp [hpc, tsOf]))
  case tsMeta => upd_split x
                 · intro e' h _; simp only [tsOf, Option.some.injEq] at h; subst h; exact Or.inr rfl
                 · exact I.tsMeta y
  case lcDone => upd_split x
                 · simp only [TPc.done.injEq, reduceCtorEq, false_or]
                   intro e' h; subst h; exact I.lcDone x e (Or.inl hpc)
                 · exact I.lcDone y
  case metaLc => exact I.metaLc
  case snapOk =>
    intro t sn h
    obtain ⟨h1, h2, h3⟩ := I.snapOk t sn h
    refine ⟨h1, h2, ?_⟩
    upd_split x
    · intro e' h' _; simp only [tsOf, Option.some.injEq] at h'; subst h'; exact Or.inr rfl
    · exact h3 y
  case ckDone => intro hpv y e' h; rw [idle_of I hpv hr] at h; simp [wrote] at h
  case recs => exact recs_upd I.recs (by simp [hpc, recOf])
  case ckptMeta => exact I.ckptMeta
  case logMeta => exact I.logMeta
  case sync => intro hs; upd_split x
               · simp only [TPc.done.injEq, reduceCtorEq, false_or]
                 intro e' h; subst h; exact I.sync hs x e (Or.inr (Or.inl hpc))
               · exact I.sync hs y
  case maxLog => exact I.maxLog

theorem inv_abort (I : Inv ids sm pv s) {x ck cm : U64} {b : Bool}
    (hpc : s.pc x = .active b ∨ ∃ e, s.pc x = .preparing b e)
    (hu : pv = false → rw_lock.unlock s.ckLock = ok ck) : Inv ids sm pv (abortTx s x ck cm) := by
  have hr : holdsRead (s.pc x) = true := by rcases hpc with h | ⟨e, h⟩ <;> simp [h, holdsRead]
  have hx := mem_ids I (x := x) (by rcases hpc with h | ⟨e, h⟩ <;> simp [h])
  have hrec : recOf (s.pc x) = none := by rcases hpc with h | ⟨e, h⟩ <;> simp [h, recOf]
  unfold abortTx Sys.setPc
  constructor <;> dsimp only
  case dom => upd_split x
              · intro h; exact absurd hx h
              · exact I.dom y
  case ckw => exact fun hpv => ck_unlockR (I.ckw hpv) (idle_of I hpv hr) (hu hpv) hx hr (by simp [holdsRead])
  case excl => intro hpv h; exact absurd (idle_of I hpv hr) h
  case clk => exact fun _ _ => I.clk x (by rcases hpc with h | ⟨e, h⟩ <;> simp [h])
  case lcClk => exact I.lcClk
  case tsClk => upd_split x
                · simp [tsOf]
                · exact I.tsClk y
  case tsUniq => exact uniq_same I.tsUniq (Or.inr rfl)
  case tsMeta => upd_split x
                 · simp [tsOf]
                 · exact I.tsMeta y
  case lcDone => upd_split x
                 · simp
                 · exact I.lcDone y
  case metaLc => exact I.metaLc
  case snapOk =>
    intro t sn h
    obtain ⟨h1, h2, h3⟩ := I.snapOk t sn h
    refine ⟨h1, h2, ?_⟩
    upd_split x
    · simp [tsOf]
    · exact h3 y
  case ckDone => intro hpv; upd_split x
                 · simp
                 · exact I.ckDone hpv y
  case recs => exact recs_upd I.recs (by simp [hrec])
  case ckptMeta => exact I.ckptMeta
  case logMeta => exact I.logMeta
  case sync => intro hs; upd_split x
               · simp
               · exact I.sync hs y
  case maxLog => exact I.maxLog

theorem inv_ckStart (I : Inv ids sm pv s) {trunc : Bool} {f snap ck : U64}
    (hck : s.ck = .idle) (ht : pv = false → rw_lock.try_write s.ckLock = ok (some ck))
    (hf : floorOf ids s f) (hs : mvcc_durability.checkpoint_snapshot_ts s.lastCommitted f = ok snap) :
    Inv ids sm pv (ckStart s trunc snap ck) := by
  have hW := fun hpv => ck_write (ck' := .locked trunc snap) (I.ckw hpv) (ht hpv) (by simp)
  have hnone : pv = false → ∀ x, holdsRead (s.pc x) = false := by
    intro hpv x
    by_cases hx : x ∈ ids
    · exact readers_zero (hW hpv).1 x hx
    · simp [I.dom x hx, holdsRead]
  have hsnap : pv = false → snap = s.lastCommitted := by
    intro hpv
    have hfm : f.val = U64.max := by
      rcases hf.2 with h | ⟨x, _, h⟩
      · exact h
      · have := holdsRead_of_preparingAt h; simp [hnone hpv x] at this
    refine snap_of_max hfm ?_ hs
    have := s.clock.hBounds
    rw [U64.max_eq]
    simp only [UScalarTy.U64_numBits_eq] at this
    rcases I.lcClk with h | h <;> omega
  obtain ⟨hl, hfl⟩ := snap_le hs
  unfold ckStart
  constructor <;> dsimp only
  case dom => exact I.dom
  case ckw => exact fun hpv => (hW hpv).2
  case excl => exact fun hpv _ => hnone hpv
  case clk => exact I.clk
  case lcClk => exact I.lcClk
  case tsClk => exact I.tsClk
  case tsUniq => exact I.tsUniq
  case tsMeta => exact I.tsMeta
  case lcDone => exact I.lcDone
  case metaLc => exact I.metaLc
  case snapOk =>
    intro t sn h
    simp only [CkPc.locked.injEq] at h
    obtain ⟨-, rfl⟩ := h
    refine ⟨hl, hsnap, ?_⟩
    intro x e he hle
    rcases tsOf_cases he with h | h | h
    · exact Or.inl h
    · exact Or.inr h
    · have hx := mem_ids I (x := x) (by intro h0; rw [h0] at h; simp [preparingAt] at h)
      have hfe : f.val ≤ e.val := hf.1 x hx e h
      rcases hfl with h' | h'
      · omega
      · exact I.tsMeta x e he (by omega)
  case ckDone => intro _ _ _ h; simp [wrote] at h
  case recs => exact I.recs
  case ckptMeta => exact I.ckptMeta
  case logMeta => exact I.logMeta
  case sync => exact I.sync
  case maxLog => exact I.maxLog

theorem inv_ckWrite (I : Inv ids sm pv s) {trunc : Bool} {snap : U64}
    (hck : s.ck = .locked trunc snap) : Inv ids sm pv (ckWrite ids s trunc snap) := by
  have hne : s.ck ≠ .idle := by simp [hck]
  obtain ⟨hl, hsnap, hct⟩ := I.snapOk trunc snap hck
  unfold ckWrite
  constructor <;> dsimp only
  case dom => exact I.dom
  case ckw => exact fun hpv => ck_move (I.ckw hpv) hne (by simp)
  case excl => exact fun hpv _ => I.excl hpv hne
  case clk => exact I.clk
  case lcClk => exact I.lcClk
  case tsClk => exact I.tsClk
  case tsUniq => exact I.tsUniq
  case tsMeta =>
    intro x e he hle
    by_cases hm : e.val ≤ s.metaTs.val
    · exact I.tsMeta x e he hm
    · exact hct x e he (by split_ifs at hle <;> omega)
  case lcDone => exact I.lcDone
  case metaLc => have := I.metaLc; split_ifs <;> omega
  case snapOk => intro _ _ h; cases h
  case ckDone =>
    intro hpv x e _ hpc
    refine List.mem_append_right _ (collect_of (mem_ids I (by simp [hpc])) (Or.inr hpc) ?_)
    rw [hsnap hpv]; exact I.lcDone x e (Or.inr hpc)
  case recs =>
    intro r hr
    rcases hr with hr | hr
    · rcases List.mem_append.1 hr with hr | hr
      · exact I.recs r (Or.inl hr)
      · rcases (mem_collect hr).1 with h | h <;> simp [h, recOf]
    · exact I.recs r (Or.inr hr)
  case ckptMeta =>
    intro r hr
    rcases List.mem_append.1 hr with hr | hr
    · have := I.ckptMeta r hr; split_ifs <;> omega
    · have := (mem_collect hr).2; split_ifs <;> omega
  case logMeta =>
    intro r hr hrl
    by_cases hm : r.2.val ≤ s.metaTs.val
    · exact List.mem_append_left _ (I.logMeta r hr hm)
    · have hrs : r.2.val ≤ snap.val := by split_ifs at hrl <;> omega
      have hd := hct r.1 r.2 (tsOf_of_recOf (I.recs r (Or.inr hr))) hrs
      have hx : r.1 ∈ ids := mem_ids I (by rcases hd with h | h <;> simp [h])
      exact List.mem_append_right _ (collect_of hx hd hrs)
  case sync =>
    intro hs x e h
    exact (I.sync hs x e h).imp_right (List.mem_append_left _)
  case maxLog => exact I.maxLog

theorem inv_ckTrunc (I : Inv ids sm pv s) {trunc ok' : Bool} (hck : s.ck = .written trunc)
    (hok : mvcc_durability.log_truncate_ok s.maxAppended (truncBoundary s trunc pv) = ok ok') :
    Inv ids sm pv (ckTrunc s ok') := by
  have hne : s.ck ≠ .idle := by simp [hck]
  have hw : wrote s.ck = true := by simp [hck, wrote]
  unfold ckTrunc
  cases ok'
  · simp only [Bool.false_eq_true, ↓reduceIte]
    constructor <;> dsimp only
    case dom => exact I.dom
    case ckw => exact fun hpv => ck_move (I.ckw hpv) hne (by simp)
    case excl => exact fun hpv _ => I.excl hpv hne
    case clk => exact I.clk
    case lcClk => exact I.lcClk
    case tsClk => exact I.tsClk
    case tsUniq => exact I.tsUniq
    case tsMeta => exact I.tsMeta
    case lcDone => exact I.lcDone
    case metaLc => exact I.metaLc
    case snapOk => intro _ _ h; cases h
    case ckDone => exact fun hpv x e _ => I.ckDone hpv x e hw
    case recs => exact I.recs
    case ckptMeta => exact I.ckptMeta
    case logMeta => exact I.logMeta
    case sync => exact I.sync
    case maxLog => exact I.maxLog
  · simp only [↓reduceIte]
    have hL : ∀ r, (r ∈ ([] : List Rec) ∨ ∃ old ∈ s.log :: s.olds, r ∈ old) → InL s r := by
      intro r hr
      rcases hr with hr | ⟨old, ho, hr⟩
      · simp at hr
      · rcases List.mem_cons.1 ho with ho | ho
        · subst ho; exact Or.inl hr
        · exact Or.inr ⟨old, ho, hr⟩
    constructor <;> dsimp only
    case dom => exact I.dom
    case ckw => exact fun hpv => ck_move (I.ckw hpv) hne (by simp)
    case excl => exact fun hpv _ => I.excl hpv hne
    case clk => exact I.clk
    case lcClk => exact I.lcClk
    case tsClk => exact I.tsClk
    case tsUniq => exact I.tsUniq
    case tsMeta => exact I.tsMeta
    case lcDone => exact I.lcDone
    case metaLc => exact I.metaLc
    case snapOk => intro _ _ h; cases h
    case ckDone => exact fun hpv x e _ => I.ckDone hpv x e hw
    case recs => exact fun r hr => I.recs r (hr.imp_right (hL r))
    case ckptMeta => exact I.ckptMeta
    case logMeta => exact fun r hr => I.logMeta r (hL r hr)
    case sync =>
      intro hs x e h
      right
      cases pv
      · have hnone := I.excl rfl hne
        rcases h with h | h | h
        · have := hnone x; simp [h, holdsRead] at this
        · have := hnone x; simp [h, holdsRead] at this
        · exact I.ckDone rfl x e hw h
      · have hle : s.maxAppended ≤ s.metaTs := by
          simpa [mvcc_durability.log_truncate_ok, truncBoundary] using hok
        have hle' : s.maxAppended.val ≤ s.metaTs.val := hle
        rcases I.sync hs x e h with h' | h'
        · have hin := List.mem_of_mem_take h'
          have := I.maxLog _ hin
          exact I.logMeta _ (Or.inl hin) (by dsimp only at this ⊢; omega)
        · exact h'
    case maxLog => intro r hr; simp at hr

theorem inv_ckEnd (I : Inv ids sm pv s) {ck : U64} (hck : s.ck = .truncated)
    (hu : pv = false → rw_lock.unlock s.ckLock = ok ck) : Inv ids sm pv (ckEnd s ck) := by
  have hne : s.ck ≠ .idle := by simp [hck]
  unfold ckEnd
  constructor <;> dsimp only
  case dom => exact I.dom
  case ckw => exact fun hpv => ck_unlockW (I.ckw hpv) hne (readers_none (I.excl hpv hne)) (hu hpv)
  case excl => intro _ h; exact absurd rfl h
  case clk => exact I.clk
  case lcClk => exact I.lcClk
  case tsClk => exact I.tsClk
  case tsUniq => exact I.tsUniq
  case tsMeta => exact I.tsMeta
  case lcDone => exact I.lcDone
  case metaLc => exact I.metaLc
  case snapOk => intro _ _ h; cases h
  case ckDone => intro _ _ _ h; simp [wrote] at h
  case recs => exact I.recs
  case ckptMeta => exact I.ckptMeta
  case logMeta => exact I.logMeta
  case sync => exact I.sync
  case maxLog => exact I.maxLog

theorem inv_init : Inv ids sm pv Sys.init := by
  constructor <;> simp [Sys.init, tsOf, holdsRead, InL, wrote, CommittedTo]
  case ckw => simp [CkOk, readers, holdsRead, ckBit]

theorem inv_step {W : U64 → Nat → Option Nat} {s s' : Sys}
    (I : Inv ids sm pv s) (h : Step ids W sm pv s s') : Inv ids sm pv s' := by
  cases h with
  | begin x next ck hx hpc hn ht _ => exact inv_begin I hx hpc hn ht
  | beginExcl x next ck cm hx hpc hn ht _ _ => exact inv_begin I hx hpc hn ht
  | prepare x next b hpc hn => exact inv_prepare I hpc hn
  | lock x e cm hpc _ => exact inv_lock I hpc
  | lockExcl x e hpc => exact inv_lock I hpc
  | append x e hpc => exact inv_append I hpc
  | sync => exact inv_sync I
  | unlock x e cm hpc hsy _ => exact inv_unlock I hpc hsy
  | commit x e hpc => exact inv_commit I hpc
  | finish x e ck hpc hu _ => exact inv_finish I hpc hu
  | abort x ck hpc hu _ => exact inv_abort I hpc hu
  | abortExcl x ck cm hpc _ hu _ => exact inv_abort I hpc hu
  | ckStart trunc f snap ck hck ht _ hf hs => exact inv_ckStart I hck ht hf hs
  | ckWrite trunc snap hck => exact inv_ckWrite I hck
  | ckTrunc trunc ok' hck hok => exact inv_ckTrunc I hck hok
  | ckEnd ck hck hu _ => exact inv_ckEnd I hck hu

theorem inv_reach {W : U64 → Nat → Option Nat} {s : Sys}
    (h : Reach ids W sm pv s) : Inv ids sm pv s := by
  induction h with
  | refl => exact inv_init
  | tail _ hst ih => exact inv_step ih hst

theorem cinv_step {W : U64 → Nat → Option Nat} {s s' : Sys}
    (C : CInv s) (h : Step ids W sm pv s s') : CInv s' := by
  cases h with
  | begin x next ck hx hpc hn ht _ =>
    exact ⟨cm_same C.cm (by simp [hpc, holdsCommit]), C.oldsDur⟩
  | beginExcl x next ck cm hx hpc hn ht _ hc =>
    exact ⟨(cm_acq C.cm hc (by simp [holdsCommit])).2, C.oldsDur⟩
  | prepare x next b hpc hn =>
    exact ⟨cm_same C.cm (by cases b <;> simp [hpc, holdsCommit]), C.oldsDur⟩
  | lock x e cm hpc hc =>
    exact ⟨(cm_acq C.cm hc (by simp [holdsCommit])).2, C.oldsDur⟩
  | lockExcl x e hpc => exact ⟨cm_same C.cm (by simp [hpc, holdsCommit]), C.oldsDur⟩
  | append x e hpc => exact ⟨cm_same C.cm (by simp [hpc, holdsCommit]), C.oldsDur⟩
  | sync => exact ⟨C.cm, fun h => absurd rfl h⟩
  | unlock x e cm hpc _ hu =>
    exact ⟨cm_rel C.cm (by simp [hpc, holdsCommit]) hu (by simp [holdsCommit]), C.oldsDur⟩
  | commit x e hpc => exact ⟨cm_same C.cm (by simp [hpc, holdsCommit]), C.oldsDur⟩
  | finish x e ck hpc _ _ => exact ⟨cm_same C.cm (by simp [hpc, holdsCommit]), C.oldsDur⟩
  | abort x ck hpc _ _ =>
    exact ⟨cm_same C.cm (by rcases hpc with h | ⟨e, h⟩ <;> simp [h, holdsCommit]), C.oldsDur⟩
  | abortExcl x ck cm hpc hc _ _ =>
    exact ⟨cm_rel C.cm (by rcases hpc with h | ⟨e, h⟩ <;> simp [h, holdsCommit]) hc
      (by simp [holdsCommit]), C.oldsDur⟩
  | ckStart trunc f snap ck _ _ _ _ _ => exact ⟨C.cm, C.oldsDur⟩
  | ckWrite trunc snap _ => exact ⟨C.cm, C.oldsDur⟩
  | ckTrunc trunc ok' _ _ =>
    cases ok'
    · exact ⟨C.cm, C.oldsDur⟩
    · exact ⟨C.cm, fun _ => rfl⟩
  | ckEnd ck _ _ _ => exact ⟨C.cm, C.oldsDur⟩

theorem cinv_reach {W : U64 → Nat → Option Nat} {s : Sys} (h : Reach ids W sm pv s) : CInv s := by
  induction h with
  | refl => exact ⟨Or.inr ⟨fun _ => rfl, rfl⟩, fun h => absurd rfl h⟩
  | tail _ hst ih => exact cinv_step ih hst

end TursoProtocols.Proofs.MvccDur
