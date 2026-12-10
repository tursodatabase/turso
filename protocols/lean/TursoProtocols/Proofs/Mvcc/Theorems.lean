import TursoProtocols.Trusted.MvccProps

/-! # The proofs of the properties in `Trusted/MvccProps.lean`

The lemmas first prove each property for one mark of the extracted core. The
theorems then connect the marks that the shell builds to the table. -/

open Aeneas Aeneas.Std Result
open turso_protocols TursoProtocols.Mvcc

namespace TursoProtocols.Proofs.Mvcc

attribute [local simp] grants mvcc_visibility.begin_visible mvcc_visibility.end_visible
  mvcc_visibility.write_write_conflict mvcc_visibility.visible_after
  mvcc_visibility.hidden_after

/-- The timestamp of the write in a mark: a commit timestamp, or the end
timestamp of a transaction that prepares. -/
def markTs : mvcc_visibility.Mark → Option U64
  | .Ts c => some c
  | .Tx _ (.Live (.Committed c)) => some c
  | .Tx _ (.Live (.Preparing c)) => some c
  | .Tx _ (.Finalized (.Committed c)) => some c
  | .Tx _ (.Finalized (.Preparing c)) => some c
  | _ => none

theorem begin_spec (r : mvcc_visibility.Reader) (m : mvcc_visibility.Mark) (eu : Bool)
    (v : mvcc_visibility.Verdict) (h : mvcc_visibility.begin_visible r m eu = ok v)
    (hg : grants v = true) :
    (∃ c, markTs m = some c ∧ c < r.begin_ts) ∨
      (m = .Tx r.tx_id (.Live .Active) ∧ eu = true) := by
  rcases m with _ | c | ⟨id, s | s | _⟩
  all_goals (try cases s)
  all_goals (simp at h)
  all_goals (try split_ifs at h)
  all_goals (try simp at h)
  all_goals (subst h)
  all_goals (simp at hg)
  all_goals (simp_all [markTs])

theorem end_spec (r : mvcc_visibility.Reader) (m : mvcc_visibility.Mark)
    (v : mvcc_visibility.Verdict) (h : mvcc_visibility.end_visible r m = ok v)
    (hg : grants v = true) (c : U64) (hc : markTs m = some c) : r.begin_ts < c := by
  rcases m with _ | c | ⟨id, s | s | _⟩
  all_goals (try cases s)
  all_goals (simp [markTs] at hc)
  all_goals (subst hc)
  all_goals (simp at h)
  all_goals (try split_ifs at h)
  all_goals (try simp at h)
  all_goals (subst h)
  all_goals (simp at hg)
  all_goals (simp_all)

/-- The state that a mark gives for a transaction, and `none` for a missing
transaction. -/
def markState : mvcc_visibility.Owner → Option mvcc_visibility.TxState
  | .Live s => some s
  | .Finalized s => some s
  | .Gone => none

theorem ww_spec (w : mvcc_visibility.Reader) (m : mvcc_visibility.Mark)
    (h : mvcc_visibility.write_write_conflict w m = ok false) :
    (∀ c, m = .Ts c → c ≤ w.begin_ts) ∧
    (∀ id o, m = .Tx id o → id ≠ w.tx_id →
      markState o = some .Aborted ∨ markState o = some .Terminated) := by
  rcases m with _ | c | ⟨id, s | s | _⟩
  all_goals (try cases s)
  all_goals (simp at h)
  all_goals (simp_all [markState])

theorem markTs_markOf (t : Table) (f : Option Field) :
    markTs (markOf t f) = writeTs t f := by
  rcases f with _ | c | id
  · rfl
  · rfl
  · simp only [markOf, writeTs, stateOf]
    rcases t.live id with _ | s <;> [rcases t.fin id with _ | s; skip]
    all_goals (try cases s)
    all_goals rfl

theorem markTs_wwMarkOf (t : Table) (f : Option Field) :
    markTs (wwMarkOf t f) = writeTs t f := by
  rcases f with _ | c | id
  · rfl
  · rfl
  · simp only [wwMarkOf, writeTs, stateOf]
    rcases t.live id with _ | s <;> [rcases t.fin id with _ | s; skip]
    all_goals (try cases s)
    all_goals rfl

theorem wwMarkOf_tx (t : Table) (id : U64) :
    ∃ o, wwMarkOf t (some (.tx id)) = .Tx id o ∧ markState o = stateOf t id := by
  simp only [wwMarkOf, stateOf]
  rcases t.live id with _ | s <;> [rcases t.fin id with _ | s; skip]
  all_goals exact ⟨_, rfl, rfl⟩

theorem markOf_own_active (t : Table) (f : Option Field) (id : U64)
    (h : markOf t f = .Tx id (.Live .Active)) :
    f = some (.tx id) ∧ stateOf t id = some .Active := by
  rcases f with _ | c | i
  all_goals (simp only [markOf] at h)
  all_goals (try cases h)
  simp only [mvcc_visibility.Mark.Tx.injEq] at h
  obtain ⟨rfl, h⟩ := h
  simp only [stateOf]
  rcases hl : t.live i with _ | s <;> rw [hl] at h
  · rcases hf : t.fin i with _ | s <;> rw [hf] at h <;> cases h
  · cases h; simp

theorem snapshot_read_holds : MvccProps.snapshot_read := by
  rintro t r rv ⟨⟨v, h, hg⟩, -⟩
  rcases begin_spec _ _ _ v h hg with ⟨c, hc, hlt⟩ | ⟨hm, heu⟩
  · exact .inl ⟨c, markTs_markOf t rv.begin ▸ hc, hlt⟩
  · obtain ⟨h1, h2⟩ := markOf_own_active t rv.begin r.tx_id hm
    exact .inr ⟨h1, h2, Option.isNone_iff_eq_none.mp heu⟩

theorem snapshot_delete_holds : MvccProps.snapshot_delete := by
  rintro t r rv c ⟨-, ⟨v, h, hg⟩⟩ hc
  exact end_spec _ _ v h hg c (markTs_markOf t rv.end ▸ hc)

theorem first_writer_wins_holds : MvccProps.first_writer_wins := by
  intro t w rv hw h
  have hs := ww_spec w _ h
  refine ⟨fun c hc => ?_, fun id hid hne => ?_⟩
  · rcases he : rv.end with _ | c' | id
    · simp [he, writeTs] at hc
    · simp only [he, writeTs, Option.some.injEq] at hc
      subst hc
      exact hs.1 _ (by simp [he, wwMarkOf])
    · obtain ⟨o, ho, hso⟩ := wwMarkOf_tx t id
      have hc' : writeTs t (some (.tx id)) = some c := he ▸ hc
      by_cases hid : id = w.tx_id
      · subst hid
        simp [writeTs, hw] at hc'
      · rcases hs.2 id o (he ▸ ho) hid with h1 | h1
        all_goals (rw [hso] at h1; simp [writeTs, h1] at hc')
  · obtain ⟨o, ho, hso⟩ := wwMarkOf_tx t id
    rw [← hso]
    exact hs.2 id o (hid ▸ ho) hne

theorem nonvacuous_holds : MvccProps.nonvacuous := by
  refine ⟨⟨⟨fun i => if i = 1#u64 then some .Active else none, fun _ => none⟩,
    ⟨1#u64, 5#u64⟩, ⟨some (.ts 3#u64), none⟩, ?_⟩,
    ⟨⟨fun _ => some .Active, fun _ => none⟩, ⟨1#u64, 5#u64⟩,
      ⟨none, some (.tx 2#u64)⟩, ?_⟩⟩
  · refine ⟨⟨⟨.Visible, ?_, rfl⟩, ⟨.Visible, ?_, rfl⟩⟩, ?_, ?_, ⟨3#u64, rfl⟩⟩
    all_goals (simp [markOf, wwMarkOf, conflict, stateOf])
  · simp [conflict, wwMarkOf]

end TursoProtocols.Proofs.Mvcc
