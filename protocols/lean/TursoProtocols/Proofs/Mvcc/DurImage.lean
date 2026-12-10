import TursoProtocols.Trusted.MvccDurModel

/-! # The newest writer of a key in a list of records -/

open Aeneas Aeneas.Std Result
open turso_protocols TursoProtocols.MvccDur

namespace TursoProtocols.Proofs.MvccDur

/-- A record of `rs` with the commit timestamp `e` writes `v` to `k`, and no
record of `rs` that writes `k` is newer. -/
def Top (W : U64 → Nat → Option Nat) (rs : List Rec) (k : Nat) (e : U64) (v : Nat) : Prop :=
  ∃ r ∈ rs, r.2 = e ∧ W r.1 k = some v ∧ ∀ r' ∈ rs, (W r'.1 k).isSome → r'.2.val ≤ e.val

theorem foldl_merge_spec (W : U64 → Nat → Option Nat) (k : Nat) :
    ∀ (rs pre : List Rec) (acc : Nat → Option (U64 × Nat)),
    (acc k = none ↔ ∀ r ∈ pre, W r.1 k = none) →
    (∀ e v, acc k = some (e, v) → Top W pre k e v) →
    ((rs.foldl (merge W) acc) k = none ↔ ∀ r ∈ pre ++ rs, W r.1 k = none) ∧
    (∀ e v, (rs.foldl (merge W) acc) k = some (e, v) → Top W (pre ++ rs) k e v) := by
  intro rs
  induction rs with
  | nil => intro pre acc h1 h2; simp only [List.foldl_nil, List.append_nil]; exact ⟨h1, h2⟩
  | cons r rs ih =>
    intro pre acc h1 h2
    have := ih (pre ++ [r]) (merge W acc r) ?_ ?_
    · simpa using this
    · simp only [merge, List.mem_append, List.mem_singleton]
      cases hw : W r.1 k with
      | none =>
        simp only
        rw [h1]
        constructor
        · intro h r' hr'; rcases hr' with hr' | rfl
          · exact h r' hr'
          · exact hw
        · intro h r' hr'; exact h r' (Or.inl hr')
      | some v =>
        simp only
        constructor
        · intro h; split at h <;> (try split at h) <;> simp at h
        · intro h; exact absurd (h r (Or.inr rfl)) (by simp [hw])
    · intro e v hm
      simp only [merge] at hm
      cases hw : W r.1 k with
      | none =>
        simp only [hw] at hm
        obtain ⟨r0, hr0, he, hv, hmax⟩ := h2 e v hm
        refine ⟨r0, by simp [hr0], he, hv, ?_⟩
        intro r' hr' hs
        simp only [List.mem_append, List.mem_singleton] at hr'
        rcases hr' with hr' | rfl
        · exact hmax r' hr' hs
        · simp [hw] at hs
      | some v0 =>
        cases hacc : acc k with
        | none =>
          simp only [hw, hacc, Option.some.injEq, Prod.mk.injEq] at hm
          obtain ⟨rfl, rfl⟩ := hm
          refine ⟨r, by simp, rfl, hw, ?_⟩
          intro r' hr' hs
          simp only [List.mem_append, List.mem_singleton] at hr'
          rcases hr' with hr' | rfl
          · have := (h1.1 hacc) r' hr'; simp [this] at hs
          · exact le_refl _
        | some p =>
          obtain ⟨e', v'⟩ := p
          obtain ⟨r0, hr0, he0, hv0, hmax⟩ := h2 e' v' hacc
          simp only [hw, hacc] at hm
          split_ifs at hm with hle
          · simp only [Option.some.injEq, Prod.mk.injEq] at hm
            obtain ⟨rfl, rfl⟩ := hm
            refine ⟨r0, by simp [hr0], he0, hv0, ?_⟩
            intro r' hr' hs
            simp only [List.mem_append, List.mem_singleton] at hr'
            rcases hr' with hr' | rfl
            · exact hmax r' hr' hs
            · exact he0 ▸ hle
          · simp only [Option.some.injEq, Prod.mk.injEq] at hm
            obtain ⟨rfl, rfl⟩ := hm
            refine ⟨r, by simp, rfl, hw, ?_⟩
            intro r' hr' hs
            simp only [List.mem_append, List.mem_singleton] at hr'
            rcases hr' with hr' | rfl
            · have := hmax r' hr' hs; omega
            · exact le_refl _

theorem image_none (W : U64 → Nat → Option Nat) (rs : List Rec) (k : Nat) :
    image W rs k = none ↔ ∀ r ∈ rs, W r.1 k = none := by
  have := (foldl_merge_spec W k rs [] (fun _ => none) (by simp) (by simp)).1
  simpa [image] using this

theorem image_some (W : U64 → Nat → Option Nat) (rs : List Rec) (k : Nat) (e : U64) (v : Nat)
    (h : image W rs k = some (e, v)) : Top W rs k e v := by
  have := (foldl_merge_spec W k rs [] (fun _ => none) (by simp) (by simp)).2 e v
  simpa [image] using this h

theorem top_unique {W : U64 → Nat → Option Nat} {rs : List Rec} {k : Nat} {e e' : U64} {v v' : Nat}
    (huniq : ∀ r1 ∈ rs, ∀ r2 ∈ rs, r1.2 = r2.2 → r1 = r2)
    (h : Top W rs k e v) (h' : Top W rs k e' v') : v = v' := by
  obtain ⟨r, hr, rfl, hv, hmax⟩ := h
  obtain ⟨r', hr', rfl, hv', hmax'⟩ := h'
  have h1 := hmax r' hr' (by simp [hv'])
  have h2 := hmax' r hr (by simp [hv])
  have : r.2 = r'.2 := UScalar.val_eq_imp _ _ (by omega)
  have := huniq r hr r' hr' this
  subst this
  rw [hv] at hv'
  exact Option.some.inj hv'

/-- The value of `image` at `k` is the value of each `Top` record. -/
theorem image_of_top {W : U64 → Nat → Option Nat} {rs : List Rec} {k : Nat} {e : U64} {v : Nat}
    (huniq : ∀ r1 ∈ rs, ∀ r2 ∈ rs, r1.2 = r2.2 → r1 = r2)
    (h : Top W rs k e v) : (image W rs k).map Prod.snd = some v := by
  cases hi : image W rs k with
  | none =>
    obtain ⟨r, hr, -, hv, -⟩ := h
    have := (image_none W rs k).1 hi r hr
    simp [this] at hv
  | some p =>
    obtain ⟨e', v'⟩ := p
    have := top_unique huniq h (image_some W rs k e' v' hi)
    simp [this]

end TursoProtocols.Proofs.MvccDur
