import TursoProtocols.Trusted.Dsl

/-! # Test of `property`

Each `example` fails the build if `property` does not give the claim that its
docstring in `Dsl.lean` states. The test is in its own file because a file
cannot use the `rust` attribute that it declares. -/

namespace TursoProtocols.Dsl.Test

opaque A : Nat → Prop
opaque B : Nat → Prop
opaque C : Nat → Prop
opaque D : Nat → Prop

property TwoEach (x : Nat)
  requires
    A x
    B x
  ensures
    C x
    D x
example : TwoEach = ∀ (x : Nat), A x → B x → C x ∧ D x := rfl

property NoRequires (x y : Nat)
  ensures
    C x
    D y
example : NoRequires = ∀ (x y : Nat), C x ∧ D y := rfl

/-- The citation option does not change the claim. -/
property WithRust (rust := "core/storage/wal.rs:5035 coordination") (x : Nat)
  requires
    A x
  ensures
    C x
example : WithRust = ∀ (x : Nat), A x → C x := rfl
end TursoProtocols.Dsl.Test
