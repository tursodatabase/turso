//! The attribute and the derive compile in each position that they support,
//! and they do not change the code. `src/keep_visibility.rs` tests the errors.
//!
//! Only `items::function` uses the other items, so each attribute has an
//! effect. `scripts/lint/visibility.sh` reports an attribute without effect.

use turso_macros::keep_visibility;

mod items {
    use super::keep_visibility;

    #[keep_visibility("a function")]
    pub fn function() -> u32 {
        // SAFETY: `int` is the field that the code wrote.
        let bits = unsafe { Bits { int: 7 }.int };
        let number: Number = 8;
        let pair = Pair(3, 4);
        let point = Point { x: 1, y: 2 }.sum() + Point::ORIGIN.x;
        point + pair.0 + pair.1 + CONSTANT + STATIC + bits + number + Kind::A.number()
    }

    // With `keep_visibility` imported, a bare `#[keep_visibility]` above
    // `#[derive(KeepVisibility)]` is ambiguous. The path prevents this.
    #[turso_macros::keep_visibility("a struct")]
    #[derive(Clone, Copy, turso_macros::KeepVisibility)]
    pub struct Point {
        #[keep_visibility("a field")]
        pub(crate) x: u32,
        #[keep_visibility("a field with a different reason")]
        pub(super) y: u32,
    }

    impl Point {
        #[keep_visibility("an associated constant")]
        pub(crate) const ORIGIN: Point = Point { x: 0, y: 0 };

        #[keep_visibility("a method")]
        pub(crate) fn sum(self) -> u32 {
            self.x + self.y
        }
    }

    // Below the derive, a bare `#[keep_visibility]` on the struct is the helper
    // attribute of the derive, and the derive checks it.
    #[derive(turso_macros::KeepVisibility)]
    #[keep_visibility("a tuple struct")]
    pub struct Pair(
        u32,
        #[keep_visibility("a field of a tuple struct")] pub(crate) u32,
    );

    #[derive(turso_macros::KeepVisibility)]
    pub(crate) union Bits {
        #[keep_visibility("a field of a union")]
        pub(crate) int: u32,
    }

    #[keep_visibility("an enum")]
    pub enum Kind {
        A,
    }

    #[keep_visibility("a trait")]
    pub trait Named {
        fn number(&self) -> u32;
    }

    impl Named for Kind {
        fn number(&self) -> u32 {
            9
        }
    }

    #[keep_visibility("a type alias")]
    pub type Number = u32;

    #[keep_visibility("a constant")]
    pub const CONSTANT: Number = 5;

    #[keep_visibility("a static")]
    pub static STATIC: u32 = 6;
}

#[test]
fn the_items_are_unchanged() {
    assert_eq!(items::function(), 3 + 3 + 4 + 5 + 6 + 7 + 8 + 9);
}
