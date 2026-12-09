//! The attribute and the derive compile in each position that they support,
//! and they do not change the code. `src/keep_visibility.rs` tests the errors.

use turso_macros::keep_visibility;

mod items {
    use super::keep_visibility;

    #[keep_visibility("a function")]
    pub fn function() -> u32 {
        // SAFETY: `int` is the field that the code wrote.
        let bits = unsafe { Bits { int: 7 }.int };
        Point { x: 1, y: 2 }.sum() + Point::ORIGIN.x + Pair(3, 4).1 + CONSTANT + STATIC + bits
    }

    // With `keep_visibility` imported, a bare `#[keep_visibility]` above
    // `#[derive(KeepVisibility)]` is ambiguous. The path prevents this.
    #[turso_macros::keep_visibility("a struct")]
    #[derive(Clone, Copy, turso_macros::KeepVisibility)]
    pub(crate) struct Point {
        #[keep_visibility("a field")]
        pub x: u32,
        #[keep_visibility("a field with a different reason")]
        pub(super) y: u32,
    }

    impl Point {
        #[keep_visibility("an associated constant")]
        pub const ORIGIN: Point = Point { x: 0, y: 0 };

        #[keep_visibility("a method")]
        pub fn sum(self) -> u32 {
            self.x + self.y
        }
    }

    // Below the derive, a bare `#[keep_visibility]` on the struct is the helper
    // attribute of the derive, and the derive checks it.
    #[derive(turso_macros::KeepVisibility)]
    #[keep_visibility("a tuple struct")]
    pub struct Pair(
        pub u32,
        #[keep_visibility("a field of a tuple struct")] pub u32,
    );

    #[derive(turso_macros::KeepVisibility)]
    pub union Bits {
        #[keep_visibility("a field of a union")]
        pub int: u32,
    }

    #[keep_visibility("an enum")]
    pub enum Kind {
        A,
    }

    #[keep_visibility("a trait")]
    pub trait Named {
        fn name(&self) -> &'static str;
    }

    impl Named for Kind {
        fn name(&self) -> &'static str {
            "a"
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
    assert_eq!(items::function(), 3 + 4 + 5 + 6 + 7);
    assert_eq!(items::Point { x: 1, y: 1 }.y, 1);
    assert_eq!(items::Pair(7, 8).0, 7);
    let number: items::Number = 9;
    assert_eq!(number, 9);
    use items::Named;
    assert_eq!(items::Kind::A.name(), "a");
}
