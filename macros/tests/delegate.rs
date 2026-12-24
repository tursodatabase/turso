//! Tests of `#[delegatable]` and `#[delegate]`.

mod shapes {
    // The trait uses these private imports. An impl in an other module must
    // not need them.
    use std::collections::BTreeMap;
    use std::time::Duration;

    pub(crate) struct Label(pub(crate) String);

    #[turso_macros::delegatable(module = crate::shapes)]
    pub trait Shape {
        fn name(&self) -> &str;
        fn area(&self) -> u32;
        fn grow(&mut self, by: u32);
        fn labels(&self, prefix: &str) -> BTreeMap<String, Duration>;
        /// Calls `area` on the value that runs it.
        fn double_area(&self) -> u32 {
            2 * self.area()
        }
        fn first<'a>(&'a self, labels: &'a [Label]) -> Option<&'a Label> {
            labels.first()
        }
        fn longest<'a>(&self, labels: &'a [Label], other: &mut Vec<&str>) -> Option<&'a Label> {
            other.clear();
            labels.iter().max_by_key(|label| label.0.len())
        }
        fn apply(&self, f: &dyn Fn(&str) -> usize) -> usize {
            f(self.name())
        }
        fn rename(&self, f: Box<dyn Fn(&str) -> &str + '_>) -> usize {
            f("name").len()
        }
        fn relative(&self, label: self::Label) -> super::Unit;
        /// # Safety
        ///
        /// `value` points to a `u32`.
        unsafe fn read(&self, value: *const u32) -> u32 {
            unsafe { *value }
        }
        fn boxed(self: Box<Self>) -> u32;
        fn new_shape() -> Self
        where
            Self: Sized;
    }

    /// Not dyn compatible.
    #[turso_macros::delegatable(module = crate::shapes)]
    pub trait Sum {
        fn sum<T: Copy + Into<u64>, const N: usize>(&self, values: &[T; N]) -> u64 {
            values.iter().map(|&value| value.into()).sum()
        }
        // Bounds in two places, to test that the forwarding method has both.
        #[allow(clippy::multiple_bound_locations)]
        fn bounded<F: Fn(&str) -> usize>(&self, f: F) -> usize
        where
            F: Clone,
        {
            f("abc")
        }
        fn into_count(self) -> u32;
        /// Only the return value depends on `N`.
        fn size<const N: usize>(&self) -> usize {
            N
        }
    }
}

struct Unit;

mod decorators {
    // Only the traits, not the types in their signatures.
    use crate::shapes::{Shape, Sum};

    pub(crate) struct Square(pub(crate) u32);

    impl Shape for Square {
        fn name(&self) -> &str {
            "square"
        }
        fn area(&self) -> u32 {
            self.0 * self.0
        }
        fn grow(&mut self, by: u32) {
            self.0 += by;
        }
        fn labels(&self, prefix: &str) -> std::collections::BTreeMap<String, std::time::Duration> {
            [(format!("{prefix}side"), std::time::Duration::from_secs(1))].into()
        }
        fn relative(&self, _label: crate::shapes::Label) -> crate::Unit {
            crate::Unit
        }
        fn boxed(self: Box<Self>) -> u32 {
            1
        }
        fn new_shape() -> Self {
            Square(1)
        }
    }

    impl Sum for Square {
        fn into_count(self) -> u32 {
            self.0
        }
    }

    /// Forwards to a value.
    pub(crate) struct Named<S> {
        pub(crate) name: &'static str,
        pub(crate) inner: S,
    }

    #[turso_macros::delegate(to = self.inner)]
    impl<S: Shape> Shape for Named<S> {
        fn name(&self) -> &str {
            self.name
        }
        fn area(&self) -> u32 {
            100
        }
        fn boxed(self: Box<Self>) -> u32 {
            2
        }
        fn new_shape() -> Self {
            unreachable!("not used")
        }
    }

    #[turso_macros::delegate(to = self.inner)]
    impl<S: Sum> Sum for Named<S> {}

    /// Forwards to a trait object behind a pointer.
    pub(crate) struct Boxed(pub(crate) Box<dyn Shape>);

    #[turso_macros::delegate(to = *self.0)]
    impl Shape for Boxed {
        fn boxed(self: Box<Self>) -> u32 {
            3
        }
        fn new_shape() -> Self {
            unreachable!("not used")
        }
    }

    /// Forwards to a value behind a lock.
    pub(crate) struct Locked(pub(crate) std::sync::Mutex<Square>);

    #[turso_macros::delegate(to = *self.0.lock().unwrap())]
    impl Shape for Locked {
        fn name(&self) -> &str {
            "locked"
        }
        fn first<'a>(
            &'a self,
            labels: &'a [crate::shapes::Label],
        ) -> Option<&'a crate::shapes::Label> {
            labels.last()
        }
        fn longest<'a>(
            &self,
            labels: &'a [crate::shapes::Label],
            _other: &mut Vec<&str>,
        ) -> Option<&'a crate::shapes::Label> {
            labels.first()
        }
        fn boxed(self: Box<Self>) -> u32 {
            4
        }
        fn new_shape() -> Self {
            unreachable!("not used")
        }
    }
}

use decorators::{Boxed, Locked, Named, Square};
use shapes::{Label, Shape, Sum};

#[test]
fn forwards_the_methods_that_the_impl_does_not_write() {
    let mut named = Named {
        name: "named",
        inner: Square(2),
    };
    named.grow(1);
    assert_eq!(named.inner.0, 3);
    assert_eq!(named.name(), "named");
    assert_eq!(named.area(), 100);
    assert_eq!(named.labels("a.").len(), 1);
    let labels = [Label("x".into()), Label("long".into())];
    assert_eq!(named.first(&labels).map(|l| l.0.as_str()), Some("x"));
    assert_eq!(
        named.longest(&labels, &mut vec!["y"]).map(|l| l.0.as_str()),
        Some("long")
    );
    // The inner value runs `apply`, so `apply` gives the name of the inner
    // value to the closure.
    assert_eq!(named.apply(&|name: &str| name.len()), "square".len());
    assert_eq!(named.rename(Box::new(|name: &str| name)), 4);
    assert!(matches!(named.relative(Label("r".into())), crate::Unit));
    assert_eq!(unsafe { named.read(&7) }, 7);
    assert_eq!(Box::new(named).boxed(), 2);
}

#[test]
fn the_inner_value_runs_a_forwarded_default_method() {
    let named = Named {
        name: "named",
        inner: Square(3),
    };
    // `double_area` is forwarded, so it calls the `area` of the inner value,
    // not the `area` of the decorator.
    assert_eq!(named.double_area(), 18);
    assert_eq!(Square::new_shape().area(), 1);
}

#[test]
fn forwards_generic_methods_and_methods_that_take_self() {
    let named = Named {
        name: "named",
        inner: Square(5),
    };
    assert_eq!(named.sum(&[1u8, 2, 3]), 6);
    assert_eq!(named.bounded(|text: &str| text.len()), 3);
    assert_eq!(named.size::<4>(), 4);
    assert_eq!(named.into_count(), 5);
}

#[test]
fn forwards_to_a_trait_object_and_through_a_lock() {
    let boxed = Boxed(Box::new(Square(4)));
    assert_eq!(boxed.name(), "square");
    assert_eq!(boxed.double_area(), 32);
    let locked = Locked(std::sync::Mutex::new(Square(1)));
    let mut locked = Boxed(Box::new(locked));
    locked.grow(2);
    assert_eq!(locked.area(), 9);
    assert_eq!(locked.name(), "locked");
    let labels = [Label("x".into()), Label("long".into())];
    assert_eq!(locked.first(&labels).map(|l| l.0.as_str()), Some("long"));
}
