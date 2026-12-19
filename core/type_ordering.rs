//! Orders of built-in types that SQLite's comparison of the stored value cannot
//! express: numeric, which is stored as a blob, and arrays. Every other type
//! sorts and compares by its stored value.
//!
//! B-trees, sorters and hash tables use these orders, so each one is total and
//! never fails: every value has a place, including NULL and values that are
//! not of the type (an ANY column, a corrupt blob). Values that compare equal
//! also hash alike, so hash joins and DISTINCT agree with `=`.

use std::cmp::Ordering;
use std::hash::{Hash, Hasher};

use crate::numeric::decimal::{
    numeric_check_stored, numeric_compare, numeric_compare_operands, numeric_hash,
};
use crate::numeric::Numeric;
use crate::types::array_text::{parse_text_array_of_texts_value, parse_text_array_value};
use crate::types::AsValueRef;
use crate::vdbe::array_value::ArrayValue;
use crate::{Value, ValueRef};

/// One order of a type. Two handles are equal when they refer to the same
/// definition, or to the same enum type.
#[derive(Clone)]
pub struct TypeOrdering(Kind);

mod ranked;

pub use ranked::{EnumRanks, RankSource};

#[derive(Clone)]
enum Kind {
    Defined(&'static OrderingDef),
    Ranked(ranked::Ranked),
}

/// How a type compares and hashes its values.
///
/// `compare` orders every pair of values, including NULL and values that are
/// not of the type, and never fails. Values that compare equal hash alike.
pub struct OrderingDef {
    pub name: &'static str,
    pub compare: fn(ValueRef, ValueRef) -> Ordering,
    /// Orders comparison operands. Without it, `compare` does.
    pub compare_operands: Option<OperandComparison>,
    /// Whether the order reads a text operand itself.
    pub reads_text_operands: bool,
    pub hash: fn(ValueRef, &mut dyn Hasher),
}

type OperandComparison = fn(ValueRef, ValueRef) -> crate::Result<Ordering>;

static NUMERIC_DEF: OrderingDef = OrderingDef {
    name: "numeric",
    compare: numeric_compare,
    compare_operands: Some(numeric_compare_operands),
    reads_text_operands: true,
    hash: numeric_hash_dyn,
};

static ARRAY_DEF: OrderingDef = OrderingDef {
    name: "array",
    compare: |left, right| {
        ArraySortKey::of(left, parse_text_array_value, false).cmp(&ArraySortKey::of(
            right,
            parse_text_array_value,
            false,
        ))
    },
    compare_operands: None,
    reads_text_operands: true,
    hash: |value, mut state| {
        ArraySortKey::of(value, parse_text_array_value, false).hash(&mut state)
    },
};

static TEXT_ARRAY_DEF: OrderingDef = OrderingDef {
    name: "text_array",
    compare: |left, right| {
        ArraySortKey::of(left, parse_text_array_of_texts_value, false).cmp(&ArraySortKey::of(
            right,
            parse_text_array_of_texts_value,
            false,
        ))
    },
    compare_operands: None,
    reads_text_operands: true,
    hash: |value, mut state| {
        ArraySortKey::of(value, parse_text_array_of_texts_value, false).hash(&mut state)
    },
};

static STORED_ARRAY_DEF: OrderingDef = OrderingDef {
    name: "stored_array",
    compare: |left, right| {
        ArraySortKey::of(left, no_array, false).cmp(&ArraySortKey::of(right, no_array, false))
    },
    compare_operands: None,
    reads_text_operands: false,
    hash: |value, mut state| ArraySortKey::of(value, no_array, false).hash(&mut state),
};

static STORED_VECTOR_DEF: OrderingDef = OrderingDef {
    name: "stored_vector",
    compare: |left, right| {
        ArraySortKey::of(left, no_array, true).cmp(&ArraySortKey::of(right, no_array, true))
    },
    compare_operands: None,
    reads_text_operands: false,
    hash: |value, mut state| ArraySortKey::of(value, no_array, true).hash(&mut state),
};

impl TypeOrdering {
    /// The numbers of a numeric. A text operand may be `NaN` or an infinity.
    pub const fn numeric() -> Self {
        Self(Kind::Defined(&NUMERIC_DEF))
    }
    /// Arrays whose elements are not texts, such as `integer[]`. An array in
    /// text form is read with numbers for its elements.
    pub(crate) const fn array() -> Self {
        Self(Kind::Defined(&ARRAY_DEF))
    }
    /// Arrays whose elements are texts, such as `text[]`. An array in text
    /// form is read with texts for its elements, so `{1}` and `{1.0}` differ.
    pub(crate) const fn text_array() -> Self {
        Self(Kind::Defined(&TEXT_ARRAY_DEF))
    }
    /// Arrays whose type reads text itself, such as `int2vector`.
    pub const fn stored_array() -> Self {
        Self(Kind::Defined(&STORED_ARRAY_DEF))
    }
    /// Like [Self::stored_array], but a shorter array is less than a longer one,
    /// as for `oidvector`.
    pub const fn stored_vector() -> Self {
        Self(Kind::Defined(&STORED_VECTOR_DEF))
    }

    pub const fn new(def: &'static OrderingDef) -> Self {
        Self(Kind::Defined(def))
    }

    /// Whether a comparison under this order takes its operands as they are,
    /// without converting them to the affinity of the column. The labels of
    /// an enum type are texts that can look like numbers.
    pub(crate) const fn compares_operands_unconverted(&self) -> bool {
        matches!(self.0, Kind::Ranked(_))
    }

    /// The name EXPLAIN shows for the order.
    pub const fn name(&self) -> &'static str {
        match &self.0 {
            Kind::Defined(def) => def.name,
            Kind::Ranked(_) => "ranked",
        }
    }

    /// Whether the order reads a text operand itself.
    pub(crate) const fn reads_text_operands(&self) -> bool {
        match &self.0 {
            Kind::Defined(def) => def.reads_text_operands,
            Kind::Ranked(_) => false,
        }
    }

    pub(crate) fn compare(&self, left: ValueRef, right: ValueRef) -> Ordering {
        match &self.0 {
            Kind::Defined(def) => (def.compare)(left, right),
            Kind::Ranked(ranked) => ranked.compare(left, right),
        }
    }

    /// Orders the two sides of a comparison operator, such as `n = 'abc'`.
    /// Unlike [Self::compare], it fails when a numeric is compared with a
    /// value that is not a number, as in PostgreSQL. The other orders never
    /// fail.
    pub(crate) fn compare_operands(
        &self,
        left: ValueRef,
        right: ValueRef,
    ) -> crate::Result<Ordering> {
        match &self.0 {
            Kind::Defined(OrderingDef {
                compare_operands: Some(compare),
                ..
            }) => compare(left, right),
            _ => Ok(self.compare(left, right)),
        }
    }

    pub fn hash<H: Hasher>(&self, value: ValueRef, mut state: &mut H) {
        match &self.0 {
            Kind::Defined(def) => (def.hash)(value, &mut state),
            Kind::Ranked(ranked) => ranked.hash(value, &mut state),
        }
    }

    fn address(&self) -> *const () {
        match &self.0 {
            Kind::Defined(def) => std::ptr::from_ref(*def).cast(),
            Kind::Ranked(ranked) => ranked.address(),
        }
    }

    /// Fails for a stored value that the type cannot read and so cannot order.
    pub(crate) fn check_stored(&self, value: ValueRef) -> crate::Result<()> {
        if *self == Self::numeric() {
            numeric_check_stored(value)
        } else {
            Ok(())
        }
    }
}

impl PartialEq for TypeOrdering {
    fn eq(&self, other: &Self) -> bool {
        self.address() == other.address()
    }
}

impl Eq for TypeOrdering {}

impl Hash for TypeOrdering {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.address().hash(state)
    }
}

impl PartialOrd for TypeOrdering {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for TypeOrdering {
    fn cmp(&self, other: &Self) -> Ordering {
        self.name()
            .cmp(other.name())
            .then_with(|| self.address().cmp(&other.address()))
    }
}

impl std::fmt::Debug for TypeOrdering {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.name())
    }
}

fn numeric_hash_dyn(value: ValueRef, mut state: &mut dyn Hasher) {
    numeric_hash(value, &mut state)
}

fn no_array(_: &str) -> Option<ArrayValue> {
    None
}

/// NULL first; then arrays, element by element, then shorter first, then by
/// lower bound; then any other value in SQLite's order.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum ArraySortKey<'a> {
    Null,
    Elements(ArrayElements),
    Other(ValueRef<'a>),
}

impl<'a> ArraySortKey<'a> {
    /// `parse_text` reads an array in text form, and `length_first` compares
    /// the lengths of two arrays before their elements.
    fn of(
        value: ValueRef<'a>,
        parse_text: fn(&str) -> Option<ArrayValue>,
        length_first: bool,
    ) -> Self {
        let array = match value {
            ValueRef::Null => return Self::Null,
            ValueRef::Blob(blob) => ArrayValue::decode(blob).ok(),
            ValueRef::Text(text) => parse_text(text.as_str()),
            ValueRef::Numeric(_) => None,
        };
        match array {
            Some(array) => match (array.leaves(), array.shape()) {
                (Ok(leaves), Ok(shape)) => {
                    Self::Elements(ArrayElements(array, leaves, shape, length_first))
                }
                _ => Self::Other(value),
            },
            None => Self::Other(value),
        }
    }
}

impl Hash for ArraySortKey<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            Self::Null => 0u8.hash(state),
            Self::Elements(array) => {
                1u8.hash(state);
                array.1.len().hash(state);
                array.2.hash(state);
                for element in &array.1 {
                    hash_sqlite_value(element.as_value_ref(), state);
                }
            }
            Self::Other(value) => {
                2u8.hash(state);
                hash_sqlite_value(*value, state);
            }
        }
    }
}

/// Arrays compared as PostgreSQL's `array_cmp` does: element by element, then
/// by length, then by the number of dimensions, then by lower bound. A NULL element is greater than any other
/// element and equal to another NULL. Other elements compare in SQLite's
/// order.
struct ArrayElements(ArrayValue, Vec<Value>, Vec<(i32, usize)>, bool);

impl PartialEq for ArrayElements {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for ArrayElements {}

impl PartialOrd for ArrayElements {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ArrayElements {
    fn cmp(&self, other: &Self) -> Ordering {
        let by_length = if self.3 {
            self.1.len().cmp(&other.1.len())
        } else {
            Ordering::Equal
        };
        by_length
            .then_with(|| {
                self.1
                    .iter()
                    .map(null_last_key)
                    .cmp(other.1.iter().map(null_last_key))
            })
            .then(self.0.dimensions.cmp(&other.0.dimensions))
            .then_with(|| {
                let lengths =
                    |key: &Self| key.2.iter().map(|(_, length)| *length).collect::<Vec<_>>();
                let bounds = |key: &Self| key.2.iter().map(|(lower, _)| *lower).collect::<Vec<_>>();
                lengths(self)
                    .cmp(&lengths(other))
                    .then_with(|| bounds(self).cmp(&bounds(other)))
            })
    }
}

/// Sort key of an array element that orders NULL after every other value.
fn null_last_key(value: &Value) -> (bool, ValueRef<'_>) {
    (matches!(value, Value::Null), value.as_value_ref())
}

/// Hashes a value so that values SQLite's comparison finds equal hash alike.
/// An integer and a real can be equal (1 and 1.0), so every number hashes as
/// the real nearest to it; numbers that are equal have the same nearest real.
fn hash_sqlite_value<H: Hasher>(value: ValueRef, state: &mut H) {
    match value {
        ValueRef::Null => 0u8.hash(state),
        ValueRef::Numeric(number) => {
            1u8.hash(state);
            let real = match number {
                Numeric::Integer(i) => i as f64,
                Numeric::Float(f) => f64::from(f),
            };
            crate::Double::new(real).canonical_bits().hash(state);
        }
        ValueRef::Text(text) => {
            2u8.hash(state);
            text.as_str().hash(state);
        }
        ValueRef::Blob(blob) => {
            3u8.hash(state);
            blob.hash(state);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Checks that `ordering` sorts `groups` in the order given, that values in
    /// one group are equal, and that equal values hash alike.
    fn assert_order(ordering: &TypeOrdering, groups: &[&[Value]]) {
        for (i, left_group) in groups.iter().enumerate() {
            for (j, right_group) in groups.iter().enumerate() {
                for l in left_group.iter() {
                    for r in right_group.iter() {
                        assert_eq!(
                            ordering.compare(l.as_value_ref(), r.as_value_ref()),
                            i.cmp(&j),
                            "{ordering:?}: {l:?} vs {r:?}"
                        );
                        if i == j {
                            assert_eq!(
                                hash_of(ordering, l),
                                hash_of(ordering, r),
                                "{l:?} vs {r:?}"
                            );
                        }
                    }
                }
            }
        }
    }

    fn hash_of(ordering: &TypeOrdering, value: &Value) -> u64 {
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        ordering.hash(value.as_value_ref(), &mut hasher);
        hasher.finish()
    }

    fn int(i: i64) -> Value {
        Value::Numeric(Numeric::Integer(i))
    }

    #[test]
    fn array_order_compares_elements_then_length() {
        assert_order(
            &TypeOrdering::array(),
            &[
                &[Value::Null],
                &[Value::from_text("{}")],
                &[Value::from_text("{1}"), Value::from_text("{1.0}")],
                &[Value::from_text("{1, 2}")],
                &[Value::from_text("{1, NULL}")],
                &[Value::from_text("{1, NULL, 1}")],
                &[Value::from_text("{2}")],
                &[Value::from_text("{a}")],
                &[Value::from_text("{NULL}")],
                &[int(5)],
                &[Value::from_text("not an array")],
                &[Value::from_blob(crate::alloc::vec![0xff, 0xff])],
            ],
        );
    }

    fn array_with_bound(lower_bound: i32, elements: &[i64]) -> Value {
        ArrayValue {
            dimensions: 1,
            lower_bound,
            elements: elements.iter().map(|element| int(*element)).collect(),
        }
        .encode()
        .unwrap()
    }

    #[test]
    fn array_order_compares_the_lower_bound_after_the_elements() {
        assert_order(
            &TypeOrdering::array(),
            &[
                &[array_with_bound(0, &[1, 2])],
                &[array_with_bound(1, &[1, 2]), Value::from_text("{1, 2}")],
                &[array_with_bound(5, &[1, 2])],
                &[array_with_bound(0, &[1, 2, 3])],
            ],
        );
    }

    #[test]
    fn stored_array_order_does_not_read_text() {
        assert_order(
            &TypeOrdering::stored_array(),
            &[
                &[Value::Null],
                &[array_with_bound(0, &[-1])],
                &[array_with_bound(0, &[1, 2])],
                &[array_with_bound(0, &[3])],
                &[array_with_bound(0, &[300])],
                &[Value::from_text("1 2")],
            ],
        );
        assert!(!TypeOrdering::stored_array().reads_text_operands());
    }

    #[test]
    fn stored_vector_order_compares_the_length_first() {
        assert_order(
            &TypeOrdering::stored_vector(),
            &[
                &[Value::Null],
                &[array_with_bound(0, &[300])],
                &[array_with_bound(0, &[1, 2])],
                &[array_with_bound(0, &[1, 3])],
                &[array_with_bound(0, &[1, 1, 1])],
                &[Value::from_text("1 2")],
            ],
        );
        assert!(!TypeOrdering::stored_vector().reads_text_operands());
    }

    #[test]
    fn numeric_order_is_the_numeric_types_order() {
        assert_order(
            &TypeOrdering::numeric(),
            &[
                &[Value::Null],
                &[int(-1)],
                &[
                    Value::from_text("1.5"),
                    Value::from_text("1.50"),
                    Value::from_f64(1.5),
                ],
                &[Value::from_text("abc")],
            ],
        );
    }

    static BY_SIZE: OrderingDef = OrderingDef {
        name: "by_size",
        compare: |left, right| size_of(left).cmp(&size_of(right)),
        compare_operands: None,
        reads_text_operands: true,
        hash: |value, mut state| size_of(value).hash(&mut state),
    };

    fn size_of(value: ValueRef) -> usize {
        match value {
            ValueRef::Text(text) => text.as_str().len(),
            ValueRef::Blob(blob) => blob.len(),
            _ => 0,
        }
    }

    #[test]
    fn an_order_is_two_words() {
        assert!(std::mem::size_of::<TypeOrdering>() <= 16);
    }

    #[test]
    fn an_order_made_from_a_definition_compares_and_hashes_with_it() {
        let ordering = TypeOrdering::new(&BY_SIZE);
        assert_eq!(ordering.name(), "by_size");
        assert_ne!(ordering, TypeOrdering::numeric());
        assert_eq!(ordering, TypeOrdering::new(&BY_SIZE));
        assert_order(
            &ordering,
            &[
                &[Value::Null, int(7)],
                &[Value::from_text("a"), Value::from_text("b")],
                &[Value::from_text("zz")],
            ],
        );
    }

    #[test]
    fn two_orders_are_the_same_only_when_they_share_a_definition() {
        static FIRST: OrderingDef = OrderingDef {
            name: "same_name",
            compare: |_, _| Ordering::Equal,
            compare_operands: None,
            reads_text_operands: true,
            hash: |_, _| {},
        };
        static SECOND: OrderingDef = OrderingDef {
            name: "same_name",
            compare: |_, _| Ordering::Equal,
            compare_operands: None,
            reads_text_operands: true,
            hash: |_, _| {},
        };
        assert_eq!(TypeOrdering::new(&FIRST), TypeOrdering::new(&FIRST));
        assert_ne!(TypeOrdering::new(&FIRST), TypeOrdering::new(&SECOND));
    }
}
