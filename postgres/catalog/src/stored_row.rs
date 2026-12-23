//! A catalog row that a statement stores: written as its values, and read
//! back from them.

use crate::builtin_catalog::RowSink;
use crate::text_out::float4_as_f64;
use crate::Oid;

/// The struct of a catalog in the form that owns its texts, which is the
/// form of a row that a statement stores: `PgClass<String>`. The struct of a
/// catalog without a text column has one form, such as `PgDepend`.
///
/// A list field (a vector or an array) holds the static elements of a
/// built-in row, so a row cannot hold a new list.
pub trait StoredRow: Sized {
    /// The row with its texts borrowed, such as `PgClass<&str>`.
    type Ref<'a>
    where
        Self: 'a;

    /// Writes the values of the row in column order, in the form of the
    /// built-in rows.
    fn write_values(&self, out: &mut dyn RowSink);

    /// The row whose values in column order are `values`, in the form that
    /// [`write_values`](Self::write_values) writes. None when a value does
    /// not fit its column. A list does not fit: a row with a list that is
    /// not NULL gives None.
    fn from_values(values: &[StoredValue<'_>]) -> Option<Self>;

    /// The row with its texts borrowed.
    fn as_ref(&self) -> Self::Ref<'_>;
}

/// A value of a stored catalog row, in the form that a [`RowSink`](crate::RowSink)
/// gets it: the form of the built-in rows.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum StoredValue<'a> {
    Null,
    Integer(i64),
    Real(f64),
    Text(&'a str),
}

/// A field of a catalog row, read from the value that the field writes. None when
/// the value does not fit the field.
pub(crate) trait FromStored: Sized {
    fn from_stored(value: StoredValue<'_>) -> Option<Self>;
}

impl<T: FromStored> FromStored for Option<T> {
    fn from_stored(value: StoredValue<'_>) -> Option<Self> {
        match value {
            StoredValue::Null => Some(None),
            value => T::from_stored(value).map(Some),
        }
    }
}

fn integer<T: TryFrom<i64>>(value: StoredValue<'_>) -> Option<T> {
    match value {
        StoredValue::Integer(integer) => T::try_from(integer).ok(),
        _ => None,
    }
}

/// An oid or an xid.
impl FromStored for Oid {
    fn from_stored(value: StoredValue<'_>) -> Option<Self> {
        integer(value)
    }
}

impl FromStored for i16 {
    fn from_stored(value: StoredValue<'_>) -> Option<Self> {
        integer(value)
    }
}

impl FromStored for i32 {
    fn from_stored(value: StoredValue<'_>) -> Option<Self> {
        integer(value)
    }
}

impl FromStored for i64 {
    fn from_stored(value: StoredValue<'_>) -> Option<Self> {
        integer(value)
    }
}

/// A `float4`, from the real that the field writes.
impl FromStored for f32 {
    fn from_stored(value: StoredValue<'_>) -> Option<Self> {
        let StoredValue::Real(real) = value else {
            return None;
        };
        let float = real as f32;
        (float4_as_f64(float) == real).then_some(float)
    }
}

impl FromStored for bool {
    fn from_stored(value: StoredValue<'_>) -> Option<Self> {
        match value {
            StoredValue::Integer(0) => Some(false),
            StoredValue::Integer(1) => Some(true),
            _ => None,
        }
    }
}

/// A `"char"`: one ASCII character, and an empty text for the zero byte.
impl FromStored for char {
    fn from_stored(value: StoredValue<'_>) -> Option<Self> {
        let StoredValue::Text(text) = value else {
            return None;
        };
        match text.as_bytes() {
            [] => Some('\0'),
            [byte] if byte.is_ascii() => Some(char::from(*byte)),
            _ => None,
        }
    }
}

impl FromStored for String {
    fn from_stored(value: StoredValue<'_>) -> Option<Self> {
        match value {
            StoredValue::Text(text) => Some(text.to_string()),
            _ => None,
        }
    }
}

/// A list, such as an `oidvector` or an `aclitem[]`. The field holds the static
/// elements of a built-in row, so no stored list fits it.
impl<T> FromStored for &'static [T] {
    fn from_stored(_value: StoredValue<'_>) -> Option<Self> {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_float4_is_read_from_the_real_that_it_writes() {
        for float in [0.0f32, -1.0, 0.01, 1e10, 0.1] {
            let real = float4_as_f64(float);
            assert_eq!(f32::from_stored(StoredValue::Real(real)), Some(float));
        }
        // 0.1 + 0.2 as an f64 is not the text of an f32.
        assert_eq!(f32::from_stored(StoredValue::Real(0.1 + 0.2)), None);
        assert_eq!(f32::from_stored(StoredValue::Integer(1)), None);
    }

    #[test]
    fn a_list_field_reads_no_stored_value() {
        assert_eq!(
            <&'static [Oid]>::from_stored(StoredValue::Text("23 25")),
            None
        );
        assert_eq!(
            <Option<&'static [&'static str]>>::from_stored(StoredValue::Null),
            Some(None)
        );
        assert_eq!(
            i64::from_stored(StoredValue::Integer(i64::MIN)),
            Some(i64::MIN)
        );
    }
}
