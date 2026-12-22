//! A catalog row that a statement stored, read back from its values.

use crate::Oid;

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

/// An array of texts, such as an `aclitem[]`. The field holds the built-in rows'
/// static texts, so only NULL fits it.
impl FromStored for &'static [&'static str] {
    fn from_stored(_value: StoredValue<'_>) -> Option<Self> {
        None
    }
}
