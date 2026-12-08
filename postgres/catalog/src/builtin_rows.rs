//! The built-in rows of each catalog: the rows of its table as the values of a
//! [`BuiltinCatalog`](crate::BuiltinCatalog).
//!
//! The generated file has, for each catalog, how a row writes its values
//! ([`CatalogRow`]) and a [`CatalogRows`] over its table. The documentation
//! of `turso_pg_catalog_gen` gives the value of each type.

use crate::builtin_catalog::{BuiltinRows, RowSink};

use crate::text_out::{float4_as_f64, push_array, push_vector, Float4};
use crate::Oid;

/// A row of the table of a catalog.
pub(crate) trait CatalogRow: Sync + 'static {
    /// Writes the values of the row, in the order of the columns of the
    /// `CREATE_SQL` of the catalog, to the end of `out`.
    fn write_values(&self, out: &mut dyn RowSink);
}

/// Gives the object that a row belongs to: the oid of the catalog of the
/// object, and the oid of the object.
pub(crate) type ObjectOf<R> = fn(&R) -> (Oid, Oid);

/// The built-in rows of a catalog, over its table.
pub(crate) struct CatalogRows<R: 'static> {
    rows: &'static [R],
    /// The oid of a row, when `oid` is the `INTEGER PRIMARY KEY` and the
    /// rows are in the order of their oids.
    oid: Option<fn(&R) -> Oid>,
    /// The positions of the key columns. The rows are in key order.
    key_columns: &'static [usize],
    /// The value of the key column with this number, from 0, of a row.
    /// None when the key has no columns.
    key_value: Option<fn(&R, usize) -> i64>,
    /// None for a catalog without rows whose row is not an object.
    object: Option<ObjectOf<R>>,
    version: u32,
}

impl<R> CatalogRows<R> {
    pub(crate) const fn new(
        rows: &'static [R],
        oid: Option<fn(&R) -> Oid>,
        key_columns: &'static [usize],
        key_value: Option<fn(&R, usize) -> i64>,
        object: Option<ObjectOf<R>>,
        version: u32,
    ) -> Self {
        Self {
            rows,
            oid,
            key_columns,
            key_value,
            object,
            version,
        }
    }

    /// How the first key columns of `row` compare with `prefix`.
    fn compare_key(&self, row: &R, prefix: &[i64]) -> std::cmp::Ordering {
        let key_value = self.key_value.expect("a lookup by key needs a key");
        prefix
            .iter()
            .enumerate()
            .map(|(column, value)| key_value(row, column).cmp(value))
            .find(|order| order.is_ne())
            .unwrap_or(std::cmp::Ordering::Equal)
    }
}

impl<R: CatalogRow> BuiltinRows for CatalogRows<R> {
    fn len(&self) -> usize {
        self.rows.len()
    }

    fn row(&self, index: usize, out: &mut dyn RowSink) {
        self.rows[index].write_values(out);
    }

    fn rowid_column(&self) -> Option<usize> {
        // The generator writes `oid` as the first column.
        self.oid.map(|_| 0)
    }

    fn find(&self, rowid: i64) -> Option<usize> {
        match self.oid {
            Some(oid) => {
                let key = Oid::try_from(rowid).ok()?;
                self.rows.binary_search_by_key(&key, oid).ok()
            }
            None => usize::try_from(rowid)
                .ok()?
                .checked_sub(1)
                .filter(|index| *index < self.rows.len()),
        }
    }

    fn is_pinned(&self, index: usize) -> bool {
        let object = self
            .object
            .expect("a catalog with built-in rows has the object of a row");
        let (catalog, oid) = object(&self.rows[index]);
        crate::is_pinned_object(catalog, oid)
    }

    fn version(&self) -> u32 {
        self.version
    }

    fn key_columns(&self) -> &'static [usize] {
        self.key_columns
    }

    fn key_range(&self, prefix: &[i64]) -> std::ops::Range<usize> {
        assert!(
            prefix.len() <= self.key_columns.len(),
            "a key prefix of {} values for a key of {} columns",
            prefix.len(),
            self.key_columns.len()
        );
        if prefix.is_empty() {
            return 0..self.rows.len();
        }
        let start = self
            .rows
            .partition_point(|row| self.compare_key(row, prefix).is_lt());
        let end = self
            .rows
            .partition_point(|row| self.compare_key(row, prefix).is_le());
        start..end
    }
}

/// Writes the value of a column of a row to `out`.
pub(crate) fn put(out: &mut dyn RowSink, value: impl ToValue) {
    value.write(out);
}

/// A field of a row that is a column of the built-in catalog.
pub(crate) trait ToValue {
    fn write(self, out: &mut dyn RowSink);
}

/// An `oidvector` or `int2vector`, whose text separates the elements with
/// spaces.
pub(crate) struct Vector<T: 'static>(pub(crate) &'static [T]);

/// An array, whose text has the elements in braces.
pub(crate) struct Array<T: 'static>(pub(crate) &'static [T]);

impl<T: ToValue> ToValue for Option<T> {
    fn write(self, out: &mut dyn RowSink) {
        match self {
            Some(value) => value.write(out),
            None => out.null(),
        }
    }
}

/// An oid or an xid.
impl ToValue for u32 {
    fn write(self, out: &mut dyn RowSink) {
        out.integer(i64::from(self));
    }
}

impl ToValue for i16 {
    fn write(self, out: &mut dyn RowSink) {
        out.integer(i64::from(self));
    }
}

impl ToValue for i32 {
    fn write(self, out: &mut dyn RowSink) {
        out.integer(i64::from(self));
    }
}

impl ToValue for i64 {
    fn write(self, out: &mut dyn RowSink) {
        out.integer(self);
    }
}

impl ToValue for f32 {
    fn write(self, out: &mut dyn RowSink) {
        out.real(float4_as_f64(self));
    }
}

impl ToValue for bool {
    fn write(self, out: &mut dyn RowSink) {
        out.integer(i64::from(self));
    }
}

/// A `"char"`, which the generator makes sure is ASCII. The zero byte is
/// an empty text, as PostgreSQL prints it.
impl ToValue for char {
    fn write(self, out: &mut dyn RowSink) {
        assert!(
            self.is_ascii(),
            "a \"char\" of a catalog is ASCII: {self:?}"
        );
        if self == '\0' {
            return out.text("");
        }
        let byte = self as usize;
        out.text(&ASCII[byte..byte + 1]);
    }
}

impl ToValue for &'static str {
    fn write(self, out: &mut dyn RowSink) {
        out.text(self);
    }
}

impl<T: std::fmt::Display> ToValue for Vector<T> {
    fn write(self, out: &mut dyn RowSink) {
        let mut text = String::new();
        push_vector(self.0, &mut text);
        out.text_owned(text);
    }
}

impl ToValue for Array<Oid> {
    fn write(self, out: &mut dyn RowSink) {
        write_array(self.0, out);
    }
}

impl ToValue for Array<i16> {
    fn write(self, out: &mut dyn RowSink) {
        write_array(self.0, out);
    }
}

impl ToValue for Array<char> {
    fn write(self, out: &mut dyn RowSink) {
        write_array(self.0, out);
    }
}

impl ToValue for Array<&'static str> {
    fn write(self, out: &mut dyn RowSink) {
        write_array(self.0, out);
    }
}

/// An array of `float4`, whose elements have the text of `float4out`.
impl ToValue for Array<f32> {
    fn write(self, out: &mut dyn RowSink) {
        let elements: Vec<Float4> = self.0.iter().map(|value| Float4(*value)).collect();
        write_array(&elements, out);
    }
}

fn write_array<T: std::fmt::Display>(elements: &[T], out: &mut dyn RowSink) {
    let mut text = String::new();
    push_array(elements, &mut text);
    out.text_owned(text);
}

/// Each ASCII character, at its own position, so that the text of a
/// `"char"` is a slice of it and needs no allocation.
static ASCII: &str = match std::str::from_utf8(&ASCII_BYTES) {
    Ok(text) => text,
    Err(_) => panic!("ASCII is UTF-8"),
};

const ASCII_BYTES: [u8; 128] = {
    let mut bytes = [0; 128];
    let mut byte = 0;
    while byte < 128 {
        bytes[byte] = byte as u8;
        byte += 1;
    }
    bytes
};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cell::Cell;
    use crate::{CatalogTable, PgType};

    fn value(value: impl ToValue) -> Cell {
        let mut out: Vec<Cell> = Vec::new();
        put(&mut out, value);
        assert_eq!(out.len(), 1);
        out.remove(0)
    }

    #[test]
    fn each_type_has_its_value() {
        assert_eq!(value(16u32), Cell::Integer(16));
        assert_eq!(value(u32::MAX), Cell::Integer(4_294_967_295));
        assert_eq!(value(-1i16), Cell::Integer(-1));
        assert_eq!(value(-1i32), Cell::Integer(-1));
        assert_eq!(value(i64::MIN), Cell::Integer(i64::MIN));
        assert_eq!(value(0.01f32), Cell::Real(0.01));
        assert_eq!(value(true), Cell::Integer(1));
        assert_eq!(value(false), Cell::Integer(0));
        assert_eq!(value('b'), Cell::text("b"));
        assert_eq!(value(','), Cell::text(","));
        assert_eq!(value("bool"), Cell::text("bool"));
        assert_eq!(value(None::<&'static str>), Cell::Null);
        assert_eq!(value(Some(7u32)), Cell::Integer(7));
        assert_eq!(value(Vector::<Oid>(&[23, 23])), Cell::text("23 23"));
        assert_eq!(value(Vector::<Oid>(&[])), Cell::text(""));
        assert_eq!(value(Vector::<i16>(&[1, -2])), Cell::text("1 -2"));
        assert_eq!(
            value(Array::<Oid>(&[25, 20, 1184])),
            Cell::text("{25,20,1184}")
        );
        assert_eq!(value(Array::<i16>(&[1, 2])), Cell::text("{1,2}"));
        assert_eq!(value(Array(&['i', 'o'])), Cell::text("{i,o}"));
        assert_eq!(
            value(Array::<&str>(&["a b", "NULL", "x"])),
            Cell::text(r#"{"a b","NULL",x}"#)
        );
        assert_eq!(value(Array::<f32>(&[0.5, 1e10])), Cell::text("{0.5,1e+10}"));
        assert_eq!(value(Some(Array::<Oid>(&[]))), Cell::text("{}"));
    }

    #[test]
    fn the_ascii_table_has_each_character_at_its_position() {
        for byte in 0u8..128 {
            assert_eq!(ASCII.as_bytes()[usize::from(byte)], byte);
        }
    }

    struct Row(Oid);

    impl CatalogRow for Row {
        fn write_values(&self, out: &mut dyn RowSink) {
            put(out, self.0);
        }
    }

    static ROWS: [Row; 3] = [Row(10), Row(20), Row(30)];

    #[test]
    fn find_searches_the_oid_or_takes_the_position() {
        let by_oid = CatalogRows::new(
            &ROWS,
            Some(|row: &Row| row.0),
            &[0],
            Some(|row: &Row, _| i64::from(row.0)),
            Some(|row: &Row| (PgType::OID, row.0)),
            7,
        );
        assert_eq!(by_oid.len(), 3);
        assert_eq!(by_oid.version(), 7);
        assert_eq!(by_oid.find(20), Some(1));
        assert_eq!(by_oid.find(10), Some(0));
        assert_eq!(by_oid.find(25), None);
        assert_eq!(by_oid.find(-20), None);
        assert_eq!(by_oid.find(i64::from(u32::MAX) + 21), None);

        let by_position = CatalogRows::new(&ROWS, None, &[], None, None, 7);
        assert_eq!(by_position.find(1), Some(0));
        assert_eq!(by_position.find(3), Some(2));
        assert_eq!(by_position.find(0), None);
        assert_eq!(by_position.find(4), None);
        assert_eq!(by_position.find(-1), None);
        assert_eq!(by_position.find(i64::MIN), None);

        assert_eq!(by_oid.key_range(&[20]), 1..2);
        assert_eq!(by_oid.key_range(&[25]), 2..2);
        assert_eq!(by_oid.key_range(&[]), 0..3);
        assert_eq!(by_position.key_range(&[]), 0..3);

        let mut out: Vec<Cell> = Vec::new();
        by_oid.row(2, &mut out);
        assert_eq!(out, [Cell::Integer(30)]);
    }

    #[test]
    fn a_row_is_pinned_when_its_object_is() {
        static OBJECTS: [Row; 2] = [Row(16), Row(crate::FIRST_UNPINNED_OBJECT_ID)];
        let rows = CatalogRows::new(
            &OBJECTS,
            None,
            &[],
            None,
            Some(|row: &Row| (PgType::OID, row.0)),
            7,
        );
        assert!(rows.is_pinned(0));
        assert!(!rows.is_pinned(1));
    }
}
