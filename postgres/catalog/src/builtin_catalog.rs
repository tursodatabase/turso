//! A catalog with its built-in rows: the rows that it has before anything
//! is stored.
//!
//! The PostgreSQL frontend serves the built-in rows of a catalog from memory,
//! with a virtual table that it registers under the name of the catalog.
//! `create_sql` and `index_sql` are for the statement that stores the
//! catalog.

use std::ops::Range;

use crate::Oid;

/// A system catalog of PostgreSQL: its SQL and its built-in rows. The
/// generator writes the impl of each catalog, from `postgres.bki`, so
/// nothing of the file is copied by hand.
///
/// The PostgreSQL frontend serves a catalog as a virtual table. Its rows
/// are the built-in rows of [`ROWS`](CatalogTable::ROWS), which come from
/// the binary that runs, and the rows that statements stored.
pub trait CatalogTable: 'static {
    /// The name of the catalog, such as `pg_description`.
    const NAME: &'static str;
    /// The oid of the catalog, its row in `pg_class`, and the `tableoid`
    /// of its rows: the number of its `create` line in `postgres.bki`.
    const OID: Oid;
    /// The `CREATE TABLE` statement of a SQLite table that holds rows of
    /// the catalog. A column has the SQLite type of the values that the
    /// built-in rows write for it.
    const CREATE_SQL: &'static str;
    /// The `CREATE INDEX` statements of the catalog, in SQLite syntax.
    const INDEX_SQL: &'static [&'static str];
    /// The name and the PostgreSQL type of each column, in the order of
    /// the columns of `CREATE_SQL`. The type is as `postgres.bki` names it
    /// (`name`, `oidvector`, `_oid` for `oid[]`).
    const COLUMNS: &'static [(&'static str, &'static str)];
    /// The object that a row belongs to. None for a catalog without `oid`
    /// whose rows the generator gave no object, which has no built-in rows.
    const OBJECT: Option<RowObject>;
    /// The built-in rows of the catalog.
    const ROWS: &'static dyn BuiltinRows;
}

/// The position of the column `name` in `columns`, which are the
/// [`COLUMNS`](CatalogTable::COLUMNS) of a catalog. A constant that names a
/// column that the catalog does not have stops the build.
pub const fn column_position(columns: &[(&str, &str)], name: &str) -> usize {
    let mut position = 0;
    while position < columns.len() {
        if is_same_text(columns[position].0, name) {
            return position;
        }
        position += 1;
    }
    panic!("the catalog has no column with this name");
}

const fn is_same_text(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    let mut index = 0;
    while index < a.len() {
        if a[index] != b[index] {
            return false;
        }
        index += 1;
    }
    true
}

/// The object that a row of a catalog belongs to, by the columns of the row.
/// A row with an `oid` is its own object. A row without one belongs to the
/// object that it describes: a comment to the object with the comment, a
/// column to its relation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RowObject {
    pub catalog: ObjectCatalog,
    /// The position of the column with the oid of the object.
    pub oid_column: usize,
}

/// Where the catalog of the object of a row is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObjectCatalog {
    /// The catalog with this oid, for every row.
    Fixed(Oid),
    /// The catalog whose oid is in the column at this position.
    Column(usize),
}

/// Where a built-in row writes its values, one call for each column in
/// column order. The user of the crate chooses how a value is stored.
pub trait RowSink {
    fn null(&mut self);
    fn integer(&mut self, value: i64);
    fn real(&mut self, value: f64);
    fn text(&mut self, value: &'static str);
    fn text_owned(&mut self, value: String);
}

/// A catalog with its SQL and its built-in rows.
pub struct BuiltinCatalog {
    /// The name of the catalog, such as `pg_proc`.
    pub name: &'static str,
    /// The oid of the catalog, its row in `pg_class`.
    pub oid: Oid,
    /// The columns of the catalog, as [`CatalogTable::COLUMNS`] gives them.
    pub columns: &'static [(&'static str, &'static str)],
    /// The `CREATE TABLE` statement of a SQLite table that holds rows of
    /// the catalog, as [`CatalogTable::CREATE_SQL`] gives it.
    pub create_sql: &'static str,
    /// The `CREATE INDEX` statements of the stored catalog, in SQLite
    /// syntax.
    pub index_sql: &'static [&'static str],
    /// The built-in rows of the catalog.
    pub rows: &'static dyn BuiltinRows,
}

/// The built-in rows of a [`BuiltinCatalog`]. A row has an index from 0 to
/// `len() - 1`, and the rows are in index order.
pub trait BuiltinRows: Send + Sync {
    /// The number of rows.
    fn len(&self) -> usize;

    /// Whether there are no rows.
    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Writes the values of the row at `index`, in column order, to `out`.
    fn row(&self, index: usize, out: &mut dyn RowSink);

    /// Whether the row at `index` belongs to a pinned object, as
    /// [`is_pinned_object`](crate::is_pinned_object) says. The object of a
    /// row with an `oid` is the row. A row without one belongs to the
    /// object that it describes: a comment to the object with the comment,
    /// a column to its relation, a dependency to the object that depends.
    ///
    /// PostgreSQL refuses only to drop a pinned object. It lets a statement
    /// change one: `COMMENT ON SCHEMA pg_catalog` works. A pinned row is
    /// thus not a row that no statement can write.
    fn is_pinned(&self, index: usize) -> bool;

    /// Changes when the rows change.
    fn version(&self) -> u32;

    /// The positions of the columns that identify a row, in the order of
    /// the rows: the `oid`, or the columns of a unique index of the
    /// catalog whose columns are all integers. Empty when the catalog has
    /// no such index, and its rows are then in no order.
    fn key_columns(&self) -> &'static [usize];

    /// The indexes of the rows whose first key columns have the values
    /// `prefix`, so that a lookup by key does not scan. An empty prefix
    /// gives all rows. `prefix` has at most as many values as the key
    /// has columns.
    fn key_range(&self, prefix: &[i64]) -> Range<usize>;
}
