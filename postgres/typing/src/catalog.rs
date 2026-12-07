/// The rows of the catalogs of PostgreSQL that typing reads.
pub trait Catalog {
    fn pg_type(&self, oid: i64) -> Option<TypeRow>;

    /// The oid of the `pg_type` row with this `typname`.
    fn pg_type_oid(&self, name: &str) -> Option<i64>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypeRow {
    /// `typarray`: the array type over this type, 0 without one.
    pub array_type: i64,
    /// `typcollation`: 0 for a type that does not take a collation.
    pub collation: i64,
}

/// A column of a table of the query.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    pub type_id: i64,
    pub typmod: i32,
    pub collation: i64,
}

/// A table of the range table: its name in the catalog, the alias of the query, and its columns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Relation {
    pub name: String,
    /// The oid of the composite type of a row of the table, or 0 when the table has none.
    pub type_id: i64,
    /// The oid of the array type over the row type, or 0.
    pub array_type_id: i64,
    /// The numbers of the columns of the primary key, from 1, or none when there is no primary
    /// key.
    pub primary_key: Vec<i16>,
    /// The alias that the query gives the table.
    pub alias: Option<String>,
    pub columns: Vec<Column>,
}
