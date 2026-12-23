//! The rows of `pg_attribute` of the relations that statements make: one
//! for each column of a table, an index and a sequence.
//!
//! A row is made as a [`PgAttribute`], the struct of the catalog, so the
//! types of its fields decide the values that the stored table holds.
//!
//! `pg_attribute` is a catalog of [`crate::catalog_table`]. The statement
//! that makes a relation inserts the rows of its columns in the stored
//! table, and the statement that drops the relation deletes them. The
//! statements that add, drop or rename a column of a table, and those that
//! give a table a constraint, write the rows that they change.
//!
//! `attnum` is the number of the column, an [`AttrNumber`]. It is
//! permanent. `ALTER TABLE ... DROP COLUMN` keeps the row of the column and
//! marks it as dropped, so no later column gets its number. Example: after
//! `t (a, b)` loses `a`, the column `b` is the first column of the table in
//! the schema of the engine and still has the number 2. The relation
//! catalog of [`crate::classes`] keeps the numbers of the columns of each
//! relation in memory as its [`ColumnNumbers`], which converts between a
//! number and a position.
//!
//! `attacl` holds the privileges on the column, with role names, as
//! `relacl` of `pg_class` does. The relation catalog of [`crate::classes`]
//! loads them and writes them.
//!
//! The built-in rows are the rows of PostgreSQL 18 for its own relations.
//! A statement sees only those of the relations that `pg_class` shows, and
//! not the system columns, see [`hides_builtin_row`].

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use turso_core::ast;
use turso_core::schema::{BTreeTable, Column, Schema};
use turso_core::{
    CatalogApply, Insn, LimboError, NamespaceId, Numeric, ProgramBuilder, Result, Value,
};
use turso_pg_catalog::errcodes::{ERRCODE_DUPLICATE_COLUMN, ERRCODE_TOO_MANY_COLUMNS};
use turso_pg_catalog::{
    column_position, CatalogTable, PgAttribute, PgIndex, PgType, StoredRow, PG_ATTRIBUTE,
};

use crate::acl::{Acl, ColumnAcls};
use crate::catalog::role_oid_by_name;
use crate::catalog_columns::PrintedRow;
use crate::catalog_table::catalog;
use crate::catalog_writer::{
    emit_int_new_reg, emit_skip_row_unless_equal, emit_stored_value, CatalogWriter,
};
use crate::classes::{class_catalog, is_unfinished_table};
use crate::error::{not_supported, sqlstate_error};
use crate::indexes::{IndexKey, NewIndex};
use crate::roles::RoleCatalog;
use crate::schema_state::{change_schema_state, emit_catalog_apply, schema_state};

/// The number of a column in its relation: `attnum`. It is not the position
/// of the column in the table, because a dropped column keeps its number.
/// Only [`ColumnNumbers`] converts one into the other. Where a catalog can
/// also name a whole object or an expression, which it stores as 0, the
/// code has an `Option` of this type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct AttrNumber(i64);

impl AttrNumber {
    pub(crate) const FIRST: Self = Self(1);
    const LAST: Self = Self(i16::MAX as i64);

    /// The number that a catalog row has as `stored`. None when no column of
    /// a user has that number.
    pub(crate) fn from_stored(stored: i64) -> Option<Self> {
        let number = Self(stored);
        (Self::FIRST..=Self::LAST)
            .contains(&number)
            .then_some(number)
    }

    /// As [`AttrNumber::from_stored`], for a catalog column where 0 is the
    /// whole object or an expression. The outer None is an invalid number.
    pub(crate) fn from_stored_or_zero(stored: i64) -> Option<Option<Self>> {
        match stored {
            0 => Some(None),
            _ => Self::from_stored(stored).map(Some),
        }
    }

    /// The number as a catalog row has it.
    pub(crate) fn stored(self) -> i64 {
        self.0
    }

    /// The number as a catalog row has it, 0 for None.
    pub(crate) fn stored_or_zero(number: Option<Self>) -> i64 {
        number.map_or(0, Self::stored)
    }

    fn next(self) -> Self {
        Self(self.0 + 1)
    }
}

impl fmt::Display for AttrNumber {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// MaxHeapAttributeNumber of PostgreSQL.
const MAX_TABLE_COLUMNS: i64 = 1600;

fn too_many_columns() -> LimboError {
    sqlstate_error(
        ERRCODE_TOO_MANY_COLUMNS,
        format!("tables can have at most {MAX_TABLE_COLUMNS} columns"),
        None,
    )
}

/// The numbers of the columns of a relation. The columns are in the order
/// of their numbers, which is their order in the schema of the engine.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct ColumnNumbers {
    /// The number of each column that the relation has now.
    numbers: Arc<[AttrNumber]>,
    /// The highest number that a column of the relation has or had:
    /// `relnatts`. None for a relation that never had a column.
    last_number: Option<AttrNumber>,
}

impl ColumnNumbers {
    /// The numbers of the `count` columns of a new relation, which start
    /// at 1.
    pub(crate) fn of_new_relation(count: usize) -> Self {
        let numbers: Arc<[AttrNumber]> = (AttrNumber::FIRST.0..)
            .take(count)
            .map(|number| AttrNumber::from_stored(number).expect("a relation has few columns"))
            .collect();
        Self {
            last_number: numbers.last().copied(),
            numbers,
        }
    }

    /// The numbers of the `count` columns of a new table. Fails when the
    /// table has more columns than PostgreSQL allows.
    pub(crate) fn of_new_table(count: usize) -> Result<Self> {
        if count as i64 > MAX_TABLE_COLUMNS {
            return Err(too_many_columns());
        }
        Ok(Self::of_new_relation(count))
    }

    pub(crate) fn last_number(&self) -> Option<AttrNumber> {
        self.last_number
    }

    /// The number of each column that the relation has now, in the order
    /// of the schema.
    pub(crate) fn numbers(&self) -> impl Iterator<Item = AttrNumber> + '_ {
        self.numbers.iter().copied()
    }

    /// The number of the column at `position` in the schema.
    pub(crate) fn number(&self, position: usize) -> AttrNumber {
        self.numbers[position]
    }

    /// The position in the schema of the column with the number `number`.
    /// None when the relation has no such column.
    pub(crate) fn position(&self, number: AttrNumber) -> Option<usize> {
        self.numbers.binary_search(&number).ok()
    }

    /// The number of an index key: that of the column at `position` in the
    /// schema, and None for an expression, which has no position.
    pub(crate) fn key_number(&self, position: Option<usize>) -> Option<AttrNumber> {
        position.map(|position| self.number(position))
    }

    /// `indkey` of the new index `index` of the table with these columns.
    pub(crate) fn key_numbers(&self, index: &NewIndex) -> Vec<Option<AttrNumber>> {
        index
            .columns
            .iter()
            .map(|column| self.key_number(column.position))
            .collect()
    }

    /// The numbers after the statement adds a column with the name `name`,
    /// which gets the next number that no column of the table had. `table`
    /// is the name of the table.
    pub(crate) fn with_added(&self, table: &str, name: &str) -> Result<Self> {
        let added = self.last_number.map_or(AttrNumber::FIRST, AttrNumber::next);
        // The dropped columns count too, as in PostgreSQL.
        if added.stored() > MAX_TABLE_COLUMNS {
            return Err(too_many_columns());
        }
        self.refuse_name_of_dropped_column(table, name)?;
        Ok(Self {
            numbers: self.numbers.iter().copied().chain([added]).collect(),
            last_number: Some(added),
        })
    }

    /// The numbers after the statement drops the column `number`.
    pub(crate) fn without(&self, number: AttrNumber) -> Self {
        Self {
            numbers: self
                .numbers
                .iter()
                .copied()
                .filter(|kept| *kept != number)
                .collect(),
            last_number: self.last_number,
        }
    }

    /// Fails when `name`, the new name of a column of the table `table`, is
    /// the name that the row of a dropped column has. PostgreSQL finds the
    /// row of the dropped column in check_for_column_name_collision.
    pub(crate) fn refuse_name_of_dropped_column(&self, table: &str, name: &str) -> Result<()> {
        let is_dropped =
            |number| self.position(number).is_none() && dropped_column_name(number) == name;
        if self.all_numbers().any(is_dropped) {
            return Err(sqlstate_error(
                ERRCODE_DUPLICATE_COLUMN,
                format!("column \"{name}\" of relation \"{table}\" already exists"),
                None,
            ));
        }
        Ok(())
    }

    /// The numbers of the columns that the relation has or had.
    fn all_numbers(&self) -> impl Iterator<Item = AttrNumber> + '_ {
        let last = AttrNumber::stored_or_zero(self.last_number);
        (AttrNumber::FIRST.0..=last).map(AttrNumber)
    }
}

/// The name in the row of the dropped column `number`.
fn dropped_column_name(number: AttrNumber) -> String {
    format!("........pg.dropped.{number}........")
}

const ATTRELID_COLUMN: usize = column_position(PgAttribute::COLUMNS, "attrelid");
const ATTNAME_COLUMN: usize = column_position(PgAttribute::COLUMNS, "attname");
const ATTNUM_COLUMN: usize = column_position(PgAttribute::COLUMNS, "attnum");
const ATTACL_COLUMN: usize = column_position(PgAttribute::COLUMNS, "attacl");

/// The query that reads the stored rows of `pg_attribute` in the order of
/// their keys, or None when the database has no such table.
pub(crate) fn schema_state_query(schema: &Schema) -> Option<String> {
    schema
        .has_table(turso_core::NamespaceId::ROOT, PgAttribute::NAME)
        .then(|| {
            format!(
                "SELECT attrelid, attnum, attname, atttypid, atttypmod, attcollation, attndims, \
                 attnotnull, atthasdef, attidentity, attgenerated, attisdropped, attacl \
                 FROM {} ORDER BY attrelid, attnum",
                PgAttribute::NAME
            )
        })
}

/// What the rows of the columns of one relation say to the schema state.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct StoredColumns {
    pub(crate) numbers: ColumnNumbers,
    /// The privileges on the columns that have some: `attacl`.
    pub(crate) acls: ColumnAcls,
    /// The columns that the relation has now, in the order of their
    /// numbers.
    attributes: Vec<Attribute>,
}

impl StoredColumns {
    /// Fails unless these are the columns of `table`, the table of the
    /// schema with the name `relname`. The text of a table and its rows
    /// are two copies of its columns, so a difference is corruption. Only
    /// the rows have the numbers and the privileges.
    pub(crate) fn check_table(&self, relname: &str, table: &BTreeTable) -> Result<()> {
        if self.attributes == table_attributes(table)? {
            return Ok(());
        }
        Err(LimboError::Corrupt(format!(
            "the rows of {} for the table \"{relname}\" are not its columns: {:?}",
            PgAttribute::NAME,
            self.attributes
        )))
    }
}

/// The columns of each relation, by the oid of the relation, from `rows`,
/// the rows that [`schema_state_query`] read. `roles` has the roles that
/// the privileges name.
pub(crate) fn columns_of_relations(
    rows: &[Vec<Value>],
    roles: &RoleCatalog,
) -> Result<BTreeMap<i64, StoredColumns>> {
    let mut relations: BTreeMap<i64, StoredColumns> = BTreeMap::new();
    let mut numbers: Vec<AttrNumber> = Vec::new();
    let mut rows = rows.iter().peekable();
    while let Some(row) = rows.next() {
        let stored = stored_attribute(row, roles)?;
        let columns = relations.entry(stored.relation_oid).or_default();
        // The row of a dropped column stays, so the numbers have no gap.
        let expected = columns
            .numbers
            .last_number
            .map_or(AttrNumber::FIRST, AttrNumber::next);
        if stored.number != expected {
            return Err(LimboError::Corrupt(format!(
                "{} has no row for the column {expected} of the relation {}",
                PgAttribute::NAME,
                stored.relation_oid
            )));
        }
        columns.numbers.last_number = Some(expected);
        if !stored.dropped {
            numbers.push(expected);
            // An empty list, or a second column with the same name.
            if let Some(acl) = stored.acl {
                if !columns.acls.set(&stored.attribute.name, acl) {
                    return Err(LimboError::Corrupt(format!(
                        "{} has an invalid attacl: {row:?}",
                        PgAttribute::NAME
                    )));
                }
            }
            columns.attributes.push(stored.attribute);
        }
        let is_last_of_relation = rows.peek().is_none_or(|next| next.first() != row.first());
        if is_last_of_relation {
            columns.numbers.numbers = std::mem::take(&mut numbers).into();
        }
    }
    Ok(relations)
}

/// The positions in a whole row of `pg_attribute` of the columns that
/// [`schema_state_query`] reads, in its order, without `attacl`.
const LOADED_COLUMNS: [usize; 12] = [
    ATTRELID_COLUMN,
    ATTNUM_COLUMN,
    ATTNAME_COLUMN,
    column_position(PgAttribute::COLUMNS, "atttypid"),
    column_position(PgAttribute::COLUMNS, "atttypmod"),
    column_position(PgAttribute::COLUMNS, "attcollation"),
    column_position(PgAttribute::COLUMNS, "attndims"),
    column_position(PgAttribute::COLUMNS, "attnotnull"),
    column_position(PgAttribute::COLUMNS, "atthasdef"),
    column_position(PgAttribute::COLUMNS, "attidentity"),
    column_position(PgAttribute::COLUMNS, "attgenerated"),
    column_position(PgAttribute::COLUMNS, "attisdropped"),
];

/// The rows of `pg_attribute` and the keys of the indexes in memory, and
/// the names of the relations while [`crate::classes::ClassCatalog`] does
/// not have them. A table and an index that have no text
/// ([`turso_core::dialect::Dialect::stores_table_as_rows`]) are built from
/// them.
#[derive(Debug, Clone, Default)]
pub(crate) struct StoredRelations {
    /// The schema and the name of each relation, by oid, from the rows of
    /// `pg_class`. Only a schema load and a log replay set it, because
    /// they build the tables before the class catalog.
    names: Option<BTreeMap<i64, (NamespaceId, String)>>,
    /// Each whole row of `pg_attribute`, by the oid of the relation and
    /// the number of the column. The row of a dropped column stays.
    columns: BTreeMap<(i64, AttrNumber), Vec<Value>>,
    /// The oid of the table and the key of each index, by the oid of the
    /// index, from the rows of `pg_index`.
    index_keys: BTreeMap<i64, (i64, IndexKey)>,
}

impl StoredRelations {
    /// Applies `rows`, the rows that a schema load read or that a log
    /// replay wrote or deleted. `classes` has the names of the relations
    /// before the first row of `pg_class`.
    pub(crate) fn apply(
        &mut self,
        classes: &crate::classes::ClassCatalog,
        rows: &[turso_core::dialect::SchemaStateRow],
    ) -> Result<()> {
        for (position, row) in rows.iter().enumerate() {
            let corrupt =
                || LimboError::Corrupt(format!("a state table has an invalid row: {row:?}"));
            if row.table == turso_pg_catalog::PgClass::NAME {
                let names = self.names.get_or_insert_with(|| {
                    classes
                        .classes()
                        .map(|class| (class.oid, (class.relnamespace, class.relname.clone())))
                        .collect()
                });
                if let Some(values) = &row.values {
                    let name = crate::classes::stored_relation_name(values).ok_or_else(corrupt)?;
                    names.insert(row.rowid, name);
                    continue;
                }
                // The log has a changed row as a delete and then an insert
                // of the same rowid. Only a delete without that insert is
                // a dropped relation.
                let is_change = rows[position + 1..].iter().any(|later| {
                    later.table == row.table && later.rowid == row.rowid && later.values.is_some()
                });
                if !is_change {
                    // The statement that drops a relation deletes the rows
                    // of its columns too. The rowid of a deleted row of
                    // `pg_attribute` does not say which relation has it,
                    // so the rows go away here.
                    names.remove(&row.rowid);
                    self.drop_columns(row.rowid);
                }
            } else if row.table == PgIndex::NAME {
                // The rowid is the oid of the index, so a changed row puts
                // its key back.
                self.index_keys.remove(&row.rowid);
                if let Some(values) = &row.values {
                    let key = crate::indexes::stored_index_table_and_key(row.rowid, values)?;
                    self.index_keys.insert(row.rowid, key);
                }
            } else if row.table == PgAttribute::NAME {
                // A deleted row is a row of a dropped relation, or the
                // first half of a change, see above.
                if let Some(values) = &row.values {
                    let integer = |position: usize| values.get(position).and_then(Value::as_int);
                    let key = integer(ATTRELID_COLUMN)
                        .zip(integer(ATTNUM_COLUMN).and_then(AttrNumber::from_stored))
                        .ok_or_else(corrupt)?;
                    self.columns.insert(key, values.clone());
                }
            }
        }
        Ok(())
    }

    /// These rows for a state whose class catalog has the names.
    pub(crate) fn without_names(&self) -> Self {
        Self {
            names: None,
            columns: self.columns.clone(),
            index_keys: self.index_keys.clone(),
        }
    }

    /// The oid of the relation `name` of `namespace`, when the rows of
    /// `pg_class` of a load or a replay have it.
    pub(crate) fn oid_of(&self, namespace: NamespaceId, name: &str) -> Option<i64> {
        self.names
            .as_ref()?
            .iter()
            .find(|(_, (other, relname))| *other == namespace && relname == name)
            .map(|(oid, _)| *oid)
    }

    /// The columns that the relation with the oid `oid` has now, in the
    /// order of their numbers.
    pub(crate) fn columns_of(&self, oid: i64) -> Result<Vec<Attribute>> {
        let mut columns = Vec::new();
        for row in self.rows_of(oid).map(|(_, row)| row) {
            let corrupt = || {
                LimboError::Corrupt(format!("{} has an invalid row: {row:?}", PgAttribute::NAME))
            };
            // The privileges name roles, which a load does not have yet. A
            // table does not need them.
            let loaded: Vec<Value> = LOADED_COLUMNS
                .iter()
                .map(|position| row.get(*position).cloned().ok_or_else(corrupt))
                .chain([Ok(Value::Null)])
                .collect::<Result<_>>()?;
            let stored = stored_attribute(&loaded, &RoleCatalog::default())?;
            if !stored.dropped {
                columns.push(stored.attribute);
            }
        }
        Ok(columns)
    }

    /// The key of the index with the oid `oid`, with the name of each key
    /// column. The name is None for an expression and for a column that
    /// the table does not have.
    pub(crate) fn index_key_of(&self, oid: i64) -> Option<(&IndexKey, Vec<Option<&str>>)> {
        let (table_oid, key) = self.index_keys.get(&oid)?;
        let names = key
            .numbers
            .iter()
            .map(|number| {
                let row = self.columns.get(&(*table_oid, (*number)?))?;
                let dropped = row.get(LOADED_COLUMNS[11])?.as_int()? != 0;
                row.get(ATTNAME_COLUMN)?.to_text().filter(|_| !dropped)
            })
            .collect();
        Some((key, names))
    }

    /// Keeps `key`, the key of the new index `oid` on the table `table_oid`.
    pub(crate) fn set_index_key(&mut self, oid: i64, table_oid: i64, key: IndexKey) {
        self.index_keys.insert(oid, (table_oid, key));
    }

    /// Forgets the key of the index `oid`, which the statement drops.
    pub(crate) fn drop_index_key(&mut self, oid: i64) {
        self.index_keys.remove(&oid);
    }

    fn rows_of(&self, oid: i64) -> impl Iterator<Item = (&(i64, AttrNumber), &Vec<Value>)> {
        self.columns
            .range((oid, AttrNumber::FIRST)..)
            .take_while(move |((other, _), _)| *other == oid)
    }

    fn drop_columns(&mut self, oid: i64) {
        self.columns.retain(|(other, _), _| *other != oid);
    }
}

/// The rows of new columns that the statement inserted. The instruction
/// carries the oid of their relation.
#[derive(Debug)]
struct ColumnRowsAdded {
    /// Each row with the number of its column. `attrelid` is 0 in it.
    rows: Vec<(AttrNumber, Vec<Value>)>,
}

impl CatalogApply for ColumnRowsAdded {
    fn apply(&self, schema: &mut Schema, values: &[Value]) -> Result<()> {
        let oid = values.first().and_then(Value::as_int).ok_or_else(|| {
            LimboError::InternalError("new columns carry the oid of their relation".to_string())
        })?;
        change_schema_state(schema, |state| {
            let relations = Arc::make_mut(&mut state.relations);
            for (number, row) in &self.rows {
                let mut row = row.clone();
                row[ATTRELID_COLUMN] = Value::from_i64(oid);
                relations.columns.insert((oid, *number), row);
            }
            Ok(())
        })
    }
}

/// The rows of the columns of the relation `oid` that the statement
/// changed.
#[derive(Debug)]
struct ColumnRowsChanged {
    oid: i64,
    changes: Vec<AttributeChange>,
}

impl CatalogApply for ColumnRowsChanged {
    fn apply(&self, schema: &mut Schema, _values: &[Value]) -> Result<()> {
        change_schema_state(schema, |state| {
            let relations = Arc::make_mut(&mut state.relations);
            let rows = relations
                .columns
                .range_mut((self.oid, AttrNumber::FIRST)..)
                .take_while(|((other, _), _)| *other == self.oid);
            for ((_, number), row) in rows {
                // As the statement does, the first change that names the
                // column is the only one that changes its row.
                let change = self.changes.iter().find(|(column, _)| match column {
                    ColumnRef::Number(other) => other == number,
                    ColumnRef::Name(name) => row[ATTNAME_COLUMN].to_text() == Some(name.as_str()),
                });
                if let Some((_, values)) = change {
                    for (position, value) in values {
                        row[*position] = value.clone();
                    }
                }
            }
            Ok(())
        })
    }
}

/// The rows of the columns of the relation `oid`, which the statement
/// deleted.
#[derive(Debug)]
struct ColumnRowsDropped {
    oid: i64,
}

impl CatalogApply for ColumnRowsDropped {
    fn apply(&self, schema: &mut Schema, _values: &[Value]) -> Result<()> {
        change_schema_state(schema, |state| {
            Arc::make_mut(&mut state.relations).drop_columns(self.oid);
            Ok(())
        })
    }
}

/// A row that [`schema_state_query`] read.
struct StoredAttribute {
    relation_oid: i64,
    number: AttrNumber,
    attribute: Attribute,
    dropped: bool,
    /// `attacl`, None for NULL.
    acl: Option<Acl>,
}

/// Reads `row`, a row of [`schema_state_query`]. Stored rows are input from
/// disk, so an invalid row is corruption.
fn stored_attribute(row: &[Value], roles: &RoleCatalog) -> Result<StoredAttribute> {
    let corrupt =
        || LimboError::Corrupt(format!("{} has an invalid row: {row:?}", PgAttribute::NAME));
    let [relation_oid, number, Value::Text(name), type_oid, typmod, collation, dimensions, not_null, has_default, Value::Text(identity), Value::Text(generated), dropped, acl] =
        row
    else {
        return Err(corrupt());
    };
    let integer = |value: &Value| match value {
        Value::Numeric(Numeric::Integer(value)) => Ok(*value),
        _ => Err(corrupt()),
    };
    let flag = |value: &Value| match integer(value)? {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(corrupt()),
    };
    let oid = |value: &Value| u32::try_from(integer(value)?).map_err(|_| corrupt());
    let attribute = Attribute {
        name: name.as_str().to_string(),
        ty: ast::ValueType {
            ty: ast::DialectType {
                id: ast::TypeId(oid(type_oid)?),
                modifier: ast::TypeMod(i32::try_from(integer(typmod)?).map_err(|_| corrupt())?),
            },
            collation: ast::CollationId(oid(collation)?),
        },
        dimensions: oid(dimensions)?,
        not_null: flag(not_null)?,
        has_default: flag(has_default)?,
        identity: match identity.as_str() {
            "" => None,
            "a" => Some(ast::IdentityKind::Always),
            "d" => Some(ast::IdentityKind::ByDefault),
            _ => return Err(corrupt()),
        },
        generated: match generated.as_str() {
            "" => false,
            "s" => true,
            _ => return Err(corrupt()),
        },
    };
    let dropped = flag(dropped)?;
    let acl = match acl {
        Value::Null => None,
        // The row of a dropped column has no privileges.
        Value::Text(acl) if !dropped => Some(
            Acl::parse_display(acl.as_str(), &|name| role_oid_by_name(roles, name))
                .ok_or_else(corrupt)?,
        ),
        _ => return Err(corrupt()),
    };
    Ok(StoredAttribute {
        relation_oid: integer(relation_oid)?,
        number: AttrNumber::from_stored(integer(number)?).ok_or_else(corrupt)?,
        attribute,
        dropped,
        acl,
    })
}

/// The numbers of the columns of the built-in relation with the oid `oid`.
pub(crate) fn numbers_of_builtin_relation(oid: u32) -> ColumnNumbers {
    // PG_ATTRIBUTE is in the order of attrelid. The system columns have
    // negative numbers.
    let first = PG_ATTRIBUTE.partition_point(|row| row.attrelid < oid);
    let count = PG_ATTRIBUTE[first..]
        .iter()
        .take_while(|row| row.attrelid == oid)
        .filter(|row| row.attnum > 0)
        .count();
    ColumnNumbers::of_new_relation(count)
}

/// Whether a statement does not see `row`, a built-in row of
/// `pg_attribute`: the row of a column of a relation that `pg_class` does
/// not show, and the row of a system column.
///
/// FIXME(pg-system-columns): PostgreSQL has a row with a negative `attnum`
/// for each system column of a relation: `tableoid`, `cmax`, `xmax`,
/// `cmin`, `xmin` and `ctid`. A relation of tursopg has only `tableoid`,
/// and the relations that statements make have no such rows. Relations
/// with the system columns of PostgreSQL would replace this check.
pub(crate) fn hides_builtin_row(schema: &Schema, row: &[Value]) -> bool {
    let is_system_column = row[ATTNUM_COLUMN].as_int().is_none_or(|number| number <= 0);
    let class = class_catalog(schema)
        .zip(row[ATTRELID_COLUMN].as_int())
        .and_then(|(classes, oid)| classes.get_by_oid(oid));
    is_system_column || class.is_none()
}

/// Whether a statement does not see `row`, a stored row of `pg_attribute`:
/// the row of a column of a relation whose row `pg_class` hides, see
/// [`crate::classes::hides_stored_row`].
pub(crate) fn hides_stored_row(schema: &Schema, row: &[Value]) -> bool {
    let class = class_catalog(schema)
        .zip(row[ATTRELID_COLUMN].as_int())
        .and_then(|(classes, oid)| classes.get_by_oid(oid));
    let Some(class) = class else {
        return true;
    };
    class
        .engine_name
        .as_deref()
        .is_some_and(|name| is_unfinished_table(schema, class.relkind, class.relnamespace, name))
}

/// What the row of a column in `pg_attribute` says that differs from one
/// column to another, without the relation and the number of the column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Attribute {
    pub(crate) name: String,
    /// The type, the type modifier and the collation.
    pub(crate) ty: ast::ValueType,
    pub(crate) dimensions: u32,
    pub(crate) not_null: bool,
    has_default: bool,
    pub(crate) identity: Option<ast::IdentityKind>,
    /// Whether the column is a stored generated column.
    pub(crate) generated: bool,
}

impl Attribute {
    /// The attribute of `column`, a column of a table.
    fn of_table_column(column: &Column) -> Result<Self> {
        Ok(Self {
            has_default: (column.default.is_some() && column.identity.is_none())
                || column.is_stored_generated(),
            identity: column.identity,
            generated: column.is_stored_generated(),
            ..Self::of_column(column)?
        })
    }

    /// The attribute of `column`, a column of a relation that is not a
    /// table. Such a column has no default and no identity.
    fn of_column(column: &Column) -> Result<Self> {
        // FIXME(pg-typer-hooks): core types only a column that comes from
        // a column definition. For another column, the typer must type
        // the expression that makes it, as `index_expression_type` does.
        let ty = column.value_type().ok_or_else(|| {
            not_supported(format_args!(
                "a column without a type (\"{}\") in pg_attribute",
                column.name
            ))
        })?;
        Ok(Self {
            name: column.name.clone(),
            ty,
            dimensions: column.array_dimensions(),
            not_null: column.notnull(),
            has_default: false,
            identity: None,
            generated: false,
        })
    }

    /// The row of `pg_attribute` of this column with the number `number`.
    /// `attrelid` is 0: the statement that writes the row has the oid of
    /// the relation in a register. `attlen`, `attbyval`, `attalign` and
    /// `attstorage` are those of the row of the type in `pg_type`.
    fn row(&self, schema: &Schema, number: AttrNumber) -> PgAttribute<String> {
        let oid = self.ty.ty.id.0;
        // Without the frontend state, there are no user types.
        let user_types = schema_state(schema).map(|state| &state.types);
        let ty = match user_types.and_then(|types| types.by_oid(oid)) {
            Some(stored) => stored.as_ref(),
            None => *PgType::by_oid(oid).expect("the type of a column is in pg_type"),
        };
        PgAttribute {
            attrelid: 0,
            attname: self.name.clone(),
            atttypid: oid,
            attlen: ty.typlen,
            attnum: i16::try_from(number.stored()).expect("the number of a column fits an int2"),
            atttypmod: self.ty.ty.modifier.0,
            attndims: i16::try_from(self.dimensions)
                .expect("the dimensions of a column fit an int2"),
            attbyval: ty.typbyval,
            attalign: ty.typalign,
            attstorage: ty.typstorage,
            attcompression: '\0',
            attnotnull: self.not_null,
            atthasdef: self.has_default,
            atthasmissing: false,
            attidentity: match self.identity {
                Some(ast::IdentityKind::Always) => 'a',
                Some(ast::IdentityKind::ByDefault) => 'd',
                None => '\0',
            },
            attgenerated: if self.generated { 's' } else { '\0' },
            attisdropped: false,
            attislocal: true,
            attinhcount: 0,
            attcollation: self.ty.collation.0,
            attstattarget: None,
            attacl: None,
            attoptions: None,
            attfdwoptions: None,
            attmissingval: None,
        }
    }

    /// The values of [`Attribute::row`] in column order, in the form of the
    /// stored table. The types of the fields of the row decide the form.
    fn stored_values(&self, schema: &Schema, number: AttrNumber) -> Vec<Value> {
        row_values(&self.row(schema, number))
    }
}

/// The values of `row` in column order, in the form of the stored table.
fn row_values(row: &PgAttribute<String>) -> Vec<Value> {
    let mut values = Vec::new();
    row.write_values(&mut PrintedRow(&mut values));
    values
}

/// The values of `new` that differ from those of `old`, each with the
/// position of its column.
fn changed_values(old: Vec<Value>, new: Vec<Value>) -> Vec<(usize, Value)> {
    old.into_iter()
        .zip(new)
        .enumerate()
        .filter(|(_, (old, new))| old != new)
        .map(|(column, (_, new))| (column, new))
        .collect()
}

/// The attributes of the columns of `table`, in order.
pub(crate) fn table_attributes(table: &BTreeTable) -> Result<Vec<Attribute>> {
    table
        .columns()
        .iter()
        .map(Attribute::of_table_column)
        .collect()
}

/// The attributes of a sequence, which a statement reads as the row
/// `(last_value, log_cnt, is_called)`.
pub(crate) fn sequence_attributes() -> Vec<Attribute> {
    let sequence = crate::catalog_columns::typed_columns(
        "CREATE TABLE sequence_columns (last_value int8 NOT NULL, log_cnt int8 NOT NULL, \
         is_called bool NOT NULL)",
    );
    sequence
        .iter()
        .map(|column| Attribute::of_column(column).expect("the columns of a sequence have a type"))
        .collect()
}

/// A key of an index on a table.
pub(crate) enum AttributeKey<'a> {
    /// The column at `position` in the table, and the collation that the
    /// COLLATE of the key names.
    Column {
        position: usize,
        collation: Option<&'a ast::Name>,
    },
    /// An expression, as the schema bound it.
    Expression(&'a ast::Expr),
}

/// The attributes of the keys of an index on `table`, each with its name
/// in `names`. As ConstructTupleDescriptor of PostgreSQL does, the
/// attribute of a column key has the type and the dimensions of the
/// column, and the collation of the key. An expression key has the type, the type modifier and the
/// collation of the expression, and no dimensions.
pub(crate) fn index_attributes<'a>(
    schema: &Schema,
    table: &BTreeTable,
    keys: impl IntoIterator<Item = AttributeKey<'a>>,
    names: Vec<String>,
) -> Result<Vec<Attribute>> {
    keys.into_iter()
        .zip(names)
        .map(|(key, name)| {
            let attribute = match key {
                AttributeKey::Column {
                    position,
                    collation,
                } => {
                    let column = Attribute::of_column(&table.columns()[position])?;
                    Attribute {
                        ty: index_column_type(schema, column.ty, collation)?,
                        ..column
                    }
                }
                AttributeKey::Expression(expression) => Attribute {
                    name: String::new(),
                    ty: index_expression_type(schema, table, expression),
                    dimensions: 0,
                    not_null: false,
                    has_default: false,
                    identity: None,
                    generated: false,
                },
            };
            // FIXME(pg-catalog): PostgreSQL index attributes have no NOT NULL
            // constraint. The engine column of a key column has the one of
            // the table, so the row clears the flag.
            Ok(Attribute {
                name,
                not_null: false,
                ..attribute
            })
        })
        .collect()
}

/// The type of an index key on a column of type `ty`. `collation` is the
/// name in the COLLATE of the key.
/// Example: `CREATE INDEX ON t (s COLLATE "C")` sorts by "C", whatever the
/// collation of `s` is.
pub(crate) fn index_column_type(
    schema: &Schema,
    ty: ast::ValueType,
    collation: Option<&ast::Name>,
) -> Result<ast::ValueType> {
    let Some(collation) = collation else {
        return Ok(ty);
    };
    schema_state(schema)
        .expect("a loaded schema has the dialect's state")
        .typer()
        .typer()
        .type_with_collation(ty, collation)
}

/// exprType, exprTypmod and exprCollation of a bound index key.
pub(crate) fn index_expression_type(
    schema: &Schema,
    table: &BTreeTable,
    expression: &ast::Expr,
) -> ast::ValueType {
    schema_state(schema)
        .expect("a loaded schema has the dialect's state")
        .typer()
        .typer()
        .statement()
        .value_type(expression, &IndexedTable(table))
        .unwrap_or_else(|error| panic!("a bound key of an index has a type: {error}"))
}

/// The columns of a bound index key: those bound to [ast::TableInternalId::SELF_TABLE].
struct IndexedTable<'a>(&'a BTreeTable);

impl ast::ColumnTypes for IndexedTable<'_> {
    fn column_type(&self, table: ast::TableInternalId, column: usize) -> ast::ValueType {
        assert!(
            table.is_self_table(),
            "a key of an index reads only its table"
        );
        self.0.columns()[column]
            .value_type()
            .expect("each column of a table of a user has a type")
    }

    fn subquery_columns(&self, _: ast::TableInternalId) -> Vec<ast::ValueType> {
        unreachable!("a key of an index has no subquery")
    }

    fn column_level(&self, _: ast::TableInternalId) -> usize {
        0
    }

    fn subquery_outer_tables(&self, _: ast::TableInternalId) -> Vec<ast::TableInternalId> {
        unreachable!("a key of an index has no subquery")
    }
}

/// The names of the keys of the index of a constraint, from the name of
/// the column of each key. A name that an earlier key has gets the first
/// number that makes it different, as ChooseIndexColumnNames of PostgreSQL
/// does for an index.
///
/// FIXME(pg-catalog): PostgreSQL refuses a PRIMARY KEY that names a column
/// twice with 42701, so its keys have different names. tursopg accepts such
/// a key. A check that refuses it would replace this function.
pub(crate) fn unique_key_names(names: impl IntoIterator<Item = String>) -> Vec<String> {
    let mut unique: Vec<String> = Vec::new();
    for name in names {
        let name = if unique.contains(&name) {
            (1..)
                .map(|number| format!("{name}{number}"))
                .find(|numbered| !unique.contains(numbered))
                .expect("a number that no earlier key has exists")
        } else {
            name
        };
        unique.push(name);
    }
    unique
}

/// Emits the insert of the rows of `attributes`, the columns of the
/// relation whose oid is in `relation_oid_reg`. The first one gets the
/// number `first_number`, and each next one the next number.
pub(crate) fn emit_new_attributes(
    program: &mut ProgramBuilder,
    schema: &Schema,
    relation_oid_reg: usize,
    first_number: AttrNumber,
    attributes: &[Attribute],
) -> Result<()> {
    if attributes.is_empty() {
        return Ok(());
    }
    let writer = CatalogWriter::open_existing(program, schema, catalog::<PgAttribute>())?;
    let numbers = std::iter::successors(Some(first_number), |number| Some(number.next()));
    let mut rows = Vec::new();
    for (number, attribute) in numbers.zip(attributes) {
        let values = attribute.stored_values(schema, number);
        rows.push((number, values.clone()));
        let row = writer.alloc_row(program);
        program.emit_insn(Insn::NewRowid {
            cursor: writer.table_cursor(),
            rowid_reg: row.rowid,
            prev_largest_reg: 0,
        });
        program.emit_insn(Insn::Copy {
            src_reg: relation_oid_reg,
            dst_reg: row.column(ATTRELID_COLUMN),
            extra_amount: 0,
        });
        for (column, value) in values.into_iter().enumerate() {
            if column != ATTRELID_COLUMN {
                emit_stored_value(program, value, row.column(column));
            }
        }
        writer.insert(program, &row);
    }
    emit_catalog_apply(program, ColumnRowsAdded { rows }, vec![relation_oid_reg]);
    Ok(())
}

/// Emits the deletion of the rows of the columns of the relation with the
/// oid `relation_oid`, which the statement drops.
pub(crate) fn emit_drop_attributes(
    program: &mut ProgramBuilder,
    schema: &Schema,
    relation_oid: i64,
) -> Result<()> {
    let writer = CatalogWriter::open_existing(program, schema, catalog::<PgAttribute>())?;
    let relation_reg = emit_int_new_reg(program, relation_oid);
    writer.for_each_row(program, |program, row, next| {
        emit_skip_row_unless_equal(program, row.column(ATTRELID_COLUMN), relation_reg, next);
        writer.delete(program, row);
    });
    let oid = relation_oid;
    emit_catalog_apply(program, ColumnRowsDropped { oid }, vec![]);
    Ok(())
}

/// Emits the change of the row of `column`, the column `number` of the
/// table with the oid `table_oid`, which the statement drops, as
/// RemoveAttributeById of PostgreSQL makes it. The row stays, so each other
/// column keeps its number.
pub(crate) fn emit_dropped_column(
    program: &mut ProgramBuilder,
    schema: &Schema,
    table_oid: i64,
    number: AttrNumber,
    column: &Column,
) -> Result<()> {
    let row = Attribute::of_table_column(column)?.row(schema, number);
    let live = row_values(&row);
    let dropped = PgAttribute {
        attname: dropped_column_name(number),
        atttypid: 0,
        attnotnull: false,
        // RemoveAttrDefault clears the flag when the default goes away
        // with the column.
        atthasdef: false,
        atthasmissing: false,
        attgenerated: '\0',
        attisdropped: true,
        ..row
    };
    let mut values = changed_values(live, row_values(&dropped));
    // The struct holds no list of a user column, so the row loses its
    // privileges here.
    values.push((ATTACL_COLUMN, Value::Null));
    let changes = vec![(ColumnRef::Number(number), values)];
    emit_update_attributes(program, schema, table_oid, changes)
}

/// The column of a relation that a change of its row names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ColumnRef {
    /// The column with this number.
    Number(AttrNumber),
    /// The column with this name.
    Name(String),
}

/// New values for columns of the row of one column of a relation: each
/// with the position of its column in `pg_attribute`, in the form of the
/// stored table.
type AttributeChange = (ColumnRef, Vec<(usize, Value)>);

/// The change that gives the column `column` the name `name`.
pub(crate) fn renamed(column: ColumnRef, name: &str) -> AttributeChange {
    (
        column,
        vec![(ATTNAME_COLUMN, Value::build_text(name.to_string()))],
    )
}

/// The change that gives the column with the name `column` the privileges
/// `acl`: the text of `attacl`, or None for no list.
pub(crate) fn acl_set(column: &str, acl: Option<String>) -> AttributeChange {
    // The struct of the catalog holds only the lists of the built-in rows,
    // so the text of the list is the value.
    let acl = acl.map_or(Value::Null, Value::build_text);
    (
        ColumnRef::Name(column.to_string()),
        vec![(ATTACL_COLUMN, acl)],
    )
}

/// Emits the changes `changes` of the rows of the columns of the relation
/// with the oid `relation_oid`. A change of a column that has no row does
/// nothing.
pub(crate) fn emit_update_attributes(
    program: &mut ProgramBuilder,
    schema: &Schema,
    relation_oid: i64,
    changes: Vec<AttributeChange>,
) -> Result<()> {
    let changes: Vec<AttributeChange> = changes
        .into_iter()
        .filter(|(_, values)| !values.is_empty())
        .collect();
    if changes.is_empty() {
        return Ok(());
    }
    let writer = CatalogWriter::open_existing(program, schema, catalog::<PgAttribute>())?;
    let relation_reg = emit_int_new_reg(program, relation_oid);
    let oid = relation_oid;
    let in_memory = ColumnRowsChanged {
        oid,
        changes: changes.clone(),
    };
    let changes: Vec<_> = changes
        .into_iter()
        .map(|(column, values)| {
            let (key_column, key_reg) = match column {
                ColumnRef::Number(number) => {
                    (ATTNUM_COLUMN, emit_int_new_reg(program, number.stored()))
                }
                ColumnRef::Name(name) => (ATTNAME_COLUMN, program.emit_string8_new_reg(name)),
            };
            (key_column, key_reg, values)
        })
        .collect();
    writer.for_each_row(program, |program, row, next| {
        emit_skip_row_unless_equal(program, row.column(ATTRELID_COLUMN), relation_reg, next);
        for (key_column, key_reg, values) in changes {
            let other_column = program.allocate_label();
            emit_skip_row_unless_equal(program, row.column(key_column), key_reg, other_column);
            let changed: Vec<usize> = values.iter().map(|(column, _)| *column).collect();
            // A statement that gives a column the name of another column
            // of its relation does not get here: the engine refuses it.
            writer.update(program, row, &changed, |program| {
                for (column, value) in values {
                    emit_stored_value(program, value, row.column(column));
                }
            });
            program.emit_insn(Insn::Goto { target_pc: next });
            program.preassign_label_to_next_insn(other_column);
        }
    });
    emit_catalog_apply(program, in_memory, vec![]);
    Ok(())
}

/// Emits the changes of the rows of the columns of the table with the oid
/// `table_oid` for a statement that changes `old`, the table as the schema
/// has it, into `new`, without a change of the place of a column: a column
/// that differs gets its new values, and a column that `old` does not have
/// gets a row. `numbers` has the numbers of the columns of `new`.
pub(crate) fn emit_changed_table(
    program: &mut ProgramBuilder,
    schema: &Schema,
    table_oid: i64,
    old: &BTreeTable,
    new: &BTreeTable,
    numbers: &ColumnNumbers,
) -> Result<()> {
    let old_attributes = table_attributes(old)?;
    let new_attributes = table_attributes(new)?;
    let changes = old_attributes
        .iter()
        .zip(&new_attributes)
        .enumerate()
        .map(|(position, (old, new))| {
            let number = numbers.number(position);
            let values = changed_values(
                old.stored_values(schema, number),
                new.stored_values(schema, number),
            );
            (ColumnRef::Number(number), values)
        })
        .collect();
    emit_update_attributes(program, schema, table_oid, changes)?;
    if new_attributes.len() > old_attributes.len() {
        let table_reg = emit_int_new_reg(program, table_oid);
        emit_new_attributes(
            program,
            schema,
            table_reg,
            numbers.number(old_attributes.len()),
            &new_attributes[old_attributes.len()..],
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn number(stored: i64) -> AttrNumber {
        AttrNumber::from_stored(stored).unwrap()
    }

    #[test]
    fn a_dropped_column_leaves_the_numbers_of_the_others() {
        let columns = ColumnNumbers::of_new_relation(3).without(AttrNumber::FIRST);

        assert_eq!(columns.number(0), number(2));
        assert_eq!(columns.position(number(3)), Some(1));
        assert_eq!(columns.position(AttrNumber::FIRST), None);
        assert_eq!(columns.key_number(Some(1)), Some(number(3)));
        assert_eq!(columns.key_number(None), None);
        assert_eq!(columns.without(number(3)).last_number(), Some(number(3)));
    }

    #[test]
    fn an_added_column_gets_a_number_that_the_table_never_used() {
        let columns = ColumnNumbers::of_new_relation(2).without(number(2));

        let added = columns.with_added("t", "c").unwrap();

        assert_eq!(added.number(1), number(3));
        assert_eq!(added.last_number(), Some(number(3)));
        assert_eq!(
            ColumnNumbers::default()
                .with_added("t", "a")
                .unwrap()
                .number(0),
            number(1)
        );
    }

    #[test]
    fn a_table_uses_at_most_1600_numbers() {
        let full = ColumnNumbers::of_new_table(1600).unwrap();
        // The dropped column keeps its number.
        let with_a_drop = full.without(AttrNumber::FIRST);

        for refused in [
            ColumnNumbers::of_new_table(1601),
            full.with_added("t", "more"),
            with_a_drop.with_added("t", "more"),
        ] {
            let message = refused.unwrap_err().to_string();
            assert!(message.contains("tables can have at most 1600 columns"));
        }
        let almost_full = ColumnNumbers::of_new_table(1599).unwrap();
        assert!(almost_full.with_added("t", "last").is_ok());
    }

    #[test]
    fn the_name_of_the_row_of_a_dropped_column_is_taken() {
        let columns = ColumnNumbers::of_new_relation(2).without(number(2));

        let refused = columns.with_added("t", "........pg.dropped.2........");

        assert!(refused.unwrap_err().to_string().contains("already exists"));
        assert!(columns
            .with_added("t", "........pg.dropped.1........")
            .is_ok());
    }

    #[test]
    fn the_stored_rows_give_the_numbers_of_the_columns() {
        let row = |relation: i64, number: i64, name: &str, dropped: i64| {
            let int4 = if dropped == 1 { 0 } else { 23 };
            vec![
                Value::from_i64(relation),
                Value::from_i64(number),
                Value::build_text(name.to_string()),
                Value::from_i64(int4),
                Value::from_i64(-1),
                Value::from_i64(0),
                Value::from_i64(0),
                Value::from_i64(0),
                Value::from_i64(0),
                Value::build_text(String::new()),
                Value::build_text(String::new()),
                Value::from_i64(dropped),
                Value::Null,
            ]
        };
        let roles = RoleCatalog::default();
        let rows = [
            row(16384, 1, "........pg.dropped.1........", 1),
            row(16384, 2, "b", 0),
            row(16390, 1, "a", 0),
        ];

        let relations = columns_of_relations(&rows, &roles).unwrap();

        let table = &relations[&16384].numbers;
        assert_eq!(*table, ColumnNumbers::of_new_relation(2).without(number(1)));
        assert_eq!(relations[&16390].numbers, ColumnNumbers::of_new_relation(1));
        let names = |relation: i64| -> Vec<&str> {
            let attributes = &relations[&relation].attributes;
            attributes
                .iter()
                .map(|column| column.name.as_str())
                .collect()
        };
        assert_eq!(names(16384), ["b"]);
        assert_eq!(names(16390), ["a"]);

        let with_a_gap = [row(16384, 1, "a", 0), row(16384, 3, "c", 0)];
        assert!(matches!(
            columns_of_relations(&with_a_gap, &roles),
            Err(LimboError::Corrupt(_))
        ));
        let from_two = [row(16384, 2, "b", 0)];
        assert!(matches!(
            columns_of_relations(&from_two, &roles),
            Err(LimboError::Corrupt(_))
        ));
    }
}
