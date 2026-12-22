//! The rows of `pg_attribute`: one for each column of each relation of a
//! database.
//!
//! `pg_attribute` is a catalog of [`crate::catalog_table`]. A statement that
//! creates a relation inserts the rows of its columns next to its class row,
//! and the relation catalog of [`crate::classes`] keeps the rows of each
//! relation in memory as its [`Attributes`].
//!
//! The number of a column, `attnum`, is permanent. `ALTER TABLE ... DROP
//! COLUMN` keeps the row of the column and marks it as dropped, so no later
//! column gets its number. Example: after `t (a, b)` loses `a`, the column
//! `b` is the first column of the table in the schema of the engine and
//! still has the number 2. [`Attributes`] converts between the two.
//!
//! The rowid of a stored row has the oid of the relation and the number of
//! the column, so a statement finds a row without a scan.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, LazyLock};

use turso_core::ast;
use turso_core::schema::{BTreeTable, Column, RelationKind, Schema};
use turso_core::{Insn, LimboError, NamespaceId, Numeric, ProgramBuilder, Result, Value};
use turso_pg_catalog::errcodes::{ERRCODE_DUPLICATE_COLUMN, ERRCODE_TOO_MANY_COLUMNS};
use turso_pg_catalog::{column_position, CatalogTable, PgAttribute, PgType, PG_ATTRIBUTE};

use crate::acl::Acl;
use crate::catalog::role_oid_by_name;
use crate::catalog_table::catalog;
use crate::catalog_writer::{CatalogWriter, RowRegs};
use crate::error::sqlstate_error;
use crate::indexes::NewIndex;
use crate::roles::RoleCatalog;

/// The number of a column in its relation: `attnum`. It is not the position
/// of the column in the table, because a dropped column keeps its number.
/// Only [`Attributes`] converts one into the other. Where a catalog can also
/// name a whole object or an expression, which it stores as 0, the code has an
/// `Option` of this type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct AttrNumber(i64);

impl AttrNumber {
    pub(crate) const FIRST: Self = Self(1);
    const LAST: Self = Self(i16::MAX as i64);

    /// All the numbers in order, which the columns of a new relation get.
    pub(crate) fn all() -> impl Iterator<Item = Self> {
        (Self::FIRST.0..=Self::LAST.0).map(Self)
    }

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

/// A column of a relation: what its row in `pg_attribute` says.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Attribute {
    /// `attnum`.
    pub(crate) number: AttrNumber,
    pub(crate) name: String,
    pub(crate) value_type: ast::ValueType,
    pub(crate) dimensions: u32,
    pub(crate) not_null: bool,
    pub(crate) has_default: bool,
    pub(crate) identity: Option<ast::IdentityKind>,
    pub(crate) stored_generated: bool,
    /// The privileges that `GRANT` gave on the column: `attacl`. None without
    /// any, never an empty list. The privileges of the owner are in the list
    /// of the relation.
    pub(crate) acl: Option<Acl>,
}

impl Attribute {
    /// A column that only has a name and a type, such as one of an index.
    pub(crate) fn of_type(number: AttrNumber, name: String, value_type: ast::ValueType) -> Self {
        Self {
            number,
            name,
            value_type,
            dimensions: 0,
            not_null: false,
            has_default: false,
            identity: None,
            stored_generated: false,
            acl: None,
        }
    }

    fn of_table_column(number: AttrNumber, column: &Column) -> Self {
        let value_type = column
            .value_type()
            .expect("the typer gives each column of a PostgreSQL table its type");
        Self {
            dimensions: column.array_dimensions(),
            not_null: column.notnull(),
            has_default: (column.default.is_some() && column.identity.is_none())
                || column.is_stored_generated(),
            identity: column.identity,
            stored_generated: column.is_stored_generated(),
            ..Self::of_type(number, column.name.clone(), value_type)
        }
    }
}

/// PostgreSQL's `MaxHeapAttributeNumber`.
const MAX_TABLE_COLUMNS: i64 = 1600;

fn too_many_columns() -> LimboError {
    sqlstate_error(
        ERRCODE_TOO_MANY_COLUMNS,
        format!("tables can have at most {MAX_TABLE_COLUMNS} columns"),
        None,
    )
}

/// The columns of a relation in the order of their numbers, which is their
/// order in the schema of the engine.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Attributes {
    /// The columns that the relation has now.
    columns: Arc<[Attribute]>,
    /// The highest number that a column of the relation has or had:
    /// `relnatts`. None for a relation that never had a column.
    last_number: Option<AttrNumber>,
}

impl Attributes {
    /// The columns of a new relation, whose numbers start at 1.
    pub(crate) fn of_new_relation(columns: Vec<Attribute>) -> Self {
        assert!(
            AttrNumber::all()
                .zip(&columns)
                .all(|(number, column)| column.number == number),
            "the columns of a new relation have the numbers from 1"
        );
        Self {
            last_number: columns.last().map(|column| column.number),
            columns: columns.into(),
        }
    }

    pub(crate) fn of_new_table(table: &BTreeTable) -> Result<Self> {
        if table.columns().len() as i64 > MAX_TABLE_COLUMNS {
            return Err(too_many_columns());
        }
        Ok(Self::of_new_relation(
            AttrNumber::all()
                .zip(table.columns())
                .map(|(number, column)| Attribute::of_table_column(number, column))
                .collect(),
        ))
    }

    pub(crate) fn columns(&self) -> &[Attribute] {
        &self.columns
    }

    pub(crate) fn last_number(&self) -> Option<AttrNumber> {
        self.last_number
    }

    /// The number of the column at `position` in the schema.
    pub(crate) fn number(&self, position: usize) -> AttrNumber {
        self.columns[position].number
    }

    /// The number of the column `name`. None when the relation has no such
    /// column.
    pub(crate) fn number_of(&self, name: &str) -> Option<AttrNumber> {
        self.columns
            .iter()
            .find(|column| column.name == name)
            .map(|column| column.number)
    }

    /// The position in the schema of the column with the number `number`.
    /// None when the relation has no such column.
    pub(crate) fn position(&self, number: AttrNumber) -> Option<usize> {
        self.columns
            .binary_search_by_key(&number, |column| column.number)
            .ok()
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

    /// The name of the column with the number `number`.
    pub(crate) fn name_of(&self, number: AttrNumber) -> Option<&str> {
        let position = self.position(number)?;
        Some(&self.columns[position].name)
    }

    /// The privileges on the column `name`.
    pub(crate) fn acl_of(&self, name: &str) -> Option<&Acl> {
        self.columns
            .iter()
            .find(|column| column.name == name)
            .and_then(|column| column.acl.as_ref())
    }

    /// Calls `change` with the name and the privileges of each column. A
    /// column without a list has an empty one here, and a column whose list
    /// is empty after the change has none, as in PostgreSQL.
    pub(crate) fn change_acls(&mut self, mut change: impl FnMut(&str, &mut Acl)) {
        for column in Arc::make_mut(&mut self.columns) {
            let mut acl = column.acl.take().unwrap_or_default();
            change(&column.name, &mut acl);
            column.acl = (!acl.is_empty()).then_some(acl);
        }
    }

    /// The columns after the statement adds `column`, which gets the next
    /// number that no column of the table had. `table` is the name of the
    /// table.
    pub(crate) fn with_added(&self, table: &str, column: &Column) -> Result<Self> {
        let last_number = self.last_number.map_or(AttrNumber::FIRST, AttrNumber::next);
        // The dropped columns count too, as in PostgreSQL.
        if last_number.stored() > MAX_TABLE_COLUMNS {
            return Err(too_many_columns());
        }
        let added = Attribute::of_table_column(last_number, column);
        self.refuse_name_of_dropped_column(table, &added.name)?;
        Ok(Self {
            columns: self.columns.iter().cloned().chain([added]).collect(),
            last_number: Some(last_number),
        })
    }

    /// The columns after the statement drops the column `number`.
    pub(crate) fn without(&self, number: AttrNumber) -> Self {
        Self {
            columns: self
                .columns
                .iter()
                .filter(|column| column.number != number)
                .cloned()
                .collect(),
            last_number: self.last_number,
        }
    }

    /// The columns after the column `number` gets the name `name`.
    /// `table` is the name of the table.
    pub(crate) fn with_name(&self, table: &str, number: AttrNumber, name: &str) -> Result<Self> {
        self.refuse_name_of_dropped_column(table, name)?;
        let mut columns = self.columns.to_vec();
        for column in columns.iter_mut().filter(|column| column.number == number) {
            column.name = name.to_string();
        }
        Ok(Self {
            columns: columns.into(),
            last_number: self.last_number,
        })
    }

    /// Fails when `name`, the new name of a column of the table `table`, is
    /// the name that the row of a dropped column has.
    fn refuse_name_of_dropped_column(&self, table: &str, name: &str) -> Result<()> {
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
        AttrNumber::all().take_while(|number| Some(*number) <= self.last_number)
    }

    /// Fails unless these are the columns of `table`, the table of the schema
    /// with the name `relname`. The text of a table and its rows are two
    /// copies of its columns, so a difference is corruption. Only the rows
    /// have the privileges.
    pub(crate) fn check_table(&self, relname: &str, table: &BTreeTable) -> Result<()> {
        let agrees = self.columns.len() == table.columns().len()
            && self
                .columns
                .iter()
                .zip(table.columns())
                .all(|(stored, column)| {
                    let of_text = Attribute {
                        acl: stored.acl.clone(),
                        ..Attribute::of_table_column(stored.number, column)
                    };
                    *stored == of_text
                });
        if agrees {
            return Ok(());
        }
        Err(LimboError::Corrupt(format!(
            "the rows of {} for the table \"{relname}\" are not its columns: {:?}",
            PgAttribute::NAME,
            self.columns
        )))
    }
}

const ATTRELID: usize = position_of("attrelid");
const ATTNAME: usize = position_of("attname");
const ATTTYPID: usize = position_of("atttypid");
const ATTLEN: usize = position_of("attlen");
const ATTNUM: usize = position_of("attnum");
const ATTTYPMOD: usize = position_of("atttypmod");
const ATTNDIMS: usize = position_of("attndims");
const ATTBYVAL: usize = position_of("attbyval");
const ATTALIGN: usize = position_of("attalign");
const ATTSTORAGE: usize = position_of("attstorage");
const ATTCOMPRESSION: usize = position_of("attcompression");
const ATTNOTNULL: usize = position_of("attnotnull");
const ATTHASDEF: usize = position_of("atthasdef");
const ATTHASMISSING: usize = position_of("atthasmissing");
const ATTIDENTITY: usize = position_of("attidentity");
const ATTGENERATED: usize = position_of("attgenerated");
const ATTISDROPPED: usize = position_of("attisdropped");
const ATTISLOCAL: usize = position_of("attislocal");
const ATTINHCOUNT: usize = position_of("attinhcount");
const ATTCOLLATION: usize = position_of("attcollation");
const ATTACL: usize = position_of("attacl");

const fn position_of(name: &str) -> usize {
    column_position(PgAttribute::COLUMNS, name)
}

/// The query that reads the stored rows in the order of their keys. None when
/// the database has no stored table of `pg_attribute`.
pub(crate) fn schema_state_query(schema: &Schema) -> Option<String> {
    schema
        .has_table(NamespaceId::ROOT, PgAttribute::NAME)
        .then(|| {
            format!(
                "SELECT attrelid, attnum, attname, atttypid, atttypmod, attcollation, attndims, \
                 attnotnull, atthasdef, attidentity, attgenerated, attisdropped, attacl \
                 FROM {} ORDER BY attrelid, attnum",
                PgAttribute::NAME
            )
        })
}

/// The columns of the built-in relation with the oid `oid`.
pub(crate) fn of_builtin_relation(oid: u32) -> Attributes {
    static RELATIONS: LazyLock<BTreeMap<u32, Attributes>> = LazyLock::new(|| {
        PG_ATTRIBUTE
            .chunk_by(|a, b| a.attrelid == b.attrelid)
            .map(|rows| {
                let columns = rows
                    .iter()
                    .filter(|row| row.attnum > 0)
                    .map(|row| Attribute {
                        dimensions: u32::try_from(row.attndims)
                            .expect("a number of dimensions is not negative"),
                        not_null: row.attnotnull,
                        acl: row.attacl.map(Acl::of_builtin_row),
                        ..Attribute::of_type(
                            AttrNumber::from_stored(i64::from(row.attnum))
                                .expect("a column of a catalog has a number above 0"),
                            row.attname.to_string(),
                            ast::ValueType {
                                ty: ast::DialectType {
                                    id: ast::TypeId(row.atttypid),
                                    modifier: ast::TypeMod(row.atttypmod),
                                },
                                collation: ast::CollationId(row.attcollation),
                            },
                        )
                    })
                    .collect();
                (rows[0].attrelid, Attributes::of_new_relation(columns))
            })
            .collect()
    });
    RELATIONS.get(&oid).cloned().unwrap_or_default()
}

/// Whether a statement does not see `row`, a built-in row of `pg_attribute`:
/// the row of a relation that `pg_class` does not show.
pub(crate) fn hides_builtin_row(schema: &Schema, row: &[Value]) -> bool {
    let class = crate::classes::class_catalog(schema)
        .zip(row[ATTRELID].as_int())
        .and_then(|(catalog, oid)| catalog.get_by_oid(oid));
    class.is_none()
}

/// Whether a statement does not see `row`, a stored row of `pg_attribute`.
/// The query of `CREATE TABLE ... AS` does not see the columns of the table
/// that its statement creates.
pub(crate) fn hides_stored_row(schema: &Schema, row: &[Value]) -> bool {
    crate::classes::class_catalog(schema)
        .zip(row[ATTRELID].as_int())
        .is_some_and(|(catalog, oid)| {
            catalog.get_by_oid(oid).is_some_and(|class| {
                matches!(
                    class.relkind,
                    RelationKind::Table | RelationKind::MaterializedView
                )
            }) && !catalog.schema_has(schema, oid)
        })
}

/// The columns of each relation, by the oid of the relation, from `rows`, the
/// rows that [`schema_state_query`] read. `roles` has the roles that the
/// privileges name.
pub(crate) fn columns_of_relations(
    rows: &[Vec<Value>],
    roles: &RoleCatalog,
) -> Result<BTreeMap<i64, Attributes>> {
    let mut relations = BTreeMap::new();
    let mut rows = rows
        .iter()
        .map(|row| stored_attribute(row, roles))
        .collect::<Result<Vec<_>>>()?
        .into_iter()
        .peekable();
    while let Some(first) = rows.peek() {
        let relation_oid = first.relation_oid;
        let mut columns = Vec::new();
        let mut last_number = None;
        while let Some(row) = rows.next_if(|row| row.relation_oid == relation_oid) {
            // The row of a dropped column stays, so the numbers have no gap.
            let number = last_number.map_or(AttrNumber::FIRST, AttrNumber::next);
            if row.attribute.number != number {
                return Err(LimboError::Corrupt(format!(
                    "{} has no row for the column {number} of the relation {relation_oid}",
                    PgAttribute::NAME
                )));
            }
            last_number = Some(number);
            if !row.dropped {
                columns.push(row.attribute);
            }
        }
        let attributes = Attributes {
            columns: columns.into(),
            last_number,
        };
        relations.insert(relation_oid, attributes);
    }
    Ok(relations)
}

/// The relations and columns in the rows of `pg_class` and `pg_attribute`
/// that a load or a log replay gives, before [`crate::classes::ClassCatalog`]
/// can be built. A table is built from them without SQL.
#[derive(Debug, Clone, Default)]
pub(crate) struct StoredRelations {
    names: BTreeMap<i64, (NamespaceId, String)>,
    /// By the oid of the relation and the number. None for a dropped column.
    columns: BTreeMap<(i64, AttrNumber), Option<Attribute>>,
}

impl StoredRelations {
    pub(crate) fn of_classes(classes: &crate::classes::ClassCatalog) -> Self {
        let mut relations = Self::default();
        for class in classes.classes() {
            relations
                .names
                .insert(class.oid, (class.relnamespace, class.relname.clone()));
            for column in class.columns.columns() {
                relations
                    .columns
                    .insert((class.oid, column.number), Some(column.clone()));
            }
        }
        relations
    }

    pub(crate) fn apply(&mut self, row: &turso_core::dialect::SchemaStateRow) -> Result<()> {
        let corrupt = || LimboError::Corrupt(format!("the log has an invalid row: {row:?}"));
        if row.table == turso_pg_catalog::PgClass::NAME {
            self.names.remove(&row.rowid);
            if let Some(values) = &row.values {
                let relation = crate::classes::stored_relation_name(values).ok_or_else(corrupt)?;
                self.names.insert(row.rowid, relation);
            }
        } else if row.table == PgAttribute::NAME {
            let number = AttrNumber::from_stored(row.rowid % 65536).ok_or_else(corrupt)?;
            let key = (row.rowid / 65536, number);
            self.columns.remove(&key);
            if let Some(values) = &row.values {
                let positions = [
                    ATTRELID,
                    ATTNUM,
                    ATTNAME,
                    ATTTYPID,
                    ATTTYPMOD,
                    ATTCOLLATION,
                    ATTNDIMS,
                    ATTNOTNULL,
                    ATTHASDEF,
                    ATTIDENTITY,
                    ATTGENERATED,
                    ATTISDROPPED,
                ];
                // The privileges name roles, which a replay does not have.
                let stored: Vec<Value> = positions
                    .iter()
                    .map(|position| values.get(*position).cloned().ok_or_else(corrupt))
                    .chain([Ok(Value::Null)])
                    .collect::<Result<_>>()?;
                let stored = stored_attribute(&stored, &RoleCatalog::default())?;
                self.columns
                    .insert(key, (!stored.dropped).then_some(stored.attribute));
            }
        }
        Ok(())
    }

    /// The live columns of the relation `name`.
    pub(crate) fn columns_of(&self, namespace: NamespaceId, name: &str) -> Option<Vec<Attribute>> {
        let oid = self
            .names
            .iter()
            .find(|(_, (other, relname))| *other == namespace && relname == name)
            .map(|(oid, _)| *oid)?;
        Some(
            self.columns
                .range((oid, AttrNumber::FIRST)..)
                .take_while(|((other, _), _)| *other == oid)
                .filter_map(|(_, column)| column.clone())
                .collect(),
        )
    }
}

/// A row that [`schema_state_query`] read.
struct StoredAttribute {
    relation_oid: i64,
    attribute: Attribute,
    dropped: bool,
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
    let number = AttrNumber::from_stored(integer(number)?).ok_or_else(corrupt)?;
    let attribute = Attribute {
        number,
        name: name.as_str().to_string(),
        value_type: ast::ValueType {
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
        stored_generated: match generated.as_str() {
            "" => false,
            "s" => true,
            _ => return Err(corrupt()),
        },
        acl: match acl {
            Value::Null => None,
            Value::Text(acl) => Some(
                Acl::parse_display(acl.as_str(), &|name| role_oid_by_name(roles, name))
                    .filter(|acl| !acl.is_empty())
                    .ok_or_else(corrupt)?,
            ),
            _ => return Err(corrupt()),
        },
    };
    Ok(StoredAttribute {
        relation_oid: integer(relation_oid)?,
        attribute,
        dropped: flag(dropped)?,
    })
}

/// Emits the insert of the rows of `attributes`, the columns of a new
/// relation. `relation_oid_reg` holds the oid of the relation.
pub(crate) fn emit_new_attributes(
    program: &mut ProgramBuilder,
    schema: &Schema,
    relation_oid_reg: usize,
    attributes: &Attributes,
) -> Result<()> {
    let writer = CatalogWriter::open_existing(program, schema, catalog::<PgAttribute>())?;
    for attribute in attributes.columns() {
        emit_new_attribute(program, schema, &writer, relation_oid_reg, attribute);
    }
    Ok(())
}

/// Emits the insert of the row of `attribute`, the column that the statement
/// adds to the table with the oid `table_oid`.
pub(crate) fn emit_added_attribute(
    program: &mut ProgramBuilder,
    schema: &Schema,
    table_oid: i64,
    attribute: &Attribute,
) -> Result<()> {
    let writer = CatalogWriter::open_existing(program, schema, catalog::<PgAttribute>())?;
    let table_oid_reg = program.alloc_register();
    program.emit_int(table_oid, table_oid_reg);
    emit_new_attribute(program, schema, &writer, table_oid_reg, attribute);
    Ok(())
}

/// Emits the deletion of the rows of the relation with the oid
/// `relation_oid`, which the statement drops. `attributes` has its columns.
pub(crate) fn emit_delete_attributes(
    program: &mut ProgramBuilder,
    schema: &Schema,
    relation_oid: i64,
    attributes: &Attributes,
) -> Result<()> {
    let writer = CatalogWriter::open_existing(program, schema, catalog::<PgAttribute>())?;
    for number in attributes.all_numbers() {
        let row = seek_attribute(program, &writer, relation_oid, number);
        writer.delete(program, &row);
    }
    Ok(())
}

/// Emits the change of the row of a column that the statement drops, as
/// PostgreSQL's `RemoveAttributeById` makes it.
pub(crate) fn emit_dropped_attribute(
    program: &mut ProgramBuilder,
    schema: &Schema,
    table_oid: i64,
    number: AttrNumber,
) -> Result<()> {
    let writer = CatalogWriter::open_existing(program, schema, catalog::<PgAttribute>())?;
    let row = seek_attribute(program, &writer, table_oid, number);
    let integers = [
        (ATTTYPID, 0),
        (ATTNOTNULL, 0),
        (ATTHASDEF, 0),
        (ATTHASMISSING, 0),
        (ATTISDROPPED, 1),
    ];
    let texts = [
        (ATTNAME, dropped_column_name(number)),
        (ATTGENERATED, String::new()),
    ];
    let changed: Vec<usize> = integers
        .iter()
        .map(|(column, _)| *column)
        .chain(texts.iter().map(|(column, _)| *column))
        .chain([ATTACL])
        .collect();
    writer.update(program, &row, &changed, |program| {
        for (column, value) in integers {
            program.emit_int(value, row.column(column));
        }
        for (column, value) in texts {
            let dest = row.column(column);
            program.emit_insn(Insn::String8 { value, dest });
        }
        emit_text_or_null(program, None, row.column(ATTACL));
    });
    Ok(())
}

/// The name in the row of the dropped column `number`.
fn dropped_column_name(number: AttrNumber) -> String {
    format!("........pg.dropped.{number}........")
}

/// Emits the change of the name of a column.
pub(crate) fn emit_renamed_attribute(
    program: &mut ProgramBuilder,
    schema: &Schema,
    table_oid: i64,
    number: AttrNumber,
    name: &str,
) -> Result<()> {
    emit_set_text(program, schema, table_oid, number, ATTNAME, Some(name))
}

/// Emits the change of `attacl` of a column to `acl`, None for no list.
pub(crate) fn emit_set_attribute_acl(
    program: &mut ProgramBuilder,
    schema: &Schema,
    relation_oid: i64,
    number: AttrNumber,
    acl: Option<&str>,
) -> Result<()> {
    emit_set_text(program, schema, relation_oid, number, ATTACL, acl)
}

fn emit_set_text(
    program: &mut ProgramBuilder,
    schema: &Schema,
    relation_oid: i64,
    number: AttrNumber,
    column: usize,
    value: Option<&str>,
) -> Result<()> {
    let writer = CatalogWriter::open_existing(program, schema, catalog::<PgAttribute>())?;
    let row = seek_attribute(program, &writer, relation_oid, number);
    writer.update(program, &row, &[column], |program| {
        emit_text_or_null(program, value, row.column(column))
    });
    Ok(())
}

fn emit_text_or_null(program: &mut ProgramBuilder, value: Option<&str>, dest: usize) {
    program.emit_insn(match value {
        Some(value) => Insn::String8 {
            value: value.to_string(),
            dest,
        },
        None => Insn::Null {
            dest,
            dest_end: None,
        },
    });
}

/// Emits the insert of the row of `attribute`. `relation_oid_reg` holds the
/// oid of its relation. The columns that the row does not get stay NULL, as
/// in PostgreSQL.
fn emit_new_attribute(
    program: &mut ProgramBuilder,
    schema: &Schema,
    writer: &CatalogWriter,
    relation_oid_reg: usize,
    attribute: &Attribute,
) {
    let row = writer.alloc_row(program);
    for (dst_reg, scale) in [(row.column(ATTRELID), 1), (row.rowid, ROWIDS_OF_A_RELATION)] {
        let scale_reg = program.alloc_register();
        program.emit_int(scale, scale_reg);
        program.emit_insn(Insn::Multiply {
            lhs: relation_oid_reg,
            rhs: scale_reg,
            dest: dst_reg,
        });
    }
    program.emit_insn(Insn::AddImm {
        register: row.rowid,
        value: attribute.number.stored(),
    });

    let ast::ValueType { ty, collation } = attribute.value_type;
    let state = crate::schema_state::schema_state(schema);
    let stored_type = state.and_then(|state| state.types.by_oid(ty.id.0));
    let pg_type = match stored_type {
        Some(stored) => stored.as_ref(),
        None => *PgType::by_oid(ty.id.0).expect("the type of a column is in pg_type"),
    };
    let integers = [
        (ATTTYPID, i64::from(ty.id.0)),
        (ATTLEN, i64::from(pg_type.typlen)),
        (ATTNUM, attribute.number.stored()),
        (ATTTYPMOD, i64::from(ty.modifier.0)),
        (ATTNDIMS, i64::from(attribute.dimensions)),
        (ATTBYVAL, i64::from(pg_type.typbyval)),
        (ATTNOTNULL, i64::from(attribute.not_null)),
        (ATTHASDEF, i64::from(attribute.has_default)),
        (ATTHASMISSING, 0),
        (ATTISDROPPED, 0),
        (ATTISLOCAL, 1),
        (ATTINHCOUNT, 0),
        (ATTCOLLATION, i64::from(collation.0)),
    ];
    for (column, value) in integers {
        program.emit_int(value, row.column(column));
    }
    let identity = match attribute.identity {
        Some(ast::IdentityKind::Always) => "a",
        Some(ast::IdentityKind::ByDefault) => "d",
        None => "",
    };
    let texts = [
        (ATTNAME, attribute.name.clone()),
        (ATTALIGN, pg_type.typalign.to_string()),
        (ATTSTORAGE, pg_type.typstorage.to_string()),
        (ATTCOMPRESSION, String::new()),
        (ATTIDENTITY, identity.to_string()),
        (
            ATTGENERATED,
            if attribute.stored_generated { "s" } else { "" }.to_string(),
        ),
    ];
    for (column, value) in texts {
        let dest = row.column(column);
        program.emit_insn(Insn::String8 { value, dest });
    }
    writer.insert(program, &row);
}

/// The rowid of the row of the column `number` of the relation `oid` is
/// `oid * ROWIDS_OF_A_RELATION + number`. An attnum has 16 bits.
const ROWIDS_OF_A_RELATION: i64 = 1 << 16;

/// Moves the table cursor of `writer` to the row of a column and reads it.
fn seek_attribute(
    program: &mut ProgramBuilder,
    writer: &CatalogWriter,
    relation_oid: i64,
    number: AttrNumber,
) -> RowRegs {
    let rowid_reg = program.alloc_register();
    program.emit_int(
        relation_oid * ROWIDS_OF_A_RELATION + number.stored(),
        rowid_reg,
    );
    writer.seek_row(
        program,
        rowid_reg,
        format!(
            "{} has no row for the column {number} of the relation {relation_oid}",
            PgAttribute::NAME
        ),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::acl::Privileges;
    use crate::functions::lsyscache::INT8OID;

    const OWNER: i64 = 10;
    const READER: i64 = 16385;
    const SECOND: AttrNumber = AttrNumber(2);
    const THIRD: AttrNumber = AttrNumber(3);

    fn columns() -> Attributes {
        let value_type = ast::ValueType {
            ty: ast::DialectType::plain(ast::TypeId(INT8OID)),
            collation: ast::CollationId::NONE,
        };
        Attributes::of_new_relation(
            AttrNumber::all()
                .zip(["a", "b", "c"])
                .map(|(number, name)| Attribute::of_type(number, name.to_string(), value_type))
                .collect(),
        )
    }

    #[test]
    fn a_dropped_column_leaves_the_numbers_of_the_others() {
        let columns = columns().without(AttrNumber::FIRST);

        assert_eq!(columns.number(0), SECOND);
        assert_eq!(columns.number_of("c"), Some(THIRD));
        assert_eq!(columns.name_of(THIRD), Some("c"));
        assert_eq!(columns.position(THIRD), Some(1));
        assert_eq!(columns.position(AttrNumber::FIRST), None);
        assert_eq!(columns.without(THIRD).last_number(), Some(THIRD));
    }

    #[test]
    fn a_renamed_column_keeps_its_privileges() {
        let mut columns = columns();
        columns.change_acls(|name, acl| {
            if name == "b" {
                acl.grant(READER, Privileges::SELECT, OWNER);
            }
        });

        let renamed = columns.with_name("t", SECOND, "z").unwrap();

        assert_eq!(renamed.acl_of("z"), columns.acl_of("b"));
        assert!(renamed.acl_of("z").is_some());
        assert_eq!(renamed.acl_of("a"), None);
    }

    #[test]
    fn a_column_whose_privileges_are_all_revoked_has_no_list() {
        let mut columns = columns();
        columns.change_acls(|_, acl| acl.grant(READER, Privileges::SELECT, OWNER));
        assert!(columns.acl_of("a").is_some());

        columns.change_acls(|_, acl| acl.revoke(READER, Privileges::SELECT, OWNER));

        assert!(columns.columns().iter().all(|column| column.acl.is_none()));
    }
}
