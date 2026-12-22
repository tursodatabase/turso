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
//! `attnum` is the number of the column, which is its position in the
//! relation. A statement that drops a column of a table gives the later
//! columns new numbers. PostgreSQL keeps a dropped column and its number
//! instead, with `attisdropped` set.
//!
//! `attacl` holds the privileges on the column, with role names, as
//! `relacl` of `pg_class` does. The relation catalog of [`crate::classes`]
//! loads them and writes them.
//!
//! The built-in rows are the rows of PostgreSQL 18 for its own relations.
//! A statement sees only those of the relations that `pg_class` shows, and
//! not the system columns, see [`hides_builtin_row`].

use turso_core::ast;
use turso_core::schema::{BTreeTable, Column, Schema};
use turso_core::{CmpInsFlags, CollationSeq, Insn, ProgramBuilder, Result, Value};
use turso_pg_catalog::{column_position, CatalogTable, PgAttribute, PgType};

use crate::catalog_columns::PrintedRow;
use crate::catalog_table::catalog;
use crate::catalog_writer::{
    emit_int_new_reg, emit_skip_row_unless_equal, emit_stored_value, CatalogWriter, Duplicates,
};
use crate::classes::{class_catalog, is_unfinished_table};
use crate::error::not_supported;
use crate::schema_state::schema_state;

const ATTRELID_COLUMN: usize = column_position(PgAttribute::COLUMNS, "attrelid");
const ATTNAME_COLUMN: usize = column_position(PgAttribute::COLUMNS, "attname");
const ATTNUM_COLUMN: usize = column_position(PgAttribute::COLUMNS, "attnum");
const ATTACL_COLUMN: usize = column_position(PgAttribute::COLUMNS, "attacl");

/// The query that reads the privileges on columns from the stored table of
/// `pg_attribute`, or None when the database has no such table.
pub(crate) fn column_acls_query(schema: &Schema) -> Option<String> {
    schema
        .has_table(turso_core::NamespaceId::ROOT, PgAttribute::NAME)
        .then(|| {
            format!(
                "SELECT attrelid, attname, attacl FROM {} WHERE attacl IS NOT NULL",
                PgAttribute::NAME
            )
        })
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
    dimensions: u32,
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
    fn row(&self, schema: &Schema, number: i64) -> PgAttribute<String> {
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
            attnum: i16::try_from(number).expect("the number of a column fits an int2"),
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
    fn stored_values(&self, schema: &Schema, number: i64) -> Vec<Value> {
        let mut values = Vec::new();
        self.row(schema, number)
            .write_values(&mut PrintedRow(&mut values));
        values
    }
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
    /// The column at this position in the table.
    Column(usize),
    /// An expression, as the schema bound it.
    Expression(&'a ast::Expr),
}

/// The attributes of the keys of an index on `table`, each with its name
/// in `names`. As ConstructTupleDescriptor of PostgreSQL does, the
/// attribute of a column key has the type and the dimensions of the
/// column, and an expression key has the type, the type modifier and the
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
                AttributeKey::Column(position) => Attribute::of_column(&table.columns()[position])?,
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

/// exprType, exprTypmod and exprCollation of a bound index key.
fn index_expression_type(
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
    first_number: i64,
    attributes: &[Attribute],
) -> Result<()> {
    if attributes.is_empty() {
        return Ok(());
    }
    let writer = CatalogWriter::open_existing(program, schema, catalog::<PgAttribute>())?;
    for (number, attribute) in (first_number..).zip(attributes) {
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
        for (column, value) in attribute
            .stored_values(schema, number)
            .into_iter()
            .enumerate()
        {
            if column != ATTRELID_COLUMN {
                emit_stored_value(program, value, row.column(column));
            }
        }
        writer.insert(program, &row);
    }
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
    Ok(())
}

/// Emits the changes of the rows of the table with the oid `table_oid`
/// after the statement drops its column with the number `column_number`:
/// the row of that column goes away, and each later column gets the number
/// before its own.
pub(crate) fn emit_dropped_column(
    program: &mut ProgramBuilder,
    schema: &Schema,
    table_oid: i64,
    column_number: i64,
) -> Result<()> {
    let writer = CatalogWriter::open_existing(program, schema, catalog::<PgAttribute>())?;
    let table_reg = emit_int_new_reg(program, table_oid);
    let number_reg = emit_int_new_reg(program, column_number);
    writer.for_each_row(program, |program, row, next| {
        emit_skip_row_unless_equal(program, row.column(ATTRELID_COLUMN), table_reg, next);
        let number_of_row_reg = row.column(ATTNUM_COLUMN);
        program.emit_insn(Insn::Lt {
            lhs: number_of_row_reg,
            rhs: number_reg,
            target_pc: next,
            flags: CmpInsFlags::default().jump_if_null(),
            collation: CollationSeq::for_internal_values(),
        });
        let later_column = program.allocate_label();
        program.emit_insn(Insn::Gt {
            lhs: number_of_row_reg,
            rhs: number_reg,
            target_pc: later_column,
            flags: CmpInsFlags::default(),
            collation: CollationSeq::for_internal_values(),
        });
        writer.delete(program, row);
        program.emit_insn(Insn::Goto { target_pc: next });

        // The new key can be equal to the key of a row that the loop has
        // not reached. That row gets a new key too before the statement
        // ends, so the new key is added without a check for a duplicate.
        program.preassign_label_to_next_insn(later_column);
        writer.update(
            program,
            row,
            &[ATTNUM_COLUMN],
            Duplicates::Allow,
            |program| {
                program.emit_insn(Insn::AddImm {
                    register: number_of_row_reg,
                    value: -1,
                });
            },
        );
    });
    Ok(())
}

/// The column of a relation that a change of its row names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ColumnRef {
    /// The column with this number.
    Number(i64),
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
    let changes: Vec<_> = changes
        .into_iter()
        .map(|(column, values)| {
            let (key_column, key_reg) = match column {
                ColumnRef::Number(number) => (ATTNUM_COLUMN, emit_int_new_reg(program, number)),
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
            writer.update(program, row, &changed, Duplicates::Refuse, |program| {
                for (column, value) in values {
                    emit_stored_value(program, value, row.column(column));
                }
            });
            program.emit_insn(Insn::Goto { target_pc: next });
            program.preassign_label_to_next_insn(other_column);
        }
    });
    Ok(())
}

/// Emits the changes of the rows of the columns of the table with the oid
/// `table_oid` for a statement that changes `old`, the table as the schema
/// has it, into `new`, without a change of the place of a column: a column
/// that differs gets its new values, and a column that `old` does not have
/// gets a row.
pub(crate) fn emit_changed_table(
    program: &mut ProgramBuilder,
    schema: &Schema,
    table_oid: i64,
    old: &BTreeTable,
    new: &BTreeTable,
) -> Result<()> {
    let old_attributes = table_attributes(old)?;
    let new_attributes = table_attributes(new)?;
    let changes = (1..)
        .zip(old_attributes.iter().zip(&new_attributes))
        .map(|(number, (old, new))| {
            let values = old
                .stored_values(schema, number)
                .into_iter()
                .zip(new.stored_values(schema, number))
                .enumerate()
                .filter(|(_, (old, new))| old != new)
                .map(|(column, (_, new))| (column, new))
                .collect();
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
            old_attributes.len() as i64 + 1,
            &new_attributes[old_attributes.len()..],
        )?;
    }
    Ok(())
}
