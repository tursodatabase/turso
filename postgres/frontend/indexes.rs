//! The rows of `pg_index`: one for each index of a database.
//!
//! `pg_index` is a catalog of [`crate::catalog_table`]. A statement that
//! creates an index inserts a row in its stored table next to the class row
//! of the index, and a statement that drops an index deletes the row. The
//! load of the schema state reads `indexrelid` and `indrelid` of each row,
//! which say which table an index is on.
//!
//! `pg_index` has no `oid` column. Its key is `indexrelid`, the oid of the
//! index, and the rowid of a stored row is that oid, so a statement finds
//! the row of an index without a scan.
//!
//! `indkey` has the number of each key column, and 0 for an expression. The
//! number of a column never changes, see [`crate::attributes`].
//!
//! `indexprs` and `indpred` are of the type `pg_node_tree` in PostgreSQL: a
//! form that only the server reads, and that `pg_get_expr` prints. The
//! engine keeps the expressions and the predicate of an index in the SQL of
//! the index, and changes that SQL when a column gets a new name. So the
//! stored form here only names the index: `{"indexprs":<oid>}` and
//! `{"indpred":<oid>}`. `pg_get_expr` reads it and prints what the index
//! has now (`crate::catalog::index_expression_text`).

use std::sync::Arc;

use serde::{Deserialize, Serialize};
use turso_core::schema::Schema;
use turso_core::{CatalogApply, Insn, LimboError, Numeric, ProgramBuilder, Result, Value};
use turso_pg_catalog::{column_position, CatalogTable, PgIndex};

use crate::attributes::AttrNumber;
use crate::catalog_table::catalog;
use crate::catalog_writer::{emit_oid_reference, CatalogWriter};
use crate::schema_state::{change_schema_state, emit_catalog_apply};

const INDEXRELID_COLUMN: usize = 0;
const INDRELID_COLUMN: usize = 1;
const INDNATTS_COLUMN: usize = 2;
const INDNKEYATTS_COLUMN: usize = 3;
const INDISUNIQUE_COLUMN: usize = 4;
const INDNULLSNOTDISTINCT_COLUMN: usize = 5;
const INDISPRIMARY_COLUMN: usize = 6;
const INDISEXCLUSION_COLUMN: usize = 7;
const INDIMMEDIATE_COLUMN: usize = 8;
const INDISCLUSTERED_COLUMN: usize = 9;
const INDISVALID_COLUMN: usize = 10;
const INDCHECKXMIN_COLUMN: usize = 11;
const INDISREADY_COLUMN: usize = 12;
const INDISLIVE_COLUMN: usize = 13;
const INDISREPLIDENT_COLUMN: usize = 14;
const INDKEY_COLUMN: usize = 15;
const INDCOLLATION_COLUMN: usize = 16;
const INDCLASS_COLUMN: usize = 17;
const INDOPTION_COLUMN: usize = 18;
const INDEXPRS_COLUMN: usize = 19;
const INDPRED_COLUMN: usize = 20;

/// `INDOPTION_DESC` of PostgreSQL: the column is in descending order.
const INDOPTION_DESC: i64 = 1;
/// `INDOPTION_NULLS_FIRST` of PostgreSQL: NULLs are first.
const INDOPTION_NULLS_FIRST: i64 = 2;

/// What a statement that creates an index says about it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NewIndex {
    pub(crate) unique: bool,
    pub(crate) primary: bool,
    pub(crate) columns: Vec<NewIndexColumn>,
    /// Whether the index has a `WHERE` clause.
    pub(crate) partial: bool,
}

/// A key column of a new index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct NewIndexColumn {
    /// The position of the column in the table, None for an expression.
    pub(crate) position: Option<usize>,
    pub(crate) descending: bool,
    pub(crate) nulls_first: bool,
    pub(crate) key_type: KeyType,
}

/// A key's type and collation oids: those of its table column, or those of
/// its expression.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct KeyType {
    type_oid: u32,
    collation: u32,
}

impl KeyType {
    pub(crate) fn of_column(column: &turso_core::schema::Column) -> KeyType {
        KeyType::of_value_type(
            column
                .value_type()
                .expect("each column of a table of a user has a type"),
        )
    }

    pub(crate) fn of_value_type(ty: turso_core::ast::ValueType) -> KeyType {
        KeyType {
            type_oid: ty.ty.id.0,
            collation: ty.collation.0,
        }
    }
}

/// The stored form of `indexprs` or `indpred`: the oid of the index that
/// has the expressions or the predicate.
#[derive(Serialize, Deserialize)]
pub(crate) enum StoredExpression {
    #[serde(rename = "indexprs")]
    Expressions(i64),
    #[serde(rename = "indpred")]
    Predicate(i64),
}

impl StoredExpression {
    /// None when `stored` is not this form.
    pub(crate) fn parse(stored: &str) -> Option<StoredExpression> {
        serde_json::from_str(stored).ok()
    }
}

/// The key of an index: what the frontend keeps of its row in `pg_index`. An
/// index on a table without SQL text is built from it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct IndexKey {
    /// `indisprimary`: whether the index is of a PRIMARY KEY constraint.
    pub(crate) primary: bool,
    /// `indisunique`.
    pub(crate) unique: bool,
    /// The number of each key column, None for an expression: `indkey`.
    pub(crate) numbers: Vec<Option<AttrNumber>>,
    /// The order of each key column: `indoption`.
    pub(crate) orders: Vec<KeyOrder>,
}

/// The order of a key column of an index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct KeyOrder {
    pub(crate) descending: bool,
    pub(crate) nulls_first: bool,
}

impl IndexKey {
    /// The key of the new index `index`, whose `indkey` is `numbers`.
    pub(crate) fn of_new(index: &NewIndex, numbers: Vec<Option<AttrNumber>>) -> Self {
        Self {
            primary: index.primary,
            unique: index.unique,
            numbers,
            orders: index
                .columns
                .iter()
                .map(|column| KeyOrder {
                    descending: column.descending,
                    nulls_first: column.nulls_first,
                })
                .collect(),
        }
    }
}

/// The columns of `pg_index` that the frontend keeps, in the order that
/// [`index_table_and_key`] reads them.
const KEPT_COLUMNS: [&str; 6] = [
    "indexrelid",
    "indrelid",
    "indisprimary",
    "indkey",
    "indisunique",
    "indoption",
];

/// The query that reads the index, the table and the key of each row of
/// the stored table of `pg_index`, or None when the database has no such
/// table.
pub(crate) fn schema_state_query(schema: &Schema) -> Option<String> {
    schema
        .has_table(turso_core::NamespaceId::ROOT, PgIndex::NAME)
        .then(|| format!("SELECT {} FROM {}", KEPT_COLUMNS.join(", "), PgIndex::NAME))
}

/// [`index_table_and_key`] of a whole stored row of `pg_index` with the rowid
/// `oid`, as a log replay gives it. The record has NULL for `indexrelid`,
/// which is the rowid.
pub(crate) fn stored_index_table_and_key(oid: i64, row: &[Value]) -> Result<(i64, IndexKey)> {
    let kept = KEPT_COLUMNS
        .iter()
        .map(|name| match column_position(PgIndex::COLUMNS, name) {
            INDEXRELID_COLUMN => Some(Value::from_i64(oid)),
            column => row.get(column).cloned(),
        })
        .collect::<Option<Vec<_>>>()
        .ok_or_else(|| {
            LimboError::Corrupt(format!("{} has an invalid row: {row:?}", PgIndex::NAME))
        })?;
    let (_, table, key) = index_table_and_key(&kept)?;
    Ok((table, key))
}

/// The oid of the index, the oid of its table and its key of `row`, a row
/// that [`schema_state_query`] read. Stored rows are input from disk, so an
/// invalid row is corruption.
pub(crate) fn index_table_and_key(row: &[Value]) -> Result<(i64, i64, IndexKey)> {
    let corrupt = || LimboError::Corrupt(format!("{} has an invalid row: {row:?}", PgIndex::NAME));
    let [Value::Numeric(Numeric::Integer(index)), Value::Numeric(Numeric::Integer(table)), Value::Numeric(Numeric::Integer(primary @ (0 | 1))), Value::Text(indkey), Value::Numeric(Numeric::Integer(unique @ (0 | 1))), Value::Text(indoption)] =
        row
    else {
        return Err(corrupt());
    };
    if *index <= 0 || *table <= 0 {
        return Err(corrupt());
    }
    // The text of an int2vector has its numbers with a space between them.
    let numbers = indkey
        .as_str()
        .split_whitespace()
        .map(|number| {
            number
                .parse()
                .ok()
                .and_then(AttrNumber::from_stored_or_zero)
                .ok_or_else(corrupt)
        })
        .collect::<Result<Vec<_>>>()?;
    let orders = indoption
        .as_str()
        .split_whitespace()
        .map(|option| {
            let option: i64 = option.parse().map_err(|_| corrupt())?;
            if option & !(INDOPTION_DESC | INDOPTION_NULLS_FIRST) != 0 {
                return Err(corrupt());
            }
            Ok(KeyOrder {
                descending: option & INDOPTION_DESC != 0,
                nulls_first: option & INDOPTION_NULLS_FIRST != 0,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    if orders.len() != numbers.len() {
        return Err(corrupt());
    }
    let key = IndexKey {
        primary: *primary == 1,
        unique: *unique == 1,
        numbers,
        orders,
    };
    Ok((*index, *table, key))
}

/// Emits the insert of the row of the index `index`. `oid_reg` holds the
/// oid of the index and `table_oid_reg` the oid of its table. `key` is its
/// `indkey`.
pub(crate) fn emit_new_index(
    program: &mut ProgramBuilder,
    schema: &Schema,
    oid_reg: usize,
    table_oid_reg: usize,
    index: &NewIndex,
    key: &[Option<AttrNumber>],
) -> Result<()> {
    let writer = CatalogWriter::open_existing(program, schema, catalog::<PgIndex>())?;
    let row = writer.alloc_row(program);
    let numbers = key.to_vec();
    let key: Vec<i64> = key
        .iter()
        .copied()
        .map(AttrNumber::stored_or_zero)
        .collect();
    let copy = |program: &mut ProgramBuilder, src_reg: usize, dst_reg: usize| {
        program.emit_insn(Insn::Copy {
            src_reg,
            dst_reg,
            extra_amount: 0,
        });
    };
    copy(program, oid_reg, row.rowid);
    copy(program, oid_reg, row.column(INDEXRELID_COLUMN));
    copy(program, table_oid_reg, row.column(INDRELID_COLUMN));
    let key_count = index.columns.len() as i64;
    let (collations, opclasses) = key_classes(schema, index)?;
    let integers = [
        (INDNATTS_COLUMN, key_count),
        (INDNKEYATTS_COLUMN, key_count),
        (INDISUNIQUE_COLUMN, i64::from(index.unique)),
        (INDNULLSNOTDISTINCT_COLUMN, 0),
        (INDISPRIMARY_COLUMN, i64::from(index.primary)),
        (INDISEXCLUSION_COLUMN, 0),
        (INDIMMEDIATE_COLUMN, 1),
        (INDISCLUSTERED_COLUMN, 0),
        (INDISVALID_COLUMN, 1),
        (INDCHECKXMIN_COLUMN, 0),
        (INDISREADY_COLUMN, 1),
        (INDISLIVE_COLUMN, 1),
        (INDISREPLIDENT_COLUMN, 0),
    ];
    for (column, value) in integers {
        program.emit_int(value, row.column(column));
    }
    let options: Vec<i64> = index
        .columns
        .iter()
        .map(|column| {
            i64::from(column.descending) * INDOPTION_DESC
                + i64::from(column.nulls_first) * INDOPTION_NULLS_FIRST
        })
        .collect();
    let vectors = [
        (INDKEY_COLUMN, vector_text(&key)),
        (INDOPTION_COLUMN, vector_text(&options)),
    ];
    for (column, value) in vectors {
        emit_vector(program, value, row.column(column));
    }
    emit_vector(
        program,
        vector_text(&collations),
        row.column(INDCOLLATION_COLUMN),
    );
    emit_vector(
        program,
        vector_text(&opclasses),
        row.column(INDCLASS_COLUMN),
    );
    let has_expressions = index.columns.iter().any(|column| column.position.is_none());
    let expressions = [
        (INDEXPRS_COLUMN, has_expressions, "indexprs"),
        (INDPRED_COLUMN, index.partial, "indpred"),
    ];
    for (column, present, key) in expressions {
        if !present {
            continue;
        }
        // The text is the JSON of a `StoredExpression`.
        emit_oid_reference(program, key, oid_reg, row.column(column));
    }
    writer.insert(program, &row);
    let key = IndexKey::of_new(index, numbers);
    emit_catalog_apply(program, IndexKeyAdded { key }, vec![oid_reg, table_oid_reg]);
    Ok(())
}

/// The key of a new index, whose row the statement inserted. The
/// instruction carries the oid of the index and the oid of its table.
#[derive(Debug)]
struct IndexKeyAdded {
    key: IndexKey,
}

impl CatalogApply for IndexKeyAdded {
    fn apply(&self, schema: &mut Schema, values: &[Value]) -> Result<()> {
        let [Some(oid), Some(table_oid)] = [0, 1].map(|at| values.get(at).and_then(Value::as_int))
        else {
            return Err(LimboError::InternalError(
                "a new index carries its oid and the oid of its table".to_string(),
            ));
        };
        change_schema_state(schema, |state| {
            Arc::make_mut(&mut state.relations).set_index_key(oid, table_oid, self.key.clone());
            Ok(())
        })
    }
}

/// The key of the index `oid`, whose row the statement deleted.
#[derive(Debug)]
struct IndexKeyDropped {
    oid: i64,
}

impl CatalogApply for IndexKeyDropped {
    fn apply(&self, schema: &mut Schema, _values: &[Value]) -> Result<()> {
        change_schema_state(schema, |state| {
            Arc::make_mut(&mut state.relations).drop_index_key(self.oid);
            Ok(())
        })
    }
}

/// Emits the deletion of the row of the index with the oid `oid`.
pub(crate) fn emit_drop_index(
    program: &mut ProgramBuilder,
    schema: &Schema,
    oid: i64,
) -> Result<()> {
    let writer = CatalogWriter::open_existing(program, schema, catalog::<PgIndex>())?;
    let oid_reg = program.alloc_register();
    program.emit_int(oid, oid_reg);
    let row = writer.seek_row(program, oid_reg, missing_row(oid));
    writer.delete(program, &row);
    emit_catalog_apply(program, IndexKeyDropped { oid }, vec![]);
    Ok(())
}

fn missing_row(oid: i64) -> String {
    format!("{} has no row for the index {oid}", PgIndex::NAME)
}

/// Each key's collation and default btree opclass (`ResolveOpClass`).
/// Fails with 42704 when a type has no default opclass.
fn key_classes(schema: &Schema, index: &NewIndex) -> Result<(Vec<i64>, Vec<i64>)> {
    let state = crate::schema_state::schema_state(schema)
        .expect("a database with pg_index has the schema state of the frontend");
    let typer = state.typer().typer();
    let mut collations = Vec::with_capacity(index.columns.len());
    let mut opclasses = Vec::with_capacity(index.columns.len());
    for column in &index.columns {
        let opclass = typer.index_key_opclass(column.key_type.type_oid)?;
        collations.push(i64::from(column.key_type.collation));
        opclasses.push(i64::from(opclass));
    }
    Ok((collations, opclasses))
}

/// Emits `value`, the stored value of an `int2vector` or an `oidvector`,
/// into the register `dest`.
fn emit_vector(program: &mut ProgramBuilder, value: String, dest: usize) {
    program.emit_insn(Insn::String8 { value, dest });
}

/// An `int2vector` or `oidvector` as PostgreSQL prints it. Stored catalog rows
/// keep vectors as text, like the built-in rows.
fn vector_text(values: &[i64]) -> String {
    values
        .iter()
        .map(|value| value.to_string())
        .collect::<Vec<_>>()
        .join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_invalid_row_is_corruption() {
        let row =
            |index: i64, table: Value, primary: i64, indkey: Value, indoption: &'static str| {
                vec![
                    Value::from_i64(index),
                    table,
                    Value::from_i64(primary),
                    indkey,
                    Value::from_i64(1),
                    Value::from_text(indoption),
                ]
            };
        let indkey = || Value::from_text("2 0");
        let valid = row(16390, Value::from_i64(16384), 1, indkey(), "3 0");
        let key = IndexKey {
            primary: true,
            unique: true,
            numbers: vec![AttrNumber::from_stored(2), None],
            orders: vec![
                KeyOrder {
                    descending: true,
                    nulls_first: true,
                },
                KeyOrder {
                    descending: false,
                    nulls_first: false,
                },
            ],
        };
        assert_eq!(index_table_and_key(&valid).unwrap(), (16390, 16384, key));
        for invalid in [
            row(0, Value::from_i64(16384), 0, indkey(), "0 0"),
            row(16390, Value::Null, 0, indkey(), "0 0"),
            row(16390, Value::from_i64(16384), 2, indkey(), "0 0"),
            row(16390, Value::from_i64(16384), 0, Value::from_i64(20), "0 0"),
            row(
                16390,
                Value::from_i64(16384),
                0,
                Value::from_text("2 x"),
                "0 0",
            ),
            row(16390, Value::from_i64(16384), 0, indkey(), "0"),
            row(16390, Value::from_i64(16384), 0, indkey(), "0 4"),
            vec![Value::from_i64(16390)],
        ] {
            assert!(matches!(
                index_table_and_key(&invalid),
                Err(LimboError::Corrupt(_))
            ));
        }
    }
}
