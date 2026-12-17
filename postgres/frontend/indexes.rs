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
//! number of a column is its position in the table, so a statement that
//! drops a column of a table writes the new `indkey` of each index of the
//! table.
//!
//! `indexprs` and `indpred` are of the type `pg_node_tree` in PostgreSQL: a
//! form that only the server reads, and that `pg_get_expr` prints. The
//! engine keeps the expressions and the predicate of an index in the SQL of
//! the index, and changes that SQL when a column gets a new name. So the
//! stored form here only names the index: `{"indexprs":<oid>}` and
//! `{"indpred":<oid>}`. `pg_get_expr` reads the form and prints the
//! expressions or the predicate that the index has now
//! (`crate::catalog::index_expression_text`).

use serde::{Deserialize, Serialize};
use turso_core::schema::Schema;
use turso_core::{Insn, LimboError, Numeric, ProgramBuilder, Result, Value};
use turso_pg_catalog::{CatalogTable, PgIndex};

use crate::catalog_table::catalog;
use crate::catalog_writer::{emit_oid_reference, CatalogWriter, Duplicates};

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
    /// The type and the collation of the key, None for an expression.
    pub(crate) key_type: Option<KeyType>,
}

/// The pg_type oid and the pg_collation oid of a key column of an index:
/// those of its column in the table (atttypid and attcollation).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct KeyType {
    type_oid: u32,
    collation: u32,
}

impl KeyType {
    /// The key type of the table column `column`.
    pub(crate) fn of_column(column: &turso_core::schema::Column) -> KeyType {
        let ty = column
            .value_type()
            .expect("each column of a table of a user has a type");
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
    /// The form that the text `stored` is, None when it is not one.
    pub(crate) fn parse(stored: &str) -> Option<StoredExpression> {
        serde_json::from_str(stored).ok()
    }
}

/// The query that reads the index and the table of each row of the stored
/// table of `pg_index`, or None when the database has no such table.
pub(crate) fn schema_state_query(schema: &Schema) -> Option<String> {
    schema
        .has_table(turso_core::NamespaceId::ROOT, PgIndex::NAME)
        .then(|| format!("SELECT indexrelid, indrelid FROM {}", PgIndex::NAME))
}

/// The oid of the index and the oid of its table of `row`, a row that
/// [`schema_state_query`] read. Stored rows are input from disk, so an
/// invalid row is corruption.
pub(crate) fn index_and_table(row: &[Value]) -> Result<(i64, i64)> {
    match row {
        [Value::Numeric(Numeric::Integer(index)), Value::Numeric(Numeric::Integer(table))]
            if *index > 0 && *table > 0 =>
        {
            Ok((*index, *table))
        }
        _ => Err(LimboError::Corrupt(format!(
            "{} has an invalid row: {row:?}",
            PgIndex::NAME
        ))),
    }
}

/// Emits the insert of the row of the index `index`. `oid_reg` holds the
/// oid of the index and `table_oid_reg` the oid of its table.
pub(crate) fn emit_new_index(
    program: &mut ProgramBuilder,
    schema: &Schema,
    oid_reg: usize,
    table_oid_reg: usize,
    index: &NewIndex,
) -> Result<()> {
    let writer = CatalogWriter::open_existing(program, schema, catalog::<PgIndex>())?;
    let row = writer.alloc_row(program);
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
    let classes = key_classes(schema, index)?;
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
    let positions = index.columns.iter().map(|column| column.position);
    let vectors = [
        (INDKEY_COLUMN, vector_text(&indkey(positions))),
        (INDOPTION_COLUMN, vector_text(&options)),
    ];
    for (column, value) in vectors {
        emit_vector(program, value, row.column(column));
    }
    match classes {
        Some((collations, opclasses)) => {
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
        }
        // FIXME(pg-typer-contract): the engine gives no type to an
        // expression of an index, so the collation and the operator class
        // of its key are not known. A read of these cells fails with 0A000
        // until the engine types the expressions of an index.
        None => {
            for column in [INDCOLLATION_COLUMN, INDCLASS_COLUMN] {
                let Value::Blob(value) = crate::catalog_columns::unsupported_cell(
                    "the operator class and the collation of an expression of an index",
                ) else {
                    unreachable!("an unsupported cell is a blob");
                };
                program.emit_insn(Insn::Blob {
                    value,
                    dest: row.column(column),
                });
            }
        }
    }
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
    Ok(())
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
    Ok(())
}

/// Emits the change of `indkey` of the index with the oid `oid` to the
/// numbers of the columns at `positions`, None for an expression.
pub(crate) fn emit_set_indkey(
    program: &mut ProgramBuilder,
    schema: &Schema,
    oid: i64,
    positions: &[Option<usize>],
) -> Result<()> {
    let writer = CatalogWriter::open_existing(program, schema, catalog::<PgIndex>())?;
    let oid_reg = program.alloc_register();
    program.emit_int(oid, oid_reg);
    let row = writer.seek_row(program, oid_reg, missing_row(oid));
    let indkey = vector_text(&indkey(positions.iter().copied()));
    writer.update(
        program,
        &row,
        &[INDKEY_COLUMN],
        Duplicates::Refuse,
        |program| emit_vector(program, indkey, row.column(INDKEY_COLUMN)),
    );
    Ok(())
}

fn missing_row(oid: i64) -> String {
    format!("{} has no row for the index {oid}", PgIndex::NAME)
}

/// `indkey`: the number of each column at `positions`, and 0 for an
/// expression, which has no position.
pub(crate) fn indkey(positions: impl Iterator<Item = Option<usize>>) -> Vec<i64> {
    positions
        .map(|position| position.map_or(0, |position| position as i64 + 1))
        .collect()
}

/// Emits `value`, the stored value of an `int2vector` or an `oidvector`,
/// into the register `dest`.
/// The collation and the default btree operator class of each key column
/// of `index` (`ResolveOpClass` of `indexcmds.c`), or None when a key is
/// an expression. Fails with 42704 when the type of a key has no default
/// btree operator class, as CREATE INDEX does in PostgreSQL.
fn key_classes(schema: &Schema, index: &NewIndex) -> Result<Option<(Vec<i64>, Vec<i64>)>> {
    let state = crate::schema_state::schema_state(schema)
        .expect("a database with pg_index has the schema state of the frontend");
    let typer = state.typer().typer();
    let mut collations = Vec::with_capacity(index.columns.len());
    let mut opclasses = Vec::with_capacity(index.columns.len());
    for column in &index.columns {
        let Some(key) = column.key_type else {
            return Ok(None);
        };
        let opclass = typer
            .index_key_opclass(key.type_oid)
            .map_err(crate::environment::engine_error)?;
        collations.push(i64::from(key.collation));
        opclasses.push(i64::from(opclass));
    }
    Ok(Some((collations, opclasses)))
}

fn emit_vector(program: &mut ProgramBuilder, value: String, dest: usize) {
    program.emit_insn(Insn::String8 { value, dest });
}

/// The text of an `int2vector` or an `oidvector` with the numbers `values`,
/// as PostgreSQL prints it. The stored table of a catalog holds each value
/// as a built-in row holds it, and a built-in row holds a vector as its
/// text.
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
    fn indkey_has_the_number_of_each_column_and_0_for_an_expression() {
        assert_eq!(indkey([Some(2), None, Some(0)].into_iter()), [3, 0, 1]);
        assert!(indkey(std::iter::empty()).is_empty());
    }

    #[test]
    fn an_invalid_row_is_corruption() {
        let valid = [Value::from_i64(16390), Value::from_i64(16384)];
        assert_eq!(index_and_table(&valid).unwrap(), (16390, 16384));
        for invalid in [
            vec![Value::from_i64(0), Value::from_i64(16384)],
            vec![Value::from_i64(16390), Value::Null],
            vec![Value::from_i64(16390)],
        ] {
            assert!(matches!(
                index_and_table(&invalid),
                Err(LimboError::Corrupt(_))
            ));
        }
    }
}
