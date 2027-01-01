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
//! form that only the server reads, and that `pg_get_expr` prints. Here
//! `indexprs` holds the typed tree of each key that is an expression, and
//! `indpred` the typed tree of the predicate ([`NodeTree`]). A tree names
//! each column by its number, so it does not change when a column gets a new
//! name.
//!
//! The engine also keeps the expressions and the predicate of an index in
//! the SQL of the index.
// FIXME(pg-stored-text): the engine builds an index from its SQL. When it
// builds the index from its row here, the SQL is not needed.

use std::sync::Arc;

use turso_core::schema::Schema;
use turso_core::{Insn, LimboError, Numeric, ProgramBuilder, Result, Value};
use turso_pg_catalog::{CatalogTable, PgIndex};

use crate::attributes::AttrNumber;
use crate::catalog_table::catalog;
use crate::catalog_writer::CatalogWriter;
use crate::node_tree::NodeTree;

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
    pub(crate) expressions: Arc<IndexExpressions>,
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

/// The expressions of an index: `indexprs` and `indpred`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct IndexExpressions {
    /// The expression of each key that is not a column, in the order of the
    /// keys: `indexprs`.
    // FIXME(pg-catalog): PostgreSQL keeps the COLLATE of a key only in
    // `indcollation`. The engine reads the collation of an expression key
    // from the expression, so the tree here keeps the COLLATE. When the
    // engine builds the keys of an index from `pg_index`, store the key
    // without it.
    pub(crate) keys: Vec<NodeTree>,
    /// The predicate of a partial index: `indpred`.
    pub(crate) predicate: Option<NodeTree>,
}

/// What the load of the schema state reads of the key of an index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct IndexKey {
    /// `indisprimary`: whether the index is of a PRIMARY KEY constraint.
    pub(crate) primary: bool,
    /// The number of each key column, None for an expression: `indkey`.
    pub(crate) numbers: Vec<Option<AttrNumber>>,
    pub(crate) expressions: Arc<IndexExpressions>,
}

/// The query that reads the index, the table and the key of each row of
/// the stored table of `pg_index`, or None when the database has no such
/// table.
pub(crate) fn schema_state_query(schema: &Schema) -> Option<String> {
    schema
        .has_table(turso_core::NamespaceId::ROOT, PgIndex::NAME)
        .then(|| {
            format!(
                "SELECT indexrelid, indrelid, indisprimary, indkey, indexprs, indpred FROM {}",
                PgIndex::NAME
            )
        })
}

/// The oid of the index, the oid of its table and its key of `row`, a row
/// that [`schema_state_query`] read. Stored rows are input from disk, so an
/// invalid row is corruption.
pub(crate) fn index_table_and_key(row: &[Value]) -> Result<(i64, i64, IndexKey)> {
    let corrupt = || LimboError::Corrupt(format!("{} has an invalid row: {row:?}", PgIndex::NAME));
    let [Value::Numeric(Numeric::Integer(index)), Value::Numeric(Numeric::Integer(table)), Value::Numeric(Numeric::Integer(primary @ (0 | 1))), Value::Text(indkey), indexprs, indpred] =
        row
    else {
        return Err(corrupt());
    };
    if *index <= 0 || *table <= 0 {
        return Err(corrupt());
    }
    let numbers = column_numbers_of_vector(indkey.as_str()).ok_or_else(corrupt)?;
    let keys = match indexprs {
        Value::Null => Vec::new(),
        Value::Text(indexprs) => NodeTree::decode_list(indexprs.as_str()).ok_or_else(corrupt)?,
        _ => return Err(corrupt()),
    };
    // `indkey` has 0 for each key that is an expression.
    if keys.len() != numbers.iter().filter(|number| number.is_none()).count() {
        return Err(corrupt());
    }
    let predicate = match indpred {
        Value::Null => None,
        Value::Text(indpred) => Some(NodeTree::decode(indpred.as_str()).ok_or_else(corrupt)?),
        _ => return Err(corrupt()),
    };
    let key = IndexKey {
        primary: *primary == 1,
        numbers,
        expressions: Arc::new(IndexExpressions { keys, predicate }),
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
    let expressions = &index.expressions;
    let stored = [
        (
            INDEXPRS_COLUMN,
            (!expressions.keys.is_empty()).then(|| NodeTree::encode_list(&expressions.keys)),
        ),
        (
            INDPRED_COLUMN,
            expressions.predicate.as_ref().map(NodeTree::encode),
        ),
    ];
    for (column, value) in stored {
        if let Some(value) = value.transpose()? {
            program.emit_insn(Insn::String8 {
                value,
                dest: row.column(column),
            });
        }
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
pub(crate) fn vector_text(values: &[i64]) -> String {
    values
        .iter()
        .map(|value| value.to_string())
        .collect::<Vec<_>>()
        .join(" ")
}

/// Reads back an `int2vector` of column numbers that [`vector_text`] wrote,
/// such as `indkey`, where 0 stands for an expression. None when `text` is
/// not such a vector.
pub(crate) fn column_numbers_of_vector(text: &str) -> Option<Vec<Option<AttrNumber>>> {
    // The text of an int2vector has its numbers with a space between them.
    text.split_whitespace()
        .map(|number| AttrNumber::from_stored_or_zero(number.parse().ok()?))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_invalid_row_is_corruption() {
        // The expression of the one key that is not a column. It reads no
        // column.
        let expression = || {
            let analyzed = turso_core::ast::Expr::Parenthesized(vec![]);
            let columns = crate::attributes::ColumnNumbers::default();
            NodeTree::of_analyzed(analyzed, &[], &columns).unwrap()
        };
        let indexprs = || Value::build_text(NodeTree::encode_list(&[expression()]).unwrap());
        let row = |index: i64, table: Value, primary: i64, indkey: Value| {
            vec![
                Value::from_i64(index),
                table,
                Value::from_i64(primary),
                indkey,
                indexprs(),
                Value::build_text(expression().encode().unwrap()),
            ]
        };
        let indkey = || Value::from_text("2 0");
        let valid = row(16390, Value::from_i64(16384), 1, indkey());
        let key = IndexKey {
            primary: true,
            numbers: vec![AttrNumber::from_stored(2), None],
            expressions: Arc::new(IndexExpressions {
                keys: vec![expression()],
                predicate: Some(expression()),
            }),
        };
        assert_eq!(index_table_and_key(&valid).unwrap(), (16390, 16384, key));
        // `indkey` has one expression, and `indexprs` has none.
        let mut no_expression = valid.clone();
        no_expression[4] = Value::Null;
        // The form that only names the index is not a list of trees.
        let mut named_expressions = valid.clone();
        named_expressions[4] = Value::build_text(r#"{"indexprs":16390}"#);
        let mut named_predicate = valid;
        named_predicate[5] = Value::build_text(r#"{"indpred":16390}"#);
        for invalid in [
            no_expression,
            named_expressions,
            named_predicate,
            row(0, Value::from_i64(16384), 0, indkey()),
            row(16390, Value::Null, 0, indkey()),
            row(16390, Value::from_i64(16384), 2, indkey()),
            row(16390, Value::from_i64(16384), 0, Value::from_i64(20)),
            row(16390, Value::from_i64(16384), 0, Value::from_text("2 x")),
            vec![Value::from_i64(16390)],
        ] {
            assert!(matches!(
                index_table_and_key(&invalid),
                Err(LimboError::Corrupt(_))
            ));
        }
    }
}
