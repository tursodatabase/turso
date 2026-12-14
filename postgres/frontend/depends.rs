//! The rows of `pg_depend`: the dependencies between objects.
//!
//! `pg_depend` is a catalog of [`crate::catalog_table`]. Its stored table
//! holds one kind of row: the row that says which column owns a sequence.
//! It has `classid` and `refclassid` = `pg_class`, `objid` = the sequence,
//! `objsubid` = 0, `refobjid` = the table, `refobjsubid` = the number of the
//! column, and `deptype` = `a` for the sequence of a serial column or of
//! `ALTER SEQUENCE ... OWNED BY`, and `i` for the sequence of an identity
//! column. The statement that gives a sequence an owner writes the row, and
//! the statement that drops the sequence deletes it. The load of the schema
//! state reads the rows and gives each sequence its owner.
//!
//! The other dependencies of user objects are not stored. The overlay
//! computes them from the schema for each query, see
//! [`crate::catalog::derived_dependency_rows`].
//!
//! `pg_depend` has no `oid` column and no unique index. Its key is
//! `(classid, objid)`, which several rows can have, so a stored row has the
//! next rowid of the table, and a statement finds the rows of an object
//! with a scan.
//!
//! The number of a column is its position in the table, so a statement that
//! drops a column of a table writes the new `refobjsubid` of each row that
//! names a later column.

use turso_core::schema::Schema;
use turso_core::{
    CmpInsFlags, CollationSeq, Insn, LimboError, Numeric, ProgramBuilder, Result, Value,
};
use turso_pg_catalog::{CatalogTable, PgDepend};
use turso_pg_parser::translator::PG_CLASS_OID;

use crate::catalog_table::catalog;
use crate::catalog_writer::{CatalogWriter, Duplicates};

const CLASSID_COLUMN: usize = 0;
const OBJID_COLUMN: usize = 1;
const OBJSUBID_COLUMN: usize = 2;
const REFCLASSID_COLUMN: usize = 3;
const REFOBJID_COLUMN: usize = 4;
const REFOBJSUBID_COLUMN: usize = 5;
const DEPTYPE_COLUMN: usize = 6;

/// `pg_depend.deptype`: how an object depends on another one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DependencyKind {
    Normal,
    Auto,
    Internal,
}

impl DependencyKind {
    /// The letter of the kind, as a `"char"` stores it.
    pub(crate) fn stored(self) -> i64 {
        i64::from(match self {
            Self::Normal => b'n',
            Self::Auto => b'a',
            Self::Internal => b'i',
        })
    }
}

/// The column that owns a sequence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SequenceOwner {
    pub(crate) table_oid: i64,
    /// The number of the column in the table. The first column has 1.
    pub(crate) column_number: i64,
    /// [`DependencyKind::Internal`] for the sequence of an identity column,
    /// [`DependencyKind::Auto`] for any other sequence.
    pub(crate) kind: DependencyKind,
}

/// The query that reads the rows of the stored table of `pg_depend`, or
/// None when the database has no such table.
pub(crate) fn schema_state_query(schema: &Schema) -> Option<String> {
    schema
        .has_table(turso_core::NamespaceId::ROOT, PgDepend::NAME)
        .then(|| {
            format!(
                "SELECT classid, objid, objsubid, refclassid, refobjid, refobjsubid, deptype FROM {}",
                PgDepend::NAME
            )
        })
}

/// The oid of the sequence and its owner of `row`, a row that
/// [`schema_state_query`] read. Stored rows are input from disk, and
/// statements store only the rows of owned sequences, so any other row is
/// corruption.
pub(crate) fn sequence_and_owner(row: &[Value]) -> Result<(i64, SequenceOwner)> {
    let integers: Option<Vec<i64>> = row
        .iter()
        .map(|value| match value {
            Value::Numeric(Numeric::Integer(integer)) => Some(*integer),
            _ => None,
        })
        .collect();
    let kind_of = |letter: i64| {
        [DependencyKind::Auto, DependencyKind::Internal]
            .into_iter()
            .find(|kind| kind.stored() == letter)
    };
    match integers.as_deref() {
        Some(&[PG_CLASS_OID, sequence_oid, 0, PG_CLASS_OID, table_oid, column_number, letter])
            if sequence_oid > 0 && table_oid > 0 && column_number > 0 =>
        {
            kind_of(letter).map(|kind| {
                let owner = SequenceOwner {
                    table_oid,
                    column_number,
                    kind,
                };
                (sequence_oid, owner)
            })
        }
        _ => None,
    }
    .ok_or_else(|| LimboError::Corrupt(format!("{} has an invalid row: {row:?}", PgDepend::NAME)))
}

/// Emits the change of the owner of the sequence with the oid
/// `sequence_oid` to `owner`, or to no column. `had_owner` says whether a
/// column owns the sequence now.
pub(crate) fn emit_set_sequence_owner(
    program: &mut ProgramBuilder,
    schema: &Schema,
    sequence_oid: i64,
    had_owner: bool,
    owner: Option<SequenceOwner>,
) -> Result<()> {
    if had_owner {
        emit_delete_sequence_owner(program, schema, sequence_oid)?;
    }
    let Some(owner) = owner else {
        return Ok(());
    };
    let writer = CatalogWriter::open_existing(program, schema, catalog::<PgDepend>())?;
    let row = writer.alloc_row(program);
    program.emit_insn(Insn::NewRowid {
        cursor: writer.table_cursor(),
        rowid_reg: row.rowid,
        prev_largest_reg: 0,
    });
    let values = [
        (CLASSID_COLUMN, PG_CLASS_OID),
        (OBJID_COLUMN, sequence_oid),
        (OBJSUBID_COLUMN, 0),
        (REFCLASSID_COLUMN, PG_CLASS_OID),
        (REFOBJID_COLUMN, owner.table_oid),
        (REFOBJSUBID_COLUMN, owner.column_number),
        (DEPTYPE_COLUMN, owner.kind.stored()),
    ];
    for (column, value) in values {
        program.emit_int(value, row.column(column));
    }
    writer.insert(program, &row);
    Ok(())
}

/// Emits the deletion of the row of the owner of the sequence with the oid
/// `sequence_oid`.
pub(crate) fn emit_delete_sequence_owner(
    program: &mut ProgramBuilder,
    schema: &Schema,
    sequence_oid: i64,
) -> Result<()> {
    let writer = CatalogWriter::open_existing(program, schema, catalog::<PgDepend>())?;
    let class_reg = emit_int_new_reg(program, PG_CLASS_OID);
    let sequence_reg = emit_int_new_reg(program, sequence_oid);
    writer.for_each_row(program, |program, row, next| {
        let expected = [
            (CLASSID_COLUMN, class_reg),
            (OBJID_COLUMN, sequence_reg),
            (REFCLASSID_COLUMN, class_reg),
        ];
        for (column, expected_reg) in expected {
            emit_skip_row_unless_equal(program, row.column(column), expected_reg, next);
        }
        writer.delete(program, row);
    });
    Ok(())
}

/// Emits the change of the rows that name a column of the table with the
/// oid `table_oid` after the column with the number `column_number`, which
/// the running statement drops. Each of them gets the number that its
/// column has now. The statement deletes the rows that name the dropped
/// column when it drops the sequences of the column.
pub(crate) fn emit_renumber_columns_after_dropped(
    program: &mut ProgramBuilder,
    schema: &Schema,
    table_oid: i64,
    column_number: i64,
) -> Result<()> {
    let writer = CatalogWriter::open_existing(program, schema, catalog::<PgDepend>())?;
    let class_reg = emit_int_new_reg(program, PG_CLASS_OID);
    let table_reg = emit_int_new_reg(program, table_oid);
    let number_reg = emit_int_new_reg(program, column_number);
    writer.for_each_row(program, |program, row, next| {
        let expected = [(REFCLASSID_COLUMN, class_reg), (REFOBJID_COLUMN, table_reg)];
        for (column, expected_reg) in expected {
            emit_skip_row_unless_equal(program, row.column(column), expected_reg, next);
        }
        let number_of_row_reg = row.column(REFOBJSUBID_COLUMN);
        program.emit_insn(Insn::Le {
            lhs: number_of_row_reg,
            rhs: number_reg,
            target_pc: next,
            flags: CmpInsFlags::default().jump_if_null(),
            collation: CollationSeq::for_internal_values(),
        });
        // No index of pg_depend is unique.
        writer.update(
            program,
            row,
            &[REFOBJSUBID_COLUMN],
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

fn emit_int_new_reg(program: &mut ProgramBuilder, value: i64) -> usize {
    let reg = program.alloc_register();
    program.emit_int(value, reg);
    reg
}

/// Emits a jump to `next` unless the registers `value_reg` and
/// `expected_reg` hold equal values.
fn emit_skip_row_unless_equal(
    program: &mut ProgramBuilder,
    value_reg: usize,
    expected_reg: usize,
    next: turso_core::BranchOffset,
) {
    program.emit_insn(Insn::Ne {
        lhs: value_reg,
        rhs: expected_reg,
        target_pc: next,
        flags: CmpInsFlags::default().jump_if_null(),
        collation: CollationSeq::for_internal_values(),
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(values: [i64; 7]) -> Vec<Value> {
        values.into_iter().map(Value::from_i64).collect()
    }

    #[test]
    fn a_row_reads_back_as_the_owner_that_was_written() {
        let auto = row([1259, 16385, 0, 1259, 16384, 2, i64::from(b'a')]);
        let owner = SequenceOwner {
            table_oid: 16384,
            column_number: 2,
            kind: DependencyKind::Auto,
        };
        assert_eq!(sequence_and_owner(&auto).unwrap(), (16385, owner));
        let internal = row([1259, 16385, 0, 1259, 16384, 1, i64::from(b'i')]);
        let (_, owner) = sequence_and_owner(&internal).unwrap();
        assert_eq!(owner.kind, DependencyKind::Internal);
        assert_eq!(owner.column_number, 1);
    }

    #[test]
    fn a_row_that_is_not_the_owner_of_a_sequence_is_corruption() {
        let a = i64::from(b'a');
        for invalid in [
            // The dependent is not a relation.
            row([2604, 16385, 0, 1259, 16384, 2, a]),
            // The dependent is a column.
            row([1259, 16385, 1, 1259, 16384, 2, a]),
            // The owner is not a relation.
            row([1259, 16385, 0, 2615, 16384, 2, a]),
            // The owner is a whole table.
            row([1259, 16385, 0, 1259, 16384, 0, a]),
            // A column does not own a sequence with a normal dependency.
            row([1259, 16385, 0, 1259, 16384, 2, i64::from(b'n')]),
            row([1259, 0, 0, 1259, 16384, 2, a]),
            // No letter of a kind.
            row([1259, 16385, 0, 1259, 16384, 2, 0]),
        ] {
            assert!(
                matches!(sequence_and_owner(&invalid), Err(LimboError::Corrupt(_))),
                "{invalid:?}"
            );
        }
        let mut text_kind = row([1259, 16385, 0, 1259, 16384, 2, a]);
        text_kind[DEPTYPE_COLUMN] = Value::build_text("a");
        assert!(sequence_and_owner(&text_kind).is_err());
        assert!(sequence_and_owner(&text_kind[..6]).is_err());
    }
}
