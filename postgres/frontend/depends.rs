//! The rows of `pg_depend`: the dependencies between objects.
//!
//! `pg_depend` is a catalog of [`crate::catalog_table`]. The statement that
//! makes an object inserts the rows of its dependencies in the stored
//! table, and the statement that drops the object deletes them. A row says
//! that the object `(classid, objid, objsubid)` depends on the object
//! `(refclassid, refobjid, refobjsubid)`: `classid` is the oid of the
//! catalog that lists the object, `objid` its oid there, and `objsubid` the
//! number of a column of a table, or 0 for the whole object.
//!
//! These objects have rows:
//!
//! | object | depends on | `deptype` |
//! |---|---|---|
//! | table | its schema | `n` |
//! | index of a PRIMARY KEY or UNIQUE constraint | the constraint | `i` |
//! | other index | each key column, or the table for an expression | `a` |
//! | constraint | each of its columns, or the table when it has none | `a` |
//! | foreign key | each referenced column, the index of the referenced key | `n` |
//! | column default | its column | `a` |
//! | column default | each relation that it names | `n` |
//! | `_RETURN` rule of a view | the view | `i` |
//! | `_RETURN` rule of a view | each relation that the view reads | `n` |
//! | sequence that a column owns | the column | `a`, or `i` for an identity column |
//!
//! The load of the schema state reads only the rows of the owned sequences,
//! and gives each sequence its owner (see [`SequenceOwner`]).
//!
//! `pg_depend` has no `oid` column and no unique index. Its built-in rows
//! have no key, so a stored row has the next rowid of the table, and a
//! statement finds the rows of an object with a scan.
//!
//! The number of a column is its position in the table. A statement that
//! drops a column of a table deletes the rows that name the column, and
//! writes the new `refobjsubid` of each row that names a later column.

use turso_core::schema::Schema;
use turso_core::{
    BranchOffset, CmpInsFlags, CollationSeq, Insn, LimboError, Numeric, ProgramBuilder, Result,
    Value,
};
use turso_pg_catalog::{
    CatalogTable, PgAttrdef, PgClass, PgConstraint, PgDepend, PgNamespace, PgRewrite,
};

use crate::catalog_table::catalog;
use crate::catalog_writer::{CatalogWriter, Duplicates};

const CLASSID_COLUMN: usize = 0;
const OBJID_COLUMN: usize = 1;
const OBJSUBID_COLUMN: usize = 2;
const REFCLASSID_COLUMN: usize = 3;
const REFOBJID_COLUMN: usize = 4;
const REFOBJSUBID_COLUMN: usize = 5;
const DEPTYPE_COLUMN: usize = 6;

/// The oid of `pg_class`, the catalog that lists the relations.
pub(crate) const PG_CLASS_OID: i64 = PgClass::OID as i64;

/// `pg_depend.deptype`: how an object depends on another one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DependencyKind {
    Normal,
    Auto,
    Internal,
}

impl DependencyKind {
    /// The letter of the kind. The stored table holds a `"char"` as the
    /// text of its one character.
    fn stored(self) -> &'static str {
        match self {
            Self::Normal => "n",
            Self::Auto => "a",
            Self::Internal => "i",
        }
    }
}

/// The oid of an object. A statement has the oid of an object that it
/// creates only in a register.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Oid {
    Value(i64),
    Register(usize),
}

/// What a row of `pg_depend` names an object by.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ObjectAddress {
    /// The oid of the catalog that lists the object.
    catalog_oid: i64,
    oid: Oid,
    /// The number of a column of a table, 0 for the whole object.
    column_number: i64,
}

impl ObjectAddress {
    fn whole(catalog_oid: i64, oid: Oid) -> Self {
        Self {
            catalog_oid,
            oid,
            column_number: 0,
        }
    }

    /// A table, index, sequence or view.
    pub(crate) fn relation(oid: Oid) -> Self {
        Self::whole(PG_CLASS_OID, oid)
    }

    /// The column `column_number` of the table `table_oid`. The number 0
    /// names the whole table.
    pub(crate) fn column(table_oid: Oid, column_number: i64) -> Self {
        Self {
            column_number,
            ..Self::relation(table_oid)
        }
    }

    pub(crate) fn constraint(oid: Oid) -> Self {
        Self::whole(i64::from(PgConstraint::OID), oid)
    }

    /// The default of a column, a row of `pg_attrdef`.
    pub(crate) fn column_default(oid: Oid) -> Self {
        Self::whole(i64::from(PgAttrdef::OID), oid)
    }

    /// The `_RETURN` rule of a view, a row of `pg_rewrite`.
    pub(crate) fn rule(oid: Oid) -> Self {
        Self::whole(i64::from(PgRewrite::OID), oid)
    }

    pub(crate) fn namespace(oid: i64) -> Self {
        Self::whole(i64::from(PgNamespace::OID), Oid::Value(oid))
    }
}

/// One row of `pg_depend`: `dependent` depends on `referenced`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Dependency {
    pub(crate) dependent: ObjectAddress,
    pub(crate) referenced: ObjectAddress,
    pub(crate) kind: DependencyKind,
}

/// The dependencies of `dependent` on each column of `columns` of the
/// table `table_oid`: one for each number, or one on the whole table when
/// there is no number. The number 0 also names the whole table.
pub(crate) fn column_dependencies(
    dependent: ObjectAddress,
    table_oid: Oid,
    mut columns: Vec<i64>,
    kind: DependencyKind,
) -> impl Iterator<Item = Dependency> {
    if columns.is_empty() {
        columns.push(0);
    }
    columns.sort_unstable();
    columns.dedup();
    columns.into_iter().map(move |column_number| Dependency {
        dependent,
        referenced: ObjectAddress::column(table_oid, column_number),
        kind,
    })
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

/// The query that reads the rows of the stored table of `pg_depend` that
/// say that a relation depends on a column of a table, or None when the
/// database has no such table. These are the rows of the owned sequences
/// and of the indexes.
pub(crate) fn schema_state_query(schema: &Schema) -> Option<String> {
    schema
        .has_table(turso_core::NamespaceId::ROOT, PgDepend::NAME)
        .then(|| {
            format!(
                "SELECT objid, objsubid, refobjid, refobjsubid, deptype FROM {} \
                 WHERE classid = {PG_CLASS_OID} AND refclassid = {PG_CLASS_OID} AND refobjsubid > 0",
                PgDepend::NAME
            )
        })
}

/// The oid of the relation of `row`, a row that [`schema_state_query`]
/// read, and the column that it depends on as the owner of a sequence.
/// Stored rows are input from disk, so an invalid row is corruption.
pub(crate) fn relation_and_owner(row: &[Value]) -> Result<(i64, SequenceOwner)> {
    let integer = |value: &Value| match value {
        Value::Numeric(Numeric::Integer(integer)) => Some(*integer),
        _ => None,
    };
    let kind_of = |letter: &Value| match letter {
        Value::Text(letter) => [DependencyKind::Auto, DependencyKind::Internal]
            .into_iter()
            .find(|kind| kind.stored() == letter.as_str()),
        _ => None,
    };
    (|| {
        let [relation_oid, object_column, table_oid, column_number, letter] = row else {
            return None;
        };
        let owner = SequenceOwner {
            table_oid: integer(table_oid).filter(|oid| *oid > 0)?,
            column_number: integer(column_number).filter(|number| *number > 0)?,
            kind: kind_of(letter)?,
        };
        let relation_oid = integer(relation_oid).filter(|oid| *oid > 0)?;
        (integer(object_column)? == 0).then_some((relation_oid, owner))
    })()
    .ok_or_else(|| LimboError::Corrupt(format!("{} has an invalid row: {row:?}", PgDepend::NAME)))
}

/// Emits the insert of a row for each dependency of `dependencies`.
pub(crate) fn emit_dependencies(
    program: &mut ProgramBuilder,
    schema: &Schema,
    dependencies: impl IntoIterator<Item = Dependency>,
) -> Result<()> {
    let mut dependencies = dependencies.into_iter().peekable();
    if dependencies.peek().is_none() {
        return Ok(());
    }
    let writer = CatalogWriter::open_existing(program, schema, catalog::<PgDepend>())?;
    for dependency in dependencies {
        let row = writer.alloc_row(program);
        program.emit_insn(Insn::NewRowid {
            cursor: writer.table_cursor(),
            rowid_reg: row.rowid,
            prev_largest_reg: 0,
        });
        let Dependency {
            dependent,
            referenced,
            kind,
        } = dependency;
        let integers = [
            (CLASSID_COLUMN, dependent.catalog_oid),
            (OBJSUBID_COLUMN, dependent.column_number),
            (REFCLASSID_COLUMN, referenced.catalog_oid),
            (REFOBJSUBID_COLUMN, referenced.column_number),
        ];
        for (column, value) in integers {
            program.emit_int(value, row.column(column));
        }
        program.emit_insn(Insn::String8 {
            value: kind.stored().to_string(),
            dest: row.column(DEPTYPE_COLUMN),
        });
        for (column, oid) in [
            (OBJID_COLUMN, dependent.oid),
            (REFOBJID_COLUMN, referenced.oid),
        ] {
            match oid {
                Oid::Value(oid) => program.emit_int(oid, row.column(column)),
                Oid::Register(src_reg) => program.emit_insn(Insn::Copy {
                    src_reg,
                    dst_reg: row.column(column),
                    extra_amount: 0,
                }),
            }
        }
        writer.insert(program, &row);
    }
    Ok(())
}

/// Emits the deletion of the rows of the dependencies of the objects with
/// the oids `oids` in the catalog with the oid `catalog_oid`: the rows that
/// say what these objects depend on.
pub(crate) fn emit_delete_dependencies_of(
    program: &mut ProgramBuilder,
    schema: &Schema,
    catalog_oid: i64,
    oids: &[i64],
) -> Result<()> {
    if oids.is_empty() {
        return Ok(());
    }
    let writer = CatalogWriter::open_existing(program, schema, catalog::<PgDepend>())?;
    let catalog_reg = emit_int_new_reg(program, catalog_oid);
    let oid_regs: Vec<usize> = oids
        .iter()
        .map(|oid| emit_int_new_reg(program, *oid))
        .collect();
    writer.for_each_row(program, |program, row, next| {
        emit_skip_row_unless_equal(program, row.column(CLASSID_COLUMN), catalog_reg, next);
        let delete = program.allocate_label();
        for oid_reg in oid_regs {
            program.emit_insn(Insn::Eq {
                lhs: row.column(OBJID_COLUMN),
                rhs: oid_reg,
                target_pc: delete,
                flags: CmpInsFlags::default(),
                collation: CollationSeq::for_internal_values(),
            });
        }
        program.emit_insn(Insn::Goto { target_pc: next });
        program.preassign_label_to_next_insn(delete);
        writer.delete(program, row);
    });
    Ok(())
}

/// Emits the changes of the rows that name a column of the table with the
/// oid `table_oid`, after the statement drops the column with the number
/// `column_number`. The rows that name the dropped column go away: the
/// statement drops the objects that depend on it. Each row that names a
/// later column gets the number that the column has now.
pub(crate) fn emit_dropped_column(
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
        emit_skip_row_unless_equal(program, row.column(REFCLASSID_COLUMN), class_reg, next);
        emit_skip_row_unless_equal(program, row.column(REFOBJID_COLUMN), table_reg, next);
        let number_of_row_reg = row.column(REFOBJSUBID_COLUMN);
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

        program.preassign_label_to_next_insn(later_column);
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
    next: BranchOffset,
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

    /// A row of [`schema_state_query`]: four integers and the letter of
    /// the kind.
    fn row(values: [i64; 4], kind: &str) -> Vec<Value> {
        values
            .into_iter()
            .map(Value::from_i64)
            .chain([Value::build_text(kind.to_string())])
            .collect()
    }

    #[test]
    fn a_row_reads_back_as_the_owner_that_was_written() {
        let auto = row([16385, 0, 16384, 2], "a");
        let owner = SequenceOwner {
            table_oid: 16384,
            column_number: 2,
            kind: DependencyKind::Auto,
        };
        assert_eq!(relation_and_owner(&auto).unwrap(), (16385, owner));
        let internal = row([16385, 0, 16384, 1], "i");
        let (_, owner) = relation_and_owner(&internal).unwrap();
        assert_eq!(owner.kind, DependencyKind::Internal);
        assert_eq!(owner.column_number, 1);
    }

    #[test]
    fn an_invalid_row_is_corruption() {
        for invalid in [
            // The dependent is a column.
            row([16385, 1, 16384, 2], "a"),
            // A relation does not depend on a column with a normal
            // dependency.
            row([16385, 0, 16384, 2], "n"),
            row([0, 0, 16384, 2], "a"),
            row([16385, 0, 0, 2], "a"),
            // No letter of a kind.
            row([16385, 0, 16384, 2], ""),
        ] {
            assert!(
                matches!(relation_and_owner(&invalid), Err(LimboError::Corrupt(_))),
                "{invalid:?}"
            );
        }
        let mut integer_kind = row([16385, 0, 16384, 2], "a");
        integer_kind[4] = Value::from_i64(i64::from(b'a'));
        assert!(relation_and_owner(&integer_kind).is_err());
        assert!(relation_and_owner(&row([16385, 0, 16384, 2], "a")[..4]).is_err());
    }

    #[test]
    fn an_object_depends_on_each_column_once_or_on_the_whole_table() {
        let index = ObjectAddress::relation(Oid::Value(16390));
        let table = Oid::Value(16384);
        let numbers = |columns: Vec<i64>| -> Vec<i64> {
            column_dependencies(index, table, columns, DependencyKind::Auto)
                .map(|dependency| dependency.referenced.column_number)
                .collect()
        };
        assert_eq!(numbers(vec![3, 1, 3]), [1, 3]);
        assert_eq!(numbers(vec![]), [0]);
        // An expression of an index has the number 0.
        assert_eq!(numbers(vec![2, 0]), [0, 2]);
    }
}
