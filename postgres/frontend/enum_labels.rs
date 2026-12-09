//! The rows of `pg_enum` that `CREATE TYPE ... AS ENUM`, `ALTER TYPE` and
//! `DROP TYPE` write.
//!
//! `pg_enum` is a catalog of [`crate::catalog_table`]: the statements of the
//! engine write its stored table, and the user reads it through its overlay.
//! The oid of a label is the rowid of its row, so it is also the id that a
//! column stores. An oid comes from the next rowid of the table, never below
//! [`FIRST_NORMAL_OBJECT_ID`]. Under MVCC the rowid allocator of a table does
//! not go back when a transaction is rolled back, so an oid that a
//! rolled-back statement took is not given again.
//!
//! The bytecode writes the table and its two indexes with a
//! [`CatalogWriter`].

use turso_core::schema::Schema;
use turso_core::{
    BranchOffset, CmdContext, CmpInsFlags, CollationSeq, EnumLabelChange, Insn, LimboError,
    ProgramBuilder, Result,
};
use turso_pg_catalog::{CatalogTable, PgEnum};

use crate::catalog::user_type_oid;
use crate::catalog_table::catalog;
use crate::catalog_writer::{CatalogWriter, Duplicates, RowRegs};
use crate::classes::FIRST_NORMAL_OBJECT_ID;

const TYPID_COLUMN: usize = 1;
const SORTORDER_COLUMN: usize = 2;
const LABEL_COLUMN: usize = 3;

/// Emits what `change` does to the rows of `pg_enum` of the type `type_name`,
/// and returns the registers of the oids of the labels it creates.
pub(crate) fn emit_enum_labels(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    type_name: &str,
    change: EnumLabelChange<'_>,
) -> Result<Vec<usize>> {
    let writer = CatalogWriter::open(program, ctx.schema, catalog::<PgEnum>())?
        .ok_or_else(|| LimboError::Corrupt(format!("the database has no {}", PgEnum::NAME)))?;
    let typid_reg = match change {
        EnumLabelChange::Create { type_oid_reg, .. } => {
            let oid = crate::oids::emit_allocate_oid(program, ctx)?;
            // The generated pg_type array row uses the next OID.
            crate::oids::emit_allocate_oid(program, ctx)?;
            program.emit_insn(Insn::Copy {
                src_reg: oid,
                dst_reg: type_oid_reg,
                extra_amount: 0,
            });
            type_oid_reg
        }
        _ => {
            let reg = program.alloc_register();
            program.emit_int(
                user_type_oid(
                    ctx.schema
                        .get_type_def_unchecked(type_name)
                        .expect("ALTER TYPE resolved the enum"),
                ),
                reg,
            );
            reg
        }
    };
    match change {
        EnumLabelChange::Create { labels, .. } => Ok(labels
            .iter()
            .enumerate()
            .map(|(position, label)| {
                emit_insert_label(program, &writer, typid_reg, position as i64 + 1, label)
            })
            .collect()),
        EnumLabelChange::Add { label, position } => {
            let sortorder = position as i64 + 1;
            emit_shift_from(program, &writer, typid_reg, sortorder);
            Ok(vec![emit_insert_label(
                program, &writer, typid_reg, sortorder, label,
            )])
        }
        EnumLabelChange::Rename { from, to } => {
            emit_rename_label(program, &writer, typid_reg, from, to);
            Ok(Vec::new())
        }
    }
}

/// Emits the deletion of the rows of `pg_enum` of the type `type_name`. A
/// type that is not an enum has none.
pub(crate) fn emit_delete_enum_labels(
    program: &mut ProgramBuilder,
    schema: &Schema,
    type_name: &str,
) -> Result<()> {
    let Some(ty) = schema
        .get_type_def_unchecked(type_name)
        .filter(|ty| ty.enum_identity().is_some())
    else {
        return Ok(());
    };
    let Some(writer) = CatalogWriter::open(program, schema, catalog::<PgEnum>())? else {
        return Ok(());
    };
    let typid_reg = program.alloc_register();
    program.emit_int(user_type_oid(ty), typid_reg);
    writer.for_each_row(program, |program, row, next| {
        emit_skip_unless_type(program, row, typid_reg, next);
        writer.delete(program, row);
    });
    Ok(())
}

/// Inserts the row of a new label at `sortorder` and returns the register
/// of its oid.
fn emit_insert_label(
    program: &mut ProgramBuilder,
    writer: &CatalogWriter,
    typid_reg: usize,
    sortorder: i64,
    label: &str,
) -> usize {
    let row = writer.alloc_row(program);
    program.emit_insn(Insn::NewRowid {
        cursor: writer.table_cursor(),
        rowid_reg: row.rowid,
        prev_largest_reg: 0,
    });
    let floor_reg = program.alloc_register();
    program.emit_int(FIRST_NORMAL_OBJECT_ID, floor_reg);
    program.emit_insn(Insn::MemMax {
        dest_reg: row.rowid,
        src_reg: floor_reg,
    });
    program.emit_insn(Insn::Copy {
        src_reg: typid_reg,
        dst_reg: row.column(TYPID_COLUMN),
        extra_amount: 0,
    });
    program.emit_insn(Insn::Real {
        value: sortorder as f64,
        dest: row.column(SORTORDER_COLUMN),
    });
    program.emit_insn(Insn::String8 {
        value: label.to_string(),
        dest: row.column(LABEL_COLUMN),
    });
    writer.insert(program, &row);
    row.rowid
}

/// Moves every label of the type from `sortorder` on one place later, so
/// that a label can take the place at `sortorder`. The index on the sort
/// order gets each new key without a check for a duplicate, because the
/// row that has the key gets a new one before the statement ends.
fn emit_shift_from(
    program: &mut ProgramBuilder,
    writer: &CatalogWriter,
    typid_reg: usize,
    sortorder: i64,
) {
    let from_reg = program.alloc_register();
    program.emit_insn(Insn::Real {
        value: sortorder as f64,
        dest: from_reg,
    });
    let one_reg = program.alloc_register();
    program.emit_insn(Insn::Real {
        value: 1.0,
        dest: one_reg,
    });
    writer.for_each_row(program, |program, row, next| {
        emit_skip_unless_type(program, row, typid_reg, next);
        let sortorder_reg = row.column(SORTORDER_COLUMN);
        program.emit_insn(Insn::Lt {
            lhs: sortorder_reg,
            rhs: from_reg,
            target_pc: next,
            flags: CmpInsFlags::default().jump_if_null(),
            collation: CollationSeq::for_internal_values(),
        });
        writer.update(
            program,
            row,
            &[SORTORDER_COLUMN],
            Duplicates::Allow,
            |program| {
                program.emit_insn(Insn::Add {
                    lhs: sortorder_reg,
                    rhs: one_reg,
                    dest: sortorder_reg,
                });
            },
        );
    });
}

/// Gives the label `from` of the type the name `to`.
fn emit_rename_label(
    program: &mut ProgramBuilder,
    writer: &CatalogWriter,
    typid_reg: usize,
    from: &str,
    to: &str,
) {
    let from_reg = program.emit_string8_new_reg(from.to_string());
    writer.for_each_row(program, |program, row, next| {
        emit_skip_unless_type(program, row, typid_reg, next);
        let label_reg = row.column(LABEL_COLUMN);
        program.emit_insn(Insn::Ne {
            lhs: label_reg,
            rhs: from_reg,
            target_pc: next,
            flags: CmpInsFlags::default().jump_if_null(),
            collation: CollationSeq::for_internal_values(),
        });
        writer.update(
            program,
            row,
            &[LABEL_COLUMN],
            Duplicates::Refuse,
            |program| {
                program.emit_insn(Insn::String8 {
                    value: to.to_string(),
                    dest: label_reg,
                });
            },
        );
    });
}

/// Goes on to the next row unless `row` belongs to the type whose oid is in
/// `typid_reg`.
fn emit_skip_unless_type(
    program: &mut ProgramBuilder,
    row: &RowRegs,
    typid_reg: usize,
    next: BranchOffset,
) {
    program.emit_insn(Insn::Ne {
        lhs: row.column(TYPID_COLUMN),
        rhs: typid_reg,
        target_pc: next,
        flags: CmpInsFlags::default().jump_if_null(),
        collation: CollationSeq::for_internal_values(),
    });
}
