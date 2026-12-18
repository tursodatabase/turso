//! The rows of `pg_sequence` that `CREATE SEQUENCE` and `DROP SEQUENCE`
//! write.
//!
//! `pg_sequence` is a catalog table of [`crate::catalog_table`]: the
//! statements of the engine write its stored table, and the user reads it
//! through its overlay. A row is the sequence as PostgreSQL stores it: the
//! oid of the sequence relation, its integer type, and its start, increment,
//! bounds, cache and cycle. The type is the one thing that the engine does
//! not keep with a sequence, so the row is where `AS` is remembered.
//!
//! The bytecode writes the table and its index with a [`CatalogWriter`].

use turso_core::ast;
use turso_core::schema::{Schema, Sequence};
use turso_core::{CmpInsFlags, CollationSeq, Insn, ProgramBuilder, Result};
use turso_pg_catalog::PgSequence;

use crate::catalog_table::catalog;
use crate::catalog_writer::CatalogWriter;

const SEQRELID_COLUMN: usize = 0;
const SEQTYPID_COLUMN: usize = 1;
const SEQSTART_COLUMN: usize = 2;
const SEQINCREMENT_COLUMN: usize = 3;
const SEQMAX_COLUMN: usize = 4;
const SEQMIN_COLUMN: usize = 5;
const SEQCACHE_COLUMN: usize = 6;
const SEQCYCLE_COLUMN: usize = 7;

const BIGINT_OID: i64 = 20;
/// The oid of `int2` in pg_type.
const SMALLINT_OID: i64 = 21;
/// The oid of `int4` in pg_type.
const INTEGER_OID: i64 = 23;

/// Emits the insertion of the row of a new sequence whose relation has the
/// oid in `oid_reg`. A database without the stored table gets no row.
pub(crate) fn emit_insert_sequence_row(
    program: &mut ProgramBuilder,
    schema: &Schema,
    oid_reg: usize,
    sequence: &Sequence,
    data_type: Option<&ast::Type>,
) -> Result<()> {
    let Some(writer) = CatalogWriter::open(program, schema, catalog::<PgSequence>())? else {
        return Ok(());
    };
    let row = writer.alloc_row(program);
    program.emit_insn(Insn::NewRowid {
        cursor: writer.table_cursor(),
        rowid_reg: row.rowid,
        prev_largest_reg: 0,
    });
    program.emit_insn(Insn::Copy {
        src_reg: oid_reg,
        dst_reg: row.column(SEQRELID_COLUMN),
        extra_amount: 0,
    });
    for (column, value) in [
        (SEQTYPID_COLUMN, sequence_type_oid(data_type)),
        (SEQSTART_COLUMN, sequence.start_value),
        (SEQINCREMENT_COLUMN, sequence.increment_by),
        (SEQMAX_COLUMN, sequence.max_value),
        (SEQMIN_COLUMN, sequence.min_value),
        (SEQCACHE_COLUMN, 1),
        (SEQCYCLE_COLUMN, i64::from(sequence.cycle)),
    ] {
        program.emit_int(value, row.column(column));
    }
    writer.insert(program, &row);
    Ok(())
}

/// Emits the deletion of the row of the sequence whose relation has the oid
/// `oid`.
pub(crate) fn emit_delete_sequence_row(
    program: &mut ProgramBuilder,
    schema: &Schema,
    oid: i64,
) -> Result<()> {
    let Some(writer) = CatalogWriter::open(program, schema, catalog::<PgSequence>())? else {
        return Ok(());
    };
    let oid_reg = program.alloc_register();
    program.emit_int(oid, oid_reg);
    writer.for_each_row(program, |program, row, next| {
        program.emit_insn(Insn::Ne {
            lhs: row.column(SEQRELID_COLUMN),
            rhs: oid_reg,
            target_pc: next,
            flags: CmpInsFlags::default().jump_if_null(),
            collation: CollationSeq::for_internal_values(),
        });
        writer.delete(program, row);
    });
    Ok(())
}

/// The oid of the type that `data_type` names: bigint when the statement names
/// none, and else the type of `AS`, a column or an identity.
fn sequence_type_oid(data_type: Option<&ast::Type>) -> i64 {
    let Some(data_type) = data_type else {
        return BIGINT_OID;
    };
    let ty = turso_core::dialect::DialectTyper::type_of_declaration(
        crate::typer::PgTyper::of_no_database(),
        data_type,
        None,
        // The type of a sequence is an integer type of pg_catalog.
        &[],
        &turso_core::UsageRole::none(),
    )
    .unwrap_or_else(|error| panic!("the type {} of a sequence: {error}", data_type.name));
    let oid = i64::from(ty.ty.id.0);
    assert!(
        matches!(oid, SMALLINT_OID | INTEGER_OID | BIGINT_OID),
        "a sequence has one of the three integer types, not {}",
        data_type.name
    );
    oid
}
