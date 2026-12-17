//! The oids of the objects that statements create.
//!
//! PostgreSQL gives every object of a database an oid from one counter, so
//! no two objects of a database have the same oid, whatever catalogs list
//! them. Here the counter is a sequence of the engine in the root namespace.
//! Only statements that change the schema take an oid. Such a statement has
//! an exclusive transaction, so two transactions never take the same oid.
//! PostgreSQL does not give an oid again after a rollback. Here a rollback
//! gives the oid back. No stored row has the oid then, but a session that
//! read the oid before the rollback sees it again on a new object (see the
//! FIXME at [`emit_allocate_oid`]).

use turso_core::namespace::NamespaceId;
use turso_core::{CmdContext, ProgramBuilder, Result};

use crate::schema_init::TableInit;

/// PostgreSQL's `FirstNormalObjectId`: the first oid given to an object that
/// a statement creates. Smaller oids belong to built-in catalog objects.
pub(crate) const FIRST_NORMAL_OBJECT_ID: i64 = turso_pg_catalog::FIRST_NORMAL_OBJECT_ID as i64;

/// The sequence that gives the oids.
const OID_SEQUENCE_NAME: &str = "__turso_internal_oids";

/// An oid of PostgreSQL has 32 bits, so the sequence ends at the largest one.
const CREATE_OID_SEQUENCE_SQL: &str =
    "CREATE SEQUENCE __turso_internal_oids START WITH 16384 MINVALUE 16384 MAXVALUE 4294967295";

// The statement above spells the first oid so that it can be a constant.
const _: () = assert!(FIRST_NORMAL_OBJECT_ID == 16384);

pub(crate) const TABLE_INIT: TableInit = TableInit {
    // The table that the engine keeps the value of the sequence in.
    table: "__turso_internal_seq___turso_internal_oids",
    statements: &[CREATE_OID_SEQUENCE_SQL],
};

/// Emits the bytecode that takes the next oid, and returns the register that
/// holds it. A catalog row gets its oid from
/// [`crate::catalog_writer::CatalogWriter::alloc_row_with_oid`].
pub(crate) fn emit_allocate_oid(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
) -> Result<usize> {
    // FIXME(pg-oid-counter): the oid comes from a sequence of the engine in
    // the transaction of the statement, so a rollback sets the sequence
    // back, and the next object gets an oid that a rolled-back object had
    // and that a client may have read. PostgreSQL's counter
    // (GetNewObjectId) is not transactional: it does not give an oid again
    // until it wraps around. A counter that a rollback does not set back
    // replaces this.
    ctx.emit_sequence_nextval(program, NamespaceId::ROOT, OID_SEQUENCE_NAME)
}
