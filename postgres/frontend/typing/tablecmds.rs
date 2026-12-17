// Translated from PostgreSQL 18.4, src/backend/commands/tablecmds.c. See licenses/postgres-license.md.

//! The equality operators with which a foreign key compares its columns with
//! the columns of the parent key (the type loop of
//! `ATAddForeignKeyConstraint`).

use turso_pg_catalog::errcodes;

use crate::typing::catalog::Oid;
use crate::typing::coerce::CoercionContext;
use crate::typing::error::{Error, Result};
use crate::typing::oids::*;
use crate::typing::typer::Typer;

/// The equality operators of one column of a foreign key: the columns
/// conpfeqop, conppeqop and conffeqop of pg_constraint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ForeignKeyOperators {
    /// Compares a value of the parent key column (left) with a value of the
    /// child column (right). The checks of the key use it.
    pub(crate) pfeqop: Oid,
    /// Compares two values of the parent key column: the `=` of the operator
    /// class of the parent key.
    pub(super) ppeqop: Oid,
    /// Compares two values of the child column.
    pub(super) ffeqop: Oid,
    /// The type to which a child value is cast before `pfeqop` compares it:
    /// the input type of the operator class of the parent key, when the
    /// family has no operator for the type of the child column and both
    /// column types cast implicitly to that input type. Then `pfeqop` and
    /// `ffeqop` are `ppeqop`. None when `pfeqop` takes the type of the child
    /// column without its domains.
    pub(crate) child_cast: Option<Oid>,
    /// The btree operator family of the operator class of the parent key.
    pub(crate) opfamily: Oid,
    /// The input type of the operator class of the parent key.
    pub(crate) opcintype: Oid,
    /// The type of the parent key column without its domains.
    pub(crate) pk_base_type: Oid,
    /// The type of the child column without its domains.
    pub(crate) fk_base_type: Oid,
}

impl Typer {
    /// The equality operators with which the foreign key `conname` compares
    /// its column `fk_attr` of type `fktype` with the column `pk_attr` of
    /// type `pktype` of the parent key (the body of the type loop of
    /// `ATAddForeignKeyConstraint`). Fails with 42804 when PostgreSQL cannot
    /// compare the two types.
    // FIXME(pg-opclass): PostgreSQL takes the operator class of the column
    // of the unique index of the parent key (pg_index.indclass). An index of
    // tursopg always has the default btree operator class of the type of
    // the column, so that class is taken here. An index that can have
    // another operator class replaces this.
    pub(crate) fn foreign_key_operators(
        &self,
        conname: &str,
        fk_attr: &str,
        pk_attr: &str,
        pktype: Oid,
        fktype: Oid,
    ) -> Result<ForeignKeyOperators> {
        let (opfamily, opcintype) = self.default_opclass_family(pktype, BTREE_AM_OID)?;
        assert!(
            oid_is_valid(opfamily),
            "the parent key has a unique index, so its type has a btree operator class"
        );
        let eqstrategy = BT_EQUAL_STRATEGY;

        // There had better be a primary equality operator for the index.
        let ppeqop = self.get_opfamily_member(opfamily, opcintype, opcintype, eqstrategy);
        assert!(
            oid_is_valid(ppeqop),
            "missing operator {eqstrategy}({opcintype},{opcintype}) in opfamily {opfamily}"
        );

        // Are there equality operators that take exactly the FK type? Look
        // through any domain.
        let fktyped = self.get_base_type(fktype)?;
        let mut pfeqop = self.get_opfamily_member(opfamily, opcintype, fktyped, eqstrategy);
        let mut ffeqop = if oid_is_valid(pfeqop) {
            self.get_opfamily_member(opfamily, fktyped, fktyped, eqstrategy)
        } else {
            INVALID_OID
        };
        let mut child_cast = None;

        if !(oid_is_valid(pfeqop) && oid_is_valid(ffeqop)) {
            // An implicit cast of both column types to opcintype, which can
            // be polymorphic (anyarray, anyenum): both types must cast to it
            // together, so int[] and point[] do not pass.
            if self.can_coerce_type(
                &[pktype, fktype],
                &[opcintype, opcintype],
                CoercionContext::Implicit,
            )? {
                pfeqop = ppeqop;
                ffeqop = ppeqop;
                child_cast = Some(opcintype);
            }
        }

        if !(oid_is_valid(pfeqop) && oid_is_valid(ffeqop)) {
            return Err(Error::new(
                errcodes::ERRCODE_DATATYPE_MISMATCH,
                format!("foreign key constraint \"{conname}\" cannot be implemented"),
            )
            .with_detail(format!(
                "Key columns \"{fk_attr}\" of the referencing table and \"{pk_attr}\" of the referenced table are of incompatible types: {} and {}.",
                self.format_type_be(fktype)?,
                self.format_type_be(pktype)?,
            )));
        }

        // PostgreSQL 18 then refuses two different collations of the key
        // columns when either is nondeterministic (42P21). Every collation of
        // tursopg is deterministic (pg_collation has only the built-in rows,
        // and CREATE COLLATION is refused), so that check cannot fail here.

        Ok(ForeignKeyOperators {
            pfeqop,
            ppeqop,
            ffeqop,
            child_cast,
            opfamily,
            opcintype,
            pk_base_type: self.get_base_type(pktype)?,
            fk_base_type: fktyped,
        })
    }
}

impl Typer {
    /// The name of the type `typid` in a cast of the query of a foreign key
    /// check, with the schema of the type (`ri_add_cast_to` in
    /// ri_triggers.c, which writes `::schema.type`).
    pub(crate) fn foreign_key_cast_type(&self, typid: Oid) -> Result<turso_ast::Type> {
        let row = self.type_row(typid)?;
        if row.typtype == TYPTYPE_PSEUDO {
            // FIXME(pg-catalog): PostgreSQL writes the cast to the input
            // type of the operator class, which can be polymorphic, such as
            // anyarray, and the parser takes such a cast for no cast. The
            // typer has no cast to a polymorphic type. A comparison with
            // the operator of conpfeqop and no cast replaces this refusal.
            return Err(Error::unsupported(format!(
                "a foreign key whose child values PostgreSQL casts to the type {} is not supported",
                self.format_type_be(typid)?
            )));
        }
        let Some(schema) = self.catalog.namespace_name(row.typnamespace) else {
            return Err(Error::internal(format!(
                "cache lookup failed for namespace {}",
                row.typnamespace
            )));
        };
        Ok(turso_ast::Type {
            namespace: Some(schema.into_owned()),
            name: row.typname.into_owned(),
            size: None,
            array_dimensions: 0,
        })
    }
}
