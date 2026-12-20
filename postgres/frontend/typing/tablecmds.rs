// Translated from PostgreSQL 18.4, src/backend/commands/tablecmds.c. See licenses/postgres-license.md.

//! Port of the type loop of `ATAddForeignKeyConstraint`: the equality operators that a
//! foreign key uses to compare its columns with the parent key.
//! Example: an int4 column that references an int8 key checks with `=(bigint,integer)`.

use turso_pg_catalog::errcodes;

use crate::functions::error::Report;
use crate::functions::lsyscache::{
    existing_type_row, format_type_be, get_base_type, BTREE_AM_OID, BT_EQUAL_STRATEGY_NUMBER,
    TYPTYPE_PSEUDO,
};
use crate::functions::INVALID_OID;
use crate::typing::catalog::Oid;
use crate::typing::coerce::CoercionContext;
use crate::typing::oids::*;
use crate::typing::typer::TyperState;
use turso_core::Result;

/// The equality operators of one foreign key column (pg_constraint's conpfeqop,
/// conppeqop and conffeqop).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ForeignKeyOperators {
    /// Compares a parent key value (left) with a child value (right). The key checks use it.
    pub(super) pfeqop: Oid,
    /// Compares two parent key values: the `=` of the parent key's operator class.
    pub(super) ppeqop: Oid,
    /// Compares two values of the child column.
    pub(super) ffeqop: Oid,
    /// The type to cast a child value to before `pfeqop`. Set when the family has no operator
    /// for the child type. Then `pfeqop` and `ffeqop` are `ppeqop`.
    pub(super) child_cast: Option<Oid>,
    /// The btree family of the parent key's operator class.
    pub(super) opfamily: Oid,
    /// The input type of the parent key's operator class.
    pub(super) opcintype: Oid,
    /// The parent key column's type without domains.
    pub(super) pk_base_type: Oid,
    /// The child column's type without domains.
    pub(super) fk_base_type: Oid,
}

impl TyperState {
    /// Port of the type loop body of `ATAddForeignKeyConstraint`. Fails with 42804.
    // FIXME(pg-opclass): Turso indexes always use the type's default btree operator class,
    // so use that instead of pg_index.indclass.
    pub(super) fn foreign_key_comparison(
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
        let eqstrategy = BT_EQUAL_STRATEGY_NUMBER;

        let ppeqop = self.get_opfamily_member(opfamily, opcintype, opcintype, eqstrategy);
        assert!(
            oid_is_valid(ppeqop),
            "missing operator {eqstrategy}({opcintype},{opcintype}) in opfamily {opfamily}"
        );

        let fktyped = get_base_type(self, fktype)?;
        let mut pfeqop = self.get_opfamily_member(opfamily, opcintype, fktyped, eqstrategy);
        let mut ffeqop = if oid_is_valid(pfeqop) {
            self.get_opfamily_member(opfamily, fktyped, fktyped, eqstrategy)
        } else {
            INVALID_OID
        };
        let mut child_cast = None;

        if !(oid_is_valid(pfeqop) && oid_is_valid(ffeqop)) {
            // Both types must cast to opcintype together, because it can be polymorphic. So int[]
            // and point[] do not pass.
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
            return Err(Report::new(
                errcodes::ERRCODE_DATATYPE_MISMATCH,
                format!("foreign key constraint \"{conname}\" cannot be implemented"),
            )
            .detail(format!(
                "Key columns \"{fk_attr}\" of the referencing table and \"{pk_attr}\" of the referenced table are of incompatible types: {} and {}.",
                format_type_be(self, fktype)?,
                format_type_be(self, pktype)?,
            )).into());
        }

        // PostgreSQL 18 then refuses mixed collations when one is nondeterministic (42P21).
        // Turso has only deterministic collations, so that check cannot fail.

        Ok(ForeignKeyOperators {
            pfeqop,
            ppeqop,
            ffeqop,
            child_cast,
            opfamily,
            opcintype,
            pk_base_type: get_base_type(self, pktype)?,
            fk_base_type: fktyped,
        })
    }
}

impl TyperState {
    /// The type name for a cast in a foreign key check's query, with its schema.
    pub(super) fn foreign_key_cast_type(&self, typid: Oid) -> Result<turso_ast::Type> {
        let row = existing_type_row(self, typid)?;
        if row.typtype == TYPTYPE_PSEUDO {
            // FIXME(pg-catalog): PostgreSQL casts to the opclass input type, which can be
            // polymorphic. The typer cannot cast to a polymorphic type. Comparing with conpfeqop
            // and no cast replaces this refusal.
            return Err(Report::unsupported(format!(
                "a foreign key whose child values PostgreSQL casts to the type {} is not supported",
                format_type_be(self, typid)?
            ))
            .into());
        }
        let Some(schema) = self.catalog.namespace_name(row.typnamespace) else {
            return Err(Report::internal(format!(
                "cache lookup failed for namespace {}",
                row.typnamespace
            ))
            .into());
        };
        Ok(turso_ast::Type {
            namespace: Some(schema.into_owned()),
            name: row.typname.into_owned(),
            size: None,
            array_dimensions: 0,
        })
    }
}
