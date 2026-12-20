//! The oids and catalog codes that PostgreSQL's parse analysis names and that the ported
//! functions do not. The shared ones are in [crate::functions::lsyscache]. A test checks
//! each oid against the catalog.

use crate::functions::lsyscache::{
    ANYARRAYOID, ANYCOMPATIBLEARRAYOID, ANYCOMPATIBLEMULTIRANGEOID, ANYCOMPATIBLENONARRAYOID,
    ANYCOMPATIBLEOID, ANYCOMPATIBLERANGEOID, ANYELEMENTOID, ANYENUMOID, ANYMULTIRANGEOID,
    ANYNONARRAYOID, ANYRANGEOID,
};
use crate::functions::INVALID_OID;
use crate::typing::catalog::Oid;

pub(super) const INT2ARRAYOID: Oid = 1005;
pub(super) const TEXTARRAYOID: Oid = 1009;
pub(super) const OIDARRAYOID: Oid = 1028;
pub(super) const VOIDOID: Oid = 2278;
pub(super) const INTERNALOID: Oid = 2281;

pub(super) const F_JSONB_SUBSCRIPT_HANDLER: Oid = 6098;
pub(super) const F_RAW_ARRAY_SUBSCRIPT_HANDLER: Oid = 6180;

/// `pg_type.typcategory` of the string types.
pub(super) const TYPCATEGORY_STRING: char = 'S';
/// No category: the start value of a search.
pub(super) const TYPCATEGORY_INVALID: char = '\0';

pub(super) const PROKIND_FUNCTION: char = 'f';
pub(super) const PROKIND_WINDOW: char = 'w';

pub(super) const AGGKIND_NORMAL: char = 'n';
pub(super) const AGGKIND_ORDERED_SET: char = 'o';
pub(super) const AGGKIND_HYPOTHETICAL: char = 'h';

/// `MaxTupleAttributeNumber`: the most fields of a row.
pub(super) const MAX_TUPLE_ATTRIBUTE_NUMBER: usize = 1664;

/// The btree strategy numbers of `<=` and `>=` (`stratnum.h`).
pub(super) const BT_LESS_EQUAL_STRATEGY_NUMBER: i16 = 2;
pub(super) const BT_GREATER_EQUAL_STRATEGY_NUMBER: i16 = 4;

/// `pg_amop.amoppurpose` of an operator that a search uses.
pub(super) const AMOP_SEARCH: char = 's';

/// The encoding of every Turso database (`PG_UTF8` in `pg_wchar.h`).
pub(super) const DATABASE_ENCODING: i32 = 6;
pub(super) const DATABASE_ENCODING_NAME: &str = "UTF8";

pub(super) fn oid_is_valid(oid: Oid) -> bool {
    oid != INVALID_OID
}

/// `IsPolymorphicTypeFamily1` of pg_type.h.
pub(super) fn is_polymorphic_type_family1(typid: Oid) -> bool {
    matches!(
        typid,
        ANYELEMENTOID | ANYARRAYOID | ANYNONARRAYOID | ANYENUMOID | ANYRANGEOID | ANYMULTIRANGEOID
    )
}

/// `IsPolymorphicTypeFamily2` of pg_type.h.
pub(super) fn is_polymorphic_type_family2(typid: Oid) -> bool {
    matches!(
        typid,
        ANYCOMPATIBLEOID
            | ANYCOMPATIBLEARRAYOID
            | ANYCOMPATIBLENONARRAYOID
            | ANYCOMPATIBLERANGEOID
            | ANYCOMPATIBLEMULTIRANGEOID
    )
}

/// `IsPolymorphicType` of pg_type.h.
pub(super) fn is_polymorphic_type(typid: Oid) -> bool {
    is_polymorphic_type_family1(typid) || is_polymorphic_type_family2(typid)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::functions::lsyscache::{
        BTORDER_PROC, BTREE_AM_OID, BT_EQUAL_STRATEGY_NUMBER, BT_GREATER_STRATEGY_NUMBER,
        BT_LESS_STRATEGY_NUMBER, HASHSTANDARD_PROC, HASH_AM_OID, HT_EQUAL_STRATEGY_NUMBER, INT4OID,
    };
    use crate::functions::pg_locale::{C_COLLATION_OID, DEFAULT_COLLATION_OID};
    use crate::typing::builtins::Builtins;
    use crate::typing::catalog::Catalog;
    use turso_pg_catalog::PG_CATALOG_NAMESPACE;

    #[test]
    fn type_oids_name_the_types_of_the_catalog() {
        let types = [
            (INT2ARRAYOID, "_int2"),
            (TEXTARRAYOID, "_text"),
            (OIDARRAYOID, "_oid"),
            (VOIDOID, "void"),
            (INTERNALOID, "internal"),
        ];
        for (oid, name) in types {
            let row = Builtins
                .type_by_oid(oid)
                .unwrap_or_else(|| panic!("pg_type has no row {oid} for {name}"));
            assert_eq!(row.typname, name, "pg_type row {oid}");
            assert_eq!(row.typnamespace, PG_CATALOG_NAMESPACE, "pg_type row {oid}");
        }
    }

    #[test]
    fn collation_oids_name_the_rows_of_the_catalog() {
        for (oid, name) in [(DEFAULT_COLLATION_OID, "default"), (C_COLLATION_OID, "C")] {
            let row = Builtins.collation_by_oid(oid).expect("a pg_collation row");
            assert_eq!(row.collname, name);
        }
    }

    #[test]
    fn function_oids_name_the_rows_of_the_catalog() {
        let functions = [
            (F_JSONB_SUBSCRIPT_HANDLER, "jsonb_subscript_handler"),
            (F_RAW_ARRAY_SUBSCRIPT_HANDLER, "raw_array_subscript_handler"),
        ];
        for (oid, name) in functions {
            let row = Builtins.proc_by_oid(oid).expect("a pg_proc row");
            assert_eq!(row.proname, name, "pg_proc row {oid}");
        }
    }

    /// The catalog has no pg_am lookup, so find each access method through int4's
    /// default operator classes.
    #[test]
    fn access_method_oids_name_btree_and_hash() {
        let int4_family = |method| {
            Builtins
                .opclasses_of_method(method)
                .into_iter()
                .find(|opclass| opclass.opcdefault && opclass.opcintype == INT4OID)
                .expect("a default operator class of int4")
                .opcfamily
        };
        let operator = |family, strategy| {
            let amop = Builtins
                .amop_by_strategy(family, INT4OID, INT4OID, strategy)
                .expect("a pg_amop row");
            let row = Builtins.operator_by_oid(amop.amopopr).unwrap();
            row.oprname.to_string()
        };
        let btree = int4_family(BTREE_AM_OID);
        assert_eq!(operator(btree, BT_LESS_STRATEGY_NUMBER), "<");
        assert_eq!(operator(btree, BT_LESS_EQUAL_STRATEGY_NUMBER), "<=");
        assert_eq!(operator(btree, BT_EQUAL_STRATEGY_NUMBER), "=");
        assert_eq!(operator(btree, BT_GREATER_EQUAL_STRATEGY_NUMBER), ">=");
        assert_eq!(operator(btree, BT_GREATER_STRATEGY_NUMBER), ">");
        let compare = Builtins
            .amproc(btree, INT4OID, INT4OID, BTORDER_PROC)
            .expect("a comparison function");
        assert_eq!(Builtins.proc_by_oid(compare).unwrap().proname, "btint4cmp");

        let hash = int4_family(HASH_AM_OID);
        assert_ne!(hash, btree);
        assert_eq!(operator(hash, HT_EQUAL_STRATEGY_NUMBER), "=");
        let hash_function = Builtins
            .amproc(hash, INT4OID, INT4OID, HASHSTANDARD_PROC)
            .expect("a hash function");
        assert_eq!(
            Builtins.proc_by_oid(hash_function).unwrap().proname,
            "hashint4"
        );
    }
}
