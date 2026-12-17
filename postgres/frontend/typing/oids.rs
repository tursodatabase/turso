//! The oids that PostgreSQL's parse analysis names in its code
//! (`pg_type_d.h`, `pg_collation_d.h`, `pg_am_d.h`, `pg_operator_d.h`,
//! `fmgroids.h`). A test checks each of them against the catalog rows.

use crate::typing::catalog::Oid;

pub(super) const INVALID_OID: Oid = 0;

pub(super) const BOOLOID: Oid = 16;
pub(super) const NAMEOID: Oid = 19;
pub(super) const INT8OID: Oid = 20;
pub(super) const INT2VECTOROID: Oid = 22;
pub(super) const INT4OID: Oid = 23;
pub(super) const TEXTOID: Oid = 25;
pub(super) const OIDVECTOROID: Oid = 30;
pub(super) const JSONOID: Oid = 114;
pub(super) const FLOAT4OID: Oid = 700;
pub(super) const FLOAT8OID: Oid = 701;
pub(super) const UNKNOWNOID: Oid = 705;
pub(super) const INT2ARRAYOID: Oid = 1005;
pub(super) const TEXTARRAYOID: Oid = 1009;
pub(super) const OIDARRAYOID: Oid = 1028;
pub(super) const BPCHAROID: Oid = 1042;
pub(super) const VARCHAROID: Oid = 1043;
pub(super) const DATEOID: Oid = 1082;
pub(super) const TIMEOID: Oid = 1083;
pub(super) const TIMESTAMPOID: Oid = 1114;
pub(super) const TIMESTAMPTZOID: Oid = 1184;
pub(super) const INTERVALOID: Oid = 1186;
pub(super) const TIMETZOID: Oid = 1266;
pub(super) const BITOID: Oid = 1560;
pub(super) const VARBITOID: Oid = 1562;
pub(super) const NUMERICOID: Oid = 1700;
pub(super) const RECORDOID: Oid = 2249;
pub(super) const CSTRINGOID: Oid = 2275;
pub(super) const ANYOID: Oid = 2276;
pub(super) const ANYARRAYOID: Oid = 2277;
pub(super) const VOIDOID: Oid = 2278;
pub(super) const INTERNALOID: Oid = 2281;
pub(super) const ANYELEMENTOID: Oid = 2283;
pub(super) const RECORDARRAYOID: Oid = 2287;
pub(super) const ANYNONARRAYOID: Oid = 2776;
pub(super) const INT2OID: Oid = 21;
pub(super) const ANYENUMOID: Oid = 3500;
pub(super) const ANYRANGEOID: Oid = 3831;
pub(super) const ANYMULTIRANGEOID: Oid = 4537;
pub(super) const ANYCOMPATIBLEMULTIRANGEOID: Oid = 4538;
pub(super) const ANYCOMPATIBLEOID: Oid = 5077;
pub(super) const ANYCOMPATIBLEARRAYOID: Oid = 5078;
pub(super) const ANYCOMPATIBLENONARRAYOID: Oid = 5079;
pub(super) const ANYCOMPATIBLERANGEOID: Oid = 5080;

pub(super) const DEFAULT_COLLATION_OID: Oid = 100;
pub(super) const C_COLLATION_OID: Oid = 950;

pub(super) const PG_CATALOG_NAMESPACE: Oid = 11;

pub(super) const BTREE_AM_OID: Oid = 403;
pub(super) const HASH_AM_OID: Oid = 405;

pub(super) const ARRAY_EQ_OP: Oid = 1070;
pub(super) const ARRAY_LT_OP: Oid = 1072;
pub(super) const ARRAY_GT_OP: Oid = 1073;
pub(super) const RECORD_EQ_OP: Oid = 2988;
pub(super) const RECORD_LT_OP: Oid = 2990;
pub(super) const RECORD_GT_OP: Oid = 2991;

pub(super) const F_BTARRAYCMP: Oid = 382;
pub(super) const F_HASH_ARRAY: Oid = 626;
pub(super) const F_BTRECORDCMP: Oid = 2987;
pub(super) const F_HASH_RANGE: Oid = 3902;
pub(super) const F_HASH_MULTIRANGE: Oid = 4278;
pub(super) const F_JSONB_SUBSCRIPT_HANDLER: Oid = 6098;
pub(super) const F_ARRAY_SUBSCRIPT_HANDLER: Oid = 6179;
pub(super) const F_RAW_ARRAY_SUBSCRIPT_HANDLER: Oid = 6180;
pub(super) const F_HASH_RECORD: Oid = 6192;

/// `pg_type.typcategory` of the string types.
pub(super) const TYPCATEGORY_STRING: char = 'S';
/// The category of no type: the start value of a search.
pub(super) const TYPCATEGORY_INVALID: char = '\0';

pub(super) const TYPTYPE_BASE: char = 'b';
pub(super) const TYPTYPE_COMPOSITE: char = 'c';
pub(super) const TYPTYPE_DOMAIN: char = 'd';
pub(super) const TYPTYPE_ENUM: char = 'e';
pub(super) const TYPTYPE_MULTIRANGE: char = 'm';
pub(super) const TYPTYPE_PSEUDO: char = 'p';
pub(super) const TYPTYPE_RANGE: char = 'r';

/// `pg_type.typstorage` of a type that is never stored out of line.
pub(super) const TYPSTORAGE_PLAIN: char = 'p';

pub(super) const PROKIND_FUNCTION: char = 'f';
pub(super) const PROKIND_AGGREGATE: char = 'a';
pub(super) const PROKIND_WINDOW: char = 'w';
pub(super) const PROKIND_PROCEDURE: char = 'p';

pub(super) const AGGKIND_NORMAL: char = 'n';
pub(super) const AGGKIND_ORDERED_SET: char = 'o';
pub(super) const AGGKIND_HYPOTHETICAL: char = 'h';

/// The number of arguments that a function can take (`FUNC_MAX_ARGS`).
pub(super) const FUNC_MAX_ARGS: usize = 100;

/// `MaxTupleAttributeNumber`: the most fields of a row.
pub(super) const MAX_TUPLE_ATTRIBUTE_NUMBER: usize = 1664;
/// The most dimensions that an array can have (MAXDIM of array.h).
pub(super) const MAXDIM: usize = 6;

/// The btree strategy numbers (`stratnum.h`).
pub(super) const BT_LESS_STRATEGY: i16 = 1;
pub(super) const BT_LESS_EQUAL_STRATEGY: i16 = 2;
pub(super) const BT_EQUAL_STRATEGY: i16 = 3;
pub(super) const BT_GREATER_EQUAL_STRATEGY: i16 = 4;
pub(super) const BT_GREATER_STRATEGY: i16 = 5;
/// The hash strategy number of `=`.
pub(super) const HT_EQUAL_STRATEGY: i16 = 1;
/// The btree support function that compares two values.
pub(super) const BTORDER_PROC: i16 = 1;
/// The hash support function that hashes a value.
pub(super) const HASHSTANDARD_PROC: i16 = 1;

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
    use crate::typing::builtins::Builtins;
    use crate::typing::catalog::Catalog;

    #[test]
    fn type_oids_name_the_types_of_the_catalog() {
        let types = [
            (BOOLOID, "bool"),
            (NAMEOID, "name"),
            (INT8OID, "int8"),
            (INT2OID, "int2"),
            (INT2VECTOROID, "int2vector"),
            (INT4OID, "int4"),
            (TEXTOID, "text"),
            (OIDVECTOROID, "oidvector"),
            (JSONOID, "json"),
            (FLOAT4OID, "float4"),
            (FLOAT8OID, "float8"),
            (UNKNOWNOID, "unknown"),
            (INT2ARRAYOID, "_int2"),
            (TEXTARRAYOID, "_text"),
            (OIDARRAYOID, "_oid"),
            (BPCHAROID, "bpchar"),
            (VARCHAROID, "varchar"),
            (DATEOID, "date"),
            (TIMEOID, "time"),
            (TIMESTAMPOID, "timestamp"),
            (TIMESTAMPTZOID, "timestamptz"),
            (INTERVALOID, "interval"),
            (TIMETZOID, "timetz"),
            (BITOID, "bit"),
            (VARBITOID, "varbit"),
            (NUMERICOID, "numeric"),
            (RECORDOID, "record"),
            (ANYOID, "any"),
            (ANYARRAYOID, "anyarray"),
            (VOIDOID, "void"),
            (ANYELEMENTOID, "anyelement"),
            (RECORDARRAYOID, "_record"),
            (ANYNONARRAYOID, "anynonarray"),
            (ANYENUMOID, "anyenum"),
            (ANYRANGEOID, "anyrange"),
            (ANYMULTIRANGEOID, "anymultirange"),
            (ANYCOMPATIBLEMULTIRANGEOID, "anycompatiblemultirange"),
            (ANYCOMPATIBLEOID, "anycompatible"),
            (ANYCOMPATIBLEARRAYOID, "anycompatiblearray"),
            (ANYCOMPATIBLENONARRAYOID, "anycompatiblenonarray"),
            (ANYCOMPATIBLERANGEOID, "anycompatiblerange"),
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
    fn other_oids_name_the_rows_of_the_catalog() {
        assert_eq!(
            Builtins.namespace_name(PG_CATALOG_NAMESPACE).as_deref(),
            Some("pg_catalog")
        );
        for (oid, name) in [(DEFAULT_COLLATION_OID, "default"), (C_COLLATION_OID, "C")] {
            let row = Builtins.collation_by_oid(oid).expect("a pg_collation row");
            assert_eq!(row.collname, name);
        }

        let operators = [
            (ARRAY_EQ_OP, "=", ANYARRAYOID),
            (ARRAY_LT_OP, "<", ANYARRAYOID),
            (ARRAY_GT_OP, ">", ANYARRAYOID),
            (RECORD_EQ_OP, "=", RECORDOID),
            (RECORD_LT_OP, "<", RECORDOID),
            (RECORD_GT_OP, ">", RECORDOID),
        ];
        for (oid, name, operand) in operators {
            let row = Builtins.operator_by_oid(oid).expect("a pg_operator row");
            assert_eq!(
                (&*row.oprname, row.oprleft, row.oprright),
                (name, operand, operand),
                "pg_operator row {oid}"
            );
        }

        let functions = [
            (F_BTARRAYCMP, "btarraycmp"),
            (F_HASH_ARRAY, "hash_array"),
            (F_BTRECORDCMP, "btrecordcmp"),
            (F_HASH_RANGE, "hash_range"),
            (F_HASH_MULTIRANGE, "hash_multirange"),
            (F_JSONB_SUBSCRIPT_HANDLER, "jsonb_subscript_handler"),
            (F_ARRAY_SUBSCRIPT_HANDLER, "array_subscript_handler"),
            (F_RAW_ARRAY_SUBSCRIPT_HANDLER, "raw_array_subscript_handler"),
            (F_HASH_RECORD, "hash_record"),
        ];
        for (oid, name) in functions {
            let row = Builtins.proc_by_oid(oid).expect("a pg_proc row");
            assert_eq!(row.proname, name, "pg_proc row {oid}");
        }
    }

    /// The catalog trait has no pg_am lookup, so this test finds each access
    /// method by what its default operator class of int4 holds.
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
        assert_eq!(operator(btree, BT_LESS_STRATEGY), "<");
        assert_eq!(operator(btree, BT_LESS_EQUAL_STRATEGY), "<=");
        assert_eq!(operator(btree, BT_EQUAL_STRATEGY), "=");
        assert_eq!(operator(btree, BT_GREATER_EQUAL_STRATEGY), ">=");
        assert_eq!(operator(btree, BT_GREATER_STRATEGY), ">");
        let compare = Builtins
            .amproc(btree, INT4OID, INT4OID, BTORDER_PROC)
            .expect("a comparison function");
        assert_eq!(Builtins.proc_by_oid(compare).unwrap().proname, "btint4cmp");

        let hash = int4_family(HASH_AM_OID);
        assert_ne!(hash, btree);
        assert_eq!(operator(hash, HT_EQUAL_STRATEGY), "=");
        let hash_function = Builtins
            .amproc(hash, INT4OID, INT4OID, HASHSTANDARD_PROC)
            .expect("a hash function");
        assert_eq!(
            Builtins.proc_by_oid(hash_function).unwrap().proname,
            "hashint4"
        );
    }
}
