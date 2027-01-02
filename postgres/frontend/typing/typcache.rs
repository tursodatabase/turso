// Translated from PostgreSQL 18.4, src/backend/utils/cache/typcache.c, src/backend/utils/cache/lsyscache.c, src/backend/commands/indexcmds.c and src/backend/optimizer/path/indxpath.c. See licenses/postgres-license.md.

//! Port of typcache.c and related code: a type's default operators and support functions,
//! from its default btree and hash operator classes.

use turso_ast::typed::{KeyOrder, KeyRequirement, OperatorFamily, Strategy};
use turso_ast::{FunctionId, OperatorId, TypeId, ValueType};
use turso_pg_parser::errcodes;

use crate::functions::error::Report;
use crate::functions::lsyscache::{
    format_type_be, get_base_element_type, get_base_type, get_default_opclass, get_typtype,
    lookup_type_cache, TypeCacheEntry, ARRAY_EQ_OP, BTORDER_PROC, BTREE_AM_OID,
    BT_EQUAL_STRATEGY_NUMBER, BT_GREATER_EQUAL_STRATEGY_NUMBER, BT_GREATER_STRATEGY_NUMBER,
    BT_LESS_EQUAL_STRATEGY_NUMBER, BT_LESS_STRATEGY_NUMBER, F_HASH_ARRAY, F_HASH_RECORD,
    HASHSTANDARD_PROC, HASH_AM_OID, HT_EQUAL_STRATEGY_NUMBER, RECORD_EQ_OP, TYPTYPE_COMPOSITE,
};
use crate::functions::INVALID_OID;
use crate::typing::catalog::{AmopRow, Oid};
use crate::typing::oids::*;
use crate::typing::typer::TyperState;
use turso_core::Result;

/// The btree family member that an index search on a key runs ([TyperState::key_search]).
/// Example: `x < 5::int8` on an int4 key runs `<(integer,bigint)` of the family `integer_ops`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct KeyMember {
    /// Read as `key <strategy> other operand`.
    pub(crate) strategy: Strategy,
    pub(crate) family: OperatorFamily,
    /// The key's type, pg_amop.amoplefttype.
    pub(crate) key: TypeId,
    /// The other operand's type, pg_amop.amoprighttype.
    pub(crate) probe: TypeId,
}

/// The hash functions of both operand types of a hash-joinable operator.
/// Values that the operator calls equal get the same hash.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct HashFunctions {
    pub(crate) left: FunctionId,
    pub(crate) right: FunctionId,
}

impl TyperState {
    /// The hash functions for a hash join on `operator`, or None when it cannot hash.
    /// Port of `op_hashjoinable` and `get_op_hash_functions`.
    pub(crate) fn hash_keys(
        &self,
        operator: OperatorId,
        left: TypeId,
    ) -> Result<Option<HashFunctions>> {
        let hashjoinable = match operator.0 {
            ARRAY_EQ_OP | RECORD_EQ_OP => {
                // FIXME(pg-composite): the type cache cannot read the fields of a composite type
                // of a user, so it refuses to hash it and the join compares each pair. The fields
                // are in `CatalogLookup::relation_attributes`, which `TypeLookup` lacks.
                if self.holds_composite(left.0)? {
                    return Ok(None);
                }
                let wanted = if operator.0 == ARRAY_EQ_OP {
                    F_HASH_ARRAY
                } else {
                    F_HASH_RECORD
                };
                lookup_type_cache(self, left.0)?.hash_proc == wanted
            }
            _ => self.operator_row(operator.0)?.oprcanhash,
        };
        if !hashjoinable {
            return Ok(None);
        }
        // The operator can be `=` in several hash families. Take the first with both functions.
        for amop in self.catalog.amops_of_operator(operator.0) {
            if amop.amopmethod != HASH_AM_OID || amop.amopstrategy != HT_EQUAL_STRATEGY_NUMBER {
                continue;
            }
            let hash_of = |ty: Oid| {
                self.catalog
                    .amproc(amop.amopfamily, ty, ty, HASHSTANDARD_PROC)
            };
            if let (Some(left), Some(right)) =
                (hash_of(amop.amoplefttype), hash_of(amop.amoprighttype))
            {
                return Ok(Some(HashFunctions {
                    left: FunctionId(left),
                    right: FunctionId(right),
                }));
            }
        }
        Ok(None)
    }

    /// Returns the default equality, `<`, comparison and hash of `ty`, for ORDER BY, GROUP BY
    /// and DISTINCT. Example: `ORDER BY p` on a point column fails because point has no `<`.
    pub(crate) fn key_order(&self, ty: ValueType, need: KeyRequirement) -> Result<KeyOrder> {
        let argtype = ty.ty.id.0;
        let typentry = lookup_type_cache(self, argtype)?;
        if need == KeyRequirement::Order && !oid_is_valid(typentry.lt_opr) {
            return Err(Report::new(
                errcodes::ERRCODE_UNDEFINED_FUNCTION,
                format!(
                    "could not identify an ordering operator for type {}",
                    format_type_be(self, argtype)?
                ),
            )
            .hint("Use an explicit ordering operator or modify the query.")
            .into());
        }
        if !oid_is_valid(typentry.eq_opr) {
            return Err(Report::new(
                errcodes::ERRCODE_UNDEFINED_FUNCTION,
                format!(
                    "could not identify an equality operator for type {}",
                    format_type_be(self, argtype)?
                ),
            )
            .into());
        }
        if need == KeyRequirement::RecursiveUnion && !oid_is_valid(typentry.hash_proc) {
            return Err(Report::new(
                errcodes::ERRCODE_FEATURE_NOT_SUPPORTED,
                "could not implement recursive UNION",
            )
            .detail("All column datatypes must be hashable.")
            .into());
        }
        let some = |oid: Oid| oid_is_valid(oid).then_some(oid);
        // The family gives an order only when the type has `<` and a comparison function.
        let ordered = oid_is_valid(typentry.lt_opr) && oid_is_valid(typentry.cmp_proc);
        Ok(KeyOrder {
            family: some(typentry.btree_opf)
                .filter(|_| ordered)
                .map(OperatorFamily),
            equal: OperatorId(typentry.eq_opr),
            less: some(typentry.lt_opr).map(OperatorId),
            compare: some(typentry.cmp_proc).map(FunctionId),
            hash: some(typentry.hash_proc).map(FunctionId),
            collation: ty.collation,
            // The frontend decides this from the comparison function.
            native_order: false,
        })
    }

    /// The btree member that an index search on a key of type `key` runs for `operator`,
    /// or None. The caller checks the key's collation. Unlike PostgreSQL, it does not call the
    /// planner support function, so LIKE with a constant prefix gets None.
    /// - `key_is_right`: the key is the right operand, so the member is the commutator.
    ///   Example: `5 > x` searches the key `x` with `x < 5`.
    pub(crate) fn key_search(
        &self,
        operator: OperatorId,
        key: TypeId,
        key_is_right: bool,
    ) -> Result<Option<KeyMember>> {
        // FIXME(pg-composite): the type cache cannot read the fields of a composite type of a
        // user, so no index has such a key and the statement scans. The fields are in
        // `CatalogLookup::relation_attributes`, which `TypeLookup` lacks.
        if self.holds_composite(key.0)? {
            return Ok(None);
        }
        let typentry = lookup_type_cache(self, key.0)?;
        // Without `<` and a comparison function the type has no btree order, as in key_order.
        if !oid_is_valid(typentry.lt_opr) || !oid_is_valid(typentry.cmp_proc) {
            return Ok(None);
        }
        let opfamily = typentry.btree_opf;
        let member = if key_is_right {
            let comm_op = self.get_commutator(operator.0);
            if !oid_is_valid(comm_op) {
                return Ok(None);
            }
            comm_op
        } else {
            operator.0
        };
        Ok(self.btree_member(member, opfamily).map(|amop| KeyMember {
            strategy: btree_strategy(amop.amopstrategy),
            family: OperatorFamily(opfamily),
            key: TypeId(amop.amoplefttype),
            probe: TypeId(amop.amoprighttype),
        }))
    }

    /// The pg_amop row of `operator` in the btree family `family`.
    fn btree_member(&self, operator: Oid, family: Oid) -> Option<AmopRow> {
        self.catalog
            .amop_by_operator(operator, AMOP_SEARCH, family)
            .filter(|amop| amop.amopmethod == BTREE_AM_OID)
    }

    /// The btree comparison function of `family` for `left` and `right`, if any.
    pub(crate) fn family_compare(
        &self,
        family: OperatorFamily,
        left: TypeId,
        right: TypeId,
    ) -> Option<FunctionId> {
        let function = self.get_opfamily_proc(family.0, left.0, right.0, BTORDER_PROC);
        oid_is_valid(function).then_some(FunctionId(function))
    }

    /// Port of `get_sort_group_operators`. It returns all operators, and fails when one that
    /// a `need_*` flag asks for is missing.
    pub(super) fn get_sort_group_operators(
        &self,
        argtype: Oid,
        need_lt: bool,
        need_eq: bool,
        need_gt: bool,
    ) -> Result<TypeCacheEntry> {
        let typentry = lookup_type_cache(self, argtype)?;
        if (need_lt && !oid_is_valid(typentry.lt_opr))
            || (need_gt && !oid_is_valid(typentry.gt_opr))
        {
            return Err(Report::new(
                errcodes::ERRCODE_UNDEFINED_FUNCTION,
                format!(
                    "could not identify an ordering operator for type {}",
                    format_type_be(self, argtype)?
                ),
            )
            .hint("Use an explicit ordering operator or modify the query.")
            .into());
        }
        if need_eq && !oid_is_valid(typentry.eq_opr) {
            return Err(Report::new(
                errcodes::ERRCODE_UNDEFINED_FUNCTION,
                format!(
                    "could not identify an equality operator for type {}",
                    format_type_be(self, argtype)?
                ),
            )
            .into());
        }
        Ok(typentry)
    }

    /// The family and input type of `type_id`'s default operator class for `am_id`, or zeros.
    /// Example: the default btree class of int4 is `int4_ops`, in the family `integer_ops`.
    pub(super) fn default_opclass_family(&self, type_id: Oid, am_id: Oid) -> Result<(Oid, Oid)> {
        let opclass = get_default_opclass(self, type_id, am_id)?;
        if !oid_is_valid(opclass) {
            return Ok((INVALID_OID, INVALID_OID));
        }
        let row = self.catalog.opclass_by_oid(opclass).ok_or_else(|| {
            Report::internal(format!("cache lookup failed for opclass {opclass}"))
        })?;
        Ok((row.opcfamily, row.opcintype))
    }

    /// Port of `ResolveOpClass` for an index key with no operator class. Fails with 42704.
    /// Example: `CREATE INDEX ON t (p)` fails for a point column: point has no btree class.
    pub(crate) fn index_key_opclass(&self, type_id: Oid) -> Result<Oid> {
        let opclass = get_default_opclass(self, type_id, BTREE_AM_OID)?;
        if !oid_is_valid(opclass) {
            return Err(Report::new(
                errcodes::ERRCODE_UNDEFINED_OBJECT,
                format!(
                    "data type {} has no default operator class for access method \"btree\"",
                    format_type_be(self, type_id)?
                ),
            )
            .hint(
                "You must specify an operator class for the index or define a default operator class for the data type.",
            ).into());
        }
        Ok(opclass)
    }

    /// Whether `type_id` is a composite type, a domain over one, or an array of these.
    // FIXME(pg-composite): the type cache reads only the built-in rows of pg_attribute, so it
    // refuses a user's row type. The fields of a composite type of a user are in
    // `CatalogLookup::relation_attributes`, and a lookup of them in TypeLookup replaces this test.
    fn holds_composite(&self, type_id: Oid) -> Result<bool> {
        let elem_type = get_base_element_type(self, type_id)?;
        if oid_is_valid(elem_type) {
            return self.holds_composite(elem_type);
        }
        let base = get_base_type(self, type_id)?;
        Ok(get_typtype(self, base)? == TYPTYPE_COMPOSITE)
    }
}

/// The strategy of a btree pg_amop.amopstrategy number.
fn btree_strategy(strategy: i16) -> Strategy {
    match strategy {
        BT_LESS_STRATEGY_NUMBER => Strategy::Less,
        BT_LESS_EQUAL_STRATEGY_NUMBER => Strategy::LessEqual,
        BT_EQUAL_STRATEGY_NUMBER => Strategy::Equal,
        BT_GREATER_EQUAL_STRATEGY_NUMBER => Strategy::GreaterEqual,
        BT_GREATER_STRATEGY_NUMBER => Strategy::Greater,
        other => unreachable!("a btree operator family has no strategy {other}"),
    }
}
