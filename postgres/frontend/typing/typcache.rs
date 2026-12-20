// Translated from PostgreSQL 18.4, src/backend/utils/cache/typcache.c, src/backend/utils/cache/lsyscache.c, src/backend/commands/indexcmds.c and src/backend/optimizer/path/indxpath.c. See licenses/postgres-license.md.

//! Port of typcache.c and related code: a type's default operators and support functions,
//! from its default btree and hash operator classes.

use turso_ast::typed::{KeyOrder, KeyRequirement, OperatorFamily, Strategy};
use turso_ast::{FunctionId, OperatorId, TypeId, ValueType};
use turso_pg_catalog::errcodes;

use crate::functions::error::Report;
use crate::functions::lsyscache::{
    ARRAY_EQ_OP, ARRAY_GT_OP, ARRAY_LT_OP, BTORDER_PROC, BTREE_AM_OID, BT_EQUAL_STRATEGY_NUMBER,
    BT_GREATER_EQUAL_STRATEGY_NUMBER, BT_GREATER_STRATEGY_NUMBER, BT_LESS_EQUAL_STRATEGY_NUMBER,
    BT_LESS_STRATEGY_NUMBER, F_BTARRAYCMP, F_BTRECORDCMP, F_HASH_ARRAY, F_HASH_MULTIRANGE,
    F_HASH_RANGE, F_HASH_RECORD, HASHSTANDARD_PROC, HASH_AM_OID, HT_EQUAL_STRATEGY_NUMBER,
    RECORDOID, RECORD_EQ_OP, RECORD_GT_OP, RECORD_LT_OP, TYPTYPE_COMPOSITE,
};
use crate::functions::INVALID_OID;
use crate::typing::catalog::{AmopRow, Oid};
use crate::typing::oids::*;
use crate::typing::typer::TyperState;
use turso_core::Result;

/// A type's default operators and support functions, as `lookup_type_cache` returns them for
/// the flags that the typer reads. 0 means none.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct TypeCacheEntry {
    btree_opf: Oid,
    btree_opintype: Oid,
    hash_opf: Oid,
    hash_opintype: Oid,
    eq_opr: Oid,
    pub(super) lt_opr: Oid,
    gt_opr: Oid,
    pub(super) cmp_proc: Oid,
    hash_proc: Oid,
}

/// The btree family member that an index search on a key runs ([TyperState::key_search]).
/// Example: `x < 5::int8` on an int4 key runs `<(integer,bigint)` of the family `integer_ops`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct KeyMember {
    /// Read as `key <strategy> other operand`.
    pub(super) strategy: Strategy,
    family: OperatorFamily,
    /// The key's type, pg_amop.amoplefttype.
    pub(super) key: TypeId,
    /// The other operand's type, pg_amop.amoprighttype.
    pub(super) probe: TypeId,
}

/// The hash functions of both operand types of a hash-joinable operator.
/// Values that the operator calls equal get the same hash.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct HashFunctions {
    pub(super) left: FunctionId,
    pub(super) right: FunctionId,
}

impl TyperState {
    /// The hash functions for a hash join on `operator`, or None when it cannot hash.
    /// Port of `op_hashjoinable` and `get_op_hash_functions`.
    pub(super) fn hash_keys(
        &self,
        operator: OperatorId,
        left: TypeId,
    ) -> Result<Option<HashFunctions>> {
        let hashjoinable = match operator.0 {
            ARRAY_EQ_OP | RECORD_EQ_OP => {
                // FIXME(pg-composite): the type cache cannot read a composite type's fields, so it
                // refuses to hash it and the join compares each pair. Needs pg_attribute.
                if self.holds_composite(left.0)? {
                    return Ok(None);
                }
                let wanted = if operator.0 == ARRAY_EQ_OP {
                    F_HASH_ARRAY
                } else {
                    F_HASH_RECORD
                };
                self.lookup_type_cache(left.0)?.hash_proc == wanted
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
    pub(super) fn key_order(&self, ty: ValueType, need: KeyRequirement) -> Result<KeyOrder> {
        let argtype = ty.ty.id.0;
        let typentry = self.lookup_type_cache(argtype)?;
        if need == KeyRequirement::Order && !oid_is_valid(typentry.lt_opr) {
            return Err(Report::new(
                errcodes::ERRCODE_UNDEFINED_FUNCTION,
                format!(
                    "could not identify an ordering operator for type {}",
                    self.format_type_be(argtype)?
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
                    self.format_type_be(argtype)?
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
    /// or None. The caller checks the key's collation.
    /// - `key_is_right`: the key is the right operand, so the member is the commutator.
    ///   Example: `5 > x` searches the key `x` with `x < 5`.
    pub(super) fn key_search(
        &self,
        operator: OperatorId,
        key: TypeId,
        key_is_right: bool,
    ) -> Result<Option<KeyMember>> {
        // FIXME(pg-composite): the type cache cannot read a composite type's fields, so no
        // index has such a key and the statement scans. Needs pg_attribute.
        if self.holds_composite(key.0)? {
            return Ok(None);
        }
        let typentry = self.lookup_type_cache(key.0)?;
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
    pub(super) fn family_compare(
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
        let typentry = self.lookup_type_cache(argtype)?;
        if (need_lt && !oid_is_valid(typentry.lt_opr))
            || (need_gt && !oid_is_valid(typentry.gt_opr))
        {
            return Err(Report::new(
                errcodes::ERRCODE_UNDEFINED_FUNCTION,
                format!(
                    "could not identify an ordering operator for type {}",
                    self.format_type_be(argtype)?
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
                    self.format_type_be(argtype)?
                ),
            )
            .into());
        }
        Ok(typentry)
    }

    /// Port of `lookup_type_cache` with every flag that the typer reads.
    pub(super) fn lookup_type_cache(&self, type_id: Oid) -> Result<TypeCacheEntry> {
        let typtup = self.type_row(type_id)?;
        if !typtup.typisdefined {
            return Err(Report::new(
                errcodes::ERRCODE_UNDEFINED_OBJECT,
                format!("type \"{}\" is only a shell", typtup.typname),
            )
            .into());
        }
        let (btree_opf, btree_opintype) = self.default_opclass_family(type_id, BTREE_AM_OID)?;
        let (hash_opf, hash_opintype) = self.default_opclass_family(type_id, HASH_AM_OID)?;

        let mut eq_opr = INVALID_OID;
        if oid_is_valid(btree_opf) {
            eq_opr = self.get_opfamily_member(
                btree_opf,
                btree_opintype,
                btree_opintype,
                BT_EQUAL_STRATEGY_NUMBER,
            );
        }
        let hash_eq_opr = if oid_is_valid(hash_opf) {
            self.get_opfamily_member(
                hash_opf,
                hash_opintype,
                hash_opintype,
                HT_EQUAL_STRATEGY_NUMBER,
            )
        } else {
            INVALID_OID
        };
        if !oid_is_valid(eq_opr) {
            eq_opr = hash_eq_opr;
        }
        // Array and record operators work only when the elements or fields have them.
        if (eq_opr == ARRAY_EQ_OP && !self.array_element_entry(type_id, |e| e.eq_opr)?)
            || (eq_opr == RECORD_EQ_OP && !self.record_fields_have(type_id)?)
        {
            eq_opr = INVALID_OID;
        }

        let member = |strategy: i16| {
            if oid_is_valid(btree_opf) {
                self.get_opfamily_member(btree_opf, btree_opintype, btree_opintype, strategy)
            } else {
                INVALID_OID
            }
        };
        let mut lt_opr = member(BT_LESS_STRATEGY_NUMBER);
        if (lt_opr == ARRAY_LT_OP && !self.array_element_entry(type_id, |e| e.cmp_proc)?)
            || (lt_opr == RECORD_LT_OP && !self.record_fields_have(type_id)?)
        {
            lt_opr = INVALID_OID;
        }
        let mut gt_opr = member(BT_GREATER_STRATEGY_NUMBER);
        if (gt_opr == ARRAY_GT_OP && !self.array_element_entry(type_id, |e| e.cmp_proc)?)
            || (gt_opr == RECORD_GT_OP && !self.record_fields_have(type_id)?)
        {
            gt_opr = INVALID_OID;
        }

        let mut cmp_proc = if oid_is_valid(btree_opf) {
            self.get_opfamily_proc(btree_opf, btree_opintype, btree_opintype, BTORDER_PROC)
        } else {
            INVALID_OID
        };
        if (cmp_proc == F_BTARRAYCMP && !self.array_element_entry(type_id, |e| e.cmp_proc)?)
            || (cmp_proc == F_BTRECORDCMP && !self.record_fields_have(type_id)?)
        {
            cmp_proc = INVALID_OID;
        }

        // Use the hash function only when the hash class has the btree class's equality.
        let mut hash_proc = INVALID_OID;
        if oid_is_valid(hash_opf) && (!oid_is_valid(eq_opr) || eq_opr == hash_eq_opr) {
            hash_proc =
                self.get_opfamily_proc(hash_opf, hash_opintype, hash_opintype, HASHSTANDARD_PROC);
        }
        if hash_proc == F_HASH_ARRAY && !self.array_element_entry(type_id, |e| e.hash_proc)? {
            hash_proc = INVALID_OID;
        } else if hash_proc == F_HASH_RECORD {
            // FIXME(pg-composite): hashing a row type needs its fields from pg_attribute.
            hash_proc = INVALID_OID;
        } else if hash_proc == F_HASH_RANGE {
            // A domain has no pg_range row, so a domain over a range does not hash, as in
            // cache_range_element_properties: `WITH RECURSIVE` over one fails with 0A000.
            let subtype = self.get_range_subtype(type_id);
            if !oid_is_valid(subtype) || !oid_is_valid(self.lookup_type_cache(subtype)?.hash_proc) {
                hash_proc = INVALID_OID;
            }
        }
        if hash_proc == F_HASH_MULTIRANGE {
            // As for a range: a domain over a multirange does not hash.
            let range = self.get_multirange_range(type_id);
            let subtype = self.get_range_subtype(range);
            if !oid_is_valid(subtype) || !oid_is_valid(self.lookup_type_cache(subtype)?.hash_proc) {
                hash_proc = INVALID_OID;
            }
        }

        Ok(TypeCacheEntry {
            btree_opf,
            btree_opintype,
            hash_opf,
            hash_opintype,
            eq_opr,
            lt_opr,
            gt_opr,
            cmp_proc,
            hash_proc,
        })
    }

    /// The family and input type of `type_id`'s default operator class for `am_id`, or zeros.
    /// Example: the default btree class of int4 is `int4_ops`, in the family `integer_ops`.
    pub(super) fn default_opclass_family(&self, type_id: Oid, am_id: Oid) -> Result<(Oid, Oid)> {
        let opclass = self.get_default_opclass(type_id, am_id)?;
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
    pub(super) fn index_key_opclass(&self, type_id: Oid) -> Result<Oid> {
        let opclass = self.get_default_opclass(type_id, BTREE_AM_OID)?;
        if !oid_is_valid(opclass) {
            return Err(Report::new(
                errcodes::ERRCODE_UNDEFINED_OBJECT,
                format!(
                    "data type {} has no default operator class for access method \"btree\"",
                    self.format_type_be(type_id)?
                ),
            )
            .hint(
                "You must specify an operator class for the index or define a default operator class for the data type.",
            ).into());
        }
        Ok(opclass)
    }

    /// Port of `GetDefaultOpClass`. Returns 0 when there is none.
    fn get_default_opclass(&self, type_id: Oid, am_id: Oid) -> Result<Oid> {
        let mut result = INVALID_OID;
        let mut nexact = 0;
        let mut ncompatible = 0;
        let mut ncompatiblepreferred = 0;
        let type_id = self.get_base_type(type_id)?;
        let tcategory = self.type_category(type_id)?;
        for opclass in self.catalog.opclasses_of_method(am_id) {
            if !opclass.opcdefault {
                continue;
            }
            if opclass.opcintype == type_id {
                nexact += 1;
                result = opclass.oid;
            } else if nexact == 0 && self.is_binary_coercible(type_id, opclass.opcintype)? {
                if self.is_preferred_type(tcategory, opclass.opcintype)? {
                    ncompatiblepreferred += 1;
                    result = opclass.oid;
                } else if ncompatiblepreferred == 0 {
                    ncompatible += 1;
                    result = opclass.oid;
                }
            }
        }
        if nexact > 1 {
            return Err(Report::new(
                errcodes::ERRCODE_DUPLICATE_OBJECT,
                format!(
                    "there are multiple default operator classes for data type {}",
                    self.format_type_be(type_id)?
                ),
            )
            .into());
        }
        if nexact == 1
            || ncompatiblepreferred == 1
            || (ncompatiblepreferred == 0 && ncompatible == 1)
        {
            return Ok(result);
        }
        Ok(INVALID_OID)
    }

    /// Port of `cache_array_element_properties`.
    fn array_element_entry(
        &self,
        type_id: Oid,
        field: impl Fn(&TypeCacheEntry) -> Oid,
    ) -> Result<bool> {
        let elem_type = self.get_base_element_type(type_id);
        if !oid_is_valid(elem_type) {
            return Ok(false);
        }
        Ok(oid_is_valid(field(&self.lookup_type_cache(elem_type)?)))
    }

    /// Port of `cache_record_field_properties`. True for `record`, whose fields are known only
    /// at run time. Fails with 0A000 for a composite type.
    fn record_fields_have(&self, type_id: Oid) -> Result<bool> {
        if type_id == RECORDOID {
            // A record's fields are known only at run time.
            return Ok(true);
        }
        if self.holds_composite(type_id)? {
            // FIXME(pg-composite): needs the composite type's fields from pg_attribute.
            return Err(Report::unsupported(format!(
                "comparison of values of composite type {} is not supported",
                self.format_type_be(type_id)?
            ))
            .into());
        }
        Ok(false)
    }

    /// Whether `type_id` is a composite type, a domain over one, or an array of these.
    /// [Self::lookup_type_cache] refuses such a type.
    fn holds_composite(&self, type_id: Oid) -> Result<bool> {
        let elem_type = self.get_base_element_type(type_id);
        if oid_is_valid(elem_type) {
            return self.holds_composite(elem_type);
        }
        let base = self.get_base_type(type_id)?;
        Ok(self.get_typtype(base) == TYPTYPE_COMPOSITE)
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
