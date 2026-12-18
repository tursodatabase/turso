// Translated from PostgreSQL 18.4, src/backend/utils/cache/typcache.c, src/backend/utils/cache/lsyscache.c, src/backend/commands/indexcmds.c and src/backend/optimizer/path/indxpath.c. See licenses/postgres-license.md.

//! Port of typcache.c and related code: a type's default operators and support functions,
//! from its default btree and hash operator classes.

use turso_ast::typed::{KeyNeed, KeyOrder, OperatorFamily, Strategy};
use turso_ast::{FunctionId, OperatorId, TypeId, ValueType};
use turso_pg_catalog::errcodes;

use crate::typing::catalog::{AmopRow, Oid};
use crate::typing::error::{Error, Result};
use crate::typing::oids::*;
use crate::typing::typer::Typer;

/// What `lookup_type_cache` finds with every operator flag set. 0 means none.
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

/// The btree family member that an index search on a key runs ([Typer::key_member]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct KeyMember {
    /// What the member tests, read as `key <strategy> other operand`.
    pub(crate) strategy: Strategy,
    /// The operator family of the key.
    pub(crate) family: OperatorFamily,
    /// The type of the key operand of the member (pg_amop.amoplefttype).
    pub(crate) key: TypeId,
    /// The type of the other operand of the member (pg_amop.amoprighttype).
    pub(crate) probe: TypeId,
}

/// The hash functions of both operand types of a hash-joinable operator.
/// Values that the operator calls equal get the same hash.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct HashFunctions {
    /// The function of the type of the left operand.
    pub(crate) left: FunctionId,
    /// The function of the type of the right operand.
    pub(crate) right: FunctionId,
}

impl Typer {
    /// The hash functions with which a hash join runs `operator` on a left
    /// operand of type `left`, or None when a hash join cannot run the
    /// operator (`op_hashjoinable` and `get_op_hash_functions`). The
    /// operator must say that it can (pg_operator.oprcanhash). For the `=`
    /// of arrays and of rows, which say so for every array and every row,
    /// the type cache says whether the type of the operand can be hashed.
    /// The functions are the support function 1 of a hash operator family
    /// that has the operator as its `=` (pg_amop and pg_amproc), for the
    /// type of each operand of the member.
    pub(crate) fn hash_functions(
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
            if amop.amopmethod != HASH_AM_OID || amop.amopstrategy != HT_EQUAL_STRATEGY {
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

    /// How values of `ty` are ordered and compared for equality when the
    /// statement names no operator (`get_sort_group_operators` and the type
    /// cache).
    pub(crate) fn key_order(&self, ty: ValueType, need: KeyNeed) -> Result<KeyOrder> {
        let argtype = ty.ty.id.0;
        let typentry = self.lookup_type_cache(argtype)?;
        if need == KeyNeed::Order && !oid_is_valid(typentry.lt_opr) {
            return Err(Error::new(
                errcodes::ERRCODE_UNDEFINED_FUNCTION,
                format!(
                    "could not identify an ordering operator for type {}",
                    self.format_type_be(argtype)?
                ),
            )
            .with_hint("Use an explicit ordering operator or modify the query."));
        }
        if !oid_is_valid(typentry.eq_opr) {
            return Err(Error::new(
                errcodes::ERRCODE_UNDEFINED_FUNCTION,
                format!(
                    "could not identify an equality operator for type {}",
                    self.format_type_be(argtype)?
                ),
            ));
        }
        if need == KeyNeed::RecursiveUnion && !oid_is_valid(typentry.hash_proc) {
            return Err(Error::new(
                errcodes::ERRCODE_FEATURE_NOT_SUPPORTED,
                "could not implement recursive UNION",
            )
            .with_detail("All column datatypes must be hashable."));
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
            engine_order: false,
        })
    }

    /// The member of the btree operator family of a key of type `key` that
    /// a search on the key runs for `operator`, or None when a search cannot
    /// run the operator (`match_opclause_to_indexcol` and
    /// `match_saopclause_to_indexcol`). The family is the one of the default
    /// btree operator class of the type, which is the class of each index
    /// key of the type. `key_is_right` says that the key is the right
    /// operand of the operator: the member is then the commutator of the
    /// operator. The caller tests the collation of the key
    /// (`IndexCollMatchesExprColl`).
    ///
    /// PostgreSQL then asks the planner support function of the function of
    /// the operator (`get_index_clause_from_support`), which finds a search
    /// for some operators that are no members, such as LIKE with a constant
    /// prefix. That is not translated: the answer is None.
    pub(crate) fn key_member(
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
        // As in key_order.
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

    /// The operator of `family` that tests `strategy` between a left value
    /// of type `left` and a right value of type `right`
    /// (`get_opfamily_member`).
    pub(crate) fn family_operator(
        &self,
        family: OperatorFamily,
        left: TypeId,
        right: TypeId,
        strategy: Strategy,
    ) -> Option<OperatorId> {
        let strategy = match strategy {
            Strategy::Less => BT_LESS_STRATEGY,
            Strategy::LessEqual => BT_LESS_EQUAL_STRATEGY,
            Strategy::Equal => BT_EQUAL_STRATEGY,
            Strategy::GreaterEqual => BT_GREATER_EQUAL_STRATEGY,
            Strategy::Greater => BT_GREATER_STRATEGY,
        };
        let operator = self.get_opfamily_member(family.0, left.0, right.0, strategy);
        oid_is_valid(operator).then_some(OperatorId(operator))
    }

    /// The btree comparison function of `family` for a `left` value and a
    /// `right` value (pg_amproc support function 1), if the family has one.
    pub(crate) fn family_compare(
        &self,
        family: OperatorFamily,
        left: TypeId,
        right: TypeId,
    ) -> Option<FunctionId> {
        let function = self.get_opfamily_proc(family.0, left.0, right.0, BTORDER_PROC);
        oid_is_valid(function).then_some(FunctionId(function))
    }

    /// Port of `get_sort_group_operators` with every operator asked for and none required.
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
            return Err(Error::new(
                errcodes::ERRCODE_UNDEFINED_FUNCTION,
                format!(
                    "could not identify an ordering operator for type {}",
                    self.format_type_be(argtype)?
                ),
            )
            .with_hint("Use an explicit ordering operator or modify the query."));
        }
        if need_eq && !oid_is_valid(typentry.eq_opr) {
            return Err(Error::new(
                errcodes::ERRCODE_UNDEFINED_FUNCTION,
                format!(
                    "could not identify an equality operator for type {}",
                    self.format_type_be(argtype)?
                ),
            ));
        }
        Ok(typentry)
    }

    /// Port of `lookup_type_cache` with every flag that the typer reads.
    pub(super) fn lookup_type_cache(&self, type_id: Oid) -> Result<TypeCacheEntry> {
        let typtup = self.type_row(type_id)?;
        if !typtup.typisdefined {
            return Err(Error::new(
                errcodes::ERRCODE_UNDEFINED_OBJECT,
                format!("type \"{}\" is only a shell", typtup.typname),
            ));
        }
        let (btree_opf, btree_opintype) = self.default_opclass_family(type_id, BTREE_AM_OID)?;
        let (hash_opf, hash_opintype) = self.default_opclass_family(type_id, HASH_AM_OID)?;

        let mut eq_opr = INVALID_OID;
        if oid_is_valid(btree_opf) {
            eq_opr = self.get_opfamily_member(
                btree_opf,
                btree_opintype,
                btree_opintype,
                BT_EQUAL_STRATEGY,
            );
        }
        let hash_eq_opr = if oid_is_valid(hash_opf) {
            self.get_opfamily_member(hash_opf, hash_opintype, hash_opintype, HT_EQUAL_STRATEGY)
        } else {
            INVALID_OID
        };
        if !oid_is_valid(eq_opr) {
            eq_opr = hash_eq_opr;
        }
        // Array and record operators work only when the elements or fields have them.
        if (eq_opr == ARRAY_EQ_OP && !self.array_element_entry(type_id, |e| e.eq_opr)?)
            || (eq_opr == RECORD_EQ_OP && !self.record_fields_have(type_id, false)?)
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
        let mut lt_opr = member(BT_LESS_STRATEGY);
        if (lt_opr == ARRAY_LT_OP && !self.array_element_entry(type_id, |e| e.cmp_proc)?)
            || (lt_opr == RECORD_LT_OP && !self.record_fields_have(type_id, true)?)
        {
            lt_opr = INVALID_OID;
        }
        let mut gt_opr = member(BT_GREATER_STRATEGY);
        if (gt_opr == ARRAY_GT_OP && !self.array_element_entry(type_id, |e| e.cmp_proc)?)
            || (gt_opr == RECORD_GT_OP && !self.record_fields_have(type_id, true)?)
        {
            gt_opr = INVALID_OID;
        }

        let mut cmp_proc = if oid_is_valid(btree_opf) {
            self.get_opfamily_proc(btree_opf, btree_opintype, btree_opintype, BTORDER_PROC)
        } else {
            INVALID_OID
        };
        if (cmp_proc == F_BTARRAYCMP && !self.array_element_entry(type_id, |e| e.cmp_proc)?)
            || (cmp_proc == F_BTRECORDCMP && !self.record_fields_have(type_id, true)?)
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
            let subtype = self.get_range_subtype(self.get_base_type(type_id)?);
            if !oid_is_valid(subtype) || !oid_is_valid(self.lookup_type_cache(subtype)?.hash_proc) {
                hash_proc = INVALID_OID;
            }
        }
        if hash_proc == F_HASH_MULTIRANGE {
            let range = self.get_multirange_range(self.get_base_type(type_id)?);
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
    pub(super) fn default_opclass_family(&self, type_id: Oid, am_id: Oid) -> Result<(Oid, Oid)> {
        let opclass = self.get_default_opclass(type_id, am_id)?;
        if !oid_is_valid(opclass) {
            return Ok((INVALID_OID, INVALID_OID));
        }
        let row = self
            .catalog
            .opclass_by_oid(opclass)
            .ok_or_else(|| Error::internal(format!("cache lookup failed for opclass {opclass}")))?;
        Ok((row.opcfamily, row.opcintype))
    }

    /// `ResolveOpClass` of `indexcmds.c` for a key that names no operator
    /// class: the default btree operator class of `type_id`, the type of
    /// a key column of an index. Fails with 42704 when the type has none.
    pub(crate) fn index_key_opclass(&self, type_id: Oid) -> Result<Oid> {
        let opclass = self.get_default_opclass(type_id, BTREE_AM_OID)?;
        if !oid_is_valid(opclass) {
            return Err(Error::new(
                errcodes::ERRCODE_UNDEFINED_OBJECT,
                format!(
                    "data type {} has no default operator class for access method \"btree\"",
                    self.format_type_be(type_id)?
                ),
            )
            .with_hint(
                "You must specify an operator class for the index or define a default operator class for the data type.",
            ));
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
            return Err(Error::new(
                errcodes::ERRCODE_DUPLICATE_OBJECT,
                format!(
                    "there are multiple default operator classes for data type {}",
                    self.format_type_be(type_id)?
                ),
            ));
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

    /// Port of `cache_record_field_properties`.
    fn record_fields_have(&self, type_id: Oid, _compare: bool) -> Result<bool> {
        if type_id == RECORDOID {
            // A record's fields are known only at run time.
            return Ok(true);
        }
        if self.holds_composite(type_id)? {
            // FIXME(pg-composite): needs the composite type's fields from pg_attribute.
            return Err(Error::unsupported(format!(
                "comparison of values of composite type {} is not supported",
                self.format_type_be(type_id)?
            )));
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
        BT_LESS_STRATEGY => Strategy::Less,
        BT_LESS_EQUAL_STRATEGY => Strategy::LessEqual,
        BT_EQUAL_STRATEGY => Strategy::Equal,
        BT_GREATER_EQUAL_STRATEGY => Strategy::GreaterEqual,
        BT_GREATER_STRATEGY => Strategy::Greater,
        other => unreachable!("a btree operator family has no strategy {other}"),
    }
}
