//! Ports of the functions of `src/backend/utils/cache/lsyscache.c` and
//! `typcache.c` that other ports call, with the functions of other files
//! that they need: `format_type.c`, `IsBinaryCoercible` of `parse_coerce.c`,
//! `GetDefaultOpClass` of `indexcmds.c` and `quote_qualified_identifier`
//! of `ruleutils.c`.
//!
//! A function here has the name of its C function. A C name in mixed case
//! is in snake case here: `getBaseType` is [get_base_type].
//!
//! A function of PostgreSQL that gives `InvalidOid` or 0 for a type that
//! does not exist does the same here. A function that stops with
//! `elog(ERROR, "cache lookup failed for type ...")` returns that error
//! (SQLSTATE XX000) here, because SQL can give any oid. A lookup of an
//! operator class or a function that the built-in rows must have panics.
//!
//! [FmgrInfo] is here because the type cache of PostgreSQL holds one for
//! each function that it finds.
//!
//! PostgreSQL reads the system catalogs of the database through the caches
//! of the backend. Here a function that reads pg_type gets a [TypeLookup],
//! which has the rows of the types that a user created. The session of a
//! call and the typer are both one. A function that reads the columns of a
//! relation that a user created gets them from the session
//! ([CatalogLookup::relation_attributes]). The rows of pg_opclass, pg_amop,
//! pg_amproc, pg_cast and pg_range are the built-in rows only: tursopg
//! refuses CREATE OPERATOR CLASS, CREATE CAST and range types.

use std::collections::HashMap;
use std::sync::{Arc, OnceLock, RwLock};

use crate::typing::{Builtins, Catalog, TypeRow};
use turso_core::{LimboError, Result, Value};
use turso_pg_catalog::{
    Oid, PgNamespace, PgOpclass, PgOperator, PgProc, PgRange, FIRST_NORMAL_OBJECT_ID, PG_AMOP,
    PG_AMPROC, PG_ATTRIBUTE, PG_CAST, PG_OPCLASS, PG_RANGE,
};

use crate::functions::call::{Call, Site, INVALID_OID};
use crate::functions::error::{
    ereport, Report, ERRCODE_DUPLICATE_OBJECT, ERRCODE_INTERNAL_ERROR, ERRCODE_UNDEFINED_FUNCTION,
    ERRCODE_UNDEFINED_OBJECT, ERRCODE_WRONG_OBJECT_TYPE,
};
use crate::functions::quote::quote_identifier;
use crate::functions::session::{Attribute, CatalogLookup, Session};
use crate::functions::PgFunction;

// The oids of pg_type rows that ports name (`catalog/pg_type_d.h`).
pub(crate) const BOOLOID: Oid = 16;
pub(crate) const BYTEAOID: Oid = 17;
pub(crate) const NAMEOID: Oid = 19;
pub(crate) const INT8OID: Oid = 20;
pub(crate) const INT2OID: Oid = 21;
pub(crate) const INT2VECTOROID: Oid = 22;
pub(crate) const INT4OID: Oid = 23;
pub(crate) const TEXTOID: Oid = 25;
pub(crate) const OIDOID: Oid = 26;
pub(crate) const OIDVECTOROID: Oid = 30;
pub(super) const JSONOID: Oid = 114;
pub(super) const FLOAT4OID: Oid = 700;
pub(crate) const FLOAT8OID: Oid = 701;
pub(crate) const UNKNOWNOID: Oid = 705;
pub(crate) const TEXTARRAYOID: Oid = 1009;
const BPCHAROID: Oid = 1042;
const VARCHAROID: Oid = 1043;
pub(crate) const DATEOID: Oid = 1082;
pub(crate) const TIMEOID: Oid = 1083;
pub(crate) const TIMESTAMPOID: Oid = 1114;
pub(crate) const TIMESTAMPTZOID: Oid = 1184;
pub(crate) const INTERVALOID: Oid = 1186;
pub(crate) const TIMETZOID: Oid = 1266;
pub(crate) const BITOID: Oid = 1560;
const VARBITOID: Oid = 1562;
pub(crate) const NUMERICOID: Oid = 1700;
pub(crate) const REGCLASSOID: Oid = 2205;
pub(crate) const REGTYPEOID: Oid = 2206;
pub(crate) const REGPROCOID: Oid = 24;
pub(crate) const REGPROCEDUREOID: Oid = 2202;
pub(crate) const RECORDOID: Oid = 2249;
pub(crate) const CSTRINGOID: Oid = 2275;
pub(crate) const ANYOID: Oid = 2276;
pub(crate) const ANYARRAYOID: Oid = 2277;
pub(crate) const TRIGGEROID: Oid = 2279;
pub(crate) const ANYELEMENTOID: Oid = 2283;
pub(crate) const RECORDARRAYOID: Oid = 2287;
pub(crate) const ANYNONARRAYOID: Oid = 2776;
pub(crate) const ANYENUMOID: Oid = 3500;
pub(crate) const ANYRANGEOID: Oid = 3831;
pub(crate) const ANYMULTIRANGEOID: Oid = 4537;
pub(crate) const ANYCOMPATIBLEMULTIRANGEOID: Oid = 4538;
pub(crate) const ANYCOMPATIBLEOID: Oid = 5077;
pub(crate) const ANYCOMPATIBLEARRAYOID: Oid = 5078;
pub(crate) const ANYCOMPATIBLENONARRAYOID: Oid = 5079;
pub(crate) const ANYCOMPATIBLERANGEOID: Oid = 5080;

// `pg_type.typtype` (`TYPTYPE_*`).
pub(crate) const TYPTYPE_BASE: char = 'b';
pub(crate) const TYPTYPE_COMPOSITE: char = 'c';
pub(crate) const TYPTYPE_DOMAIN: char = 'd';
pub(crate) const TYPTYPE_ENUM: char = 'e';
pub(crate) const TYPTYPE_MULTIRANGE: char = 'm';
pub(crate) const TYPTYPE_PSEUDO: char = 'p';
pub(crate) const TYPTYPE_RANGE: char = 'r';

/// `pg_type.typstorage` of a type that is never compressed or moved out of
/// line (`TYPSTORAGE_PLAIN`).
const TYPSTORAGE_PLAIN: char = 'p';

/// No category (`pg_type.typcategory`): the start value of a search.
pub(crate) const TYPCATEGORY_INVALID: char = '\0';

// The oids of pg_am rows (`catalog/pg_am_d.h`).
pub(crate) const BTREE_AM_OID: Oid = 403;
pub(crate) const HASH_AM_OID: Oid = 405;

// The strategy numbers of a B-tree operator class (`access/stratnum.h`).
pub(crate) const BT_LESS_STRATEGY_NUMBER: i16 = 1;
pub(crate) const BT_LESS_EQUAL_STRATEGY_NUMBER: i16 = 2;
pub(crate) const BT_EQUAL_STRATEGY_NUMBER: i16 = 3;
pub(crate) const BT_GREATER_EQUAL_STRATEGY_NUMBER: i16 = 4;
pub(crate) const BT_GREATER_STRATEGY_NUMBER: i16 = 5;
/// The strategy number of equality in a hash operator class.
pub(crate) const HT_EQUAL_STRATEGY_NUMBER: i16 = 1;

// The support function numbers of a B-tree and of a hash operator class
// (`access/nbtree.h`, `access/hash.h`).
pub(crate) const BTORDER_PROC: i16 = 1;
/// The number of the B-tree support function `in_range`. It says if a value is inside a RANGE
/// frame.
pub(crate) const BTINRANGE_PROC: i16 = 3;
pub(crate) const HASHSTANDARD_PROC: i16 = 1;
const HASHEXTENDED_PROC: i16 = 2;

// The operators and functions that `typcache.c` names
// (`catalog/pg_operator_d.h`, `utils/fmgroids.h`).
pub(crate) const ARRAY_EQ_OP: Oid = 1070;
pub(super) const ARRAY_LT_OP: Oid = 1072;
pub(super) const ARRAY_GT_OP: Oid = 1073;
pub(crate) const RECORD_EQ_OP: Oid = 2988;
const RECORD_LT_OP: Oid = 2990;
const RECORD_GT_OP: Oid = 2991;
const F_BTARRAYCMP: Oid = 382;
const F_BTRECORDCMP: Oid = 2987;
pub(crate) const F_HASH_ARRAY: Oid = 626;
const F_HASH_ARRAY_EXTENDED: Oid = 782;
const F_HASH_RANGE: Oid = 3902;
const F_HASH_RANGE_EXTENDED: Oid = 3417;
const F_HASH_MULTIRANGE: Oid = 4278;
const F_HASH_MULTIRANGE_EXTENDED: Oid = 4279;
pub(crate) const F_HASH_RECORD: Oid = 6192;
const F_HASH_RECORD_EXTENDED: Oid = 6193;
pub(crate) const F_ARRAY_SUBSCRIPT_HANDLER: Oid = 6179;

// The flags of [format_type_extended] (`utils/builtins.h`).
pub(crate) const FORMAT_TYPE_TYPEMOD_GIVEN: u16 = 0x01;
pub(super) const FORMAT_TYPE_ALLOW_INVALID: u16 = 0x02;
const FORMAT_TYPE_FORCE_QUALIFY: u16 = 0x04;
pub(super) const FORMAT_TYPE_INVALID_AS_NULL: u16 = 0x08;

/// PostgreSQL's `FmgrInfo`: a function that a port looks up once and then
/// calls many times, such as the comparison function of the elements of an
/// array. PostgreSQL's `fmgr_info` and `InitFunctionCallInfoData` make it,
/// and `FunctionCallInvoke` calls it.
pub(super) struct FmgrInfo<'a> {
    row: &'static PgProc,
    /// None when the function has no port. A call then fails.
    port: Option<PgFunction>,
    site: Site,
    session: &'a dyn Session,
}

impl<'a> FmgrInfo<'a> {
    /// The function with the pg_proc oid `function`, to call with the input
    /// collation `collation` in the session of `call`.
    pub(super) fn new(call: &Call<'a>, function: Oid, collation: Oid) -> Self {
        let row = PgProc::by_oid(function)
            .unwrap_or_else(|| panic!("pg_proc has no built-in row {function}"));
        Self {
            row,
            port: crate::functions::implementation(function),
            site: Site::with_collation(collation),
            session: call.session(),
        }
    }

    /// The pg_proc oid of the function (`fn_oid`).
    pub(super) fn fn_oid(&self) -> Oid {
        self.row.oid
    }

    /// Calls the function on `args`. The result is NULL when the function is
    /// strict and an argument is NULL. Fails with SQLSTATE 0A000 when the
    /// function has no port.
    pub(super) fn call(&self, args: &[Value]) -> Result<Value> {
        // PostgreSQL does not call a strict function on a NULL argument, so
        // such a call does not need the port.
        if self.row.proisstrict && args.iter().any(|arg| matches!(arg, Value::Null)) {
            return Ok(Value::Null);
        }
        let Some(port) = self.port else {
            // The error of a call that does not look the function up first.
            return crate::functions::oid_function_call(
                self.row.oid,
                &self.site,
                self.session,
                args,
            );
        };
        port(&Call::new(&self.site, self.session, args))
    }
}

/// The catalog rows that the ports of this file read and that a user can add.
#[turso_macros::delegatable(module = crate::functions::lsyscache)]
pub(crate) trait TypeLookup {
    /// `SearchSysCache1(TYPEOID, typid)`: the pg_type row with the oid
    /// `typid`, or None when no type has the oid. The functions of this file
    /// ask only for the oid of a type that a user created: a built-in oid
    /// names the same row in every database.
    fn type_row(&self, typid: Oid) -> Result<Option<TypeRow>>;

    /// `TypeIsVisible` of `namespace.c`: whether the name of the type
    /// `typid` without its schema finds this type through the search path.
    /// The type exists.
    fn type_is_visible(&self, typid: Oid) -> Result<bool>;

    /// `get_namespace_name` of `lsyscache.c`: the name of the schema with
    /// the oid `nspid`, or None when no schema has the oid.
    fn get_namespace_name(&self, nspid: Oid) -> Result<Option<String>>;
}

/// What `lookup_type_cache` of PostgreSQL gives for a type: columns of its
/// pg_type row, its default B-tree and hash operator classes, and the
/// operators and functions of those. A field is `InvalidOid` when the type
/// has no such operator class, operator or function.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TypeCacheEntry {
    pub(super) type_id: Oid,
    typlen: i16,
    typbyval: bool,
    typalign: char,
    typstorage: char,
    typtype: char,
    typrelid: Oid,
    typsubscript: Oid,
    typelem: Oid,
    pub(super) typarray: Oid,
    typcollation: Oid,
    /// The operator family and the input type of the default B-tree
    /// operator class.
    pub(crate) btree_opf: Oid,
    btree_opintype: Oid,
    /// The operator family and the input type of the default hash operator
    /// class.
    hash_opf: Oid,
    hash_opintype: Oid,
    /// The equality operator: that of the B-tree operator class, or else
    /// that of the hash operator class.
    pub(crate) eq_opr: Oid,
    pub(crate) lt_opr: Oid,
    pub(crate) gt_opr: Oid,
    /// The function of `eq_opr` (`eq_opr_finfo.fn_oid`).
    pub(super) eq_opr_func: Oid,
    /// The comparison function of the B-tree operator class.
    pub(crate) cmp_proc: Oid,
    pub(crate) hash_proc: Oid,
    pub(super) hash_extended_proc: Oid,
}

/// `lookup_type_cache` with every flag of an operator or a function set:
/// what the type cache knows about the type `type_id`.
///
/// PostgreSQL computes a field at the first call that asks for it. It
/// accepts a hash function only when the equality operator of the hash
/// operator class is the `eq_opr` that it found before, if it found one.
/// This function always finds `eq_opr` first. The two orders give the same
/// fields for every built-in type, and a test checks that.
///
/// The cache of this process keeps the entries of built-in types only. Such
/// an entry reads built-in rows only, which are the same in every database.
/// The entry of a type of a user is made again at each call: PostgreSQL's
/// cache belongs to one backend and is cleared when the catalog changes,
/// and one process here serves many databases.
// FIXME(pg-typcache): a cache of the entries of the types of users per
// session, cleared when the schema changes (TypeCacheRelCallback), would
// replace the work of each call.
pub(crate) fn lookup_type_cache(session: &dyn TypeLookup, type_id: Oid) -> Result<TypeCacheEntry> {
    if type_id >= FIRST_NORMAL_OBJECT_ID {
        return make_type_cache_entry(session, type_id, true);
    }
    static CACHE: OnceLock<RwLock<HashMap<Oid, TypeCacheEntry>>> = OnceLock::new();
    let cache = CACHE.get_or_init(Default::default);
    if let Some(entry) = cache.read().expect("no writer panics").get(&type_id) {
        return Ok(*entry);
    }
    // The lock is not held here: the entry of an array type needs the entry
    // of its element type.
    let entry = make_type_cache_entry(session, type_id, true)?;
    assert!(
        type_id < FIRST_NORMAL_OBJECT_ID,
        "the cache of the process holds no type of a user"
    );
    cache
        .write()
        .expect("no writer panics")
        .insert(type_id, entry);
    Ok(entry)
}

/// The entry of `type_id`. `eq_opr_first` says whether the equality operator
/// is known when the hash functions are looked up, as in a call of
/// `lookup_type_cache` that asks for both.
fn make_type_cache_entry(
    session: &dyn TypeLookup,
    type_id: Oid,
    eq_opr_first: bool,
) -> Result<TypeCacheEntry> {
    let Some(typtup) = type_row(session, type_id)? else {
        return Err(ereport(
            ERRCODE_UNDEFINED_OBJECT,
            format!("type with OID {type_id} does not exist"),
        ));
    };
    if !typtup.typisdefined {
        return Err(ereport(
            ERRCODE_UNDEFINED_OBJECT,
            format!("type \"{}\" is only a shell", typtup.typname),
        ));
    }
    let mut typentry = TypeCacheEntry {
        type_id,
        typlen: typtup.typlen,
        typbyval: typtup.typbyval,
        typalign: typtup.typalign,
        typstorage: typtup.typstorage,
        typtype: typtup.typtype,
        typrelid: typtup.typrelid,
        typsubscript: typtup.typsubscript,
        typelem: typtup.typelem,
        typarray: typtup.typarray,
        typcollation: typtup.typcollation,
        btree_opf: INVALID_OID,
        btree_opintype: INVALID_OID,
        hash_opf: INVALID_OID,
        hash_opintype: INVALID_OID,
        eq_opr: INVALID_OID,
        lt_opr: INVALID_OID,
        gt_opr: INVALID_OID,
        eq_opr_func: INVALID_OID,
        cmp_proc: INVALID_OID,
        hash_proc: INVALID_OID,
        hash_extended_proc: INVALID_OID,
    };

    let opclass = get_default_opclass(session, type_id, BTREE_AM_OID)?;
    if opclass != INVALID_OID {
        typentry.btree_opf = get_opclass_family(opclass);
        typentry.btree_opintype = get_opclass_input_type(opclass);
    }
    let opclass = get_default_opclass(session, type_id, HASH_AM_OID)?;
    if opclass != INVALID_OID {
        typentry.hash_opf = get_opclass_family(opclass);
        typentry.hash_opintype = get_opclass_input_type(opclass);
    }
    let (btree_opf, btree_opintype) = (typentry.btree_opf, typentry.btree_opintype);
    let (hash_opf, hash_opintype) = (typentry.hash_opf, typentry.hash_opintype);
    let btree_member = |strategy: i16| {
        if btree_opf == INVALID_OID {
            return INVALID_OID;
        }
        get_opfamily_member(btree_opf, btree_opintype, btree_opintype, strategy)
    };
    let hash_eq_opr = if hash_opf == INVALID_OID {
        INVALID_OID
    } else {
        get_opfamily_member(
            hash_opf,
            hash_opintype,
            hash_opintype,
            HT_EQUAL_STRATEGY_NUMBER,
        )
    };

    // array_eq and record_eq fail when an element type or a column type has
    // no equality. The type then has no equality either. The same holds for
    // the comparison and the hash functions below. A range type exists only
    // when its subtype has equality and a comparison, so it needs no check
    // for those.
    let elements = ElementProperties::of(session, &typentry)?;
    let mut eq_opr = btree_member(BT_EQUAL_STRATEGY_NUMBER);
    if eq_opr == INVALID_OID {
        eq_opr = hash_eq_opr;
    }
    if (eq_opr == ARRAY_EQ_OP && !elements.array.equality)
        || (eq_opr == RECORD_EQ_OP && !elements.record.equality)
    {
        eq_opr = INVALID_OID;
    }
    typentry.eq_opr = eq_opr;
    if eq_opr != INVALID_OID {
        typentry.eq_opr_func = get_opcode(eq_opr);
    }

    let mut lt_opr = btree_member(BT_LESS_STRATEGY_NUMBER);
    if (lt_opr == ARRAY_LT_OP && !elements.array.compare)
        || (lt_opr == RECORD_LT_OP && !elements.record.compare)
    {
        lt_opr = INVALID_OID;
    }
    typentry.lt_opr = lt_opr;

    let mut gt_opr = btree_member(BT_GREATER_STRATEGY_NUMBER);
    if (gt_opr == ARRAY_GT_OP && !elements.array.compare)
        || (gt_opr == RECORD_GT_OP && !elements.record.compare)
    {
        gt_opr = INVALID_OID;
    }
    typentry.gt_opr = gt_opr;

    let mut cmp_proc = INVALID_OID;
    if btree_opf != INVALID_OID {
        cmp_proc = get_opfamily_proc(btree_opf, btree_opintype, btree_opintype, BTORDER_PROC);
    }
    if (cmp_proc == F_BTARRAYCMP && !elements.array.compare)
        || (cmp_proc == F_BTRECORDCMP && !elements.record.compare)
    {
        cmp_proc = INVALID_OID;
    }
    typentry.cmp_proc = cmp_proc;

    // The hash functions must be those of the equality operator.
    let known_eq_opr = if eq_opr_first { eq_opr } else { INVALID_OID };
    let hash_matches_equality =
        hash_opf != INVALID_OID && (known_eq_opr == INVALID_OID || known_eq_opr == hash_eq_opr);
    let hash_support = |procnum: i16| {
        if !hash_matches_equality {
            return INVALID_OID;
        }
        get_opfamily_proc(hash_opf, hash_opintype, hash_opintype, procnum)
    };
    let mut hash_proc = hash_support(HASHSTANDARD_PROC);
    if (hash_proc == F_HASH_ARRAY && !elements.array.hashing)
        || (hash_proc == F_HASH_RECORD && !elements.record.hashing)
        || (hash_proc == F_HASH_RANGE && !elements.range.hashing)
        || (hash_proc == F_HASH_MULTIRANGE && !elements.multirange.hashing)
    {
        hash_proc = INVALID_OID;
    }
    typentry.hash_proc = hash_proc;

    let mut hash_extended_proc = hash_support(HASHEXTENDED_PROC);
    if (hash_extended_proc == F_HASH_ARRAY_EXTENDED && !elements.array.extended_hashing)
        || (hash_extended_proc == F_HASH_RECORD_EXTENDED && !elements.record.extended_hashing)
        || (hash_extended_proc == F_HASH_RANGE_EXTENDED && !elements.range.extended_hashing)
        || (hash_extended_proc == F_HASH_MULTIRANGE_EXTENDED
            && !elements.multirange.extended_hashing)
    {
        hash_extended_proc = INVALID_OID;
    }
    typentry.hash_extended_proc = hash_extended_proc;

    Ok(typentry)
}

/// Whether the parts of a type have equality, a comparison function and
/// hash functions: `TCFLAGS_HAVE_ELEM_*` and `TCFLAGS_HAVE_FIELD_*`.
#[derive(Clone, Copy, Default)]
struct Properties {
    equality: bool,
    compare: bool,
    hashing: bool,
    extended_hashing: bool,
}

impl Properties {
    fn of_entry(entry: &TypeCacheEntry) -> Self {
        Self {
            equality: entry.eq_opr != INVALID_OID,
            compare: entry.cmp_proc != INVALID_OID,
            hashing: entry.hash_proc != INVALID_OID,
            extended_hashing: entry.hash_extended_proc != INVALID_OID,
        }
    }
}

/// The properties of the parts of a type, for each way to read the type:
/// as an array, as a composite type, as a range and as a multirange.
/// PostgreSQL computes each of them only when a check needs it. Each is
/// computed here only for a type of that kind, so that a type does not look
/// at other types for nothing.
#[derive(Default)]
struct ElementProperties {
    array: Properties,
    record: Properties,
    range: Properties,
    multirange: Properties,
}

impl ElementProperties {
    fn of(session: &dyn TypeLookup, typentry: &TypeCacheEntry) -> Result<Self> {
        let mut properties = Self::default();

        // cache_array_element_properties
        let elem_type = get_base_element_type(session, typentry.type_id)?;
        if elem_type != INVALID_OID {
            properties.array = Properties::of_entry(&lookup_type_cache(session, elem_type)?);
        }

        // cache_record_field_properties
        if typentry.type_id == RECORDOID {
            // The columns of an anonymous row type are not known here.
            // PostgreSQL assumes that equality and comparison work, and that
            // hashing does not, because more types have a comparison than a
            // hash function.
            properties.record.equality = true;
            properties.record.compare = true;
        } else if typentry.typtype == TYPTYPE_COMPOSITE {
            properties.record = composite_properties(session, typentry.type_id, typentry.typrelid)?;
        } else if typentry.typtype == TYPTYPE_DOMAIN {
            // A domain over a composite type has the properties of that type.
            let base = existing_type_row(session, get_base_type(session, typentry.type_id)?)?;
            if base.typtype == TYPTYPE_COMPOSITE {
                properties.record = composite_properties(session, base.oid, base.typrelid)?;
            }
        }

        // cache_range_element_properties
        if typentry.typtype == TYPTYPE_RANGE {
            let subtype = get_range_subtype(session, typentry.type_id)?;
            if subtype != INVALID_OID {
                properties.range = Properties::of_entry(&lookup_type_cache(session, subtype)?);
            }
        }

        // cache_multirange_element_properties
        if typentry.typtype == TYPTYPE_MULTIRANGE {
            let range = get_multirange_range(session, typentry.type_id)?;
            let subtype = if range == INVALID_OID {
                INVALID_OID
            } else {
                get_range_subtype(session, range)?
            };
            if subtype != INVALID_OID {
                properties.multirange = Properties::of_entry(&lookup_type_cache(session, subtype)?);
            }
        }
        Ok(properties)
    }
}

/// The properties that all columns of the composite type `type_id`, with the
/// pg_class oid `typrelid`, have. A dropped column does not count.
fn composite_properties(
    session: &dyn TypeLookup,
    type_id: Oid,
    typrelid: Oid,
) -> Result<Properties> {
    // FIXME(pg-composite): PostgreSQL reads the columns of the row type of a
    // table or a composite type that a user created in pg_attribute, which has
    // the built-in rows only here. The fields of a composite type are in
    // `CatalogLookup::relation_attributes`, and a lookup of the columns of a
    // user's relation in TypeLookup replaces this refusal.
    if type_id >= FIRST_NORMAL_OBJECT_ID {
        return Err(Report::unsupported(format!(
            "comparison of values of composite type {} is not supported",
            format_type_be(session, type_id)?
        ))
        .into());
    }
    let mut properties = Properties {
        equality: true,
        compare: true,
        hashing: true,
        extended_hashing: true,
    };
    let columns = PG_ATTRIBUTE
        .iter()
        .filter(|attr| attr.attrelid == typrelid && attr.attnum > 0 && !attr.attisdropped);
    for attr in columns {
        let field = Properties::of_entry(&lookup_type_cache(session, attr.atttypid)?);
        properties.equality &= field.equality;
        properties.compare &= field.compare;
        properties.hashing &= field.hashing;
        properties.extended_hashing &= field.extended_hashing;
    }
    Ok(properties)
}

/// `lookup_rowtype_tupdesc` of `typcache.c`: the columns of the composite type `type_id`, in the
/// order of `attnum`.
/// - `typmod`: the type modifier of the value, which names the row type of a `record`.
pub(crate) fn lookup_rowtype_tupdesc(
    session: &dyn CatalogLookup,
    type_id: Oid,
    typmod: i32,
) -> Result<Arc<[Attribute]>> {
    if type_id == RECORDOID {
        return session.record_type_attributes(typmod).ok_or_else(|| {
            ereport(
                ERRCODE_WRONG_OBJECT_TYPE,
                "record type has not been registered",
            )
        });
    }
    // lookup_type_cache with TYPECACHE_TUPDESC, then the check of
    // lookup_rowtype_tupdesc_internal.
    let row = existing_type_row(session, type_id)?;
    if row.typtype != TYPTYPE_COMPOSITE {
        return Err(ereport(
            ERRCODE_WRONG_OBJECT_TYPE,
            format!(
                "type {} is not composite",
                format_type_be(session, type_id)?
            ),
        ));
    }
    Ok(relation_attributes(session, row.typrelid)?.into())
}

/// The columns of the relation `relid` in the order of `attnum`, as the tuple descriptor of
/// `relation_open(relid)` has them.
fn relation_attributes(session: &dyn CatalogLookup, relid: Oid) -> Result<Vec<Attribute>> {
    if relid >= FIRST_NORMAL_OBJECT_ID {
        return session.relation_attributes(relid);
    }
    Ok(builtin_relation_attributes(relid))
}

/// The columns of the built-in relation `relid` in the order of `attnum`. Empty for a relation
/// that is not built in.
pub(crate) fn builtin_relation_attributes(relid: Oid) -> Vec<Attribute> {
    let mut columns: Vec<_> = PG_ATTRIBUTE
        .iter()
        .filter(|attr| attr.attrelid == relid && attr.attnum > 0)
        .collect();
    columns.sort_by_key(|attr| attr.attnum);
    columns
        .into_iter()
        .map(|attr| Attribute {
            attname: attr.attname.to_string(),
            atttypid: attr.atttypid,
            attcollation: attr.attcollation,
            atttypmod: attr.atttypmod,
            attisdropped: attr.attisdropped,
        })
        .collect()
}

/// `GetDefaultOpClass` of `indexcmds.c`: the default operator class of the
/// access method `am_id` for the type `type_id`, or `InvalidOid`.
///
/// An operator class for the type itself wins. Without one, the class is
/// that of a type to which the type is binary-coercible: an array uses the
/// class of `anyarray`, an enum that of `anyenum`. Among several such
/// classes, the one of a preferred type of the type's category wins.
/// `varchar` is binary-coercible to `text` and to `bpchar`, and gets the
/// class of `text` that way.
pub(crate) fn get_default_opclass(
    session: &dyn TypeLookup,
    type_id: Oid,
    am_id: Oid,
) -> Result<Oid> {
    let mut result = INVALID_OID;
    let mut nexact = 0;
    let mut ncompatible = 0;
    let mut ncompatiblepreferred = 0;

    // If it is a domain, look at the base type instead.
    let type_id = get_base_type(session, type_id)?;
    let tcategory = existing_type_row(session, type_id)?.typcategory;

    for opclass in PG_OPCLASS.iter().filter(|row| row.opcmethod == am_id) {
        if !opclass.opcdefault {
            continue;
        }
        if opclass.opcintype == type_id {
            nexact += 1;
            result = opclass.oid;
        } else if nexact == 0 && is_binary_coercible(session, type_id, opclass.opcintype)? {
            if is_preferred_type(session, tcategory, opclass.opcintype)? {
                ncompatiblepreferred += 1;
                result = opclass.oid;
            } else if ncompatiblepreferred == 0 {
                ncompatible += 1;
                result = opclass.oid;
            }
        }
    }

    if nexact > 1 {
        return Err(ereport(
            ERRCODE_DUPLICATE_OBJECT,
            format!(
                "there are multiple default operator classes for data type {}",
                format_type_be(session, type_id)?
            ),
        ));
    }
    if nexact == 1 || ncompatiblepreferred == 1 || (ncompatiblepreferred == 0 && ncompatible == 1) {
        return Ok(result);
    }
    Ok(INVALID_OID)
}

/// `IsPreferredType` of `parse_coerce.c`: whether the type is the preferred
/// type of `category`, or of its own category when `category` is
/// [TYPCATEGORY_INVALID].
pub(crate) fn is_preferred_type(
    session: &dyn TypeLookup,
    category: char,
    type_id: Oid,
) -> Result<bool> {
    let row = existing_type_row(session, type_id)?;
    Ok((category == row.typcategory || category == TYPCATEGORY_INVALID) && row.typispreferred)
}

/// `IsBinaryCoercible` of `parse_coerce.c`: whether a value of the type
/// `srctype` is a value of the type `targettype` with no conversion.
pub(crate) fn is_binary_coercible(
    session: &dyn TypeLookup,
    srctype: Oid,
    targettype: Oid,
) -> Result<bool> {
    if srctype == targettype {
        return Ok(true);
    }
    // Anything is coercible to ANY, ANYELEMENT or ANYCOMPATIBLE.
    if targettype == ANYOID || targettype == ANYELEMENTOID || targettype == ANYCOMPATIBLEOID {
        return Ok(true);
    }
    // If the source is a domain, reduce it to its base type.
    let srctype = if srctype == INVALID_OID {
        srctype
    } else {
        get_base_type(session, srctype)?
    };
    if srctype == targettype {
        return Ok(true);
    }
    let accepted = match targettype {
        ANYARRAYOID | ANYCOMPATIBLEARRAYOID => type_is_array(session, srctype)?,
        ANYNONARRAYOID | ANYCOMPATIBLENONARRAYOID => !type_is_array(session, srctype)?,
        ANYENUMOID => type_is_enum(session, srctype)?,
        ANYRANGEOID | ANYCOMPATIBLERANGEOID => type_is_range(session, srctype)?,
        ANYMULTIRANGEOID | ANYCOMPATIBLEMULTIRANGEOID => type_is_multirange(session, srctype)?,
        // Any composite type is coercible to RECORD.
        RECORDOID => type_or_domain_type_relid(session, srctype)? != INVALID_OID,
        // Any array of a composite type is coercible to RECORD[].
        RECORDARRAYOID => {
            let elemtype = get_element_type(session, srctype)?;
            elemtype != INVALID_OID && type_or_domain_type_relid(session, elemtype)? != INVALID_OID
        }
        _ => false,
    };
    if accepted {
        return Ok(true);
    }
    // Else look in pg_cast: a cast that is implicit and has no function.
    Ok(PG_CAST.iter().any(|cast| {
        cast.castsource == srctype
            && cast.casttarget == targettype
            && cast.castmethod == 'b'
            && cast.castcontext == 'i'
    }))
}

/// `typeOrDomainTypeRelid` of `parse_type.c`: the pg_class oid of a
/// composite type or of a domain over one, or `InvalidOid` for another type.
pub(crate) fn type_or_domain_type_relid(session: &dyn TypeLookup, type_id: Oid) -> Result<Oid> {
    if type_id == INVALID_OID {
        return Ok(INVALID_OID);
    }
    Ok(existing_type_row(session, get_base_type(session, type_id)?)?.typrelid)
}

/// `get_opclass_family`: the operator family of the operator class
/// `opclass`.
fn get_opclass_family(opclass: Oid) -> Oid {
    opclass_row(opclass).opcfamily
}

/// `get_opclass_input_type`: the type that the operator class `opclass`
/// indexes.
fn get_opclass_input_type(opclass: Oid) -> Oid {
    opclass_row(opclass).opcintype
}

fn opclass_row(opclass: Oid) -> &'static PgOpclass {
    PgOpclass::by_oid(opclass)
        .unwrap_or_else(|| panic!("cache lookup failed for opclass {opclass}"))
}

/// `get_opfamily_member`: the operator of the family `opfamily` that has
/// the strategy number `strategy` for the two types, or `InvalidOid`.
fn get_opfamily_member(opfamily: Oid, lefttype: Oid, righttype: Oid, strategy: i16) -> Oid {
    PG_AMOP
        .iter()
        .find(|amop| {
            amop.amopfamily == opfamily
                && amop.amoplefttype == lefttype
                && amop.amoprighttype == righttype
                && amop.amopstrategy == strategy
        })
        .map_or(INVALID_OID, |amop| amop.amopopr)
}

/// `get_opfamily_proc`: the support function of the family `opfamily` that
/// has the number `procnum` for the two types, or `InvalidOid`.
pub(super) fn get_opfamily_proc(opfamily: Oid, lefttype: Oid, righttype: Oid, procnum: i16) -> Oid {
    PG_AMPROC
        .iter()
        .find(|amproc| {
            amproc.amprocfamily == opfamily
                && amproc.amproclefttype == lefttype
                && amproc.amprocrighttype == righttype
                && amproc.amprocnum == procnum
        })
        .map_or(INVALID_OID, |amproc| amproc.amproc)
}

/// `get_ordering_op_properties`: the B-tree operator family in which the
/// operator `opno` is the `<` or the `>` of a type, with that type and the
/// strategy number of the operator ([BT_LESS_STRATEGY_NUMBER] or
/// [BT_GREATER_STRATEGY_NUMBER]). None when the operator orders nothing.
pub(crate) fn get_ordering_op_properties(opno: Oid) -> Option<(Oid, Oid, i16)> {
    // PostgreSQL reads the rows in the order of the index on
    // (amopopr, amoppurpose, amopfamily) and takes the first that fits.
    let mut rows: Vec<_> = PG_AMOP.iter().filter(|amop| amop.amopopr == opno).collect();
    rows.sort_by_key(|amop| (u32::from(amop.amoppurpose), amop.amopfamily));
    rows.into_iter()
        .find(|amop| {
            // Only a B-tree orders, among the built-in access methods.
            amop.amopmethod == BTREE_AM_OID
                && matches!(
                    amop.amopstrategy,
                    BT_LESS_STRATEGY_NUMBER | BT_GREATER_STRATEGY_NUMBER
                )
                && amop.amoplefttype == amop.amoprighttype
        })
        .map(|amop| (amop.amopfamily, amop.amoplefttype, amop.amopstrategy))
}

/// `get_opcode`: the function of the operator `opno`, or `InvalidOid`.
fn get_opcode(opno: Oid) -> Oid {
    PgOperator::by_oid(opno).map_or(INVALID_OID, |row| row.oprcode)
}

/// Which input or output function [get_type_io_data] gives
/// (`IOFuncSelector`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum IOFuncSelector {
    Input,
    Output,
    Send,
}

/// The result of [get_type_io_data].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct TypeIoData {
    typlen: i16,
    typbyval: bool,
    typalign: char,
    /// The character between two elements in the text of an array of the
    /// type.
    pub(super) typdelim: char,
    /// The second argument of the input and receive functions.
    pub(super) typioparam: Oid,
    /// The function that `which_func` chose, or `InvalidOid` when the type
    /// has none.
    pub(super) func: Oid,
}

/// `get_type_io_data`: what a caller needs to read or write values of the
/// type `typid`.
pub(super) fn get_type_io_data(
    session: &dyn TypeLookup,
    typid: Oid,
    which_func: IOFuncSelector,
) -> Result<TypeIoData> {
    let row = existing_type_row(session, typid)?;
    Ok(TypeIoData {
        typlen: row.typlen,
        typbyval: row.typbyval,
        typalign: row.typalign,
        typdelim: row.typdelim,
        typioparam: get_type_io_param(&row),
        func: match which_func {
            IOFuncSelector::Input => row.typinput,
            IOFuncSelector::Output => row.typoutput,
            IOFuncSelector::Send => row.typsend,
        },
    })
}

/// `getTypeInputInfo`: the input function of the type `type_id` and the
/// second argument of that function.
pub(crate) fn get_type_input_info(session: &dyn TypeLookup, type_id: Oid) -> Result<(Oid, Oid)> {
    let row = existing_type_row(session, type_id)?;
    // Every type is defined and has an input function: tursopg has no
    // shell types (CREATE TYPE with a name only).
    assert!(row.typisdefined, "the type {type_id} is a shell");
    assert!(
        row.typinput != INVALID_OID,
        "the type {type_id} has no input function"
    );
    Ok((row.typinput, get_type_io_param(&row)))
}

/// `getTypeBinaryInputInfo`: the receive function of the type `type_id` and the second argument of
/// that function.
pub(super) fn get_type_binary_input_info(
    session: &dyn TypeLookup,
    type_id: Oid,
) -> Result<(Oid, Oid)> {
    let row = existing_type_row(session, type_id)?;
    if row.typreceive == INVALID_OID {
        return Err(ereport(
            ERRCODE_UNDEFINED_FUNCTION,
            format!(
                "no binary input function available for type {}",
                format_type_be(session, type_id)?
            ),
        ));
    }
    Ok((row.typreceive, get_type_io_param(&row)))
}

/// `getTypeIOParam`: an array type gets its element type as the parameter,
/// and every other type its own oid.
pub(crate) fn get_type_io_param(row: &TypeRow) -> Oid {
    if row.typelem != INVALID_OID {
        row.typelem
    } else {
        row.oid
    }
}

/// `get_typlen`: `pg_type.typlen`, or 0 for a type that does not exist.
pub(crate) fn get_typlen(session: &dyn TypeLookup, typid: Oid) -> Result<i16> {
    Ok(type_row(session, typid)?.map_or(0, |row| row.typlen))
}

/// `get_typtype`: `pg_type.typtype`, or `'\0'` for a type that does not
/// exist.
pub(crate) fn get_typtype(session: &dyn TypeLookup, typid: Oid) -> Result<char> {
    Ok(type_row(session, typid)?.map_or('\0', |row| row.typtype))
}

/// `type_is_rowtype`: whether the type is `record`, a composite type or a
/// domain over one.
pub(crate) fn type_is_rowtype(session: &dyn TypeLookup, typid: Oid) -> Result<bool> {
    if typid == RECORDOID {
        return Ok(true);
    }
    Ok(match get_typtype(session, typid)? {
        TYPTYPE_COMPOSITE => true,
        TYPTYPE_DOMAIN => {
            get_typtype(session, get_base_type(session, typid)?)? == TYPTYPE_COMPOSITE
        }
        _ => false,
    })
}

/// `type_is_enum`.
pub(crate) fn type_is_enum(session: &dyn TypeLookup, typid: Oid) -> Result<bool> {
    Ok(get_typtype(session, typid)? == TYPTYPE_ENUM)
}

/// `type_is_range`.
fn type_is_range(session: &dyn TypeLookup, typid: Oid) -> Result<bool> {
    Ok(get_typtype(session, typid)? == TYPTYPE_RANGE)
}

/// `type_is_multirange`.
fn type_is_multirange(session: &dyn TypeLookup, typid: Oid) -> Result<bool> {
    Ok(get_typtype(session, typid)? == TYPTYPE_MULTIRANGE)
}

/// `type_is_array`: whether the type is a true array type.
pub(crate) fn type_is_array(session: &dyn TypeLookup, typid: Oid) -> Result<bool> {
    Ok(get_element_type(session, typid)? != INVALID_OID)
}

/// `get_element_type`: the element type of a true array type, or
/// `InvalidOid` for another type. `name`, `point` and the other types of a
/// fixed length that have a `typelem` are not true arrays.
pub(crate) fn get_element_type(session: &dyn TypeLookup, typid: Oid) -> Result<Oid> {
    Ok(type_row(session, typid)?.map_or(INVALID_OID, |row| true_array_element(&row)))
}

/// `get_array_type`: the array type whose elements are of the type `typid`,
/// or `InvalidOid`.
pub(crate) fn get_array_type(session: &dyn TypeLookup, typid: Oid) -> Result<Oid> {
    Ok(type_row(session, typid)?.map_or(INVALID_OID, |row| row.typarray))
}

/// `get_base_element_type`: [get_element_type] of the base type of a
/// domain, or of the type itself.
pub(crate) fn get_base_element_type(session: &dyn TypeLookup, mut typid: Oid) -> Result<Oid> {
    loop {
        let Some(row) = type_row(session, typid)? else {
            return Ok(INVALID_OID);
        };
        if row.typtype != TYPTYPE_DOMAIN {
            return Ok(true_array_element(&row));
        }
        typid = row.typbasetype;
    }
}

/// `getBaseType`: the type under a stack of domains, or the type itself.
pub(crate) fn get_base_type(session: &dyn TypeLookup, typid: Oid) -> Result<Oid> {
    Ok(get_base_type_and_typmod(session, typid, -1)?.0)
}

/// `getBaseTypeAndTypmod`: the type under a stack of domains and the type
/// modifier that the lowest domain gives it, or the type itself and
/// `typmod`.
pub(crate) fn get_base_type_and_typmod(
    session: &dyn TypeLookup,
    mut typid: Oid,
    mut typmod: i32,
) -> Result<(Oid, i32)> {
    loop {
        let row = existing_type_row(session, typid)?;
        if row.typtype != TYPTYPE_DOMAIN {
            return Ok((typid, typmod));
        }
        assert!(typmod == -1, "a domain has no type modifier of its own");
        typid = row.typbasetype;
        typmod = row.typtypmod;
    }
}

/// `get_range_subtype`: the type of the bounds of a range type, or
/// `InvalidOid` for another type.
pub(crate) fn get_range_subtype(session: &dyn TypeLookup, range: Oid) -> Result<Oid> {
    if range >= FIRST_NORMAL_OBJECT_ID {
        assert_no_user_range(session, range)?;
        return Ok(INVALID_OID);
    }
    Ok(PgRange::by_rngtypid(range).map_or(INVALID_OID, |row| row.rngsubtype))
}

/// `get_multirange_range`: the range type of a multirange type, or
/// `InvalidOid` for another type.
pub(crate) fn get_multirange_range(session: &dyn TypeLookup, multirange: Oid) -> Result<Oid> {
    if multirange >= FIRST_NORMAL_OBJECT_ID {
        assert_no_user_range(session, multirange)?;
        return Ok(INVALID_OID);
    }
    Ok(PG_RANGE
        .iter()
        .find(|row| row.rngmultitypid == multirange)
        .map_or(INVALID_OID, |row| row.rngtypid))
}

/// pg_range has the built-in rows only: tursopg refuses range types of
/// users, so the type `typid` of a user is neither a range nor a
/// multirange.
fn assert_no_user_range(session: &dyn TypeLookup, typid: Oid) -> Result<()> {
    let typtype = get_typtype(session, typid)?;
    assert!(
        typtype != TYPTYPE_RANGE && typtype != TYPTYPE_MULTIRANGE,
        "the type {typid} of a user is a range"
    );
    Ok(())
}

/// `format_type_be`: the name of a type as an error message gives it.
pub(crate) fn format_type_be(session: &dyn TypeLookup, type_oid: Oid) -> Result<String> {
    let name = format_type_extended(session, type_oid, -1, 0, |_, _| {
        unreachable!("no type modifier is given")
    })?;
    Ok(name.expect("an invalid type is not allowed"))
}

/// `format_type_extended`: the name of a type as SQL writes it, with the
/// name of its schema when the search path does not find it.
///
/// `flags` are the `FORMAT_TYPE_*` bits. `typmodout` calls the function
/// with the given pg_proc oid, which gives the text of a type modifier. It
/// is called only with [FORMAT_TYPE_TYPEMOD_GIVEN] and a `typemod` that is
/// not negative, for a type that has such a function.
///
/// The result is None only for a type that does not exist, with
/// [FORMAT_TYPE_INVALID_AS_NULL].
pub(crate) fn format_type_extended(
    session: &dyn TypeLookup,
    type_oid: Oid,
    typemod: i32,
    flags: u16,
    typmodout: impl FnOnce(Oid, i32) -> Result<String>,
) -> Result<Option<String>> {
    let invalid_as_null = flags & FORMAT_TYPE_INVALID_AS_NULL != 0;
    let allow_invalid = flags & FORMAT_TYPE_ALLOW_INVALID != 0;
    if type_oid == INVALID_OID {
        if invalid_as_null {
            return Ok(None);
        } else if allow_invalid {
            return Ok(Some("-".to_string()));
        }
    }
    let Some(mut typeform) = type_row(session, type_oid)? else {
        if invalid_as_null {
            return Ok(None);
        } else if allow_invalid {
            return Ok(Some("???".to_string()));
        }
        return Err(cache_lookup_failed(type_oid));
    };

    // A true array type is shown as its element type and `[]`. A type such
    // as `name` is not a true array. A type with plain storage is not shown
    // so either: `oidvector` is not `oid[]`.
    let mut type_oid = type_oid;
    let is_array = is_true_array_type(&typeform) && typeform.typstorage != TYPSTORAGE_PLAIN;
    if is_array {
        let array_base_type = typeform.typelem;
        typeform = match type_row(session, array_base_type)? {
            Some(row) => row,
            None if invalid_as_null => return Ok(None),
            None if allow_invalid => return Ok(Some("???[]".to_string())),
            None => return Err(cache_lookup_failed(type_oid)),
        };
        type_oid = array_base_type;
    }

    let typemod_given = flags & FORMAT_TYPE_TYPEMOD_GIVEN != 0;
    let with_typemod = typemod_given && typemod >= 0;
    let mut typmodout = Some(typmodout);
    let mut with_modifier = |typname: &str| -> Result<String> {
        let typmodout = typmodout.take().expect("a type name has one type modifier");
        print_typmod(typname, typemod, typeform.typmodout, typmodout)
    };

    // The types that the grammar of PostgreSQL has a special production
    // for. Each name here is one that the parser reads as the system type,
    // and not as a type of a user with the same name.
    let special: Option<String> = match type_oid {
        // `bit` and `character` with the type modifier -1 are not BIT and
        // CHARACTER, which mean a length of 1. They get their catalog name.
        BITOID if with_typemod => Some(with_modifier("bit")?),
        BITOID if typemod_given => None,
        BITOID => Some("bit".into()),
        BOOLOID => Some("boolean".into()),
        BPCHAROID if with_typemod => Some(with_modifier("character")?),
        BPCHAROID if typemod_given => None,
        BPCHAROID => Some("character".into()),
        FLOAT4OID => Some("real".into()),
        FLOAT8OID => Some("double precision".into()),
        INT2OID => Some("smallint".into()),
        INT4OID => Some("integer".into()),
        INT8OID => Some("bigint".into()),
        NUMERICOID if with_typemod => Some(with_modifier("numeric")?),
        NUMERICOID => Some("numeric".into()),
        INTERVALOID if with_typemod => Some(with_modifier("interval")?),
        INTERVALOID => Some("interval".into()),
        TIMEOID if with_typemod => Some(with_modifier("time")?),
        TIMEOID => Some("time without time zone".into()),
        TIMETZOID if with_typemod => Some(with_modifier("time")?),
        TIMETZOID => Some("time with time zone".into()),
        TIMESTAMPOID if with_typemod => Some(with_modifier("timestamp")?),
        TIMESTAMPOID => Some("timestamp without time zone".into()),
        TIMESTAMPTZOID if with_typemod => Some(with_modifier("timestamp")?),
        TIMESTAMPTZOID => Some("timestamp with time zone".into()),
        VARBITOID if with_typemod => Some(with_modifier("bit varying")?),
        VARBITOID => Some("bit varying".into()),
        VARCHAROID if with_typemod => Some(with_modifier("character varying")?),
        VARCHAROID => Some("character varying".into()),
        JSONOID => Some("json".into()),
        _ => None,
    };

    let mut buf = match special {
        Some(buf) => buf,
        None => {
            // The name of the catalog, with its schema when the search path
            // does not find the type or when the caller asks for it.
            let force_qualify = flags & FORMAT_TYPE_FORCE_QUALIFY != 0;
            let nspname = if !force_qualify && session.type_is_visible(typeform.oid)? {
                None
            } else {
                Some(get_namespace_name(session, typeform.typnamespace)?)
            };
            let buf = quote_qualified_identifier(nspname.as_deref(), &typeform.typname);
            if with_typemod {
                with_modifier(&buf)?
            } else {
                buf
            }
        }
    };
    if is_array {
        buf.push_str("[]");
    }
    Ok(Some(buf))
}

/// `printTypmod` of `format_type.c`: a type name with its type modifier.
fn print_typmod(
    typname: &str,
    typmod: i32,
    typmodout_oid: Oid,
    typmodout: impl FnOnce(Oid, i32) -> Result<String>,
) -> Result<String> {
    assert!(typmod >= 0);
    if typmodout_oid == INVALID_OID {
        // The type has no function for it: the integer in parentheses.
        return Ok(format!("{typname}({typmod})"));
    }
    Ok(format!("{typname}{}", typmodout(typmodout_oid, typmod)?))
}

/// `get_namespace_name`: the name of the schema of an object that exists. A
/// built-in schema has the same name in every database.
pub(super) fn get_namespace_name(session: &dyn TypeLookup, nspid: Oid) -> Result<String> {
    if nspid < FIRST_NORMAL_OBJECT_ID {
        if let Some(row) = PgNamespace::by_oid(nspid) {
            return Ok(row.nspname.to_string());
        }
    }
    session.get_namespace_name(nspid)?.ok_or_else(|| {
        ereport(
            ERRCODE_INTERNAL_ERROR,
            format!("cache lookup failed for namespace {nspid}"),
        )
    })
}

/// `quote_qualified_identifier` of `ruleutils.c`.
// FIXME(pg-guc): PostgreSQL quotes every name when the setting
// `quote_all_identifiers` is on. This function has no session, and does as
// if the setting was off, which is its value in a new database. Passing the
// session's value here replaces this.
pub(crate) fn quote_qualified_identifier(qualifier: Option<&str>, ident: &str) -> String {
    match qualifier {
        Some(qualifier) => format!(
            "{}.{}",
            quote_identifier(qualifier, false),
            quote_identifier(ident, false)
        ),
        None => quote_identifier(ident, false).into_owned(),
    }
}

/// The element type of a true array type, or `InvalidOid`.
fn true_array_element(row: &TypeRow) -> Oid {
    if is_true_array_type(row) {
        row.typelem
    } else {
        INVALID_OID
    }
}

/// `IsTrueArrayType`: whether values of the type have the form of an array
/// with dimensions and a null bitmap.
pub(crate) fn is_true_array_type(row: &TypeRow) -> bool {
    row.typelem != INVALID_OID && row.typsubscript == F_ARRAY_SUBSCRIPT_HANDLER
}

/// The pg_type row of `typid`, for a caller that PostgreSQL stops with
/// `cache lookup failed` when the type does not exist. SQL can give such
/// an oid, as in `array_in('{1}', 99999, -1)`, so it is an error and not a
/// panic.
pub(crate) fn existing_type_row(session: &dyn TypeLookup, typid: Oid) -> Result<TypeRow> {
    type_row(session, typid)?.ok_or_else(|| cache_lookup_failed(typid))
}

fn cache_lookup_failed(typid: Oid) -> LimboError {
    ereport(
        ERRCODE_INTERNAL_ERROR,
        format!("cache lookup failed for type {typid}"),
    )
}

/// The pg_type row of `typid`: `SearchSysCache1(TYPEOID, ...)`. None when
/// no type has the oid. A built-in oid names the same row in every
/// database, so only the row of a type of a user needs the session.
fn type_row(session: &dyn TypeLookup, typid: Oid) -> Result<Option<TypeRow>> {
    if typid < FIRST_NORMAL_OBJECT_ID {
        return Ok(Builtins.type_by_oid(typid));
    }
    session.type_row(typid)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::functions::tests::Raised;
    use crate::functions::FixedSession;
    use turso_pg_catalog::{PgAm, PG_TYPE};

    fn code<T: std::fmt::Debug>(result: Result<T>) -> Raised {
        result.unwrap_err().into()
    }

    fn oid_of(typname: &str) -> Oid {
        PG_TYPE
            .iter()
            .find(|row| row.typname == typname)
            .unwrap_or_else(|| panic!("no type {typname}"))
            .oid
    }

    #[test]
    fn the_constants_are_the_oids_of_the_catalog() {
        let types = [
            (BOOLOID, "bool"),
            (NAMEOID, "name"),
            (INT8OID, "int8"),
            (INT2OID, "int2"),
            (INT2VECTOROID, "int2vector"),
            (INT4OID, "int4"),
            (TEXTOID, "text"),
            (OIDOID, "oid"),
            (OIDVECTOROID, "oidvector"),
            (JSONOID, "json"),
            (FLOAT4OID, "float4"),
            (FLOAT8OID, "float8"),
            (UNKNOWNOID, "unknown"),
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
            (CSTRINGOID, "cstring"),
            (ANYOID, "any"),
            (ANYARRAYOID, "anyarray"),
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
            assert_eq!(turso_pg_catalog::PgType::by_oid(oid).unwrap().typname, name);
        }
        let functions = [
            (F_BTARRAYCMP, "btarraycmp"),
            (F_BTRECORDCMP, "btrecordcmp"),
            (F_HASH_ARRAY, "hash_array"),
            (F_HASH_ARRAY_EXTENDED, "hash_array_extended"),
            (F_HASH_RANGE, "hash_range"),
            (F_HASH_RANGE_EXTENDED, "hash_range_extended"),
            (F_HASH_MULTIRANGE, "hash_multirange"),
            (F_HASH_MULTIRANGE_EXTENDED, "hash_multirange_extended"),
            (F_HASH_RECORD, "hash_record"),
            (F_HASH_RECORD_EXTENDED, "hash_record_extended"),
            (F_ARRAY_SUBSCRIPT_HANDLER, "array_subscript_handler"),
        ];
        for (oid, name) in functions {
            assert_eq!(PgProc::by_oid(oid).unwrap().prosrc, name);
        }
        let operators = [
            (ARRAY_EQ_OP, "array_eq"),
            (ARRAY_LT_OP, "array_lt"),
            (ARRAY_GT_OP, "array_gt"),
            (RECORD_EQ_OP, "record_eq"),
            (RECORD_LT_OP, "record_lt"),
            (RECORD_GT_OP, "record_gt"),
        ];
        for (oid, name) in operators {
            let function = PgOperator::by_oid(oid).unwrap().oprcode;
            assert_eq!(PgProc::by_oid(function).unwrap().prosrc, name);
        }
        assert_eq!(PgAm::by_oid(BTREE_AM_OID).unwrap().amname, "btree");
        assert_eq!(PgAm::by_oid(HASH_AM_OID).unwrap().amname, "hash");
    }

    /// The order in which PostgreSQL finds the equality operator and the
    /// hash functions does not change the entry of a built-in type.
    #[test]
    fn the_type_cache_does_not_depend_on_the_order_of_the_lookups() {
        for row in PG_TYPE.iter().filter(|row| row.typisdefined) {
            assert_eq!(
                make_type_cache_entry(&FixedSession::default(), row.oid, true).unwrap(),
                make_type_cache_entry(&FixedSession::default(), row.oid, false).unwrap(),
                "{}",
                row.typname
            );
        }
    }

    fn name_of(function: Oid) -> &'static str {
        PgProc::by_oid(function).map_or("-", |row| row.proname)
    }

    /// The functions of the entry of a type: equality, comparison, hash
    /// and extended hash.
    fn entry_names(typname: &str) -> [&'static str; 4] {
        let entry = lookup_type_cache(&FixedSession::default(), oid_of(typname)).unwrap();
        [
            name_of(entry.eq_opr_func),
            name_of(entry.cmp_proc),
            name_of(entry.hash_proc),
            name_of(entry.hash_extended_proc),
        ]
    }

    // PostgreSQL 18 gave the expected values. The default operator class
    // of a type is the class of an index on a column of the type
    // (`pg_index.indclass`), and the functions are those of the class in
    // pg_amop and pg_amproc. A function is missing ("-") when array_eq,
    // btarraycmp, hash_record and hash_record_extended fail on a value that
    // has an element or a column of the type with `could not identify ...`.
    #[test]
    fn the_type_cache_finds_the_functions_of_the_default_operator_classes() {
        assert_eq!(
            entry_names("int4"),
            ["int4eq", "btint4cmp", "hashint4", "hashint4extended"]
        );
        assert_eq!(
            entry_names("text"),
            ["texteq", "bttextcmp", "hashtext", "hashtextextended"]
        );
        // varchar has no operator class. It is binary-coercible to text and
        // to bpchar, and text is the preferred type of its category.
        assert_eq!(
            entry_names("varchar"),
            ["texteq", "bttextcmp", "hashtext", "hashtextextended"]
        );
        assert_eq!(
            entry_names("bpchar"),
            ["bpchareq", "bpcharcmp", "hashbpchar", "hashbpcharextended"]
        );
        // regtype is binary-coercible to oid.
        assert_eq!(
            entry_names("regtype"),
            ["oideq", "btoidcmp", "hashoid", "hashoidextended"]
        );
        // An array uses the operator classes of anyarray.
        let array = [
            "array_eq",
            "btarraycmp",
            "hash_array",
            "hash_array_extended",
        ];
        assert_eq!(entry_names("_int4"), array);
        // The elements of these arrays have no comparison or no hash
        // function, so the arrays have none.
        assert_eq!(
            entry_names("_xid"),
            ["array_eq", "-", "hash_array", "hash_array_extended"]
        );
        assert_eq!(entry_names("_point"), ["-", "-", "-", "-"]);
        assert_eq!(entry_names("_json"), ["-", "-", "-", "-"]);
        assert_eq!(entry_names("point"), ["-", "-", "-", "-"]);
        assert_eq!(
            entry_names("xid"),
            ["xideq", "-", "hashxid", "hashxidextended"]
        );
        // oidvector has its own operator classes. int2vector has none: it
        // is an array of int2 for the type cache.
        assert_eq!(
            entry_names("oidvector"),
            [
                "oidvectoreq",
                "btoidvectorcmp",
                "hashoidvector",
                "hashoidvectorextended"
            ]
        );
        assert_eq!(entry_names("int2vector"), array);
        assert_eq!(
            entry_names("int4range"),
            ["range_eq", "range_cmp", "hash_range", "hash_range_extended"]
        );
        assert_eq!(
            entry_names("int4multirange"),
            [
                "multirange_eq",
                "multirange_cmp",
                "hash_multirange",
                "hash_multirange_extended"
            ]
        );
        assert_eq!(
            entry_names("record"),
            ["record_eq", "btrecordcmp", "-", "-"]
        );
        // The row type of the catalog pg_am: oid, name, regproc and "char"
        // all compare and hash.
        assert_eq!(
            entry_names("pg_am"),
            [
                "record_eq",
                "btrecordcmp",
                "hash_record",
                "hash_record_extended"
            ]
        );
        // pg_type has a column of the type aclitem[], which has no
        // comparison.
        assert_eq!(
            entry_names("pg_type"),
            ["record_eq", "-", "hash_record", "hash_record_extended"]
        );
        assert_eq!(
            entry_names("aclitem"),
            ["aclitemeq", "-", "hash_aclitem", "hash_aclitem_extended"]
        );
        // A domain of information_schema over int4.
        assert_eq!(
            entry_names("cardinal_number"),
            ["int4eq", "btint4cmp", "hashint4", "hashint4extended"]
        );
    }

    #[test]
    fn the_type_cache_refuses_a_type_that_does_not_exist() {
        assert_eq!(
            code(lookup_type_cache(&FixedSession::default(), 1)),
            ("42704", "type with OID 1 does not exist".to_string())
        );
        assert_eq!(
            code(lookup_type_cache(&FixedSession::default(), 16384)).0,
            "0A000"
        );
    }

    /// A session with the enum `public.mood` (16385) and its array type
    /// `_mood` (16384), as CREATE TYPE makes them. `visible` says whether
    /// the search path finds them by name.
    fn session_with_an_enum(visible: bool) -> crate::functions::session::FixedCatalogSession {
        let int4 = Builtins.type_by_oid(INT4OID).unwrap();
        let int4_array = Builtins.type_by_oid(1007).unwrap();
        let mood = TypeRow {
            oid: 16385,
            typname: "mood".into(),
            typnamespace: 2200,
            typtype: TYPTYPE_ENUM,
            typcategory: 'E',
            typarray: 16384,
            typinput: 3506,
            typoutput: 3507,
            typreceive: 3532,
            typsend: 3533,
            ..int4
        };
        let mood_array = TypeRow {
            oid: 16384,
            typname: "_mood".into(),
            typnamespace: 2200,
            typelem: 16385,
            ..int4_array
        };
        let catalog = crate::functions::session::FixedCatalog::default()
            .namespace(2200, "public")
            .pg_type(mood, visible)
            .pg_type(mood_array, visible);
        FixedSession::default().with_catalog(catalog)
    }

    #[test]
    fn the_rows_of_the_types_of_a_user_come_from_the_session() {
        let session = session_with_an_enum(true);
        let output = get_type_io_data(&session, 16384, IOFuncSelector::Output).unwrap();
        assert_eq!(output.func, 751);
        assert_eq!(output.typioparam, 16385);
        let input = get_type_io_data(&session, 16385, IOFuncSelector::Input).unwrap();
        assert_eq!((input.func, input.typioparam), (3506, 16385));
        assert_eq!(get_element_type(&session, 16384).unwrap(), 16385);
        assert_eq!(get_array_type(&session, 16385).unwrap(), 16384);
        // An enum gets the operator classes of anyenum.
        assert_eq!(lookup_type_cache(&session, 16385).unwrap().cmp_proc, 3514);
        assert_eq!(lookup_type_cache(&session, 16384).unwrap().cmp_proc, 382);
        assert_eq!(format_type_be(&session, 16384).unwrap(), "mood[]");
        let hidden = session_with_an_enum(false);
        assert_eq!(format_type_be(&hidden, 16385).unwrap(), "public.mood");
        // An oid that no type has.
        assert_eq!(get_typtype(&session, 99999).unwrap(), '\0');
        assert_eq!(
            format_type_extended(&session, 99999, -1, FORMAT_TYPE_ALLOW_INVALID, |_, _| {
                unreachable!()
            })
            .unwrap()
            .as_deref(),
            Some("???")
        );
        assert_eq!(
            code(get_type_io_data(&session, 99999, IOFuncSelector::Output)),
            ("XX000", "cache lookup failed for type 99999".to_string())
        );
    }

    // `<` of int4 is the operator 97 and `>` the operator 521. Both are in
    // the B-tree family 1976, whose comparison function is btint4cmp.
    #[test]
    fn sort_operators() {
        let entry = lookup_type_cache(&FixedSession::default(), INT4OID).unwrap();
        assert_eq!((entry.lt_opr, entry.gt_opr), (97, 521));
        assert_eq!(
            get_ordering_op_properties(entry.lt_opr),
            Some((1976, INT4OID, BT_LESS_STRATEGY_NUMBER))
        );
        assert_eq!(
            get_ordering_op_properties(entry.gt_opr),
            Some((1976, INT4OID, BT_GREATER_STRATEGY_NUMBER))
        );
        assert_eq!(
            name_of(get_opfamily_proc(1976, INT4OID, INT4OID, BTORDER_PROC)),
            "btint4cmp"
        );
        assert_eq!(get_ordering_op_properties(entry.eq_opr), None);
    }

    // The columns of pg_type on PostgreSQL 18.
    #[test]
    fn element_and_array_types() {
        let int4_array = get_array_type(&FixedSession::default(), INT4OID).unwrap();
        assert_eq!(
            turso_pg_catalog::PgType::by_oid(int4_array)
                .unwrap()
                .typname,
            "_int4"
        );
        assert_eq!(
            get_element_type(&FixedSession::default(), int4_array).unwrap(),
            INT4OID
        );
        assert_eq!(
            get_element_type(&FixedSession::default(), INT4OID).unwrap(),
            INVALID_OID
        );
        // name and point have a typelem and are not true arrays.
        assert_eq!(
            get_element_type(&FixedSession::default(), NAMEOID).unwrap(),
            INVALID_OID
        );
        assert_eq!(
            get_element_type(&FixedSession::default(), oid_of("point")).unwrap(),
            INVALID_OID
        );
        // The vector types are true arrays.
        assert_eq!(
            get_element_type(&FixedSession::default(), OIDVECTOROID).unwrap(),
            OIDOID
        );
        assert_eq!(
            get_element_type(&FixedSession::default(), INT2VECTOROID).unwrap(),
            INT2OID
        );
        assert!(type_is_array(&FixedSession::default(), int4_array).unwrap());
        assert!(!type_is_array(&FixedSession::default(), NAMEOID).unwrap());
        assert_eq!(
            get_array_type(&FixedSession::default(), 1).unwrap(),
            INVALID_OID
        );
        assert_eq!(get_typtype(&FixedSession::default(), 1).unwrap(), '\0');
        assert_eq!(
            code(get_element_type(&FixedSession::default(), 16384)).0,
            "0A000"
        );

        let io =
            get_type_io_data(&FixedSession::default(), int4_array, IOFuncSelector::Input).unwrap();
        assert_eq!(name_of(io.func), "array_in");
        assert_eq!(io.typioparam, INT4OID);
        assert_eq!(
            (io.typlen, io.typbyval, io.typalign, io.typdelim),
            (-1, false, 'i', ',')
        );
        let io = get_type_io_data(&FixedSession::default(), INT4OID, IOFuncSelector::Send).unwrap();
        assert_eq!(name_of(io.func), "int4send");
        assert_eq!(io.typioparam, INT4OID);
        // The elements of a box[] have a semicolon between them.
        let io = get_type_io_data(
            &FixedSession::default(),
            oid_of("box"),
            IOFuncSelector::Output,
        )
        .unwrap();
        assert_eq!(io.typdelim, ';');
        let io = get_type_io_data(
            &FixedSession::default(),
            oid_of("_box"),
            IOFuncSelector::Output,
        )
        .unwrap();
        assert_eq!((io.typdelim, io.typalign), (';', 'd'));
    }

    #[test]
    fn domains_and_ranges() {
        let domain = oid_of("cardinal_number");
        assert_eq!(
            get_base_type(&FixedSession::default(), domain).unwrap(),
            INT4OID
        );
        assert_eq!(
            get_typtype(&FixedSession::default(), domain).unwrap(),
            TYPTYPE_DOMAIN
        );
        let range = oid_of("int4range");
        assert!(type_is_range(&FixedSession::default(), range).unwrap());
        assert_eq!(
            get_range_subtype(&FixedSession::default(), range).unwrap(),
            INT4OID
        );
        assert_eq!(
            get_range_subtype(&FixedSession::default(), INT4OID).unwrap(),
            INVALID_OID
        );
        let multirange = oid_of("int4multirange");
        assert!(type_is_multirange(&FixedSession::default(), multirange).unwrap());
        assert_eq!(
            get_multirange_range(&FixedSession::default(), multirange).unwrap(),
            range
        );
        assert!(type_is_rowtype(&FixedSession::default(), RECORDOID).unwrap());
        assert!(type_is_rowtype(&FixedSession::default(), oid_of("pg_am")).unwrap());
        assert!(!type_is_rowtype(&FixedSession::default(), INT4OID).unwrap());
    }

    // PostgreSQL 18: float8 is the preferred type of the category N, and text
    // that of S. With TYPCATEGORY_INVALID, the preferred type of each category
    // counts.
    #[test]
    fn preferred_types() {
        let preferred = |category, type_id| {
            is_preferred_type(&FixedSession::default(), category, type_id).unwrap()
        };
        assert!(preferred('N', FLOAT8OID));
        assert!(!preferred('N', INT4OID));
        assert!(!preferred('S', FLOAT8OID));
        assert!(preferred(TYPCATEGORY_INVALID, FLOAT8OID));
        assert!(preferred(TYPCATEGORY_INVALID, TEXTOID));
        assert!(!preferred(TYPCATEGORY_INVALID, INT4OID));
    }

    // The rows of pg_cast on PostgreSQL 18: varchar has binary casts to
    // text and to bpchar, and the vector types have no cast.
    #[test]
    fn binary_coercible() {
        let int4_array = get_array_type(&FixedSession::default(), INT4OID).unwrap();
        assert!(is_binary_coercible(&FixedSession::default(), VARCHAROID, TEXTOID).unwrap());
        assert!(is_binary_coercible(&FixedSession::default(), VARCHAROID, BPCHAROID).unwrap());
        assert!(!is_binary_coercible(&FixedSession::default(), VARCHAROID, NAMEOID).unwrap());
        assert!(!is_binary_coercible(&FixedSession::default(), INT4OID, INT8OID).unwrap());
        assert!(is_binary_coercible(&FixedSession::default(), int4_array, ANYARRAYOID).unwrap());
        assert!(is_binary_coercible(&FixedSession::default(), INT2VECTOROID, ANYARRAYOID).unwrap());
        assert!(!is_binary_coercible(&FixedSession::default(), INT4OID, ANYARRAYOID).unwrap());
        assert!(is_binary_coercible(&FixedSession::default(), INT4OID, ANYNONARRAYOID).unwrap());
        assert!(is_binary_coercible(&FixedSession::default(), INT4OID, ANYELEMENTOID).unwrap());
        assert!(!is_binary_coercible(&FixedSession::default(), INT4OID, ANYENUMOID).unwrap());
        assert!(
            is_binary_coercible(&FixedSession::default(), oid_of("int4range"), ANYRANGEOID)
                .unwrap()
        );
        assert!(is_binary_coercible(&FixedSession::default(), oid_of("pg_am"), RECORDOID).unwrap());
        assert!(!is_binary_coercible(&FixedSession::default(), INT4OID, RECORDOID).unwrap());
        assert!(
            is_binary_coercible(&FixedSession::default(), oid_of("cardinal_number"), INT4OID)
                .unwrap()
        );
        let oid_array = get_array_type(&FixedSession::default(), OIDOID).unwrap();
        assert!(!is_binary_coercible(&FixedSession::default(), OIDVECTOROID, oid_array).unwrap());
    }

    /// A catalog with one composite type that a user created.
    struct UserComposite(TypeRow);

    impl TypeLookup for UserComposite {
        fn type_row(&self, typid: Oid) -> Result<Option<TypeRow>> {
            Ok((typid == self.0.oid).then(|| self.0.clone()))
        }

        fn type_is_visible(&self, _typid: Oid) -> Result<bool> {
            Ok(true)
        }

        fn get_namespace_name(&self, _nspid: Oid) -> Result<Option<String>> {
            Ok(Some("public".to_string()))
        }
    }

    #[test]
    fn a_composite_type_of_a_user_has_no_type_cache_entry() {
        // As after `CREATE TYPE pair AS (a int, b int)`.
        let mut row = Builtins.type_by_oid(oid_of("pg_type")).unwrap();
        assert_eq!(row.typtype, TYPTYPE_COMPOSITE);
        row.oid = FIRST_NORMAL_OBJECT_ID;
        row.typname = "pair".into();
        row.typarray = INVALID_OID;
        let catalog = UserComposite(row);
        assert_eq!(
            code(lookup_type_cache(&catalog, FIRST_NORMAL_OBJECT_ID)),
            (
                "0A000",
                "comparison of values of composite type pair is not supported".to_string()
            )
        );
    }

    // `select format_type(oid, null) from pg_type` on PostgreSQL 18.
    #[test]
    fn format_type() {
        let name =
            |typname: &str| format_type_be(&FixedSession::default(), oid_of(typname)).unwrap();
        assert_eq!(name("int4"), "integer");
        assert_eq!(name("_int4"), "integer[]");
        assert_eq!(name("int2"), "smallint");
        assert_eq!(name("int8"), "bigint");
        assert_eq!(name("float4"), "real");
        assert_eq!(name("float8"), "double precision");
        assert_eq!(name("numeric"), "numeric");
        assert_eq!(name("bool"), "boolean");
        assert_eq!(name("bpchar"), "character");
        assert_eq!(name("_bpchar"), "character[]");
        assert_eq!(name("varchar"), "character varying");
        assert_eq!(name("_varchar"), "character varying[]");
        assert_eq!(name("time"), "time without time zone");
        assert_eq!(name("timetz"), "time with time zone");
        assert_eq!(name("_timetz"), "time with time zone[]");
        assert_eq!(name("timestamp"), "timestamp without time zone");
        assert_eq!(name("timestamptz"), "timestamp with time zone");
        assert_eq!(name("interval"), "interval");
        assert_eq!(name("bit"), "bit");
        assert_eq!(name("_bit"), "bit[]");
        assert_eq!(name("varbit"), "bit varying");
        assert_eq!(name("json"), "json");
        assert_eq!(name("jsonb"), "jsonb");
        assert_eq!(name("text"), "text");
        assert_eq!(name("name"), "name");
        assert_eq!(name("_name"), "name[]");
        assert_eq!(name("xml"), "xml");
        // `char` and `any` are keywords that the grammar reserves.
        assert_eq!(name("char"), "\"char\"");
        assert_eq!(name("_char"), "\"char\"[]");
        assert_eq!(name("any"), "\"any\"");
        // A vector type has plain storage and keeps its name.
        assert_eq!(name("oidvector"), "oidvector");
        assert_eq!(name("int2vector"), "int2vector");
        assert_eq!(name("_oidvector"), "oidvector[]");
        assert_eq!(name("anyarray"), "anyarray");
        assert_eq!(name("pg_type"), "pg_type");
        // A type of information_schema is not in the search path.
        assert_eq!(
            name("cardinal_number"),
            "information_schema.cardinal_number"
        );
        assert_eq!(
            name("_cardinal_number"),
            "information_schema.cardinal_number[]"
        );
        assert_eq!(name("sql_identifier"), "information_schema.sql_identifier");
    }

    // `select format_type(1043, 14)` and the like on PostgreSQL 18, which
    // sets FORMAT_TYPE_TYPEMOD_GIVEN and FORMAT_TYPE_ALLOW_INVALID. The
    // names with FORMAT_TYPE_FORCE_QUALIFY are those of
    // `pg_identify_object('pg_type'::regclass, oid, 0)`.
    #[test]
    fn format_type_with_a_type_modifier() {
        let given = FORMAT_TYPE_TYPEMOD_GIVEN | FORMAT_TYPE_ALLOW_INVALID;
        let varchar = |oid: Oid, typemod: i32, flags: u16| {
            format_type_extended(
                &FixedSession::default(),
                oid,
                typemod,
                flags,
                |function, typemod| {
                    assert_eq!(name_of(function), "varchartypmodout");
                    Ok(format!("({})", typemod - 4))
                },
            )
            .unwrap()
            .unwrap()
        };
        assert_eq!(varchar(VARCHAROID, 14, given), "character varying(10)");
        assert_eq!(
            varchar(oid_of("_varchar"), 14, given),
            "character varying(10)[]"
        );
        assert_eq!(varchar(VARCHAROID, -1, given), "character varying");
        assert_eq!(varchar(VARCHAROID, 14, 0), "character varying");
        let time = format_type_extended(
            &FixedSession::default(),
            TIMETZOID,
            2,
            given,
            |function, _| {
                assert_eq!(name_of(function), "timetztypmodout");
                Ok("(2) with time zone".to_string())
            },
        );
        assert_eq!(time.unwrap().unwrap(), "time(2) with time zone");

        let plain = |oid: Oid, typemod: i32, flags: u16| {
            format_type_extended(
                &FixedSession::default(),
                oid,
                typemod,
                flags,
                |_, _| unreachable!(),
            )
            .unwrap()
            .unwrap()
        };
        // `bpchar` and `bit` with a given modifier of -1 are not CHARACTER
        // and BIT.
        assert_eq!(plain(BPCHAROID, -1, given), "bpchar");
        assert_eq!(plain(BITOID, -1, given), "\"bit\"");
        // A type with no function for its modifier.
        assert_eq!(plain(INT4OID, 5, given), "integer");
        assert_eq!(plain(TEXTOID, 5, given), "text(5)");
        assert_eq!(plain(0, -1, given), "-");
        assert_eq!(plain(1, -1, given), "???");
        assert_eq!(
            plain(TEXTOID, -1, FORMAT_TYPE_FORCE_QUALIFY),
            "pg_catalog.text"
        );
        assert_eq!(
            plain(oid_of("_text"), -1, FORMAT_TYPE_FORCE_QUALIFY),
            "pg_catalog.text[]"
        );
        assert_eq!(
            plain(OIDVECTOROID, -1, FORMAT_TYPE_FORCE_QUALIFY),
            "pg_catalog.oidvector"
        );
        assert_eq!(plain(INT4OID, -1, FORMAT_TYPE_FORCE_QUALIFY), "integer");
        assert_eq!(
            format_type_extended(
                &FixedSession::default(),
                1,
                -1,
                FORMAT_TYPE_INVALID_AS_NULL,
                |_, _| unreachable!()
            )
            .unwrap(),
            None
        );
    }

    // `select quote_ident(...)` on PostgreSQL 18.
    #[test]
    fn identifiers() {
        let quote_identifier = |ident: &str| quote_qualified_identifier(None, ident);
        assert_eq!(quote_identifier("abc_1"), "abc_1");
        assert_eq!(quote_identifier("_a"), "_a");
        assert_eq!(quote_identifier("1a"), "\"1a\"");
        assert_eq!(quote_identifier("Abc"), "\"Abc\"");
        assert_eq!(quote_identifier("a b"), "\"a b\"");
        assert_eq!(quote_identifier("a$"), "\"a$\"");
        assert_eq!(quote_identifier("é"), "\"é\"");
        assert_eq!(quote_identifier("a\"b"), "\"a\"\"b\"");
        assert_eq!(quote_identifier(""), "\"\"");
        // A reserved keyword, and a keyword that is not reserved.
        assert_eq!(quote_identifier("select"), "\"select\"");
        assert_eq!(quote_identifier("char"), "\"char\"");
        assert_eq!(quote_identifier("name"), "name");
        assert_eq!(
            quote_qualified_identifier(Some("my schema"), "table"),
            "\"my schema\".\"table\""
        );
    }
}
