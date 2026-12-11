// Translated from PostgreSQL 18.6, src/backend/utils/cache/lsyscache.c, src/backend/parser/parse_type.c and src/include/catalog/pg_type.h. See licenses/postgres-license.md.

use super::Reason;
use turso_core::dialect::CastContext;

pub(crate) const INVALID_OID: i64 = 0;
pub(crate) const INT2VECTOROID: i64 = 22;
pub(crate) const OIDVECTOROID: i64 = 30;
pub(crate) const UNKNOWNOID: i64 = 705;
pub(crate) const RECORDOID: i64 = 2249;
pub(crate) const ANYOID: i64 = 2276;
pub(crate) const ANYARRAYOID: i64 = 2277;
pub(crate) const INTERNALOID: i64 = 2281;
pub(crate) const ANYELEMENTOID: i64 = 2283;
pub(crate) const RECORDARRAYOID: i64 = 2287;
pub(crate) const ANYNONARRAYOID: i64 = 2776;
pub(crate) const ANYENUMOID: i64 = 3500;
pub(crate) const ANYRANGEOID: i64 = 3831;
pub(crate) const ANYMULTIRANGEOID: i64 = 4537;
pub(crate) const ANYCOMPATIBLEMULTIRANGEOID: i64 = 4538;
pub(crate) const ANYCOMPATIBLEOID: i64 = 5077;
pub(crate) const ANYCOMPATIBLEARRAYOID: i64 = 5078;
pub(crate) const ANYCOMPATIBLENONARRAYOID: i64 = 5079;
pub(crate) const ANYCOMPATIBLERANGEOID: i64 = 5080;

pub(crate) const TYPCATEGORY_INVALID: char = '\0';
pub(crate) const TYPCATEGORY_STRING: char = 'S';

pub(crate) trait Catalog {
    fn pg_type(&self, oid: i64) -> Option<TypeRow>;

    /// The oid of the `pg_type` row with this `typname`, unless the type is only a shell.
    fn pg_type_oid(&self, name: &str) -> Option<i64>;

    fn pg_cast(&self, source: i64, target: i64) -> Option<CastRow>;

    fn pg_proc(&self, name: &str) -> Vec<ProcRow<'_>>;

    /// The name that PostgreSQL's `format_type` gives the type.
    fn format_type_name(&self, oid: i64) -> String;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TypeRow {
    pub category: char,
    pub is_preferred: bool,
    pub kind: TypeKind,
    /// `typelem` when the type subscripts as an array, 0 for any other type.
    pub array_element: i64,
    /// `typarray`: the array type over this type, 0 without one.
    pub array_type: i64,
}

/// `pg_type.typtype`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TypeKind {
    Base,
    Composite,
    Domain,
    Enum,
    Pseudo,
    Range,
    Multirange,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CastRow {
    pub context: CastContext,
    pub method: CastMethod,
}

/// `pg_cast.castmethod`, with `castfunc` for a cast that calls a function.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CastMethod {
    Function(i64),
    InputOutput,
    Binary,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ProcRow<'a> {
    pub oid: i64,
    /// `f` for a function, `a` for an aggregate.
    pub kind: char,
    pub arg_types: &'a [i64],
    pub result: i64,
    /// The element type of a variadic last parameter, 0 without one.
    pub variadic: i64,
    pub default_count: usize,
}

pub(crate) fn get_base_type(catalog: &dyn Catalog, typid: i64) -> Result<i64, Reason> {
    let typ_tup = catalog.pg_type(typid).ok_or(Reason::MissingType)?;
    if typ_tup.kind != TypeKind::Domain {
        return Ok(typid);
    }
    Err(Reason::Domain)
}

pub(crate) fn get_type_category_preferred(
    catalog: &dyn Catalog,
    typid: i64,
) -> Result<(char, bool), Reason> {
    let typtup = catalog.pg_type(typid).ok_or(Reason::MissingType)?;
    Ok((typtup.category, typtup.is_preferred))
}

pub(crate) fn get_element_type(catalog: &dyn Catalog, typid: i64) -> i64 {
    match catalog.pg_type(typid) {
        Some(typtup) => typtup.array_element,
        None => INVALID_OID,
    }
}

pub(crate) fn is_complex(catalog: &dyn Catalog, type_id: i64) -> Result<bool, Reason> {
    let type_tuple = catalog.pg_type(type_id).ok_or(Reason::MissingType)?;
    if type_tuple.kind == TypeKind::Domain {
        return Err(Reason::Domain);
    }
    Ok(type_tuple.kind == TypeKind::Composite)
}

pub(crate) fn typeid_type_is_composite(
    catalog: &dyn Catalog,
    type_id: i64,
) -> Result<bool, Reason> {
    let type_tuple = catalog.pg_type(type_id).ok_or(Reason::MissingType)?;
    Ok(type_tuple.kind == TypeKind::Composite)
}

pub(crate) fn is_polymorphic_type(typid: i64) -> bool {
    is_polymorphic_type_family1(typid) || is_polymorphic_type_family2(typid)
}

pub(crate) fn is_polymorphic_type_family1(typid: i64) -> bool {
    typid == ANYELEMENTOID
        || typid == ANYARRAYOID
        || typid == ANYNONARRAYOID
        || typid == ANYENUMOID
        || typid == ANYRANGEOID
        || typid == ANYMULTIRANGEOID
}

fn is_polymorphic_type_family2(typid: i64) -> bool {
    typid == ANYCOMPATIBLEOID
        || typid == ANYCOMPATIBLEARRAYOID
        || typid == ANYCOMPATIBLENONARRAYOID
        || typid == ANYCOMPATIBLERANGEOID
        || typid == ANYCOMPATIBLEMULTIRANGEOID
}
