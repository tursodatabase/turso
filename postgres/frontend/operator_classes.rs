//! The btree operator classes of pg_opclass that PostgreSQL gives the key
//! columns of an index.

use crate::resolve::{
    get_element_type, is_preferred_type, type_category, CastMethod, Catalog, PgCatalog,
    ANYARRAYOID, ANYENUMOID, INVALID_OID,
};
use turso_core::dialect::CastContext;
use turso_pg_catalog::{PgOpclass, PG_OPCLASS};

/// The default btree operator class of the type with the oid `ty`, or None
/// when PostgreSQL has no such class. `ty` has no domain at the top, and
/// `is_enum` tells whether it is an enum. As in GetDefaultOpClass
/// (indexcmds.c), a class for exactly `ty` wins. Else the result is the one
/// class whose input type `ty` is binary coercible to, and a class for a
/// preferred type of the category of `ty` wins over the others.
pub(crate) fn default_btree_class(ty: i64, is_enum: bool) -> Option<&'static PgOpclass> {
    let defaults = PG_OPCLASS
        .iter()
        .filter(|class| class.opcmethod == BTREE && class.opcdefault);
    if let Some(exact) = defaults
        .clone()
        .find(|class| i64::from(class.opcintype) == ty)
    {
        return Some(exact);
    }
    // An enum, which has no row in `PgCatalog`, is in no category that a
    // built-in input type is preferred in.
    let category = type_category(&PgCatalog, ty).ok();
    let compatible =
        defaults.filter(|class| is_binary_coercible(ty, is_enum, i64::from(class.opcintype)));
    let mut preferred = compatible
        .clone()
        .filter(|class| {
            category.is_some_and(|category| {
                is_preferred_type(&PgCatalog, category, i64::from(class.opcintype)).unwrap_or(false)
            })
        })
        .peekable();
    if preferred.peek().is_some() {
        return only(preferred);
    }
    only(compatible)
}

/// The one item of `items`, or None when it has none or more than one.
fn only<T>(mut items: impl Iterator<Item = T>) -> Option<T> {
    let first = items.next()?;
    items.next().is_none().then_some(first)
}

/// Whether a value of the type `ty` is a value of the type `target` without a
/// conversion (IsBinaryCoercible in parse_coerce.c). `ty` has no domain at
/// the top.
///
/// FIXME(pg-catalog): `PgCatalog` has no pg_type rows for the enum types of
/// CREATE TYPE, so `is_enum` tells what typtype would. Five pseudo-types are
/// the input type of a default btree operator class: anyarray, anyenum,
/// record, anyrange and anymultirange. This code handles only anyarray and
/// anyenum, because tursopg has no composite, range or multirange columns.
/// `PgCatalog` rows for every type replace this.
fn is_binary_coercible(ty: i64, is_enum: bool, target: i64) -> bool {
    ty == target
        // PostgreSQL's type_is_array, which is also true for int2vector.
        || (target == ANYARRAYOID && get_element_type(&PgCatalog, ty) != INVALID_OID)
        || (target == ANYENUMOID && is_enum)
        || PgCatalog.pg_cast(ty, target).is_some_and(|cast| {
            cast.method == CastMethod::Binary && cast.context == CastContext::Implicit
        })
}

/// The oid of the pg_am row of btree.
const BTREE: u32 = 403;
