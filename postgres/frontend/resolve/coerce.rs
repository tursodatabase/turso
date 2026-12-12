// Translated from PostgreSQL 18.6, src/backend/parser/parse_coerce.c and src/backend/catalog/pg_inherits.c. See licenses/postgres-license.md.

use super::catalog::{
    get_base_type, get_element_type, get_type_category_preferred, is_complex, is_polymorphic_type,
    is_polymorphic_type_family1, typeid_type_is_composite, CastMethod, Catalog, TypeKind,
    ANYARRAYOID, ANYCOMPATIBLEARRAYOID, ANYCOMPATIBLEMULTIRANGEOID, ANYCOMPATIBLENONARRAYOID,
    ANYCOMPATIBLEOID, ANYCOMPATIBLERANGEOID, ANYELEMENTOID, ANYENUMOID, ANYMULTIRANGEOID,
    ANYNONARRAYOID, ANYOID, ANYRANGEOID, INT2VECTOROID, INTERNALOID, INVALID_OID, OIDVECTOROID,
    RECORDARRAYOID, RECORDOID, TYPCATEGORY_INVALID, TYPCATEGORY_STRING, UNKNOWNOID,
};
use super::{ArgCoercion, Reason};
use turso_core::dialect::CastContext as CoercionContext;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CoercionPathType {
    None,
    Func(i64),
    RelabelType,
    CoerceViaIo,
}

pub(crate) fn coerce_type(
    catalog: &dyn Catalog,
    input_type_id: i64,
    target_type_id: i64,
    ccontext: CoercionContext,
) -> Result<ArgCoercion, Reason> {
    if target_type_id == input_type_id {
        return Ok(ArgCoercion::None);
    }

    if target_type_id == ANYOID
        || target_type_id == ANYELEMENTOID
        || target_type_id == ANYNONARRAYOID
        || target_type_id == ANYCOMPATIBLEOID
        || target_type_id == ANYCOMPATIBLENONARRAYOID
    {
        return Ok(ArgCoercion::None);
    }

    if (target_type_id == ANYARRAYOID
        || target_type_id == ANYENUMOID
        || target_type_id == ANYRANGEOID
        || target_type_id == ANYMULTIRANGEOID
        || target_type_id == ANYCOMPATIBLEARRAYOID
        || target_type_id == ANYCOMPATIBLERANGEOID
        || target_type_id == ANYCOMPATIBLEMULTIRANGEOID)
        && input_type_id != UNKNOWNOID
    {
        get_base_type(catalog, input_type_id)?;
        return Ok(ArgCoercion::None);
    }

    // An argument of type unknown is always an untyped literal or a parameter here.
    if input_type_id == UNKNOWNOID {
        get_base_type(catalog, target_type_id)?;
        return Ok(ArgCoercion::Literal);
    }

    let coercion = match find_coercion_pathway(catalog, target_type_id, input_type_id, ccontext)? {
        CoercionPathType::None => None,
        CoercionPathType::Func(func_id) => Some(ArgCoercion::Function(func_id)),
        CoercionPathType::CoerceViaIo => Some(ArgCoercion::ViaInputOutput),
        CoercionPathType::RelabelType => Some(ArgCoercion::Relabel),
    };
    if let Some(coercion) = coercion {
        get_base_type(catalog, target_type_id)?;
        return Ok(coercion);
    }

    if input_type_id == RECORDOID && is_complex(catalog, target_type_id)? {
        return Err(Reason::Composite);
    }

    if target_type_id == RECORDOID && is_complex(catalog, input_type_id)? {
        return Err(Reason::Composite);
    }

    if target_type_id == RECORDARRAYOID && is_complex_array(catalog, input_type_id)? {
        return Err(Reason::Composite);
    }

    if type_inherits_from(catalog, input_type_id, target_type_id)?
        || type_is_of_typed_table(catalog, input_type_id)?
    {
        return Err(Reason::Composite);
    }

    panic!(
        "failed to find conversion function from {} to {}",
        catalog.format_type_name(input_type_id),
        catalog.format_type_name(target_type_id)
    );
}

pub(crate) fn can_coerce_type(
    catalog: &dyn Catalog,
    input_typeids: &[i64],
    target_typeids: &[i64],
    ccontext: CoercionContext,
) -> Result<bool, Reason> {
    assert_eq!(
        input_typeids.len(),
        target_typeids.len(),
        "every input type has a target type"
    );
    let mut have_generics = false;
    for (&input_type_id, &target_type_id) in input_typeids.iter().zip(target_typeids) {
        if input_type_id == target_type_id {
            continue;
        }

        if input_type_id == INTERNALOID || target_type_id == INTERNALOID {
            return Ok(false);
        }

        if target_type_id == ANYOID {
            continue;
        }

        if is_polymorphic_type_family1(target_type_id) {
            have_generics = true;
            continue;
        }

        if is_polymorphic_type(target_type_id) {
            return Err(Reason::Polymorphic);
        }

        if input_type_id == UNKNOWNOID {
            continue;
        }

        let pathtype = find_coercion_pathway(catalog, target_type_id, input_type_id, ccontext)?;
        if pathtype != CoercionPathType::None {
            continue;
        }

        if input_type_id == RECORDOID && is_complex(catalog, target_type_id)? {
            return Err(Reason::Composite);
        }

        if target_type_id == RECORDOID && is_complex(catalog, input_type_id)? {
            return Err(Reason::Composite);
        }

        if target_type_id == RECORDARRAYOID && is_complex_array(catalog, input_type_id)? {
            return Err(Reason::Composite);
        }

        if type_inherits_from(catalog, input_type_id, target_type_id)?
            || type_is_of_typed_table(catalog, input_type_id)?
        {
            continue;
        }

        return Ok(false);
    }

    if have_generics && !check_generic_type_consistency(catalog, input_typeids, target_typeids)? {
        return Ok(false);
    }

    Ok(true)
}

pub(crate) fn is_element_polymorphic_type(type_id: i64) -> bool {
    [ANYELEMENTOID, ANYNONARRAYOID, ANYENUMOID].contains(&type_id)
}

/// Whether the arguments that the row declares `anyelement`, `anynonarray`,
/// `anyenum`, `anyarray`, `anyrange` or `anymultirange` agree: the element
/// arguments have one type, an array argument has an array type, and a range
/// or multirange argument has a range or multirange type. The `anycompatible`
/// types are not handled.
fn check_generic_type_consistency(
    catalog: &dyn Catalog,
    actual_arg_types: &[i64],
    declared_arg_types: &[i64],
) -> Result<bool, Reason> {
    let mut elem_typeid = INVALID_OID;
    let mut array_typelem = INVALID_OID;
    let mut range_typeid = INVALID_OID;
    let mut multirange_typeid = INVALID_OID;
    let mut have_anynonarray = false;
    let mut have_anyenum = false;
    for (&actual, &declared) in actual_arg_types.iter().zip(declared_arg_types) {
        if !is_polymorphic_type_family1(declared) {
            continue;
        }
        have_anynonarray |= declared == ANYNONARRAYOID;
        have_anyenum |= declared == ANYENUMOID;
        if actual == UNKNOWNOID {
            continue;
        }
        match declared {
            ANYARRAYOID => {
                let actual = get_base_type(catalog, actual)?;
                let elem = get_element_type(catalog, actual);
                if elem == INVALID_OID {
                    return Ok(false);
                }
                if array_typelem != INVALID_OID && array_typelem != elem {
                    return Ok(false);
                }
                array_typelem = elem;
            }
            ANYRANGEOID | ANYMULTIRANGEOID => {
                let actual = get_base_type(catalog, actual)?;
                let kind = catalog.pg_type(actual).ok_or(Reason::MissingType)?.kind;
                let (wanted, seen) = if declared == ANYRANGEOID {
                    (TypeKind::Range, &mut range_typeid)
                } else {
                    (TypeKind::Multirange, &mut multirange_typeid)
                };
                if kind != wanted || (*seen != INVALID_OID && *seen != actual) {
                    return Ok(false);
                }
                *seen = actual;
            }
            _ => {
                if elem_typeid != INVALID_OID && elem_typeid != actual {
                    return Ok(false);
                }
                elem_typeid = actual;
            }
        }
    }
    if (range_typeid != INVALID_OID || multirange_typeid != INVALID_OID)
        && (elem_typeid != INVALID_OID || array_typelem != INVALID_OID)
    {
        return Err(Reason::Polymorphic);
    }
    if array_typelem != INVALID_OID {
        if elem_typeid != INVALID_OID && elem_typeid != array_typelem {
            return Ok(false);
        }
        elem_typeid = array_typelem;
    }
    if elem_typeid != INVALID_OID {
        if have_anynonarray && get_element_type(catalog, elem_typeid) != INVALID_OID {
            return Ok(false);
        }
        if have_anyenum
            && catalog
                .pg_type(elem_typeid)
                .ok_or(Reason::MissingType)?
                .kind
                != TypeKind::Enum
        {
            return Ok(false);
        }
    }
    Ok(true)
}

pub(crate) fn type_category(catalog: &dyn Catalog, type_id: i64) -> Result<char, Reason> {
    let (typcategory, _) = get_type_category_preferred(catalog, type_id)?;
    assert_ne!(typcategory, TYPCATEGORY_INVALID);
    Ok(typcategory)
}

pub(crate) fn is_preferred_type(
    catalog: &dyn Catalog,
    category: char,
    type_id: i64,
) -> Result<bool, Reason> {
    let (typcategory, typispreferred) = get_type_category_preferred(catalog, type_id)?;
    if category == typcategory || category == TYPCATEGORY_INVALID {
        Ok(typispreferred)
    } else {
        Ok(false)
    }
}

pub(crate) fn find_coercion_pathway(
    catalog: &dyn Catalog,
    target_type_id: i64,
    source_type_id: i64,
    ccontext: CoercionContext,
) -> Result<CoercionPathType, Reason> {
    let mut result = CoercionPathType::None;

    let source_type_id = if source_type_id != INVALID_OID {
        get_base_type(catalog, source_type_id)?
    } else {
        source_type_id
    };
    let target_type_id = if target_type_id != INVALID_OID {
        get_base_type(catalog, target_type_id)?
    } else {
        target_type_id
    };

    if source_type_id == target_type_id {
        return Ok(CoercionPathType::RelabelType);
    }

    if source_type_id == INTERNALOID || target_type_id == INTERNALOID {
        return Ok(CoercionPathType::None);
    }

    if let Some(cast_form) = catalog.pg_cast(source_type_id, target_type_id) {
        if ccontext >= cast_form.context {
            result = match cast_form.method {
                CastMethod::Function(castfunc) => CoercionPathType::Func(castfunc),
                CastMethod::InputOutput => CoercionPathType::CoerceViaIo,
                CastMethod::Binary => CoercionPathType::RelabelType,
            };
        }
    } else {
        if target_type_id != OIDVECTOROID && target_type_id != INT2VECTOROID {
            let target_elem = get_element_type(catalog, target_type_id);
            let source_elem = get_element_type(catalog, source_type_id);
            if target_elem != INVALID_OID && source_elem != INVALID_OID {
                let elempathtype =
                    find_coercion_pathway(catalog, target_elem, source_elem, ccontext)?;
                if elempathtype != CoercionPathType::None {
                    return Err(Reason::Array);
                }
            }
        }

        let to_string = ccontext >= CoercionContext::Assignment
            && type_category(catalog, target_type_id)? == TYPCATEGORY_STRING;
        if to_string
            || (ccontext >= CoercionContext::Explicit
                && type_category(catalog, source_type_id)? == TYPCATEGORY_STRING)
        {
            result = CoercionPathType::CoerceViaIo;
        }
    }

    Ok(result)
}

fn is_complex_array(catalog: &dyn Catalog, typid: i64) -> Result<bool, Reason> {
    let elemtype = get_element_type(catalog, typid);

    Ok(elemtype != INVALID_OID && is_complex(catalog, elemtype)?)
}

fn type_is_of_typed_table(catalog: &dyn Catalog, reltype_id: i64) -> Result<bool, Reason> {
    if is_complex(catalog, reltype_id)? {
        return Err(Reason::Composite);
    }

    Ok(false)
}

fn type_inherits_from(
    catalog: &dyn Catalog,
    subclass_type_id: i64,
    superclass_type_id: i64,
) -> Result<bool, Reason> {
    if !is_complex(catalog, subclass_type_id)? {
        return Ok(false);
    }
    if !typeid_type_is_composite(catalog, superclass_type_id)? {
        return Ok(false);
    }

    Err(Reason::Composite)
}
