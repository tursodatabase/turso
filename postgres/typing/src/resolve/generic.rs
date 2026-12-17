// Translated from PostgreSQL 18.6, src/backend/parser/parse_coerce.c.
// See licenses/postgres-license.md.
use super::{can_coerce_type, catalog::*, Reason};
use crate::Coercion::Implicit;

/// select_common_type. Preserve a domain only if every input has that type.
pub fn common_oid(c: &dyn Catalog, inputs: &[i64]) -> Result<Option<i64>, Reason> {
    if inputs.is_empty() {
        return Ok(None);
    }
    Ok(select_common_type(c, inputs)?.ok())
}

/// On a category conflict, report the two types that failed to match.
pub(crate) fn select_common_type(
    c: &dyn Catalog,
    inputs: &[i64],
) -> Result<Result<i64, (i64, i64)>, Reason> {
    let first = inputs[0];
    if first != UNKNOWNOID && inputs.iter().all(|&t| t == first) {
        return Ok(Ok(first));
    }
    let mut result = UNKNOWNOID;
    for &oid in inputs {
        let next = get_base_type(c, oid)?;
        if next == UNKNOWNOID || next == result {
            continue;
        }
        if result != UNKNOWNOID {
            let (category, preferred) = get_type_category_preferred(c, result)?;
            if get_type_category_preferred(c, next)?.0 != category {
                return Ok(Err((result, next)));
            }
            if preferred
                || !can_coerce_type(c, &[result], &[next], Implicit)?
                || can_coerce_type(c, &[next], &[result], Implicit)?
            {
                continue;
            }
        }
        result = next;
    }
    Ok(Ok(if result == UNKNOWNOID { 25 } else { result }))
}

#[derive(Default)]
struct Family {
    elements: Vec<i64>,
    array: i64,
    range: i64,
    multi: i64,
    subtype: i64,
    nonarray: bool,
    enumeration: bool,
}

/// Check candidates before choosing one. Once chosen, replace polymorphic
/// slots in its argument list and result (enforce_generic_type_consistency).
pub fn signature(
    c: &dyn Catalog,
    actual: &[i64],
    declared: &[i64],
    result: Option<i64>,
) -> Result<Option<(Vec<i64>, i64)>, Reason> {
    let mut exact = Family::default();
    let mut compatible = Family::default();
    for (&a, &d) in actual.iter().zip(declared) {
        if !is_polymorphic_type(d) {
            continue;
        }
        let strict = is_polymorphic_type_family1(d);
        let f = if strict { &mut exact } else { &mut compatible };
        f.nonarray |= matches!(d, ANYNONARRAYOID | ANYCOMPATIBLENONARRAYOID);
        f.enumeration |= d == ANYENUMOID;
        if a == UNKNOWNOID {
            continue;
        }
        let base = get_base_type(c, a)?;
        match d {
            ANYARRAYOID | ANYCOMPATIBLEARRAYOID => {
                if a == ANYARRAYOID {
                    return Err(Reason::Polymorphic);
                }
                let elem = get_element_type(c, base);
                if elem == 0 || (strict && f.array != 0 && f.array != base) {
                    return Ok(None);
                }
                f.array = base;
                f.elements.push(elem);
            }
            ANYRANGEOID | ANYMULTIRANGEOID | ANYCOMPATIBLERANGEOID | ANYCOMPATIBLEMULTIRANGEOID => {
                let Some((range, sub, multi)) = c.range(base) else {
                    return Ok(None);
                };
                let wanted = if matches!(d, ANYRANGEOID | ANYCOMPATIBLERANGEOID) {
                    range
                } else {
                    multi
                };
                if base != wanted || (f.range != 0 && f.range != range) {
                    return Ok(None);
                }
                f.range = range;
                f.multi = multi;
                f.subtype = sub;
                f.elements.push(sub);
            }
            _ => f.elements.push(a),
        }
    }
    let elem = exact.elements.first().copied().unwrap_or(0);
    if exact.elements.iter().any(|&ty| ty != elem) {
        return Ok(None);
    }
    if elem != 0 {
        if exact.nonarray && get_element_type(c, get_base_type(c, elem)?) != 0 {
            return Ok(None);
        }
        if exact.enumeration && c.pg_type(elem).ok_or(Reason::MissingType)?.kind != TypeKind::Enum {
            return Ok(None);
        }
    }
    let common = if compatible.elements.is_empty() {
        25
    } else {
        let Some(ty) = common_oid(c, &compatible.elements)? else {
            return Ok(None);
        };
        for &input in &compatible.elements {
            if !can_coerce_type(c, &[input], &[ty], Implicit)? {
                return Ok(None);
            }
        }
        if compatible.nonarray && get_element_type(c, get_base_type(c, ty)?) != 0 {
            return Ok(None);
        }
        if compatible.subtype != 0 && ty != compatible.subtype {
            return Ok(None);
        }
        ty
    };
    let Some(result) = result else {
        return Ok(Some((vec![], 0)));
    };
    let array = |ty| c.pg_type(ty).map_or(0, |row| row.array_type);
    let concrete = |ty| match ty {
        ANYELEMENTOID | ANYNONARRAYOID | ANYENUMOID => elem,
        ANYARRAYOID if exact.array != 0 => exact.array,
        ANYARRAYOID => array(elem),
        ANYRANGEOID => exact.range,
        ANYMULTIRANGEOID => exact.multi,
        ANYCOMPATIBLEOID | ANYCOMPATIBLENONARRAYOID => common,
        ANYCOMPATIBLEARRAYOID => array(common),
        ANYCOMPATIBLERANGEOID => compatible.range,
        ANYCOMPATIBLEMULTIRANGEOID => compatible.multi,
        _ => ty,
    };
    let targets: Vec<_> = actual
        .iter()
        .zip(declared)
        .map(|(&a, &d)| {
            if d == ANYOID || (a != UNKNOWNOID && is_polymorphic_type_family1(d)) {
                a
            } else {
                concrete(d)
            }
        })
        .collect();
    let output = concrete(result);
    if (result == ANYARRAYOID && elem != 0 || result == ANYCOMPATIBLEARRAYOID) && output == 0 {
        return Err(Reason::MissingArrayType);
    }
    Ok((!targets.contains(&0) && output != 0).then_some((targets, output)))
}
