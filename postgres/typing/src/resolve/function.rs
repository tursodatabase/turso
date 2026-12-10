// Translated from PostgreSQL 18.6, src/backend/parser/parse_func.c. See licenses/postgres-license.md.

use super::candidates::{funcname_get_candidates, FuncCandidate, FunctionName};
use super::catalog::{
    get_base_type, get_type_category_preferred, is_complex, is_polymorphic_type,
    typeid_type_is_composite, Catalog, INTERNALOID, INVALID_OID, RECORDOID, TYPCATEGORY_INVALID,
    TYPCATEGORY_STRING, UNKNOWNOID,
};
use super::coerce::{
    can_coerce_type, coerce_type, find_coercion_pathway, is_element_polymorphic_type,
    is_preferred_type, type_category, CoercionPathType,
};
use super::error::{function_does_not_exist, function_is_not_unique};
use super::{ArgCoercion, ArgType, Reason, ResolveError, ResolvedCall, Variadic};
use crate::Coercion as CoercionContext;

const FUNC_MAX_ARGS: usize = 100;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FuncDetailCode {
    NotFound,
    Multiple,
    Normal,
    Procedure,
    Aggregate,
    WindowFunc,
    Coercion,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FuncDetail {
    pub code: FuncDetailCode,
    pub funcid: i64,
    pub rettype: i64,
    pub true_typeids: Vec<i64>,
    /// How many of the arguments a variadic parameter takes, 0 for a row that
    /// is not variadic.
    pub nvargs: usize,
}

pub fn parse_func_or_column(
    catalog: &dyn Catalog,
    funcname: FunctionName<'_>,
    fargs: &[ArgType],
) -> Result<Result<ResolvedCall, ResolveError>, Reason> {
    if fargs.len() > FUNC_MAX_ARGS {
        return Err(Reason::TooManyArguments);
    }

    let actual_arg_types = actual_types(fargs);
    let nargs = actual_arg_types.len();

    let could_be_projection = nargs == 1
        && (actual_arg_types[0] == RECORDOID || is_complex(catalog, actual_arg_types[0])?);

    let fdresult = func_get_detail(catalog, funcname, &actual_arg_types)?;

    match fdresult.code {
        FuncDetailCode::Normal => {}
        FuncDetailCode::Procedure => return Err(Reason::Procedure),
        FuncDetailCode::Aggregate => return Err(Reason::Aggregate),
        FuncDetailCode::WindowFunc => return Err(Reason::Window),
        FuncDetailCode::Coercion => return Err(Reason::Cast),
        FuncDetailCode::Multiple => {
            return Ok(Err(function_is_not_unique(&func_signature_string(
                catalog,
                funcname.name,
                &actual_arg_types,
            ))));
        }
        FuncDetailCode::NotFound => {
            if could_be_projection {
                return Err(Reason::Composite);
            }
            return Ok(Err(function_does_not_exist(&func_signature_string(
                catalog,
                funcname.name,
                &actual_arg_types,
            ))));
        }
    }

    let FuncDetail {
        funcid,
        rettype,
        true_typeids: declared_arg_types,
        nvargs,
        ..
    } = fdresult;

    if declared_arg_types
        .iter()
        .chain([&rettype])
        .any(|&type_id| is_polymorphic_type(type_id))
    {
        return Err(Reason::Polymorphic);
    }

    if declared_arg_types.contains(&INTERNALOID) || rettype == INTERNALOID {
        return Err(Reason::Internal);
    }

    let coercions = make_fn_arguments(catalog, &actual_arg_types, &declared_arg_types)?;
    let variadic = (nvargs > 0).then(|| Variadic {
        count: nvargs,
        element_type: declared_arg_types[nargs - 1],
    });

    Ok(Ok(ResolvedCall {
        oid: funcid,
        parameter_types: declared_arg_types,
        coercions,
        result_type: rettype,
        variadic,
    }))
}

/// What the result type of a call is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallResult {
    /// The type with this oid.
    Type(i64),
    /// The type of the argument at this index: the result of an aggregate
    /// that is `anyelement`, `anynonarray` or `anyenum`, as in
    /// `enforce_generic_type_consistency` of parse_coerce.c. It is the first
    /// argument declared with one of these types that has a known type, and
    /// `can_coerce_type` has checked that these arguments have one type.
    Argument(usize),
}

/// The oid of the aggregate that PostgreSQL picks for `funcname(fargs)`, when
/// it picks one.
pub(crate) fn aggregate_oid(
    catalog: &dyn Catalog,
    funcname: &str,
    fargs: &[ArgType],
) -> Option<i64> {
    let argtypes: Vec<i64> = fargs
        .iter()
        .map(|arg| match arg {
            ArgType::Known(argtype) => *argtype,
            ArgType::Unknown => UNKNOWNOID,
        })
        .collect();
    let detail = func_get_detail(catalog, FunctionName::built_in(funcname), &argtypes).ok()?;
    (detail.code == FuncDetailCode::Aggregate).then_some(detail.funcid)
}

/// The result type of the row that PostgreSQL picks for `funcname(fargs)`,
/// for a function, an aggregate or a window function. `None` when no row is
/// picked, or the result type is polymorphic, except for an aggregate (see
/// `CallResult::Argument`), or `internal`.
pub fn call_result(
    catalog: &dyn Catalog,
    funcname: FunctionName<'_>,
    fargs: &[ArgType],
) -> Option<CallResult> {
    let argtypes = actual_types(fargs);
    let detail = func_get_detail(catalog, funcname, &argtypes).ok()?;
    match detail.code {
        FuncDetailCode::Normal | FuncDetailCode::Aggregate | FuncDetailCode::WindowFunc => {}
        _ => return None,
    }
    let rettype = detail.rettype;
    if detail.code == FuncDetailCode::Aggregate && is_element_polymorphic_type(rettype) {
        return detail
            .true_typeids
            .iter()
            .zip(&argtypes)
            .position(|(&declared, &actual)| {
                is_element_polymorphic_type(declared) && actual != UNKNOWNOID
            })
            .map(CallResult::Argument);
    }
    (!is_polymorphic_type(rettype) && rettype != INTERNALOID).then_some(CallResult::Type(rettype))
}

fn actual_types(fargs: &[ArgType]) -> Vec<i64> {
    fargs
        .iter()
        .map(|arg| match arg {
            ArgType::Known(argtype) => *argtype,
            ArgType::Unknown => UNKNOWNOID,
        })
        .collect()
}

pub fn func_get_detail(
    catalog: &dyn Catalog,
    funcname: FunctionName<'_>,
    argtypes: &[i64],
) -> Result<FuncDetail, Reason> {
    let nargs = argtypes.len();
    let without_function = |code| FuncDetail {
        code,
        funcid: INVALID_OID,
        rettype: INVALID_OID,
        true_typeids: Vec::new(),
        nvargs: 0,
    };

    let raw_candidates = funcname_get_candidates(catalog, funcname, nargs)?;

    let mut best_candidate = raw_candidates
        .iter()
        .find(|candidate| candidate.args == argtypes)
        .cloned();

    if best_candidate.is_none() {
        if nargs == 1 {
            if let Some(target_type) = func_name_as_type(catalog, funcname.name)? {
                let source_type = argtypes[0];

                let iscoercion = if source_type == UNKNOWNOID {
                    true
                } else {
                    let cpathtype = find_coercion_pathway(
                        catalog,
                        target_type,
                        source_type,
                        CoercionContext::Explicit,
                    )?;
                    match cpathtype {
                        CoercionPathType::RelabelType => true,
                        CoercionPathType::CoerceViaIo => {
                            !((source_type == RECORDOID || is_complex(catalog, source_type)?)
                                && type_category(catalog, target_type)? == TYPCATEGORY_STRING)
                        }
                        _ => false,
                    }
                };

                if iscoercion {
                    return Ok(FuncDetail {
                        code: FuncDetailCode::Coercion,
                        funcid: INVALID_OID,
                        rettype: target_type,
                        true_typeids: argtypes.to_vec(),
                        nvargs: 0,
                    });
                }
            }
        }

        if !raw_candidates.is_empty() {
            let mut current_candidates = func_match_argtypes(catalog, argtypes, raw_candidates)?;

            if current_candidates.len() == 1 {
                best_candidate = current_candidates.pop();
            } else if current_candidates.len() > 1 {
                best_candidate = func_select_candidate(catalog, argtypes, current_candidates)?;

                if best_candidate.is_none() {
                    return Ok(without_function(FuncDetailCode::Multiple));
                }
            }
        }
    }

    let Some(best_candidate) = best_candidate else {
        return Ok(without_function(FuncDetailCode::NotFound));
    };

    if best_candidate.oid == INVALID_OID {
        return Ok(without_function(FuncDetailCode::Multiple));
    }

    let pform = catalog
        .pg_proc(funcname.name)
        .into_iter()
        .find(|pform| pform.oid == best_candidate.oid)
        .unwrap_or_else(|| panic!("cache lookup failed for function {}", best_candidate.oid));

    let code = match pform.kind {
        'a' => FuncDetailCode::Aggregate,
        'f' => FuncDetailCode::Normal,
        'p' => FuncDetailCode::Procedure,
        'w' => FuncDetailCode::WindowFunc,
        prokind => panic!("unrecognized prokind: {prokind}"),
    };

    Ok(FuncDetail {
        code,
        funcid: best_candidate.oid,
        rettype: pform.result,
        true_typeids: best_candidate.args,
        nvargs: best_candidate.nvargs,
    })
}

pub fn func_match_argtypes(
    catalog: &dyn Catalog,
    input_typeids: &[i64],
    raw_candidates: Vec<FuncCandidate>,
) -> Result<Vec<FuncCandidate>, Reason> {
    let mut candidates = Vec::new();

    for current_candidate in raw_candidates {
        if can_coerce_type(
            catalog,
            input_typeids,
            &current_candidate.args,
            CoercionContext::Implicit,
        )? {
            candidates.insert(0, current_candidate);
        }
    }

    Ok(candidates)
}

pub fn func_select_candidate(
    catalog: &dyn Catalog,
    input_typeids: &[i64],
    mut candidates: Vec<FuncCandidate>,
) -> Result<Option<FuncCandidate>, Reason> {
    let nargs = input_typeids.len();

    if nargs > FUNC_MAX_ARGS {
        return Err(Reason::TooManyArguments);
    }

    let mut nunknowns = 0;
    let mut input_base_typeids = Vec::with_capacity(nargs);
    for &input_typeid in input_typeids {
        if input_typeid != UNKNOWNOID {
            input_base_typeids.push(get_base_type(catalog, input_typeid)?);
        } else {
            input_base_typeids.push(UNKNOWNOID);
            nunknowns += 1;
        }
    }

    candidates = keep_candidates_with_most_matches(candidates, |current_typeids| {
        let mut nmatch = 0;
        for i in 0..nargs {
            if input_base_typeids[i] != UNKNOWNOID && current_typeids[i] == input_base_typeids[i] {
                nmatch += 1;
            }
        }
        Ok(nmatch)
    })?;

    if candidates.len() == 1 {
        return Ok(candidates.pop());
    }

    let mut slot_category = Vec::with_capacity(nargs);
    for &input_base_typeid in &input_base_typeids {
        slot_category.push(type_category(catalog, input_base_typeid)?);
    }
    candidates = keep_candidates_with_most_matches(candidates, |current_typeids| {
        let mut nmatch = 0;
        for i in 0..nargs {
            if input_base_typeids[i] != UNKNOWNOID
                && (current_typeids[i] == input_base_typeids[i]
                    || is_preferred_type(catalog, slot_category[i], current_typeids[i])?)
            {
                nmatch += 1;
            }
        }
        Ok(nmatch)
    })?;

    if candidates.len() == 1 {
        return Ok(candidates.pop());
    }

    if nunknowns == 0 {
        return Ok(None);
    }

    let mut slot_has_preferred_type = vec![false; nargs];
    let mut resolved_unknowns = false;
    for i in 0..nargs {
        if input_base_typeids[i] != UNKNOWNOID {
            continue;
        }
        resolved_unknowns = true;
        slot_category[i] = TYPCATEGORY_INVALID;
        slot_has_preferred_type[i] = false;
        let mut have_conflict = false;
        for current_candidate in &candidates {
            let current_type = current_candidate.args[i];
            let (current_category, current_is_preferred) =
                get_type_category_preferred(catalog, current_type)?;
            if slot_category[i] == TYPCATEGORY_INVALID {
                slot_category[i] = current_category;
                slot_has_preferred_type[i] = current_is_preferred;
            } else if current_category == slot_category[i] {
                slot_has_preferred_type[i] |= current_is_preferred;
            } else if current_category == TYPCATEGORY_STRING {
                slot_category[i] = current_category;
                slot_has_preferred_type[i] = current_is_preferred;
            } else {
                have_conflict = true;
            }
        }
        if have_conflict && slot_category[i] != TYPCATEGORY_STRING {
            resolved_unknowns = false;
            break;
        }
    }

    if resolved_unknowns {
        let mut kept = Vec::new();
        for current_candidate in &candidates {
            let mut keepit = true;
            for i in 0..nargs {
                if input_base_typeids[i] != UNKNOWNOID {
                    continue;
                }
                let current_type = current_candidate.args[i];
                let (current_category, current_is_preferred) =
                    get_type_category_preferred(catalog, current_type)?;
                if current_category != slot_category[i] {
                    keepit = false;
                    break;
                }
                if slot_has_preferred_type[i] && !current_is_preferred {
                    keepit = false;
                    break;
                }
            }
            if keepit {
                kept.push(current_candidate.clone());
            }
        }

        if !kept.is_empty() {
            candidates = kept;
        }

        if candidates.len() == 1 {
            return Ok(candidates.pop());
        }
    }

    if nunknowns < nargs {
        let mut known_type = UNKNOWNOID;

        for &input_base_typeid in &input_base_typeids {
            if input_base_typeid == UNKNOWNOID {
                continue;
            }
            if known_type == UNKNOWNOID {
                known_type = input_base_typeid;
            } else if known_type != input_base_typeid {
                known_type = UNKNOWNOID;
                break;
            }
        }

        if known_type != UNKNOWNOID {
            let input_base_typeids = vec![known_type; nargs];
            let mut ncandidates = 0;
            let mut last_candidate = None;
            for current_candidate in &candidates {
                if can_coerce_type(
                    catalog,
                    &input_base_typeids,
                    &current_candidate.args,
                    CoercionContext::Implicit,
                )? {
                    ncandidates += 1;
                    if ncandidates > 1 {
                        break;
                    }
                    last_candidate = Some(current_candidate);
                }
            }
            if ncandidates == 1 {
                return Ok(last_candidate.cloned());
            }
        }
    }

    Ok(None)
}

fn keep_candidates_with_most_matches(
    candidates: Vec<FuncCandidate>,
    count_matches: impl Fn(&[i64]) -> Result<usize, Reason>,
) -> Result<Vec<FuncCandidate>, Reason> {
    let mut nbest_match = 0;
    let mut kept: Vec<FuncCandidate> = Vec::new();

    for current_candidate in candidates {
        let nmatch = count_matches(&current_candidate.args)?;

        if nmatch > nbest_match || kept.is_empty() {
            nbest_match = nmatch;
            kept.clear();
            kept.push(current_candidate);
        } else if nmatch == nbest_match {
            kept.push(current_candidate);
        }
    }

    Ok(kept)
}

pub fn make_fn_arguments(
    catalog: &dyn Catalog,
    actual_arg_types: &[i64],
    declared_arg_types: &[i64],
) -> Result<Vec<ArgCoercion>, Reason> {
    let mut coercions = Vec::with_capacity(actual_arg_types.len());

    for (&actual_arg_type, &declared_arg_type) in actual_arg_types.iter().zip(declared_arg_types) {
        if actual_arg_type != declared_arg_type {
            coercions.push(coerce_type(
                catalog,
                actual_arg_type,
                declared_arg_type,
                CoercionContext::Implicit,
            )?);
        } else {
            coercions.push(ArgCoercion::None);
        }
    }

    Ok(coercions)
}

fn func_name_as_type(catalog: &dyn Catalog, funcname: &str) -> Result<Option<i64>, Reason> {
    let Some(typid) = catalog.pg_type_oid(funcname) else {
        return Ok(None);
    };

    if typeid_type_is_composite(catalog, typid)? {
        return Ok(None);
    }

    Ok(Some(typid))
}

pub fn func_signature_string(catalog: &dyn Catalog, funcname: &str, argtypes: &[i64]) -> String {
    let mut argbuf = format!("{funcname}(");

    for (i, &argtype) in argtypes.iter().enumerate() {
        if i > 0 {
            argbuf.push_str(", ");
        }
        argbuf.push_str(&catalog.format_type_name(argtype));
    }

    argbuf.push(')');

    argbuf
}
