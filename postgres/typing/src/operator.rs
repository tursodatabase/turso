//! The operator that PostgreSQL chooses for the types of its operands: `oper`
//! and `left_oper` of parse_oper.c, with `oper_select_candidate`,
//! `func_match_argtypes` and `func_select_candidate`.

use crate::catalog::{Catalog, OperatorRow, Rejection};
use crate::typer::{can_coerce_implicitly, Error, Unsupported};
use turso_ast::TypeId;

/// The oid of the pg_type row `unknown`, the type of a string literal.
pub(crate) const UNKNOWN: u32 = 705;

/// The operator `name` for operands of these types, `left` being None for a
/// prefix operator. A type that has coercion rules the typer lacks (an array,
/// a composite, a pseudo-type or a range next to an operator with a row for a
/// pseudo-type) makes the choice unsupported. Operands that are all of unknown
/// type have no such rules.
pub(crate) fn choose(
    name: &'static str,
    left: Option<u32>,
    right: u32,
    catalog: &dyn Catalog,
) -> Result<OperatorRow, Error> {
    if let Some(row) = exact_row(name, left, right, catalog) {
        return Ok(row);
    }
    let inputs: Vec<u32> = left.into_iter().chain([right]).collect();
    let rows: Vec<OperatorRow> = catalog
        .operators(name)
        .into_iter()
        .filter(|row| row.left.is_some() == left.is_some())
        .collect();
    if rows.is_empty() {
        return Err(Unsupported::NoCandidate { name }.into());
    }
    let all_unknown = inputs.iter().all(|&ty| ty == UNKNOWN);
    for &input in inputs.iter().filter(|&&ty| ty != UNKNOWN) {
        if !is_plain(input, catalog)? {
            return Err(Unsupported::NoCandidate { name }.into());
        }
    }
    let candidates: Vec<Candidate> = rows.into_iter().map(Candidate::new).collect();
    for candidate in &candidates {
        for &ty in &candidate.args {
            if is_pseudo(ty, catalog)? && !all_unknown {
                return Err(Unsupported::NoCandidate { name }.into());
            }
        }
    }
    let matching: Vec<Candidate> = candidates
        .into_iter()
        .filter(|candidate| can_coerce(&inputs, &candidate.args, catalog))
        .collect();
    match select(&inputs, matching, catalog)? {
        Selected::One(candidate) => Ok(candidate.row),
        Selected::None => Err(match does_not_exist(name, &inputs, catalog) {
            Some(rejection) => Error::Rejected(rejection),
            None => Unsupported::NoCandidate { name }.into(),
        }),
        Selected::Many if all_unknown => Err(Error::Rejected(not_unique(name, left.is_some()))),
        Selected::Many => Err(Unsupported::Ambiguous { name }.into()),
    }
}

/// `binary_oper_exact` for a binary operator and the row of `left_oper` that
/// takes the operand as it is for a prefix one. An operand of unknown type
/// next to one of another type is taken to have that type.
fn exact_row(
    name: &str,
    left: Option<u32>,
    right: u32,
    catalog: &dyn Catalog,
) -> Option<OperatorRow> {
    let Some(left) = left else {
        return catalog.operator(name, None, right);
    };
    let (left, right) = match (left, right) {
        (UNKNOWN, right) => (right, right),
        (left, UNKNOWN) => (left, left),
        both => both,
    };
    catalog.operator(name, Some(left), right)
}

/// The error of `op_error` when no operator takes the types, None when the
/// catalog cannot name a type.
fn does_not_exist(name: &str, inputs: &[u32], catalog: &dyn Catalog) -> Option<Rejection> {
    let names = inputs
        .iter()
        .map(|&input| match input {
            UNKNOWN => Some("unknown".to_string()),
            input => catalog.type_name(input),
        })
        .collect::<Option<Vec<_>>>()?;
    let signature = match &names[..] {
        [operand] => format!("{name} {operand}"),
        [left, right] => format!("{left} {name} {right}"),
        _ => unreachable!("an operator has one or two operands"),
    };
    Some(Rejection {
        sqlstate: "42883",
        message: format!("operator does not exist: {signature}"),
        hint: Some(
            "No operator matches the given name and argument types. You might need to add explicit type casts."
                .to_string(),
        ),
    })
}

fn not_unique(name: &str, binary: bool) -> Rejection {
    let message = if binary {
        format!("operator is not unique: unknown {name} unknown")
    } else {
        format!("operator is not unique: {name} unknown")
    };
    Rejection {
        sqlstate: "42725",
        message,
        hint: Some(
            "Could not choose a best candidate operator. You might need to add explicit type casts."
                .to_string(),
        ),
    }
}

/// A row of pg_operator and the types of the operands that it takes. The
/// operand of a prefix operator is the first one.
struct Candidate {
    row: OperatorRow,
    args: Vec<u32>,
}

impl Candidate {
    fn new(row: OperatorRow) -> Self {
        let args = row.left.into_iter().chain([row.right]).collect();
        Self { row, args }
    }
}

/// Whether PostgreSQL converts the inputs to the argument types of a
/// candidate with implicit casts (`can_coerce_type`). An input of unknown type
/// converts to any type, as does an argument of a pseudo-type when every input
/// is unknown.
fn can_coerce(inputs: &[u32], args: &[u32], catalog: &dyn Catalog) -> bool {
    inputs.iter().zip(args).all(|(&input, &arg)| {
        input == UNKNOWN
            || input == arg
            || can_coerce_implicitly(TypeId(input), TypeId(arg), catalog)
    })
}

enum Selected {
    One(Candidate),
    Many,
    None,
}

/// `oper_select_candidate` after `func_match_argtypes`: one candidate is the
/// choice, and `func_select_candidate` narrows several.
fn select(
    inputs: &[u32],
    candidates: Vec<Candidate>,
    catalog: &dyn Catalog,
) -> Result<Selected, Error> {
    match candidates.len() {
        0 => return Ok(Selected::None),
        1 => return Ok(Selected::One(candidates.into_iter().next().expect("one"))),
        _ => {}
    }
    Ok(match narrow(inputs, candidates, catalog)? {
        Some(candidate) => Selected::One(candidate),
        None => Selected::Many,
    })
}

/// `func_select_candidate`: the candidate that the heuristics leave, or None.
fn narrow(
    inputs: &[u32],
    candidates: Vec<Candidate>,
    catalog: &dyn Catalog,
) -> Result<Option<Candidate>, Error> {
    // Keep the candidates with the most arguments of exactly the type of the
    // input.
    let candidates = keep_best(candidates, |candidate| {
        count(inputs, candidate, |input, arg| {
            input != UNKNOWN && input == arg
        })
    });
    if candidates.len() == 1 {
        return Ok(candidates.into_iter().next());
    }
    // Keep the candidates with the most arguments of the input's type or of
    // the preferred type of its category.
    let mut matches = Vec::with_capacity(candidates.len());
    for candidate in &candidates {
        let mut matched = 0;
        for (&input, &arg) in inputs.iter().zip(&candidate.args) {
            if input != UNKNOWN && (input == arg || is_preferred(input, arg, catalog)?) {
                matched += 1;
            }
        }
        matches.push(matched);
    }
    let best = matches.iter().copied().max().unwrap_or(0);
    let candidates: Vec<Candidate> = candidates
        .into_iter()
        .zip(matches)
        .filter(|(_, matched)| *matched == best)
        .map(|(candidate, _)| candidate)
        .collect();
    if candidates.len() == 1 {
        return Ok(candidates.into_iter().next());
    }
    if inputs.iter().all(|&input| input != UNKNOWN) {
        return Ok(None);
    }
    let candidates = match unknown_inputs_by_category(inputs, candidates, catalog)? {
        Resolved::One(candidate) => return Ok(Some(candidate)),
        Resolved::Several(candidates) => candidates,
    };
    // The unknown inputs have the type of the known ones when all of those
    // are the same type.
    if inputs.iter().any(|&input| input != UNKNOWN) {
        let mut known = inputs.iter().copied().filter(|&input| input != UNKNOWN);
        let first = known.next().expect("an input is known");
        if known.all(|input| input == first) {
            let same = vec![first; inputs.len()];
            let mut unique = candidates
                .into_iter()
                .filter(|candidate| can_coerce(&same, &candidate.args, catalog));
            return Ok(match (unique.next(), unique.next()) {
                (Some(candidate), None) => Some(candidate),
                _ => None,
            });
        }
    }
    Ok(None)
}

enum Resolved {
    One(Candidate),
    Several(Vec<Candidate>),
}

/// The step of `func_select_candidate` that gives each unknown input the type
/// category of the candidates: the string category if one candidate takes it,
/// else the category that they all take. The candidates of another category are
/// dropped, and when a candidate takes the preferred type of the category,
/// those that do not. A conflict of categories, or no candidate left, keeps
/// all of them.
fn unknown_inputs_by_category(
    inputs: &[u32],
    candidates: Vec<Candidate>,
    catalog: &dyn Catalog,
) -> Result<Resolved, Error> {
    let mut wanted = Vec::new();
    for (slot, _) in inputs
        .iter()
        .enumerate()
        .filter(|(_, &input)| input == UNKNOWN)
    {
        let mut category: Option<char> = None;
        let mut has_preferred = false;
        let mut conflict = false;
        for candidate in &candidates {
            let (current, preferred) = category_of(candidate.args[slot], catalog)?;
            match category {
                None => {
                    category = Some(current);
                    has_preferred = preferred;
                }
                Some(category) if category == current => has_preferred |= preferred,
                Some(_) if current == 'S' => {
                    category = Some(current);
                    has_preferred = preferred;
                }
                Some(_) => conflict = true,
            }
        }
        if conflict && category != Some('S') {
            return Ok(Resolved::Several(candidates));
        }
        wanted.push((slot, category, has_preferred));
    }
    let mut kept = Vec::new();
    let mut dropped = Vec::new();
    for candidate in candidates {
        let mut keep = true;
        for &(slot, category, has_preferred) in &wanted {
            let (current, preferred) = category_of(candidate.args[slot], catalog)?;
            if Some(current) != category || (has_preferred && !preferred) {
                keep = false;
                break;
            }
        }
        if keep {
            kept.push(candidate);
        } else {
            dropped.push(candidate);
        }
    }
    let candidates = if kept.is_empty() { dropped } else { kept };
    Ok(match candidates.len() {
        1 => Resolved::One(candidates.into_iter().next().expect("one")),
        _ => Resolved::Several(candidates),
    })
}

/// The candidates that have the highest `score`.
fn keep_best(candidates: Vec<Candidate>, score: impl Fn(&Candidate) -> usize) -> Vec<Candidate> {
    let scores: Vec<usize> = candidates.iter().map(&score).collect();
    let best = scores.iter().copied().max().unwrap_or(0);
    candidates
        .into_iter()
        .zip(scores)
        .filter(|(_, score)| *score == best)
        .map(|(candidate, _)| candidate)
        .collect()
}

fn count(inputs: &[u32], candidate: &Candidate, matches: impl Fn(u32, u32) -> bool) -> usize {
    inputs
        .iter()
        .zip(&candidate.args)
        .filter(|(&input, &arg)| matches(input, arg))
        .count()
}

/// `IsPreferredType`: `ty` is the preferred type of the category of `input`.
fn is_preferred(input: u32, ty: u32, catalog: &dyn Catalog) -> Result<bool, Error> {
    let (category, _) = category_of(input, catalog)?;
    let (current, preferred) = category_of(ty, catalog)?;
    Ok(category == current && preferred)
}

fn category_of(ty: u32, catalog: &dyn Catalog) -> Result<(char, bool), Error> {
    catalog
        .type_category(ty)
        .ok_or_else(|| Unsupported::TypeName.into())
}

fn is_pseudo(ty: u32, catalog: &dyn Catalog) -> Result<bool, Error> {
    Ok(category_of(ty, catalog)?.0 == 'P')
}

/// Whether a type is one that `can_coerce_implicitly` decides by its pg_cast
/// rows alone: it is not an array, a composite, a pseudo-type or a range.
fn is_plain(ty: u32, catalog: &dyn Catalog) -> Result<bool, Error> {
    Ok(!matches!(
        category_of(ty, catalog)?.0,
        'A' | 'C' | 'P' | 'R'
    ))
}
