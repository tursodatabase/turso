//! Ports of `src/backend/utils/adt/regproc.c`: the types `regclass`,
//! `regtype` and the other `reg*` types, whose values are oids that print
//! as the names of catalog objects.
//!
//! The stored form of each `reg*` type is the stored form of `oid`.
//!
//! A name is looked up through the [Session], which has the catalog of the
//! database and the search path.
//!
//! An input function that PostgreSQL calls with an `ErrorSaveContext` has
//! a soft form here, which returns [SoftResult]: [soft_input_function]
//! finds it. The `to_reg*` functions and `pg_input_is_valid` call that form.
//!
//! Not done (no test of the corpus uses them):
//! - `regoperin`, `regoperout`, `regoperrecv`, `regopersend`, `to_regoper`,
//!   `regoperatorin`, `regoperatorout`, `regoperatorrecv`,
//!   `regoperatorsend`, `to_regoperator`: they need lookups of operators
//!   by name through the session.
//! - `regcollationin`, `regcollationout`, `regcollationrecv`,
//!   `regcollationsend`, `to_regcollation`: they need lookups of
//!   collations by name through the session.
//! - `regconfigin`, `regconfigout`, `regconfigrecv`, `regconfigsend`,
//!   `regdictionaryin`, `regdictionaryout`, `regdictionaryrecv`,
//!   `regdictionarysend`: tursopg has no text search.

use turso_core::{Result, Value};
use turso_pg_catalog::Oid;

use crate::functions::arrayfuncs::scanner_isspace;
use crate::functions::call::{Call, INVALID_OID};
use crate::functions::datum;
use crate::functions::error::{
    ereport, SoftResult, ERRCODE_AMBIGUOUS_FUNCTION, ERRCODE_INVALID_NAME,
    ERRCODE_INVALID_TEXT_REPRESENTATION, ERRCODE_SYNTAX_ERROR, ERRCODE_TOO_MANY_ARGUMENTS,
    ERRCODE_UNDEFINED_FUNCTION, ERRCODE_UNDEFINED_OBJECT, ERRCODE_UNDEFINED_SCHEMA,
    ERRCODE_UNDEFINED_TABLE,
};
use crate::functions::lsyscache::{
    format_type_be, format_type_extended, quote_qualified_identifier, FORMAT_TYPE_INVALID_AS_NULL,
};
use crate::functions::numutils::uint32in;
use crate::functions::oid::{oidrecv, oidsend};
use crate::functions::quote::{quote_all_identifiers, quote_identifier};
use crate::functions::session::{RangeVar, Session};
use crate::functions::varlena::split_identifier_string;
use crate::functions::{ports, set_ports, Port, SetPort};

pub(super) const PORTS: &[Port] = ports![
    regclassin,
    to_regclass,
    regclassout,
    regclassrecv,
    regclasssend,
    regtypein,
    to_regtype,
    to_regtypemod,
    regtypeout,
    regtyperecv,
    regtypesend,
    text_regclass,
    regprocin,
    to_regproc,
    regprocout,
    regprocrecv,
    regprocsend,
    regprocedurein,
    to_regprocedure,
    regprocedureout,
    regprocedurerecv,
    regproceduresend,
    regnamespacein,
    to_regnamespace,
    regnamespaceout,
    regnamespacerecv,
    regnamespacesend,
    regrolein,
    to_regrole,
    regroleout,
    regrolerecv,
    regrolesend,
];

pub(super) const SET_PORTS: &[SetPort] = set_ports![];

/// The soft form of an input function: the value of the text, or the soft
/// error of the text. The outer `Err` is an error that PostgreSQL raises
/// even when the caller gives an `ErrorSaveContext`.
type SoftInputFunction = fn(&dyn Session, &str) -> Result<SoftResult<Value>>;

/// The soft form of the input function whose C function is `symbol`, or
/// None when the input function has no soft form here.
pub(super) fn soft_input_function(symbol: &str) -> Option<SoftInputFunction> {
    let function: SoftInputFunction = match symbol {
        "regclassin" => |session, str| Ok(regclassin_soft(session, str)?.map(datum::oid)),
        "regtypein" => |session, str| Ok(regtypein_soft(session, str, true)?.map(datum::oid)),
        "regprocin" => |session, str| Ok(regprocin_soft(session, str)?.map(datum::oid)),
        "regprocedurein" => {
            |session, str| Ok(regprocedurein_soft(session, str, true)?.map(datum::oid))
        }
        "regnamespacein" => |session, str| Ok(regnamespacein_soft(session, str)?.map(datum::oid)),
        "regrolein" => |session, str| Ok(regrolein_soft(session, str)?.map(datum::oid)),
        _ => return None,
    };
    Some(function)
}

fn regclassin(call: &Call<'_>) -> Result<Value> {
    let result = regclassin_soft(call.session(), call.cstring(0))??;
    Ok(datum::oid(result))
}

fn to_regclass(call: &Call<'_>) -> Result<Value> {
    Ok(match regclassin_soft(call.session(), call.text(0))? {
        Ok(result) => datum::oid(result),
        Err(_) => Value::Null,
    })
}

/// `regclassin` with an `ErrorSaveContext`: the oid of the relation that
/// the text names, or the oid that the text is. The context changes no
/// lookup, so the caller without a context raises the inner `Err`.
fn regclassin_soft(session: &dyn Session, class_name_or_oid: &str) -> Result<SoftResult<Oid>> {
    if let Some(result) = parse_dash_or_oid(class_name_or_oid) {
        return Ok(result);
    }

    // A name, which may have a schema.
    let names = match string_to_qualified_name_list(class_name_or_oid) {
        Ok(names) => names,
        Err(error) => return Ok(Err(error)),
    };

    // PostgreSQL does not lock the relation: the user may not even have
    // the right to read it.
    let result = session.range_var_get_relid(&make_range_var_from_name_list(&names)?, true)?;
    if result == INVALID_OID {
        return Ok(Err(ereport(
            ERRCODE_UNDEFINED_TABLE,
            format!("relation \"{}\" does not exist", names.join(".")),
        )));
    }
    Ok(Ok(result))
}

/// `regclassout`: the name of the relation, with its schema when the search
/// path does not find it by its name alone; `-` for `InvalidOid`; the
/// number for an oid that no relation has.
fn regclassout(call: &Call<'_>) -> Result<Value> {
    let classid = call.oid(0);
    if classid == INVALID_OID {
        return Ok(datum::cstring("-"));
    }
    let session = call.session();
    let Some(classname) = session.get_rel_name(classid)? else {
        return Ok(datum::cstring(classid.to_string()));
    };
    // regclassin finds the relation by its name alone when it is visible.
    let nspname = if session.relation_is_visible(classid)? {
        None
    } else {
        session.get_namespace_name(session.get_rel_namespace(classid)?)?
    };
    Ok(datum::cstring(quote_qualified_identifier(
        nspname.as_deref(),
        &classname,
    )))
}

fn regclassrecv(call: &Call<'_>) -> Result<Value> {
    oidrecv(call)
}

fn regclasssend(call: &Call<'_>) -> Result<Value> {
    oidsend(call)
}

fn regtypein(call: &Call<'_>) -> Result<Value> {
    let result = regtypein_soft(call.session(), call.cstring(0), false)??;
    Ok(datum::oid(result))
}

fn to_regtype(call: &Call<'_>) -> Result<Value> {
    Ok(match regtypein_soft(call.session(), call.text(0), true)? {
        Ok(result) => datum::oid(result),
        Err(_) => Value::Null,
    })
}

/// `regtypein` with or without an `ErrorSaveContext` (`soft`): the oid of
/// the type that the text names, or the oid that the text is. The text is
/// read by the SQL grammar of a type name, so `integer` and `int4[]` work.
fn regtypein_soft(
    session: &dyn Session,
    typ_name_or_oid: &str,
    soft: bool,
) -> Result<SoftResult<Oid>> {
    if let Some(result) = parse_dash_or_oid(typ_name_or_oid) {
        return Ok(result);
    }
    Ok(session
        .parse_type_string(typ_name_or_oid, soft)?
        .map(|(typid, _)| typid))
}

/// `to_regtypemod`: the type modifier of a type name, or NULL when the
/// name names no type.
fn to_regtypemod(call: &Call<'_>) -> Result<Value> {
    Ok(
        match call.session().parse_type_string(call.text(0), true)? {
            Ok((_, typmod)) => datum::int32(typmod),
            Err(_) => Value::Null,
        },
    )
}

/// `regtypeout`: the name of the type as `format_type` gives it; `-` for
/// `InvalidOid`; the number for an oid that no type has.
fn regtypeout(call: &Call<'_>) -> Result<Value> {
    let typid = call.oid(0);
    if typid == INVALID_OID {
        return Ok(datum::cstring("-"));
    }
    // format_type_be, but None for a type that does not exist.
    let name = format_type_extended(
        call.session(),
        typid,
        -1,
        FORMAT_TYPE_INVALID_AS_NULL,
        |_, _| unreachable!("no type modifier is given"),
    )?;
    Ok(datum::cstring(match name {
        Some(name) => name,
        None => typid.to_string(),
    }))
}

fn regtyperecv(call: &Call<'_>) -> Result<Value> {
    oidrecv(call)
}

fn regtypesend(call: &Call<'_>) -> Result<Value> {
    oidsend(call)
}

/// `text_regclass`: the cast of a text to `regclass`, which raises every
/// error.
fn text_regclass(call: &Call<'_>) -> Result<Value> {
    let names = string_to_qualified_name_list(call.text(0))?;
    let rv = make_range_var_from_name_list(&names)?;
    Ok(datum::oid(call.session().range_var_get_relid(&rv, false)?))
}

fn regprocin(call: &Call<'_>) -> Result<Value> {
    let result = regprocin_soft(call.session(), call.cstring(0))??;
    Ok(datum::oid(result))
}

fn to_regproc(call: &Call<'_>) -> Result<Value> {
    Ok(match regprocin_soft(call.session(), call.text(0))? {
        Ok(result) => datum::oid(result),
        Err(_) => Value::Null,
    })
}

/// `regprocin` with an `ErrorSaveContext`: the oid of the one function
/// that the name finds, or the oid that the text is.
fn regprocin_soft(session: &dyn Session, pro_name_or_oid: &str) -> Result<SoftResult<Oid>> {
    if let Some(result) = parse_dash_or_oid(pro_name_or_oid) {
        return Ok(result);
    }
    let names = match string_to_qualified_name_list(pro_name_or_oid) {
        Ok(names) => names,
        Err(error) => return Ok(Err(error)),
    };
    let clist = session.funcname_get_candidates(&names, -1, true)?;
    Ok(match clist.as_slice() {
        [] => Err(ereport(
            ERRCODE_UNDEFINED_FUNCTION,
            format!("function \"{pro_name_or_oid}\" does not exist"),
        )),
        [candidate] => Ok(candidate.oid),
        _ => Err(ereport(
            ERRCODE_AMBIGUOUS_FUNCTION,
            format!("more than one function named \"{pro_name_or_oid}\""),
        )),
    })
}

/// `regprocout`: the name of the function, with its schema when
/// `regprocin` would not find this one function by its name alone; `-`
/// for `InvalidOid`; the number for an oid that no function has.
fn regprocout(call: &Call<'_>) -> Result<Value> {
    let proid = call.oid(0);
    if proid == INVALID_OID {
        return Ok(datum::cstring("-"));
    }
    let session = call.session();
    let Some(proname) = session.get_func_name(proid)? else {
        return Ok(datum::cstring(proid.to_string()));
    };
    let clist = session.funcname_get_candidates(std::slice::from_ref(&proname), -1, false)?;
    let nspname = match clist.as_slice() {
        [candidate] if candidate.oid == proid => None,
        _ => session.get_namespace_name(session.get_func_namespace(proid)?)?,
    };
    Ok(datum::cstring(quote_qualified_identifier(
        nspname.as_deref(),
        &proname,
    )))
}

fn regprocrecv(call: &Call<'_>) -> Result<Value> {
    oidrecv(call)
}

fn regprocsend(call: &Call<'_>) -> Result<Value> {
    oidsend(call)
}

fn regprocedurein(call: &Call<'_>) -> Result<Value> {
    let result = regprocedurein_soft(call.session(), call.cstring(0), false)??;
    Ok(datum::oid(result))
}

fn to_regprocedure(call: &Call<'_>) -> Result<Value> {
    Ok(
        match regprocedurein_soft(call.session(), call.text(0), true)? {
            Ok(result) => datum::oid(result),
            Err(_) => Value::Null,
        },
    )
}

/// `regprocedurein` with or without an `ErrorSaveContext` (`soft`): the
/// oid of the function that a text such as `abs(integer)` names, or the
/// oid that the text is. `soft` changes how the type names are looked up.
fn regprocedurein_soft(
    session: &dyn Session,
    pro_name_or_oid: &str,
    soft: bool,
) -> Result<SoftResult<Oid>> {
    if let Some(result) = parse_dash_or_oid(pro_name_or_oid) {
        return Ok(result);
    }
    let (names, argtypes) = match parse_name_and_arg_types(session, pro_name_or_oid, soft)? {
        Ok(parsed) => parsed,
        Err(error) => return Ok(Err(error)),
    };
    let nargs = i32::try_from(argtypes.len()).expect("there are at most FUNC_MAX_ARGS arguments");
    let clist = session.funcname_get_candidates(&names, nargs, true)?;
    Ok(
        match clist.iter().find(|candidate| candidate.args == argtypes) {
            Some(candidate) => Ok(candidate.oid),
            None => Err(ereport(
                ERRCODE_UNDEFINED_FUNCTION,
                format!("function \"{pro_name_or_oid}\" does not exist"),
            )),
        },
    )
}

/// `regprocedureout`: `format_procedure`, or `-` for `InvalidOid`.
fn regprocedureout(call: &Call<'_>) -> Result<Value> {
    let proid = call.oid(0);
    if proid == INVALID_OID {
        return Ok(datum::cstring("-"));
    }
    Ok(datum::cstring(format_procedure(call.session(), proid)?))
}

/// `format_procedure`: the name of the function and the names of its
/// argument types, such as `abs(integer)`, with the schema when the search
/// path does not find the function; the number for an oid that no function
/// has.
fn format_procedure(session: &dyn Session, procedure_oid: Oid) -> Result<String> {
    let Some(proname) = session.get_func_name(procedure_oid)? else {
        return Ok(procedure_oid.to_string());
    };
    let nspname = if session.function_is_visible(procedure_oid)? {
        None
    } else {
        session.get_namespace_name(session.get_func_namespace(procedure_oid)?)?
    };
    let mut buf = quote_qualified_identifier(nspname.as_deref(), &proname);
    buf.push('(');
    let (_, argtypes) = session.get_func_signature(procedure_oid)?;
    for (i, thisargtype) in argtypes.into_iter().enumerate() {
        if i > 0 {
            buf.push(',');
        }
        buf.push_str(&format_type_be(session, thisargtype)?);
    }
    buf.push(')');
    Ok(buf)
}

fn regprocedurerecv(call: &Call<'_>) -> Result<Value> {
    oidrecv(call)
}

fn regproceduresend(call: &Call<'_>) -> Result<Value> {
    oidsend(call)
}

fn regnamespacein(call: &Call<'_>) -> Result<Value> {
    let result = regnamespacein_soft(call.session(), call.cstring(0))??;
    Ok(datum::oid(result))
}

fn to_regnamespace(call: &Call<'_>) -> Result<Value> {
    Ok(match regnamespacein_soft(call.session(), call.text(0))? {
        Ok(result) => datum::oid(result),
        Err(_) => Value::Null,
    })
}

/// `regnamespacein` with an `ErrorSaveContext`: the oid of the schema, or
/// the oid that the text is.
fn regnamespacein_soft(session: &dyn Session, nsp_name_or_oid: &str) -> Result<SoftResult<Oid>> {
    if let Some(result) = parse_dash_or_oid(nsp_name_or_oid) {
        return Ok(result);
    }
    let name = match single_name(nsp_name_or_oid) {
        Ok(name) => name,
        Err(error) => return Ok(Err(error)),
    };
    let result = session.get_namespace_oid(&name, true)?;
    if result == INVALID_OID {
        return Ok(Err(ereport(
            ERRCODE_UNDEFINED_SCHEMA,
            format!("schema \"{name}\" does not exist"),
        )));
    }
    Ok(Ok(result))
}

/// `regnamespaceout`: the name of the schema; `-` for `InvalidOid`; the
/// number for an oid that no schema has.
fn regnamespaceout(call: &Call<'_>) -> Result<Value> {
    let nspid = call.oid(0);
    if nspid == INVALID_OID {
        return Ok(datum::cstring("-"));
    }
    Ok(datum::cstring(
        match call.session().get_namespace_name(nspid)? {
            Some(name) => quote_identifier(&name, quote_all_identifiers(call)).into_owned(),
            None => nspid.to_string(),
        },
    ))
}

fn regnamespacerecv(call: &Call<'_>) -> Result<Value> {
    oidrecv(call)
}

fn regnamespacesend(call: &Call<'_>) -> Result<Value> {
    oidsend(call)
}

fn regrolein(call: &Call<'_>) -> Result<Value> {
    let result = regrolein_soft(call.session(), call.cstring(0))??;
    Ok(datum::oid(result))
}

fn to_regrole(call: &Call<'_>) -> Result<Value> {
    Ok(match regrolein_soft(call.session(), call.text(0))? {
        Ok(result) => datum::oid(result),
        Err(_) => Value::Null,
    })
}

/// `regrolein` with an `ErrorSaveContext`: the oid of the role, or the oid
/// that the text is.
fn regrolein_soft(session: &dyn Session, role_name_or_oid: &str) -> Result<SoftResult<Oid>> {
    if let Some(result) = parse_dash_or_oid(role_name_or_oid) {
        return Ok(result);
    }
    let name = match single_name(role_name_or_oid) {
        Ok(name) => name,
        Err(error) => return Ok(Err(error)),
    };
    let result = session.get_role_oid(&name, true)?;
    if result == INVALID_OID {
        return Ok(Err(ereport(
            ERRCODE_UNDEFINED_OBJECT,
            format!("role \"{name}\" does not exist"),
        )));
    }
    Ok(Ok(result))
}

/// `regroleout`: the name of the role; `-` for `InvalidOid`; the number
/// for an oid that no role has.
fn regroleout(call: &Call<'_>) -> Result<Value> {
    let roleoid = call.oid(0);
    if roleoid == INVALID_OID {
        return Ok(datum::cstring("-"));
    }
    Ok(datum::cstring(
        match call.session().get_user_name_from_id(roleoid)? {
            Some(name) => quote_identifier(&name, quote_all_identifiers(call)).into_owned(),
            None => roleoid.to_string(),
        },
    ))
}

fn regrolerecv(call: &Call<'_>) -> Result<Value> {
    oidrecv(call)
}

fn regrolesend(call: &Call<'_>) -> Result<Value> {
    oidsend(call)
}

/// The one name of a text that names a schema or a role. The error is
/// soft.
fn single_name(string: &str) -> SoftResult<String> {
    let mut names = string_to_qualified_name_list(string)?;
    if names.len() != 1 {
        return Err(ereport(ERRCODE_INVALID_NAME, "invalid name syntax"));
    }
    Ok(names.remove(0))
}

/// `parseNameAndArgTypes` without `allowNone`: the names and the argument
/// types of a text such as `myschema.myfunc(integer, text)`. The type
/// names are read with [Session::parse_type_string] and `soft`. The inner
/// `Err` is the soft error.
fn parse_name_and_arg_types(
    session: &dyn Session,
    string: &str,
    soft: bool,
) -> Result<SoftResult<(Vec<String>, Vec<Oid>)>> {
    let bytes = string.as_bytes();
    let invalid = |message: &str| Ok(Err(ereport(ERRCODE_INVALID_TEXT_REPRESENTATION, message)));

    // The left parenthesis, which is not in quotes.
    let mut in_quote = false;
    let mut left = None;
    for (at, &byte) in bytes.iter().enumerate() {
        if byte == b'"' {
            in_quote = !in_quote;
        } else if byte == b'(' && !in_quote {
            left = Some(at);
            break;
        }
    }
    let Some(left) = left else {
        return invalid("expected a left parenthesis");
    };
    let names = match string_to_qualified_name_list(&string[..left]) {
        Ok(names) => names,
        Err(error) => return Ok(Err(error)),
    };

    // The right parenthesis at the end, before whitespace.
    let rest = &bytes[left + 1..];
    let Some(mut right) = rest.len().checked_sub(1) else {
        return invalid("expected a right parenthesis");
    };
    while right > 0 && scanner_isspace(rest[right]) {
        right -= 1;
    }
    if rest[right] != b')' {
        return invalid("expected a right parenthesis");
    }
    let args = &string[left + 1..left + 1 + right];
    let args_bytes = args.as_bytes();

    // The type names, separated by commas that are not in quotes or in
    // parentheses.
    let mut argtypes = Vec::new();
    let mut had_comma = false;
    let mut ptr = 0;
    loop {
        while ptr < args_bytes.len() && scanner_isspace(args_bytes[ptr]) {
            ptr += 1;
        }
        if ptr == args_bytes.len() {
            if had_comma {
                return invalid("expected a type name");
            }
            break;
        }
        let typename_start = ptr;
        let mut in_quote = false;
        let mut paren_count = 0;
        while ptr < args_bytes.len() {
            match args_bytes[ptr] {
                b'"' => in_quote = !in_quote,
                b',' if !in_quote && paren_count == 0 => break,
                b'(' | b'[' if !in_quote => paren_count += 1,
                b')' | b']' if !in_quote => paren_count -= 1,
                _ => {}
            }
            ptr += 1;
        }
        if in_quote || paren_count != 0 {
            return invalid("improper type name");
        }
        let mut typename_end = ptr;
        had_comma = ptr < args_bytes.len();
        if had_comma {
            ptr += 1;
        }
        while typename_end > typename_start && scanner_isspace(args_bytes[typename_end - 1]) {
            typename_end -= 1;
        }
        let typename = &args[typename_start..typename_end];
        let typeid = match session.parse_type_string(typename, soft)? {
            Ok((typeid, _)) => typeid,
            Err(error) => return Ok(Err(error)),
        };
        if argtypes.len() >= FUNC_MAX_ARGS {
            return Ok(Err(ereport(
                ERRCODE_TOO_MANY_ARGUMENTS,
                "too many arguments",
            )));
        }
        argtypes.push(typeid);
    }
    Ok(Ok((names, argtypes)))
}

/// `FUNC_MAX_ARGS`: the most arguments that a function can have.
pub(crate) const FUNC_MAX_ARGS: usize = 100;

/// `parseDashOrOid`: for `-`, `InvalidOid`; for a text of only digits, the
/// oid that `oidin` reads, or its soft error. None for another text.
fn parse_dash_or_oid(string: &str) -> Option<SoftResult<Oid>> {
    if string == "-" {
        return Some(Ok(INVALID_OID));
    }
    parse_numeric_oid(string)
}

/// `parseNumericOid`: [parse_dash_or_oid] without the dash.
fn parse_numeric_oid(string: &str) -> Option<SoftResult<Oid>> {
    if string.starts_with(|c: char| c.is_ascii_digit())
        && string.bytes().all(|b| b.is_ascii_digit())
    {
        return Some(uint32in(string, "oid"));
    }
    None
}

/// `stringToQualifiedNameList`: the names of a text such as
/// `myschema."MyTable"`. The error is soft.
fn string_to_qualified_name_list(string: &str) -> SoftResult<Vec<String>> {
    match split_identifier_string(string, b'.') {
        Some(names) if !names.is_empty() => Ok(names),
        _ => Err(ereport(ERRCODE_INVALID_NAME, "invalid name syntax")),
    }
}

/// `makeRangeVarFromNameList`: a relation name of one, two or three names.
fn make_range_var_from_name_list(names: &[String]) -> Result<RangeVar> {
    let (catalogname, schemaname, relname) = match names {
        [relname] => (None, None, relname),
        [schemaname, relname] => (None, Some(schemaname.clone()), relname),
        [catalogname, schemaname, relname] => {
            (Some(catalogname.clone()), Some(schemaname.clone()), relname)
        }
        _ => {
            return Err(ereport(
                ERRCODE_SYNTAX_ERROR,
                format!(
                    "improper relation name (too many dotted names): {}",
                    names.join(".")
                ),
            ))
        }
    };
    Ok(RangeVar {
        catalogname,
        schemaname,
        relname: relname.clone(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::functions::session::{FixedCatalog, FixedCatalogSession};
    use crate::functions::tests::row_of;
    use crate::functions::{oid_function_call, FixedSession, Site};
    use turso_core::LimboError;

    /// The schema `misc_t` and its tables of the reference session:
    /// `create schema misc_t; create table misc_t."My Tab"(a int);
    /// create table misc_t.plain(a int);`. The search path of the session
    /// does not have `misc_t`.
    fn session() -> FixedCatalogSession {
        FixedSession::default().with_catalog(
            FixedCatalog::default()
                .namespace(11, "pg_catalog")
                .namespace(16384, "misc_t")
                .relation(1259, 11, "pg_class", true)
                .relation(16385, 16384, "My Tab", false)
                .relation(16388, 16384, "plain", false)
                .type_name("varchar(4)", 1043, 8)
                .type_name("int4", 23, -1),
        )
    }

    /// The functions, schemas and roles of the reference server that the
    /// tests of regproc, regprocedure, regnamespace and regrole look up.
    fn function_session() -> FixedCatalogSession {
        FixedSession::default().with_catalog(
            FixedCatalog::default()
                .namespace(11, "pg_catalog")
                .namespace(2200, "public")
                .namespace(16390, "My Schema")
                .function(1299, 11, "now", 1184, &[], true)
                .function(1397, 11, "abs", 23, &[23], true)
                .function(1396, 11, "abs", 20, &[20], true)
                .function(877, 11, "substr", 25, &[25, 23, 23], true)
                .function(42, 11, "int4in", 23, &[2275], true)
                .type_name("int4", 23, -1)
                .type_name("integer", 23, -1)
                .type_name("text", 25, -1)
                .role(10, "postgres")
                .role(16391, "Mixed Case"),
        )
    }

    fn function_call(symbol: &str, arg: Value) -> Result<Value> {
        oid_function_call(
            row_of(symbol).oid,
            &Site::DIRECT,
            &function_session(),
            &[arg],
        )
    }

    fn function_input(symbol: &str, value: &str) -> Result<Value> {
        function_call(symbol, text(value))
    }

    fn function_output(symbol: &str, oid: u32) -> String {
        datum::get_text(&function_call(symbol, datum::oid(oid)).unwrap()).to_string()
    }

    fn call(symbol: &str, arg: Value) -> Result<Value> {
        oid_function_call(row_of(symbol).oid, &Site::DIRECT, &session(), &[arg])
    }

    fn text(value: &str) -> Value {
        Value::build_text(value.to_string())
    }

    fn input(symbol: &str, value: &str) -> Result<Value> {
        call(symbol, text(value))
    }

    fn output(symbol: &str, oid: u32) -> String {
        datum::get_text(&call(symbol, datum::oid(oid)).unwrap()).to_string()
    }

    fn error(result: Result<Value>) -> (&'static str, String) {
        match result.unwrap_err() {
            LimboError::Dialect(error) => (error.code, error.message),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn regclass_input_and_output() {
        // select 'misc_t."My Tab"'::regclass, 'misc_t.plain'::regclass,
        // ' MISC_T . PLAIN '::regclass, 'pg_class'::regclass,
        // 'pg_catalog.pg_class'::regclass, '1259'::regclass, '-'::regclass,
        // '0'::regclass, '4294967295'::regclass;
        let cases = [
            ("misc_t.\"My Tab\"", 16385, "misc_t.\"My Tab\""),
            ("misc_t.plain", 16388, "misc_t.plain"),
            (" MISC_T . PLAIN ", 16388, "misc_t.plain"),
            ("pg_class", 1259, "pg_class"),
            ("pg_catalog.pg_class", 1259, "pg_class"),
            ("1259", 1259, "pg_class"),
            ("-", 0, "-"),
            ("0", 0, "-"),
            ("4294967295", 4294967295, "4294967295"),
        ];
        for (text, oid, out) in cases {
            assert_eq!(
                input("regclassin", text).unwrap(),
                datum::oid(oid),
                "{text}"
            );
            assert_eq!(output("regclassout", oid), out, "{text}");
        }
    }

    #[test]
    fn regclass_input_errors() {
        let cases = [
            (
                "4294967296",
                "22003",
                "value \"4294967296\" is out of range for type oid",
            ),
            ("nosuch", "42P01", "relation \"nosuch\" does not exist"),
            (
                "misc_t.nosuch",
                "42P01",
                "relation \"misc_t.nosuch\" does not exist",
            ),
            (
                "nosuch.plain",
                "42P01",
                "relation \"nosuch.plain\" does not exist",
            ),
            (
                "a.b.c.d",
                "42601",
                "improper relation name (too many dotted names): a.b.c.d",
            ),
            ("\"a", "42602", "invalid name syntax"),
            ("", "42602", "invalid name syntax"),
            ("a..b", "42602", "invalid name syntax"),
        ];
        for (text, code, message) in cases {
            assert_eq!(
                error(input("regclassin", text)),
                (code, message.to_string()),
                "{text}"
            );
        }
    }

    #[test]
    fn to_regclass_gives_null_for_a_soft_error() {
        // select to_regclass('nosuch'), to_regclass('"a'), to_regclass(''),
        // to_regclass('4294967296'), to_regclass('misc_t.plain');
        for text in ["nosuch", "\"a", "", "4294967296"] {
            assert_eq!(input("to_regclass", text).unwrap(), Value::Null, "{text}");
        }
        assert_eq!(
            input("to_regclass", "misc_t.plain").unwrap(),
            datum::oid(16388)
        );
        // select to_regclass('a.b.c.d') raises the error of regclassin.
        assert_eq!(
            error(input("to_regclass", "a.b.c.d")).0,
            ERRCODE_SYNTAX_ERROR
        );
    }

    #[test]
    fn text_regclass_raises_every_error() {
        assert_eq!(
            input("text_regclass", "misc_t.plain").unwrap(),
            datum::oid(16388)
        );
        assert_eq!(
            error(input("text_regclass", "\"a")),
            ("42602", "invalid name syntax".to_string())
        );
    }

    #[test]
    fn regtype_input_and_output() {
        // select 23::regtype, 1043::regtype, 1015::regtype, 0::regtype,
        // 2206::regtype, 13000::regtype, 3769::regtype;
        let cases = [
            (23, "integer"),
            (1043, "character varying"),
            (1015, "character varying[]"),
            (0, "-"),
            (2206, "regtype"),
            (13000, "13000"),
            (3769, "regdictionary"),
        ];
        for (oid, out) in cases {
            assert_eq!(output("regtypeout", oid), out);
        }
        assert_eq!(input("regtypein", "int4").unwrap(), datum::oid(23));
        assert_eq!(input("regtypein", "1043").unwrap(), datum::oid(1043));
        assert_eq!(input("regtypein", "-").unwrap(), datum::oid(0));
        assert_eq!(
            error(input("regtypein", "99999999999")),
            (
                "22003",
                "value \"99999999999\" is out of range for type oid".to_string()
            )
        );
        assert_eq!(
            error(input("regtypein", "nosuch")),
            ("42704", "type \"nosuch\" does not exist".to_string())
        );
    }

    /// PostgreSQL prints the oid 999999 of no type as the number. The port
    /// cannot tell a type of a user from no type, and refuses.
    #[test]
    fn regtype_output_prints_the_number_of_a_type_that_does_not_exist() {
        // select 999999::regtype::text;
        assert_eq!(output("regtypeout", 999999), "999999");
    }

    #[test]
    fn to_regtype_and_to_regtypemod() {
        // select to_regtype('nosuch'), to_regtypemod('varchar(4)'),
        // to_regtypemod('int4'), to_regtypemod('nosuch'),
        // to_regtype('99999999999');
        assert_eq!(input("to_regtype", "nosuch").unwrap(), Value::Null);
        assert_eq!(input("to_regtype", "99999999999").unwrap(), Value::Null);
        assert_eq!(input("to_regtype", "int4").unwrap(), datum::oid(23));
        assert_eq!(
            input("to_regtypemod", "varchar(4)").unwrap(),
            datum::int32(8)
        );
        assert_eq!(input("to_regtypemod", "int4").unwrap(), datum::int32(-1));
        assert_eq!(input("to_regtypemod", "nosuch").unwrap(), Value::Null);
    }

    #[test]
    fn recv_and_send_are_those_of_oid() {
        let bytes = call("regclasssend", datum::oid(1259)).unwrap();
        assert_eq!(datum::get_bytea(&bytes), &[0, 0, 4, 235]);
        assert_eq!(
            call("regclassrecv", bytes.clone()).unwrap(),
            datum::oid(1259)
        );
        assert_eq!(call("regtyperecv", bytes).unwrap(), datum::oid(1259));
    }

    #[test]
    fn a_session_without_a_catalog_refuses() {
        let result = oid_function_call(
            row_of("regclassin").oid,
            &Site::DIRECT,
            &FixedSession::default(),
            &[text("pg_class")],
        );
        assert_eq!(error(result).0, "0A000");
    }

    #[test]
    fn regproc_input_and_output() {
        // select 'now'::regproc, 'pg_catalog.now'::regproc, 'NOW'::regproc,
        // '1299'::regproc::oid, '-'::regproc, 1299::regproc, 0::regproc,
        // 99999::regproc, 'int4in'::regproc::oid;
        for text in ["now", "pg_catalog.now", "NOW", "1299"] {
            assert_eq!(function_input("regprocin", text).unwrap(), datum::oid(1299));
        }
        assert_eq!(function_input("regprocin", "-").unwrap(), datum::oid(0));
        assert_eq!(
            function_input("regprocin", "int4in").unwrap(),
            datum::oid(42)
        );
        assert_eq!(function_output("regprocout", 1299), "now");
        assert_eq!(function_output("regprocout", 0), "-");
        assert_eq!(function_output("regprocout", 99999), "99999");
        // regprocout qualifies a name that does not find one function:
        // PostgreSQL prints abs as pg_catalog.abs, as 1397::regproc shows.
        assert_eq!(function_output("regprocout", 1397), "pg_catalog.abs");
        let cases = [
            ("abs", "42725", "more than one function named \"abs\""),
            ("nosuch", "42883", "function \"nosuch\" does not exist"),
            (
                "nosuch.now",
                "42883",
                "function \"nosuch.now\" does not exist",
            ),
        ];
        for (text, code, message) in cases {
            assert_eq!(
                error(function_input("regprocin", text)),
                (code, message.to_string()),
                "{text}"
            );
        }
        // select to_regproc('abs'), to_regproc('nosuch'),
        // to_regproc('nosuch.now'), to_regproc('"a');
        for text in ["abs", "nosuch", "nosuch.now", "\"a"] {
            assert_eq!(
                function_input("to_regproc", text).unwrap(),
                Value::Null,
                "{text}"
            );
        }
    }

    #[test]
    fn regprocedure_input_and_output() {
        // select 'abs(int4)'::regprocedure, 'abs(integer)'::regprocedure::oid,
        // 'now()'::regprocedure, ' pg_catalog.abs ( int4 ) '::regprocedure,
        // 1397::regprocedure, 0::regprocedure, 99999::regprocedure,
        // 'substr(text,int4,int4)'::regprocedure;
        let cases = [
            ("abs(int4)", 1397),
            ("abs(integer)", 1397),
            ("now()", 1299),
            (" pg_catalog.abs ( int4 ) ", 1397),
            ("substr(text,int4,int4)", 877),
            ("-", 0),
        ];
        for (text, oid) in cases {
            assert_eq!(
                function_input("regprocedurein", text).unwrap(),
                datum::oid(oid),
                "{text}"
            );
        }
        assert_eq!(function_output("regprocedureout", 1397), "abs(integer)");
        assert_eq!(function_output("regprocedureout", 1299), "now()");
        assert_eq!(function_output("regprocedureout", 0), "-");
        assert_eq!(function_output("regprocedureout", 99999), "99999");
        assert_eq!(
            function_output("regprocedureout", 877),
            "substr(text,integer,integer)"
        );
        let cases = [
            ("abs", "22P02", "expected a left parenthesis"),
            ("abs(int4", "22P02", "expected a right parenthesis"),
            ("abs(int4,)", "22P02", "expected a type name"),
            ("abs(int4\"", "22P02", "expected a right parenthesis"),
            ("abs(nosuch)", "42704", "type \"nosuch\" does not exist"),
            (
                "abs(text)",
                "42883",
                "function \"abs(text)\" does not exist",
            ),
            ("abs(\"int4)", "22P02", "improper type name"),
        ];
        for (text, code, message) in cases {
            assert_eq!(
                error(function_input("regprocedurein", text)),
                (code, message.to_string()),
                "{text}"
            );
        }
        // select to_regprocedure('abs(text)'), to_regprocedure('abs(nosuch)'),
        // to_regprocedure('abs'), to_regprocedure('abs(int4)');
        for text in ["abs(text)", "abs(nosuch)", "abs"] {
            assert_eq!(
                function_input("to_regprocedure", text).unwrap(),
                Value::Null,
                "{text}"
            );
        }
        assert_eq!(
            function_input("to_regprocedure", "abs(int4)").unwrap(),
            datum::oid(1397)
        );
    }

    #[test]
    fn regnamespace_input_and_output() {
        // select 'pg_catalog'::regnamespace, 'PUBLIC'::regnamespace,
        // '11'::regnamespace::oid, 0::regnamespace, 99999::regnamespace;
        // '"My Schema"'::regnamespace prints "My Schema".
        assert_eq!(
            function_input("regnamespacein", "pg_catalog").unwrap(),
            datum::oid(11)
        );
        assert_eq!(
            function_input("regnamespacein", "PUBLIC").unwrap(),
            datum::oid(2200)
        );
        assert_eq!(
            function_input("regnamespacein", "11").unwrap(),
            datum::oid(11)
        );
        assert_eq!(
            function_input("regnamespacein", "\"My Schema\"").unwrap(),
            datum::oid(16390)
        );
        assert_eq!(function_output("regnamespaceout", 11), "pg_catalog");
        assert_eq!(function_output("regnamespaceout", 16390), "\"My Schema\"");
        assert_eq!(function_output("regnamespaceout", 0), "-");
        assert_eq!(function_output("regnamespaceout", 99999), "99999");
        assert_eq!(
            error(function_input("regnamespacein", "nosuch")),
            ("3F000", "schema \"nosuch\" does not exist".to_string())
        );
        assert_eq!(
            error(function_input("regnamespacein", "a.b")),
            ("42602", "invalid name syntax".to_string())
        );
        // select to_regnamespace('nosuch'), to_regnamespace('a.b'),
        // to_regnamespace('pg_catalog');
        assert_eq!(
            function_input("to_regnamespace", "nosuch").unwrap(),
            Value::Null
        );
        assert_eq!(
            function_input("to_regnamespace", "a.b").unwrap(),
            Value::Null
        );
        assert_eq!(
            function_input("to_regnamespace", "pg_catalog").unwrap(),
            datum::oid(11)
        );
    }

    #[test]
    fn regrole_input_and_output() {
        // select 'postgres'::regrole, '10'::regrole::oid, 0::regrole,
        // 99999::regrole; '"Mixed Case"'::regrole prints "Mixed Case".
        assert_eq!(
            function_input("regrolein", "postgres").unwrap(),
            datum::oid(10)
        );
        assert_eq!(function_input("regrolein", "10").unwrap(), datum::oid(10));
        assert_eq!(
            function_input("regrolein", "\"Mixed Case\"").unwrap(),
            datum::oid(16391)
        );
        assert_eq!(function_output("regroleout", 10), "postgres");
        assert_eq!(function_output("regroleout", 16391), "\"Mixed Case\"");
        assert_eq!(function_output("regroleout", 0), "-");
        assert_eq!(function_output("regroleout", 99999), "99999");
        assert_eq!(
            error(function_input("regrolein", "nosuch")),
            ("42704", "role \"nosuch\" does not exist".to_string())
        );
        assert_eq!(
            error(function_input("regrolein", "a.b")),
            ("42602", "invalid name syntax".to_string())
        );
        // select to_regrole('nosuch'), to_regrole('postgres');
        assert_eq!(function_input("to_regrole", "nosuch").unwrap(), Value::Null);
        assert_eq!(
            function_input("to_regrole", "postgres").unwrap(),
            datum::oid(10)
        );
    }
}
