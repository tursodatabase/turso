//! Ports of `src/backend/utils/adt/ruleutils.c`: `pg_get_function_arguments`,
//! `pg_get_function_result`, `pg_get_statisticsobjdef`,
//! `pg_get_statisticsobjdef_columns` and `pg_get_triggerdef`.

use turso_core::{Result, Value};
use turso_pg_catalog::Oid;

use crate::functions::call::{Call, INVALID_OID};
use crate::functions::datum;
use crate::functions::error::{ereport, ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_INTERNAL_ERROR};
use crate::functions::lsyscache::{
    existing_type_row, format_type_be, get_type_io_param, BOOLOID, INT4OID, INT8OID, NUMERICOID,
};
use crate::functions::quote::{quote_all_identifiers, quote_identifier};
use crate::functions::session::ProcDescription;
use crate::functions::{ports, set_ports, Port, SetPort};

pub(super) const PORTS: &[Port] = ports![
    pg_get_function_arguments,
    pg_get_function_result,
    pg_get_statisticsobjdef,
    pg_get_statisticsobjdef_columns,
    pg_get_triggerdef,
    pg_get_triggerdef_ext,
];

pub(super) const SET_PORTS: &[SetPort] = set_ports![];

/// The `PROKIND_*` codes of `pg_proc.h`.
pub(crate) const PROKIND_FUNCTION: char = 'f';
pub(crate) const PROKIND_AGGREGATE: char = 'a';
pub(crate) const PROKIND_WINDOW: char = 'w';
pub(crate) const PROKIND_PROCEDURE: char = 'p';

/// `pg_get_function_arguments(oid)`: the arguments of a function as CREATE
/// FUNCTION writes them, with their defaults. NULL for an oid that no
/// function has.
fn pg_get_function_arguments(call: &Call<'_>) -> Result<Value> {
    let Some(proc) = call.session().proc_description(call.oid(0))? else {
        return Ok(Value::Null);
    };
    let mut buf = String::new();
    print_function_arguments(call, &mut buf, &proc, false, true)?;
    Ok(datum::text(buf))
}

/// `pg_get_function_result(oid)`: the result type of a function as CREATE
/// FUNCTION writes it. NULL for a procedure and for an oid that no function
/// has.
fn pg_get_function_result(call: &Call<'_>) -> Result<Value> {
    let Some(proc) = call.session().proc_description(call.oid(0))? else {
        return Ok(Value::Null);
    };
    if proc.prokind == PROKIND_PROCEDURE {
        return Ok(Value::Null);
    }
    let mut buf = String::new();
    print_function_rettype(call, &mut buf, &proc)?;
    Ok(datum::text(buf))
}

/// `print_function_rettype`: `TABLE(...)` for a function with TABLE
/// arguments, else the result type, after `SETOF` for a set.
fn print_function_rettype(call: &Call<'_>, buf: &mut String, proc: &ProcDescription) -> Result<()> {
    let mut ntabargs = 0;
    let mut rbuf = String::new();
    if proc.proretset {
        // It might be a table function; try to print the arguments.
        rbuf.push_str("TABLE(");
        ntabargs = print_function_arguments(call, &mut rbuf, proc, true, false)?;
        if ntabargs > 0 {
            rbuf.push(')');
        } else {
            rbuf.clear();
        }
    }
    if ntabargs == 0 {
        // Not a table function, so do the normal thing.
        if proc.proretset {
            rbuf.push_str("SETOF ");
        }
        rbuf.push_str(&format_type_be(call.session(), proc.prorettype)?);
    }
    buf.push_str(&rbuf);
    Ok(())
}

/// `print_function_arguments`: the arguments of `proc`, the TABLE arguments
/// when `print_table_args` and the others when not, with the defaults when
/// `print_defaults`. Returns the number of arguments that it printed.
fn print_function_arguments(
    call: &Call<'_>,
    buf: &mut String,
    proc: &ProcDescription,
    print_table_args: bool,
    mut print_defaults: bool,
) -> Result<usize> {
    let numargs = proc.argtypes.len();
    let mut nlackdefaults = numargs;
    let mut nextargdefault = proc.argdefaults.iter();
    if print_defaults && !proc.argdefaults.is_empty() {
        // nlackdefaults counts only *input* arguments lacking defaults.
        nlackdefaults = proc.pronargs - proc.argdefaults.len();
    }

    // Check for special treatment of ordered-set aggregates.
    let mut insertorderbyat = None;
    if proc.prokind == PROKIND_AGGREGATE {
        let Some((aggkind, aggnumdirectargs)) = proc.aggregate else {
            return Err(ereport(
                ERRCODE_INTERNAL_ERROR,
                "cache lookup failed for aggregate",
            ));
        };
        // AGGKIND_IS_ORDERED_SET: an ordered-set or a hypothetical-set
        // aggregate.
        if aggkind != 'n' {
            insertorderbyat =
                Some(usize::try_from(aggnumdirectargs).expect("aggnumdirectargs is not negative"));
        }
    }

    let quote_all = quote_all_identifiers(call);
    let mut argsprinted = 0;
    let mut inputargno = 0;
    let mut i = 0;
    while i < numargs {
        let argtype = proc.argtypes[i];
        let argname = proc.argnames.as_ref().map(|names| names[i].as_str());
        let argmode = proc.argmodes.as_ref().map_or('i', |modes| modes[i]);
        let (modename, isinput) = match argmode {
            // For procedures, explicitly mark all argument modes, so as to
            // avoid ambiguity with the SQL syntax for DROP PROCEDURE.
            'i' if proc.prokind == PROKIND_PROCEDURE => ("IN ", true),
            'i' => ("", true),
            'b' => ("INOUT ", true),
            'o' => ("OUT ", false),
            'v' => ("VARIADIC ", true),
            't' => ("", false),
            _ => {
                return Err(ereport(
                    ERRCODE_INTERNAL_ERROR,
                    format!("invalid parameter mode '{argmode}'"),
                ))
            }
        };
        if isinput {
            // This is a 1-based counter.
            inputargno += 1;
        }
        if print_table_args != (argmode == 't') {
            i += 1;
            continue;
        }
        if insertorderbyat == Some(argsprinted) {
            if argsprinted > 0 {
                buf.push(' ');
            }
            buf.push_str("ORDER BY ");
        } else if argsprinted > 0 {
            buf.push_str(", ");
        }
        buf.push_str(modename);
        if let Some(argname) = argname.filter(|name| !name.is_empty()) {
            buf.push_str(&quote_identifier(argname, quote_all));
            buf.push(' ');
        }
        buf.push_str(&format_type_be(call.session(), argtype)?);
        if print_defaults && isinput && inputargno > nlackdefaults {
            let constant = nextargdefault
                .next()
                .expect("an input argument after nlackdefaults has a default");
            buf.push_str(" DEFAULT ");
            buf.push_str(&deparse_default(call, constant, argtype)?);
        }
        argsprinted += 1;

        // Nasty hack: print the last arg twice for variadic ordered-set agg.
        if insertorderbyat == Some(argsprinted) && i == numargs - 1 {
            // Aggs shouldn't have defaults anyway, but just in case ...
            print_defaults = false;
            continue;
        }
        i += 1;
    }
    Ok(argsprinted)
}

/// `deparse_expression` of the default `constant`, a literal constant of
/// the argument type `argtype`. CREATE FUNCTION stores the constant
/// coerced to `argtype` (coerce_to_specific_type): a literal in quotes and
/// NULL become a constant of `argtype`, and a number keeps its own type
/// under an implicit cast, which deparse_expression does not print. So this
/// is `get_const_expr` of the constant of that type.
fn deparse_default(call: &Call<'_>, constant: &str, argtype: Oid) -> Result<String> {
    if constant.eq_ignore_ascii_case("null") {
        return Ok(format!(
            "NULL::{}",
            format_type_be(call.session(), argtype)?
        ));
    }
    let (input, consttype) = match constant
        .strip_prefix('\'')
        .and_then(|s| s.strip_suffix('\''))
    {
        Some(quoted) => (quoted.replace("''", "'"), argtype),
        None if constant.eq_ignore_ascii_case("true") || constant.eq_ignore_ascii_case("false") => {
            (constant.to_string(), BOOLOID)
        }
        // The type of a numeric constant of the scanner (make_const).
        None if constant.parse::<i32>().is_ok() => (constant.to_string(), INT4OID),
        None if constant.parse::<i64>().is_ok() => (constant.to_string(), INT8OID),
        None => (constant.to_string(), NUMERICOID),
    };
    let row = existing_type_row(call.session(), consttype)?;
    let value = call.oid_function_call(
        row.typinput,
        INVALID_OID,
        &[
            datum::cstring(input),
            datum::oid(get_type_io_param(&row)),
            datum::int32(-1),
        ],
    )?;
    let output = call.oid_function_call(row.typoutput, INVALID_OID, &[value])?;
    let extval = datum::get_text(&output);
    let mut buf = String::new();
    let needlabel = match consttype {
        INT4OID => {
            // INT4 can be printed without any decoration, unless it is
            // negative.
            if extval.starts_with('-') {
                simple_quote_literal(&mut buf, extval);
                true
            } else {
                buf.push_str(extval);
                false
            }
        }
        NUMERICOID => {
            // NUMERIC can be printed without quotes if it looks like a
            // float constant (not an integer, and not Infinity or NaN) and
            // doesn't have a leading sign. A default has no type modifier.
            if extval.starts_with(|c: char| c.is_ascii_digit()) && extval.contains(['e', 'E', '.'])
            {
                buf.push_str(extval);
                false
            } else {
                simple_quote_literal(&mut buf, extval);
                true
            }
        }
        BOOLOID => {
            buf.push_str(if extval == "t" { "true" } else { "false" });
            false
        }
        _ => {
            simple_quote_literal(&mut buf, extval);
            true
        }
    };
    if needlabel {
        buf.push_str("::");
        buf.push_str(&format_type_be(call.session(), consttype)?);
    }
    Ok(buf)
}

/// `simple_quote_literal` with `standard_conforming_strings` on: `val` in
/// single quotes, with each quote doubled.
// FIXME(pg-guc): PostgreSQL also doubles each backslash when the setting
// standard_conforming_strings is off. tursopg has the setting on only.
pub(crate) fn simple_quote_literal(buf: &mut String, val: &str) {
    buf.push('\'');
    buf.push_str(&val.replace('\'', "''"));
    buf.push('\'');
}

/// `pg_get_statisticsobjdef(oid)`: the CREATE STATISTICS command of an
/// extended statistics object. NULL for an oid that no statistics object
/// has.
fn pg_get_statisticsobjdef(call: &Call<'_>) -> Result<Value> {
    pg_get_statisticsobj_worker(call, call.oid(0), false)
}

/// `pg_get_statisticsobjdef_columns(oid)`: the columns and expressions of an
/// extended statistics object. NULL for an oid that no statistics object
/// has.
fn pg_get_statisticsobjdef_columns(call: &Call<'_>) -> Result<Value> {
    pg_get_statisticsobj_worker(call, call.oid(0), true)
}

/// `pg_get_statisticsobj_worker` with `missing_ok`: the text of the
/// statistics object `statextid`, only its columns when `columns_only`.
fn pg_get_statisticsobj_worker(
    call: &Call<'_>,
    statextid: Oid,
    _columns_only: bool,
) -> Result<Value> {
    if !call.session().statistics_object_exists(statextid)? {
        return Ok(Value::Null);
    }
    // FIXME(pg-extended-statistics): the text of a statistics object comes
    // from its pg_statistic_ext row (stxkeys, stxkind, stxexprs). tursopg
    // refuses CREATE STATISTICS, so pg_statistic_ext has no rows and no
    // call gets here. A port of the rest of the worker replaces this when
    // tursopg stores statistics objects.
    Err(ereport(
        ERRCODE_FEATURE_NOT_SUPPORTED,
        "the text of an extended statistics object is not supported",
    ))
}

/// `pg_get_triggerdef(oid)`: the CREATE TRIGGER command of a trigger. NULL
/// for an oid that no trigger has.
fn pg_get_triggerdef(call: &Call<'_>) -> Result<Value> {
    pg_get_triggerdef_worker(call, call.oid(0), false)
}

/// `pg_get_triggerdef(oid, boolean)`: [pg_get_triggerdef], pretty printed
/// when the second argument is true.
fn pg_get_triggerdef_ext(call: &Call<'_>) -> Result<Value> {
    pg_get_triggerdef_worker(call, call.oid(0), call.bool(1))
}

/// `pg_get_triggerdef_worker`: the text of the trigger `trigid`, or NULL
/// when no trigger has the oid.
fn pg_get_triggerdef_worker(call: &Call<'_>, trigid: Oid, _pretty: bool) -> Result<Value> {
    if !call.session().trigger_exists(trigid)? {
        return Ok(Value::Null);
    }
    // FIXME(pg-triggers): the text of a trigger comes from its pg_trigger
    // row (tgname, tgtype, tgargs, tgqual). The session of a port reads no
    // pg_trigger row, so no call gets here, and the frontend prints a
    // trigger with crate::triggers::trigger_definition. A port of the rest
    // of the worker replaces this when the session reads pg_trigger.
    Err(ereport(
        ERRCODE_FEATURE_NOT_SUPPORTED,
        "the text of a trigger is not supported",
    ))
}
