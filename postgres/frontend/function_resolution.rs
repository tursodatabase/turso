//! Calls of the functions that the resolver chooses the row of.

use crate::catalog::{pg_type_name, pg_type_oid};
use crate::error::{not_supported, sqlstate_error, sqlstate_error_with_hint};
use crate::functions::undefined_function;
use crate::operators::{engine_type_oid, operand_type_name};
use crate::procs::{is_resolved, proc_with_oid, UNIMPLEMENTED_SOURCES};
use crate::resolve::{
    resolve_aggregate, resolve_function, ArgCoercion, ArgType, PgCatalog, Reason, Resolution,
    ResolveError,
};
use turso_core::ast;
use turso_core::dialect::{ChosenFunction, FunctionChoice, OperandType};
use turso_core::{LimboError, Result};
use turso_pg_parser::sqlstate::SQLSTATE_INDETERMINATE_DATATYPE;

/// Chooses the `pg_proc` row of the call, as PostgreSQL does, when the
/// frontend runs the function under the `prosrc` of its rows. The call then
/// runs that function, with each argument cast as the coercion of the row
/// says. `None` for any other function. A call of one of these functions that
/// the resolver cannot choose fails: with 42883 when an argument has no type
/// that `pg_type` has a row for here, and with 0A000 for a call that the
/// resolver does not handle yet.
pub(crate) fn choose(name: &str, arguments: &[OperandType]) -> Result<Option<FunctionChoice>> {
    if !is_resolved(name) {
        return Ok(None);
    }
    let no_function = || {
        let names: Vec<String> = arguments.iter().map(operand_type_name).collect();
        let names: Vec<&str> = names.iter().map(String::as_str).collect();
        undefined_function(name, &names)
    };
    let mut argument_types = Vec::with_capacity(arguments.len());
    for (index, argument) in arguments.iter().enumerate() {
        match argument_type(name, index, argument)? {
            Some(argument_type) => argument_types.push(argument_type),
            None => return Err(no_function()),
        }
    }
    let call = match resolve_function(
        &PgCatalog,
        crate::resolve::FunctionName::built_in(name),
        &argument_types,
    ) {
        Resolution::Resolved(call) => call,
        Resolution::Unsupported(Reason::Cast) => return coercion_call(name).map(Some),
        Resolution::Unsupported(reason) => {
            return Err(not_supported(format!(
                "{name}() with arguments of these types ({reason:?})"
            )))
        }
        Resolution::Error(error) => return Err(resolve_error(&error)),
    };
    if call.variadic.is_some() {
        return Err(not_supported(format!("{name}() with a variadic parameter")));
    }
    let row = proc_with_oid(call.oid)
        .expect("PROCS has every row that pg_proc has of a resolved function");
    if UNIMPLEMENTED_SOURCES.contains(&row.source) {
        return Err(not_supported(format!(
            "{name}() with arguments of these types"
        )));
    }
    let mut cast_args = Vec::with_capacity(call.coercions.len());
    for (coercion, &parameter) in call.coercions.iter().zip(&call.parameter_types) {
        cast_args.push(match coercion {
            ArgCoercion::None => None,
            _ => Some(cast_type(parameter).ok_or_else(|| {
                not_supported(format!("{name}() with an argument cast to this type"))
            })?),
        });
    }
    Ok(Some(FunctionChoice::Chosen(ChosenFunction {
        function: Some(row.source.to_string()),
        cast_args,
        cast_result: None,
    })))
}

/// The type the resolver is given for an argument, or `None` for a type that
/// `pg_type` has no row for here: an enum, a record, or an engine type that
/// stands for no one type.
///
/// FIXME(pg-expression-types): A value that has no type, such as a NULL, a
/// subquery or a column of a table that is not STRICT, fails here, and an
/// engine type is read as the PostgreSQL type it most often stands for. Typing
/// every value removes both.
pub(crate) fn argument_type(
    name: &str,
    index: usize,
    argument: &OperandType,
) -> Result<Option<ArgType>> {
    let (oid, array_dimensions) = match argument {
        OperandType::StringLiteral(_) | OperandType::Untyped | OperandType::Null => {
            return Ok(Some(ArgType::Unknown))
        }
        OperandType::Registered(ty) => match pg_type_oid(&ty.name) {
            Some(oid) => (oid, ty.array_dimensions),
            None => return Ok(None),
        },
        OperandType::Engine {
            ty,
            array_dimensions,
        } => match engine_type_oid(*ty) {
            Some(oid) => (oid, *array_dimensions),
            None => return Ok(None),
        },
        OperandType::Unnamed => {
            return Err(sqlstate_error(
                SQLSTATE_INDETERMINATE_DATATYPE,
                format!(
                    "could not determine data type of argument {} of {name}()",
                    index + 1
                ),
                None,
            ))
        }
        OperandType::Enum(_) | OperandType::Record => return Ok(None),
    };
    if array_dimensions == 0 {
        return Ok(Some(ArgType::Known(oid)));
    }
    Ok(crate::pg_type::built_in_type(oid)
        .map(|ty| ty.array_oid)
        .filter(|oid| *oid != 0)
        .map(ArgType::Known))
}

/// The choice of an aggregate that PostgreSQL picks by the types of its
/// arguments, when `pg_aggregate` gives it a transition function that the
/// frontend implements. The engine runs an aggregate used as a window function.
/// `None` for any other call.
pub(crate) fn choose_aggregate(
    name: &str,
    arguments: &[OperandType],
    windowed: bool,
) -> Result<Option<FunctionChoice>> {
    let is_aggregate = turso_pg_catalog::PG_PROC
        .iter()
        .any(|row| row.proname == name && row.prokind == 'a');
    if windowed || !is_aggregate {
        return Ok(None);
    }
    let mut argument_types = Vec::with_capacity(arguments.len());
    for (index, argument) in arguments.iter().enumerate() {
        match argument_type(name, index, argument) {
            Ok(Some(argument_type)) => argument_types.push(argument_type),
            Ok(None) | Err(_) => return Ok(None),
        }
    }
    let Some(oid) = resolve_aggregate(&PgCatalog, name, &argument_types) else {
        return Ok(None);
    };
    let Some(aggregate) = crate::proc_functions::proc_aggregate(oid) else {
        return Ok(None);
    };
    aggregate_choice(&aggregate).map(Some)
}

/// The choice of a call that was renamed to the function of a built-in
/// aggregate, which gives the call the type that the aggregate returns.
pub(crate) fn choose_renamed_aggregate(name: &str) -> Result<Option<FunctionChoice>> {
    match crate::proc_functions::proc_aggregate_named(name) {
        Some(aggregate) => aggregate_choice(&aggregate).map(Some),
        None => Ok(None),
    }
}

fn aggregate_choice(aggregate: &crate::proc_functions::ProcAggregate) -> Result<FunctionChoice> {
    let result = cast_type(aggregate.result)
        .ok_or_else(|| not_supported("an aggregate that returns this type".to_string()))?;
    Ok(FunctionChoice::Chosen(ChosenFunction {
        function: Some(aggregate.name.clone()),
        cast_args: vec![],
        cast_result: Some(result),
    }))
}

/// A call of the name of a type with one argument that no function takes, as
/// `money('5'::text)`: PostgreSQL converts the argument to the type with an
/// explicit cast (`FuncDetailCode::Coercion`). The argument is cast to the type,
/// the call keeps the name of the type, and its result has that type.
fn coercion_call(name: &str) -> Result<FunctionChoice> {
    let target = pg_type_oid(name)
        .and_then(cast_type)
        .ok_or_else(|| not_supported(format!("{name}() as a cast")))?;
    Ok(FunctionChoice::Chosen(ChosenFunction {
        function: None,
        cast_args: vec![Some(target.clone())],
        cast_result: Some(target),
    }))
}

/// The type to cast an argument to, `None` for a type that has no name here.
fn cast_type(oid: i64) -> Option<ast::Type> {
    Some(ast::Type {
        name: pg_type_name(oid)?.to_string(),
        size: None,
        array_dimensions: 0,
    })
}

pub(crate) fn resolve_error(error: &ResolveError) -> LimboError {
    match error.hint() {
        Some(hint) => sqlstate_error_with_hint(error.sqlstate(), error.message(), hint),
        None => sqlstate_error(error.sqlstate(), error.message(), None),
    }
}
