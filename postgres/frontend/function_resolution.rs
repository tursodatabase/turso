//! Calls of the functions that the resolver chooses the row of.

use crate::catalog::{pg_type_name, pg_type_oid};
use crate::error::{not_supported, sqlstate_error, sqlstate_error_with_hint};
use crate::functions::undefined_function;
use crate::operators::{engine_type_oid, operand_type_name};
use crate::procs::{is_resolved, Proc, PROCS, UNIMPLEMENTED_SOURCES};
use crate::resolve::{resolve_function, ArgCoercion, ArgType, PgCatalog, Resolution, ResolveError};
use turso_core::ast;
use turso_core::dialect::{ChosenFunction, FunctionChoice, OperandType};
use turso_core::{LimboError, Result};
use turso_pg_parser::sqlstate::SQLSTATE_INDETERMINATE_DATATYPE;

/// Chooses the `pg_proc` row of the call, as PostgreSQL does, when the
/// frontend runs the function under the `prosrc` of its rows. The call then
/// runs that function, with each argument cast as the coercion of the row
/// says. `None` for any other function, and for a function that returns a
/// set, which a table function in FROM runs ([choose_table_function]). A call
/// of one of these functions that the resolver cannot choose fails: with 42883
/// when an argument has no type that `pg_type` has a row for here, and with
/// 0A000 for a call that the resolver does not handle yet.
pub(crate) fn choose(name: &str, arguments: &[OperandType]) -> Result<Option<FunctionChoice>> {
    if !is_resolved(name) || returns_set(name) {
        return Ok(None);
    }
    let (row, call) = choose_row(name, arguments)?;
    Ok(Some(FunctionChoice::Chosen(ChosenFunction {
        function: Some(row.source.to_string()),
        cast_args: cast_args(name, &call)?,
        cast_result: None,
    })))
}

/// Chooses the `pg_proc` row of the call of a table function in FROM, as
/// [choose] does. The table function that runs is the one written, and the
/// choice casts its arguments to the types of the row. `LeftToTheEngine` for
/// a function that is not resolved here.
pub(crate) fn choose_table_function(
    name: &str,
    arguments: &[OperandType],
) -> Result<FunctionChoice> {
    if !is_resolved(name) || !returns_set(name) {
        return Ok(FunctionChoice::LeftToTheEngine);
    }
    let (_, call) = choose_row(name, arguments)?;
    Ok(FunctionChoice::Chosen(ChosenFunction {
        function: None,
        cast_args: cast_args(name, &call)?,
        cast_result: cast_type(call.result_type),
    }))
}

/// Whether the rows of `pg_proc` named `name` return a set.
fn returns_set(name: &str) -> bool {
    PROCS.iter().any(|row| row.name == name && row.returns_set)
}

/// The row that PostgreSQL chooses for the call, and how the call reads its
/// arguments. Fails when the frontend does not run the row.
fn choose_row(
    name: &str,
    arguments: &[OperandType],
) -> Result<(&'static Proc, crate::resolve::ResolvedCall)> {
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
    let call = match resolve_function(&PgCatalog, name, &argument_types) {
        Resolution::Resolved(call) => call,
        Resolution::Unsupported(reason) => {
            return Err(not_supported(format!(
                "{name}() with arguments of these types ({reason:?})"
            )))
        }
        Resolution::Error(error) => return Err(resolve_error(&error)),
    };
    let row = PROCS
        .iter()
        .find(|row| row.oid == call.oid)
        .expect("PROCS has every row that pg_proc has of a resolved function");
    if UNIMPLEMENTED_SOURCES.contains(&row.source) {
        return Err(not_supported(format!(
            "{name}() with arguments of these types"
        )));
    }
    Ok((row, call))
}

/// The type to cast each argument to, `None` for an argument that is left.
fn cast_args(name: &str, call: &crate::resolve::ResolvedCall) -> Result<Vec<Option<ast::Type>>> {
    let mut cast_args = Vec::with_capacity(call.coercions.len());
    for (coercion, &parameter) in call.coercions.iter().zip(&call.parameter_types) {
        cast_args.push(match coercion {
            ArgCoercion::None => None,
            _ => Some(cast_type(parameter).ok_or_else(|| {
                not_supported(format!("{name}() with an argument cast to this type"))
            })?),
        });
    }
    Ok(cast_args)
}

/// The type the resolver is given for an argument, or `None` for a type that
/// `pg_type` has no row for here: an enum, a record, or an engine type that
/// stands for no one type.
///
/// FIXME(pg-expression-types): A value that has no type, such as a NULL, a
/// subquery or a column of a table that is not STRICT, fails here, and an
/// engine type is read as the PostgreSQL type it most often stands for. Typing
/// every value removes both.
fn argument_type(name: &str, index: usize, argument: &OperandType) -> Result<Option<ArgType>> {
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

/// The type to cast an argument to, `None` for a type that has no name here.
fn cast_type(oid: i64) -> Option<ast::Type> {
    Some(ast::Type {
        name: pg_type_name(oid)?.to_string(),
        size: None,
        array_dimensions: 0,
    })
}

fn resolve_error(error: &ResolveError) -> LimboError {
    match error.hint() {
        Some(hint) => sqlstate_error_with_hint(error.sqlstate(), error.message(), hint),
        None => sqlstate_error(error.sqlstate(), error.message(), None),
    }
}
