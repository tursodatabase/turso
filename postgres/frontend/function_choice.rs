//! Which function runs a call, from the types of its arguments. The engine
//! asks `choose_function` for each call before it compiles it.
//!
//! The resolver (`function_resolution.rs`) is how a function must work: it
//! chooses a row of `pg_proc`. The rules in this file are for the functions in
//! `LEGACY_FUNCTIONS`, which are found by name. Do not add a function or a rule
//! for a new function here. Add its rows to `PROCS` and resolve it.
//!
//! FIXME(pg-catalog): The rules here hand-code which functions of pg_proc take a numeric or a float, and what PostgreSQL does with such an argument. A lookup of the argument types in pg_proc, with the implicit casts of pg_cast, replaces them.

use crate::catalog::{pg_type_category, pg_type_oid};
use crate::error::{sqlstate_error, sqlstate_error_with_hint};
use crate::functions::undefined_function;
use crate::operators::operand_type_name;
use crate::pg_type::{numeric_function_name, INTERVAL_AVG, INTERVAL_SUM, NUMERIC_AVG, NUMERIC_SUM};
use crate::procs::procs_named;
use turso_core::ast;
use turso_core::dialect::{ChosenFunction, EngineType, FunctionChoice, OperandType};
use turso_core::{Register, Result, Value};
use turso_pg_catalog::errcodes::{
    ERRCODE_AMBIGUOUS_FUNCTION, ERRCODE_FEATURE_NOT_SUPPORTED, ERRCODE_UNDEFINED_FUNCTION,
};

/// What a call of a function does when an argument is a numeric.
#[derive(Clone, Copy)]
enum NumericRow {
    /// The function gives a value back unchanged or compares values, so it runs
    /// on the stored form as it is.
    PassThrough,
    /// The function takes text, and the numeric is written with its OUTPUT.
    CastToText,
    /// The function of the engine runs on a float8, and the numeric is cast to it.
    CastToFloat8,
    /// A function of the frontend runs on the digits of the numeric.
    OnDigits,
    /// `sum` and `avg` run as aggregates of the frontend, but not as window functions.
    Aggregate,
}

/// FIXME(pg-catalog): This is the list of rows of pg_proc that take a numeric and that tursopg runs. A call with a numeric argument and no row here is refused, as a call with no row in pg_proc is. A lookup of the argument types in pg_proc replaces the list.
const NUMERIC_ROWS: [(&str, NumericRow); 53] = [
    ("coalesce", NumericRow::PassThrough),
    ("ifnull", NumericRow::PassThrough),
    ("nullif", NumericRow::PassThrough),
    ("iif", NumericRow::PassThrough),
    ("min", NumericRow::PassThrough),
    ("max", NumericRow::PassThrough),
    ("greatest", NumericRow::PassThrough),
    ("least", NumericRow::PassThrough),
    ("count", NumericRow::PassThrough),
    ("pg_cast", NumericRow::PassThrough),
    ("numeric", NumericRow::PassThrough),
    ("typeof", NumericRow::PassThrough),
    ("unlikely", NumericRow::PassThrough),
    ("to_json", NumericRow::PassThrough),
    ("to_jsonb", NumericRow::PassThrough),
    // The engine's constructor of a record, which keeps each field as it is.
    ("record", NumericRow::PassThrough),
    ("jsonb_field", NumericRow::PassThrough),
    ("jsonb_field_text", NumericRow::PassThrough),
    ("lag", NumericRow::PassThrough),
    ("lead", NumericRow::PassThrough),
    ("first_value", NumericRow::PassThrough),
    ("last_value", NumericRow::PassThrough),
    ("nth_value", NumericRow::PassThrough),
    ("concat", NumericRow::CastToText),
    ("concat_ws", NumericRow::CastToText),
    ("format", NumericRow::CastToText),
    ("quote_literal", NumericRow::CastToText),
    ("abs", NumericRow::OnDigits),
    ("sign", NumericRow::OnDigits),
    ("ceil", NumericRow::OnDigits),
    ("ceiling", NumericRow::OnDigits),
    ("floor", NumericRow::OnDigits),
    ("trunc", NumericRow::OnDigits),
    ("round", NumericRow::OnDigits),
    ("mod", NumericRow::OnDigits),
    ("sum", NumericRow::Aggregate),
    ("avg", NumericRow::Aggregate),
    ("sqrt", NumericRow::CastToFloat8),
    ("cbrt", NumericRow::CastToFloat8),
    ("power", NumericRow::CastToFloat8),
    ("pow", NumericRow::CastToFloat8),
    ("exp", NumericRow::CastToFloat8),
    ("ln", NumericRow::CastToFloat8),
    ("log", NumericRow::CastToFloat8),
    ("log10", NumericRow::CastToFloat8),
    ("div", NumericRow::CastToFloat8),
    ("sin", NumericRow::CastToFloat8),
    ("cos", NumericRow::CastToFloat8),
    ("tan", NumericRow::CastToFloat8),
    ("asin", NumericRow::CastToFloat8),
    ("acos", NumericRow::CastToFloat8),
    ("atan", NumericRow::CastToFloat8),
    ("make_interval", NumericRow::CastToFloat8),
];

fn numeric_row(name: &str) -> Option<NumericRow> {
    NUMERIC_ROWS
        .iter()
        .find(|(row, _)| *row == name)
        .map(|(_, kind)| *kind)
}

/// Fails when a function that has no row for a numeric is given a stored one.
/// A call that `choose_function` leaves to the engine, because the type of an
/// argument is not known where the call is written, gets here with the stored
/// blob, which a function that is not a pass-through would read as bytes.
pub(crate) fn reject_stored_numeric(name: &str, args: &[Register]) -> Result<()> {
    let is_stored_numeric = |arg: &Register| {
        matches!(arg.get_value(), Value::Blob(blob)
            if turso_core::stored_numeric_text(blob.as_slice()).is_ok())
    };
    if !args.iter().any(is_stored_numeric)
        || matches!(
            numeric_row(&name.to_ascii_lowercase()),
            Some(NumericRow::PassThrough)
        )
    {
        return Ok(());
    }
    Err(refused_numeric(name))
}

fn refused_numeric(name: &str) -> turso_core::LimboError {
    sqlstate_error(
        ERRCODE_FEATURE_NOT_SUPPORTED,
        format!("function {name}(numeric) is not supported"),
        None,
    )
}

pub(crate) fn choose_function(
    name: &str,
    windowed: bool,
    args: &dyn Fn() -> Vec<OperandType>,
) -> Result<FunctionChoice> {
    let name = match name {
        turso_pg_parser::functions::GREATEST_FUNCTION => "greatest".to_string(),
        turso_pg_parser::functions::LEAST_FUNCTION => "least".to_string(),
        other => other.to_ascii_lowercase(),
    };
    if name == NUMERIC_SUM || name == NUMERIC_AVG {
        return Ok(cast_result("numeric"));
    }
    if name == INTERVAL_SUM || name == INTERVAL_AVG {
        return Ok(cast_result("interval"));
    }
    let args = args();
    let choice = choose_from_arguments(name.clone(), windowed, args.clone())?;
    Ok(cast_integer_parameters(&name, &args, choice))
}

/// FIXME(pg-catalog): The rows of pg_proc, and `transformContainerSubscripts` for a subscript, give these arguments an integer type. The rows decide this once the calls are resolved through them.
/// `choice` with the cast of each parameter that is an argument PostgreSQL
/// takes as an integer, in a call that is not resolved through pg_proc: the
/// scale of `round` and `trunc`, the dimension of `array_length`,
/// `array_lower` and `array_upper`, the subscript and the bounds of a slice
/// of an array, which the translator writes as `array_element` and
/// `array_slice`, and the value of `setval`, whose third argument is a
/// boolean. A parameter holds the text it was sent as.
fn cast_integer_parameters(
    name: &str,
    args: &[OperandType],
    choice: FunctionChoice,
) -> FunctionChoice {
    let is_array = |arg: &OperandType| match arg {
        OperandType::Registered(ty) => ty.array_dimensions > 0,
        OperandType::Engine {
            array_dimensions, ..
        } => *array_dimensions > 0,
        _ => false,
    };
    let (integers, integer_type) = match name {
        "round" | "trunc" | "array_length" | "array_lower" | "array_upper" if args.len() == 2 => {
            (1..2, "int4")
        }
        "array_element" | "array_slice" if args.first().is_some_and(is_array) => {
            (1..args.len(), "int4")
        }
        "setval" if args.len() >= 2 => (1..2, "int8"),
        _ => return choice,
    };
    if !args[1..]
        .iter()
        .any(|arg| matches!(arg, OperandType::Untyped))
    {
        return choice;
    }
    let mut chosen = match choice {
        FunctionChoice::Chosen(chosen) => chosen,
        FunctionChoice::LeftToTheEngine => ChosenFunction {
            function: None,
            cast_args: vec![],
            cast_result: None,
        },
    };
    if chosen.cast_args.len() < args.len() {
        chosen.cast_args.resize(args.len(), None);
    }
    for index in integers {
        if matches!(args[index], OperandType::Untyped) && chosen.cast_args[index].is_none() {
            chosen.cast_args[index] = Some(type_named(integer_type));
        }
    }
    // `setval(sequence, value, is_called)`.
    if name == "setval"
        && matches!(args.get(2), Some(OperandType::Untyped))
        && chosen.cast_args[2].is_none()
    {
        chosen.cast_args[2] = Some(type_named("boolean"));
    }
    FunctionChoice::Chosen(chosen)
}

fn choose_from_arguments(
    name: String,
    windowed: bool,
    args: Vec<OperandType>,
) -> Result<FunctionChoice> {
    if name == "~~*" {
        return crate::operators::choose_ilike(&args);
    }
    if name == "row_to_json" && matches!(args.len(), 1 | 2) {
        return choose_row_to_json(&args);
    }
    if let Some(choice) = crate::function_resolution::choose(&name, &args)? {
        return Ok(choice);
    }
    if !procs_named(&name).is_empty() {
        check_arguments_that_never_cast(&name, &args)?;
    }
    // `numeric(numeric, int4)` gives a numeric.
    if name == "numeric" && args.len() == 2 {
        return Ok(cast_result("numeric"));
    }
    if args.iter().any(|arg| casts_to_text(arg).is_some()) {
        if let Some(choice) = cast_to_text(&name, &args) {
            return Ok(choice);
        }
    }
    if name == "age" && matches!(args.len(), 1 | 2) {
        return choose_age(&args);
    }
    if args.iter().any(is_numeric) {
        return choose_numeric_call(&name, windowed, args);
    }
    if args.iter().any(is_network)
        || (is_network_function_name(&name) && !engine_has_function(&name, args.len()))
    {
        return network_function_choice(&name, &args);
    }
    Ok(match name.as_str() {
        "array_contains" | "array_position" | "array_remove" | "array_append" | "array_prepend"
        | "array_cat" | "array_contains_all" | "array_overlap" => {
            let what = if name == "array_contains" {
                "= ANY and <> ALL"
            } else {
                &name
            };
            refuse_untyped_next_to_enum(what, &args[..args.len().min(2)], false)?;
            match untyped_array_of_the_value(&name, &args)
                .or_else(|| parameter_as_the_element(&name, &args))
            {
                Some(choice) => choice,
                None => FunctionChoice::LeftToTheEngine,
            }
        }
        "sum" | "avg"
            if matches!(
                args.first().and_then(registered_time_type),
                Some("interval" | "time")
            ) =>
        {
            // FIXME(pg-catalog): A native aggregate cannot be a window function yet, as for numeric.
            if windowed {
                return Err(sqlstate_error(
                    ERRCODE_FEATURE_NOT_SUPPORTED,
                    format!("{name} of an interval as a window function is not supported"),
                    None,
                ));
            }
            // A time has no sum or avg of its own: it casts to interval implicitly.
            let cast_args = match args.first().and_then(registered_time_type) {
                Some("time") => vec![Some(type_named("interval"))],
                _ => vec![],
            };
            FunctionChoice::Chosen(ChosenFunction {
                function: Some(
                    if name == "sum" {
                        INTERVAL_SUM
                    } else {
                        INTERVAL_AVG
                    }
                    .to_string(),
                ),
                cast_args,
                cast_result: Some(type_named("interval")),
            })
        }
        "justify_days" | "justify_hours" | "justify_interval"
            if matches!(
                args.as_slice(),
                [OperandType::StringLiteral(_) | OperandType::Untyped]
            ) =>
        {
            FunctionChoice::Chosen(ChosenFunction {
                function: None,
                cast_args: vec![Some(type_named("interval"))],
                cast_result: None,
            })
        }
        "sum" | "avg" | "abs" | "length"
            if args.first().and_then(registered_time_type).is_some() =>
        {
            refuse_time_types(&name, &args)?;
            FunctionChoice::LeftToTheEngine
        }
        "sum" => aggregate_of_floats(args, None),
        "avg" if windowed => aggregate_of_floats(args, Some("float8")),
        "avg" => match choose_numeric_aggregate(&name, &args) {
            FunctionChoice::LeftToTheEngine => aggregate_of_floats(args, Some("float8")),
            chosen => chosen,
        },
        // The translator writes ARRAY[...] as a call of `array`.
        "array" if args.len() > 1 => common_type_choice(&name, args)?,
        "min" | "max" if args.len() > 1 => common_type_choice(&name, args)?,
        "min" | "max" => aggregate_of_floats(args, None),
        "coalesce" | "ifnull" | "greatest" | "least" => common_type_choice(&name, args)?,
        // FIXME(pg-proc-only): Do not use this. The engine runs the call as a
        // SQLite function on the stored form of the arguments, whatever their
        // types are. PostgreSQL refuses most of these calls, and runs the others
        // with other results (`round(2.5::float8)`, `greatest(NULL, 2)`). Every
        // call must be resolved through pg_proc and run the function of the
        // `prosrc` of its row. Do not add a rule, a name or a function that
        // leaves a call here. This arm is to be removed.
        _ => FunctionChoice::LeftToTheEngine,
    })
}

/// The choice of `value = ANY('{...}')` and `value <> ALL('{...}')`, which the
/// translator writes as a call of `array_contains(array, value)`: the string
/// literal is the array of the type of the value, as PostgreSQL reads an
/// operand of unknown type next to the element type of an `ANY`.
fn untyped_array_of_the_value(name: &str, args: &[OperandType]) -> Option<FunctionChoice> {
    let [OperandType::StringLiteral(_), OperandType::Registered(element)] = args else {
        return None;
    };
    if name != "array_contains"
        || element.array_dimensions != 0
        || !pg_type_oid(&element.name).is_some_and(crate::pg_type::has_array_form)
    {
        return None;
    }
    let array = ast::Type {
        namespace: None,
        name: element.name.clone(),
        size: element.size.clone(),
        array_dimensions: 1,
    };
    Some(FunctionChoice::Chosen(ChosenFunction {
        function: None,
        cast_args: vec![Some(array), None],
        cast_result: None,
    }))
}

/// FIXME(pg-catalog): The rows of pg_proc give these arguments the type `anycompatible` next to an `anycompatiblearray`. The rows decide this once the calls are resolved through them.
/// The choice of a call that takes an array and one value of its element
/// type, when the value is a parameter: the parameter holds the text it was
/// sent as, and is cast to the element type. This covers `$1 = ANY(array)`,
/// which the translator writes as `array_contains(array, $1)`.
fn parameter_as_the_element(name: &str, args: &[OperandType]) -> Option<FunctionChoice> {
    let (array, value) = match name {
        "array_prepend" => (1, 0),
        "array_contains" | "array_position" | "array_remove" | "array_append" => (0, 1),
        _ => return None,
    };
    if !matches!(args.get(value)?, OperandType::Untyped) {
        return None;
    }
    let element = match args.get(array)? {
        OperandType::Registered(ty) if ty.array_dimensions == 1 => ast::Type {
            namespace: ty.namespace.clone(),
            name: ty.name.clone(),
            size: ty.size.clone(),
            array_dimensions: 0,
        },
        OperandType::Engine {
            ty: turso_core::dialect::EngineType::Integer,
            array_dimensions: 1,
        } => type_named("int8"),
        OperandType::Engine {
            ty: turso_core::dialect::EngineType::Real,
            array_dimensions: 1,
        } => type_named("float8"),
        _ => return None,
    };
    let mut cast_args = vec![None; args.len()];
    cast_args[value] = Some(element);
    Some(FunctionChoice::Chosen(ChosenFunction {
        function: None,
        cast_args,
        cast_result: None,
    }))
}

/// Whether the engine has a function `name` that takes `arg_count` arguments,
/// among its built-in functions and the aggregates of the percentile
/// extension.
fn engine_has_function(name: &str, arg_count: usize) -> bool {
    const PERCENTILE_EXTENSION: [&str; 5] = [
        "median",
        "percentile",
        "percentile_cont",
        "percentile_disc",
        "stddev",
    ];
    turso_core::Func::resolve_function(name, arg_count)
        .ok()
        .flatten()
        .is_some()
        || PERCENTILE_EXTENSION.contains(&name)
}

/// Casts each bpchar and each `"char"` argument to text that a function of
/// PostgreSQL takes as text, as the implicit cast to text does. For a bpchar it
/// drops the spaces at the end. A function that takes the type itself
/// (`octet_length`, `min`, `max`) or an argument of any type (`concat`,
/// `format`, `to_json`) gets it as it is.
fn cast_to_text(name: &str, args: &[OperandType]) -> Option<FunctionChoice> {
    let cast_args: Vec<Option<ast::Type>> = args
        .iter()
        .enumerate()
        .map(|(index, arg)| {
            casts_to_text(arg)
                .filter(|&oid| takes_text_at(name, args.len(), index, oid))
                .map(|_| type_named("text"))
        })
        .collect();
    if cast_args.iter().all(Option::is_none) {
        return None;
    }
    Some(FunctionChoice::Chosen(ChosenFunction {
        function: None,
        cast_args,
        cast_result: None,
    }))
}

/// FIXME(pg-catalog): `length`, `char_length` and `character_length` of a bpchar are `bpcharlen`, which counts the characters without the spaces at the end. This takes it for the length of the text that the cast gives, because the functions of pg_proc are not run under their oids yet. The function of the row replaces the exception.
/// Whether PostgreSQL has a function `name` of `arg_count` arguments that
/// takes text at `index` and no type `own` there. `length`, `char_length` and
/// `character_length` have a row for bpchar, but it counts the characters
/// without the spaces at the end, as the length of the text does.
fn takes_text_at(name: &str, arg_count: usize, index: usize, own: turso_pg_catalog::Oid) -> bool {
    const TEXT: turso_pg_catalog::Oid = 25;
    if matches!(name, "length" | "char_length" | "character_length") {
        return true;
    }
    let takes = |ty: turso_pg_catalog::Oid| {
        turso_pg_catalog::PG_PROC.iter().any(|row| {
            row.proname == name
                && usize::try_from(row.pronargs) == Ok(arg_count)
                && row.proargtypes.get(index) == Some(&ty)
        })
    };
    takes(TEXT) && !takes(own)
}

/// The `oid` of the registered type of `arg` when its implicit cast to text
/// converts the value (see `converts_to_text`).
fn casts_to_text(arg: &OperandType) -> Option<turso_pg_catalog::Oid> {
    let OperandType::Registered(ty) = arg else {
        return None;
    };
    if ty.array_dimensions > 0 {
        return None;
    }
    pg_type_oid(&ty.name)
        .filter(|&oid| crate::casts::converts_to_text(oid))
        .and_then(|oid| turso_pg_catalog::Oid::try_from(oid).ok())
}

fn is_numeric(arg: &OperandType) -> bool {
    matches!(registered_number(arg), Some("numeric"))
}

/// The choice of a call that has a numeric argument: the row of the function
/// in `NUMERIC_ROWS`, or a refusal when it has none.
fn choose_numeric_call(
    name: &str,
    windowed: bool,
    args: Vec<OperandType>,
) -> Result<FunctionChoice> {
    if name == "current_setting" {
        return Err(refuse_numbers(name, &args));
    }
    let Some(row) = numeric_row(name) else {
        return if engine_has_function(name, args.len()) {
            Err(refused_numeric(name))
        } else {
            Ok(FunctionChoice::LeftToTheEngine)
        };
    };
    Ok(match row {
        NumericRow::PassThrough => match name {
            "min" | "max" if args.len() == 1 => FunctionChoice::LeftToTheEngine,
            "coalesce" | "ifnull" | "greatest" | "least" | "min" | "max" => {
                common_type_choice(name, args)?
            }
            _ => FunctionChoice::LeftToTheEngine,
        },
        NumericRow::CastToText => cast_numbers_to_text(args, name),
        NumericRow::CastToFloat8 => cast_numeric_to_float8(args),
        NumericRow::OnDigits => match choose_numeric_function(name, &args) {
            FunctionChoice::LeftToTheEngine => return Err(refused_numeric(name)),
            chosen => chosen,
        },
        NumericRow::Aggregate => match choose_numeric_aggregate(name, &args) {
            FunctionChoice::LeftToTheEngine => return Err(refused_numeric(name)),
            _ if windowed => return Err(refused_numeric(name)),
            chosen => chosen,
        },
    })
}

const ANY: i64 = 2276;
const ANYELEMENT: i64 = 2283;
const ANYNONARRAY: i64 = 2776;

/// FIXME(pg-catalog): `PROCS` has the rows of some functions only, so a call of another function is left to the engine, and a call of one of these is checked here for the arguments whose type has no implicit cast. A lookup of every argument type in pg_proc, with the implicit casts of pg_cast, replaces this.
/// Fails with 42883 when a function that `PROCS` has takes no argument of the
/// registered type that an operand has. A type of category U, such as uuid,
/// has no implicit cast to another type, so only a row of its own type, or of
/// a polymorphic type, takes it.
fn check_arguments_that_never_cast(name: &str, args: &[OperandType]) -> Result<()> {
    let oids: Vec<Option<i64>> = args.iter().map(oid_without_casts).collect();
    if oids.iter().all(Option::is_none) {
        return Ok(());
    }
    let mut same_arity = procs_named(name)
        .iter()
        .copied()
        .filter(|row| row.arg_types.len() == args.len())
        .peekable();
    if same_arity.peek().is_none() {
        return Ok(());
    }
    let takes_arguments = |row: &crate::procs::Proc| {
        row.arg_types
            .iter()
            .zip(&oids)
            .all(|(&expected, oid)| match oid {
                Some(oid) => expected == *oid || matches!(expected, ANY | ANYELEMENT | ANYNONARRAY),
                None => true,
            })
    };
    if same_arity.any(takes_arguments) {
        return Ok(());
    }
    let names: Vec<String> = args.iter().map(operand_type_name).collect();
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    Err(undefined_function(name, &names))
}

/// The `oid` of the registered type of `arg` when the type has no implicit
/// casts.
fn oid_without_casts(arg: &OperandType) -> Option<i64> {
    let OperandType::Registered(ty) = arg else {
        return None;
    };
    if ty.array_dimensions > 0 {
        return None;
    }
    pg_type_oid(&ty.name).filter(|&oid| pg_type_category(oid) == Some('U'))
}

/// The registered float type of an operand, as `float4` or `float8`.
fn registered_float(arg: &OperandType) -> Option<&'static str> {
    let OperandType::Registered(ty) = arg else {
        return None;
    };
    if ty.array_dimensions > 0 {
        return None;
    }
    match ty.name.to_ascii_lowercase().as_str() {
        "float4" => Some("float4"),
        "float8" => Some("float8"),
        _ => None,
    }
}

/// The name PostgreSQL gives the type of an operand that is a number the
/// engine cannot write as text by itself.
fn registered_number(arg: &OperandType) -> Option<&'static str> {
    match registered_float(arg) {
        Some("float4") => Some("real"),
        Some(_) => Some("double precision"),
        None => match arg {
            OperandType::Registered(ty)
                if ty.array_dimensions == 0 && ty.name.eq_ignore_ascii_case("numeric") =>
            {
                Some("numeric")
            }
            _ => None,
        },
    }
}

fn type_named(name: &str) -> ast::Type {
    ast::Type {
        namespace: None,
        name: name.to_string(),
        size: None,
        array_dimensions: 0,
    }
}

/// Casts each numeric argument to float8, as the engine's function takes it.
fn cast_numeric_to_float8(args: Vec<OperandType>) -> FunctionChoice {
    let cast_args: Vec<Option<ast::Type>> = args
        .iter()
        .map(|arg| matches!(registered_number(arg), Some("numeric")).then(|| type_named("float8")))
        .collect();
    if cast_args.iter().all(Option::is_none) {
        return FunctionChoice::LeftToTheEngine;
    }
    FunctionChoice::Chosen(ChosenFunction {
        function: None,
        cast_args,
        cast_result: None,
    })
}

/// `abs`, `sign`, `ceil`, `floor`, `trunc`, `round` and `mod` of a numeric
/// give a numeric, computed on its digits.
fn choose_numeric_function(name: &str, args: &[OperandType]) -> FunctionChoice {
    if !args.first().is_some_and(is_numeric) {
        return FunctionChoice::LeftToTheEngine;
    }
    let Some(function) = numeric_function_name(name) else {
        return FunctionChoice::LeftToTheEngine;
    };
    FunctionChoice::Chosen(ChosenFunction {
        function: Some(function),
        cast_args: vec![],
        cast_result: Some(type_named("numeric")),
    })
}

/// `sum` of a numeric and `avg` of a numeric or an integer give a numeric.
fn choose_numeric_aggregate(name: &str, args: &[OperandType]) -> FunctionChoice {
    let [arg] = args else {
        return FunctionChoice::LeftToTheEngine;
    };
    let is_numeric = matches!(registered_number(arg), Some("numeric"));
    let is_integer = match arg {
        OperandType::Engine {
            ty: EngineType::Integer,
            array_dimensions: 0,
        } => true,
        OperandType::Registered(ty) => {
            ty.array_dimensions == 0
                && matches!(
                    ty.name.to_ascii_lowercase().as_str(),
                    "smallint" | "int4" | "bigint"
                )
        }
        _ => false,
    };
    if !(is_numeric || (name == "avg" && is_integer)) {
        return FunctionChoice::LeftToTheEngine;
    }
    FunctionChoice::Chosen(ChosenFunction {
        function: Some(
            if name == "sum" {
                NUMERIC_SUM
            } else {
                NUMERIC_AVG
            }
            .to_string(),
        ),
        cast_args: vec![],
        cast_result: Some(type_named("numeric")),
    })
}

/// The choice of `age(timestamp)` and `age(timestamp, timestamp)`, and of the
/// versions for timestamptz, which compute alike in UTC. A date is cast to a
/// timestamp, and an untyped literal to the type of the other argument, or to
/// timestamptz. An argument of any other type finds no function.
///
/// FIXME(pg-catalog): This hand-codes the four rows of `age` in pg_proc and the
/// implicit casts to their arguments. Resolving the call by the rows replaces it.
fn choose_age(args: &[OperandType]) -> Result<FunctionChoice> {
    let other_is_timestamp = args.len() == 2
        && args
            .iter()
            .any(|arg| registered_time_type(arg) == Some("timestamp"));
    if let [OperandType::StringLiteral(_)
    | OperandType::Untyped
    | OperandType::Unnamed
    | OperandType::Null] = args
    {
        return Err(sqlstate_error_with_hint(
            ERRCODE_AMBIGUOUS_FUNCTION,
            "function age(unknown) is not unique",
            "Could not choose a best candidate function. You might need to add explicit type casts.",
        ));
    }
    let mut cast_args = Vec::new();
    for arg in args {
        cast_args.push(match arg {
            OperandType::StringLiteral(_) | OperandType::Untyped => {
                Some(type_named(if other_is_timestamp {
                    "timestamp"
                } else {
                    "timestamptz"
                }))
            }
            OperandType::Unnamed | OperandType::Null => None,
            _ => match registered_time_type(arg) {
                Some("timestamp" | "timestamptz") => None,
                Some("date") => Some(type_named("timestamp")),
                _ => {
                    let names: Vec<String> = args.iter().map(operand_type_name).collect();
                    let names: Vec<&str> = names.iter().map(String::as_str).collect();
                    return Err(undefined_function("age", &names));
                }
            },
        });
    }
    Ok(FunctionChoice::Chosen(ChosenFunction {
        function: None,
        cast_args,
        cast_result: None,
    }))
}

/// The choice of `row_to_json(record)` and `row_to_json(record, boolean)`.
/// Arguments of any other types find no function. A NULL, a parameter and a
/// string literal have no type of their own, so they take the type of the
/// parameter, as in PostgreSQL.
///
/// FIXME(pg-catalog): This hand-codes the proargtypes of row_to_json in
/// pg_proc, which are (record) and (record, boolean). Resolving the call by
/// the rows replaces it.
fn choose_row_to_json(args: &[OperandType]) -> Result<FunctionChoice> {
    let has_no_type = |arg: &OperandType| {
        matches!(
            arg,
            OperandType::StringLiteral(_)
                | OperandType::Untyped
                | OperandType::Unnamed
                | OperandType::Null
        )
    };
    let record = &args[0];
    let record_fits = has_no_type(record) || matches!(record, OperandType::Record);
    let pretty_fits = args
        .get(1)
        .is_none_or(|pretty| has_no_type(pretty) || operand_type_name(pretty) == "boolean");
    if !record_fits || !pretty_fits {
        let names: Vec<String> = args.iter().map(operand_type_name).collect();
        let names: Vec<&str> = names.iter().map(String::as_str).collect();
        return Err(undefined_function("row_to_json", &names));
    }
    if matches!(record, OperandType::StringLiteral(_)) {
        // PostgreSQL reads the literal as the text of a record, and it has
        // no input for a record whose type is not declared.
        return Err(sqlstate_error(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            "input of anonymous composite types is not implemented",
            None,
        ));
    }
    Ok(FunctionChoice::LeftToTheEngine)
}

/// The registered date, timestamp, timestamptz or interval type of an operand.
fn registered_time_type(arg: &OperandType) -> Option<&'static str> {
    let OperandType::Registered(ty) = arg else {
        return None;
    };
    if ty.array_dimensions > 0 {
        return None;
    }
    match ty.name.to_ascii_lowercase().as_str() {
        "date" => Some("date"),
        "time" => Some("time"),
        "timestamp" => Some("timestamp"),
        "timestamptz" => Some("timestamptz"),
        "interval" => Some("interval"),
        _ => None,
    }
}

/// Fails with 42883 for the function `name` of a date, timestamp,
/// timestamptz or interval, which PostgreSQL has no such function for.
///
/// FIXME(pg-catalog): This hand-codes the absence of `sum`, `avg`, `abs` and `length` for the date and time types, where the engine would run its own function on the stored number. A lookup of the argument types in pg_proc replaces it.
fn refuse_time_types(name: &str, args: &[OperandType]) -> Result<()> {
    let Some(time_type) = args.first().and_then(registered_time_type) else {
        return Ok(());
    };
    let type_name = crate::functions::format_type(
        crate::catalog::pg_type_oid(time_type).expect("a time type has a pg_type oid"),
        None,
    );
    Err(crate::functions::undefined_function(name, &[&type_name]))
}

/// Casts each numeric and float argument to text, as PostgreSQL writes an argument of
/// type `any` with the output function of its type. The first argument of
/// `format` and of `concat_ws` is text already.
fn cast_numbers_to_text(args: Vec<OperandType>, name: &str) -> FunctionChoice {
    let skipped = usize::from(matches!(name, "format" | "concat_ws"));
    let text = type_named("text");
    let cast_args: Vec<Option<ast::Type>> = args
        .iter()
        .enumerate()
        .map(|(index, arg)| {
            (index >= skipped && registered_number(arg).is_some()).then(|| text.clone())
        })
        .collect();
    if cast_args.iter().all(Option::is_none) {
        return FunctionChoice::LeftToTheEngine;
    }
    FunctionChoice::Chosen(ChosenFunction {
        function: None,
        cast_args,
        cast_result: None,
    })
}

/// `sum`, `min` and `max` of a float give that float type, and `avg` gives a
/// float8 (`result`): the engine's function gives a REAL, which is cast.
fn aggregate_of_floats(args: Vec<OperandType>, result: Option<&str>) -> FunctionChoice {
    let [arg] = &args[..] else {
        return FunctionChoice::LeftToTheEngine;
    };
    let Some(float) = registered_float(arg) else {
        return FunctionChoice::LeftToTheEngine;
    };
    cast_result(result.unwrap_or(float))
}

/// `coalesce`, `ifnull`, `greatest` and `least` give the common type of their
/// arguments (`select_common_type`), which the call is cast to, and the elements of
/// an `array` are cast to it. The arguments of
/// another type are cast to it too: a numeric is cast to a float, and a string
/// type to the string type that PostgreSQL gives the call.
fn common_type_choice(name: &str, args: Vec<OperandType>) -> Result<FunctionChoice> {
    let construct = match name {
        "array" => "ARRAY",
        "coalesce" | "ifnull" => "COALESCE",
        "greatest" | "max" => "GREATEST",
        _ => "LEAST",
    };
    let Some(common) = crate::operators::common_type_name(construct, &args)? else {
        return Ok(FunctionChoice::LeftToTheEngine);
    };
    let casts_to_common = |arg: &OperandType| match common {
        "float4" | "float8" => matches!(registered_number(arg), Some("numeric")),
        _ => {
            matches!(arg, OperandType::StringLiteral(_) | OperandType::Untyped)
                || crate::operators::is_string_operand(arg)
                || matches!(arg, OperandType::Registered(ty)
                    if ty.array_dimensions == 0 && !ty.name.eq_ignore_ascii_case(common))
        }
    };
    Ok(FunctionChoice::Chosen(ChosenFunction {
        function: None,
        cast_args: args
            .iter()
            .map(|arg| casts_to_common(arg).then(|| type_named(common)))
            .collect(),
        cast_result: (name != "array").then(|| type_named(common)),
    }))
}

fn cast_result(float: &str) -> FunctionChoice {
    FunctionChoice::Chosen(ChosenFunction {
        function: None,
        cast_args: vec![],
        cast_result: Some(type_named(float)),
    })
}

/// The error of a function that takes text when an argument is a number.
fn refuse_numbers(name: &str, args: &[OperandType]) -> turso_core::LimboError {
    let mut types: Vec<&str> = args
        .iter()
        .map(|arg| registered_number(arg).unwrap_or("boolean"))
        .collect();
    types.truncate(args.len());
    sqlstate_error(
        ERRCODE_UNDEFINED_FUNCTION,
        format!("function {name}({}) does not exist", types.join(", ")),
        None,
    )
}

/// Fails with 0A000 when a string literal or a parameter is next to an enum
/// array, or, when `arrays_only` is false, next to an enum. PostgreSQL reads it
/// as the enum, or as an array of the enum, and the engine would compare its
/// text with the ids that the array holds, or write the text into the array.
///
/// FIXME(pg-catalog): PostgreSQL resolves these operators and functions through
/// pg_operator and pg_proc rows with `anyarray`, `anyelement` and `anyenum`,
/// and reads an untyped operand as the type that the row gives it, with the
/// INPUT of the type. `OPERATORS` and `PROCS` have no such rows, and `pg_type`
/// has no pseudo-types. A resolver that matches those rows, and reads an untyped
/// operand with the INPUT of the type that it gets, replaces this.
pub(crate) fn refuse_untyped_next_to_enum(
    what: &str,
    operands: &[OperandType],
    arrays_only: bool,
) -> Result<()> {
    let has_enum = operands.iter().any(|operand| {
        matches!(operand, OperandType::Enum(ty) if !arrays_only || ty.array_dimensions > 0)
    });
    let has_untyped = operands.iter().any(|operand| {
        matches!(
            operand,
            OperandType::StringLiteral(_) | OperandType::Untyped
        )
    });
    if has_enum && has_untyped {
        return Err(sqlstate_error_with_hint(
            ERRCODE_FEATURE_NOT_SUPPORTED,
            format!("{what} of an enum array and a value of unknown type is not supported"),
            "Cast the value to the enum type or to the enum array type.",
        ));
    }
    Ok(())
}

fn is_network(arg: &OperandType) -> bool {
    matches!(arg, OperandType::Registered(ty)
        if matches!(ty.name.to_ascii_lowercase().as_str(), "inet" | "cidr"))
}

/// What an argument of a function of inet or cidr is.
#[derive(Clone, Copy)]
enum NetworkArg {
    Inet,
    Cidr,
    Integer,
}

impl NetworkArg {
    fn accepts(self, arg: &OperandType) -> bool {
        match (self, arg) {
            (Self::Inet, OperandType::Registered(ty)) => {
                ty.array_dimensions == 0
                    && matches!(ty.name.to_ascii_lowercase().as_str(), "inet" | "cidr")
            }
            (Self::Inet, OperandType::StringLiteral(_) | OperandType::Untyped) => true,
            (Self::Cidr, OperandType::Registered(ty)) => {
                ty.array_dimensions == 0 && ty.name.eq_ignore_ascii_case("cidr")
            }
            (Self::Integer, OperandType::Registered(ty)) => {
                ty.array_dimensions == 0
                    && matches!(
                        ty.name.to_ascii_lowercase().as_str(),
                        "smallint" | "int2" | "integer" | "int4"
                    )
            }
            (
                Self::Integer,
                OperandType::Engine {
                    ty: EngineType::Integer,
                    array_dimensions: 0,
                }
                | OperandType::StringLiteral(_)
                | OperandType::Untyped,
            ) => true,
            _ => false,
        }
    }
}

/// FIXME(pg-catalog): This hand-codes the rows of pg_proc that take an inet or a cidr: the name, the argument types and the function that runs the row. The rows of pg_proc, with the implicit casts of pg_cast, replace this.
/// The functions of PostgreSQL that take an inet or a cidr: the name, the
/// types of the arguments and the function of the engine that runs the call.
/// A cidr takes the functions of inet through its implicit cast, but
/// `abbrev` and `set_masklen` have a row of their own for it, which is
/// listed first.
const NETWORK_FUNCTIONS: &[(&str, &[NetworkArg], &str)] = &[
    ("abbrev", &[NetworkArg::Cidr], "cidr_abbrev"),
    ("abbrev", &[NetworkArg::Inet], "inet_abbrev"),
    ("broadcast", &[NetworkArg::Inet], "network_broadcast"),
    ("cidr", &[NetworkArg::Inet], "inet_to_cidr"),
    ("family", &[NetworkArg::Inet], "network_family"),
    ("host", &[NetworkArg::Inet], "network_host"),
    ("hostmask", &[NetworkArg::Inet], "network_hostmask"),
    (
        "inet_merge",
        &[NetworkArg::Inet, NetworkArg::Inet],
        "inet_merge",
    ),
    (
        "inet_same_family",
        &[NetworkArg::Inet, NetworkArg::Inet],
        "inet_same_family",
    ),
    ("masklen", &[NetworkArg::Inet], "network_masklen"),
    ("netmask", &[NetworkArg::Inet], "network_netmask"),
    ("network", &[NetworkArg::Inet], "network_network"),
    (
        "set_masklen",
        &[NetworkArg::Cidr, NetworkArg::Integer],
        "cidr_set_masklen",
    ),
    (
        "set_masklen",
        &[NetworkArg::Inet, NetworkArg::Integer],
        "inet_set_masklen",
    ),
    ("text", &[NetworkArg::Inet], "network_show"),
];

/// Whether PostgreSQL has a function of inet with this name.
pub(crate) fn is_network_function_name(name: &str) -> bool {
    let name = name.to_ascii_lowercase();
    NETWORK_FUNCTIONS
        .iter()
        .any(|(function, _, _)| *function == name)
}

/// FIXME(pg-catalog): The functions that take any type and that the engine runs right on the stored form of an inet or a cidr: they compare it, count it or pass it on. PostgreSQL has a row of pg_proc for each, with `anyelement`, `anyarray` or `"any"` as its argument type. The rows decide this once pg_proc has them.
const NETWORK_POLYMORPHIC_FUNCTIONS: &[&str] = &[
    "array",
    "array_agg",
    "array_length",
    "array_lower",
    "array_upper",
    "cardinality",
    "any_value",
    "coalesce",
    "count",
    "first_value",
    "greatest",
    "ifnull",
    "lag",
    "last_value",
    "lead",
    "least",
    "max",
    "min",
    "nth_value",
    "nullif",
    "record",
];

/// The choice of the call of `name` when an argument is an inet or a cidr. The
/// functions of inet run as the engine's function of the row. The functions
/// that take any type, and write an inet with its output function, are not
/// listed, so they fail with 42883 where PostgreSQL runs them: the engine
/// would write the stored bytes. A function that PostgreSQL has for text,
/// such as `lower`, fails as it does there, since an inet casts to text only
/// by assignment.
fn network_function_choice(name: &str, args: &[OperandType]) -> Result<FunctionChoice> {
    if NETWORK_POLYMORPHIC_FUNCTIONS.contains(&name) {
        return Ok(FunctionChoice::LeftToTheEngine);
    }
    let found = NETWORK_FUNCTIONS.iter().find(|(function, types, _)| {
        *function == name
            && types.len() == args.len()
            && types.iter().zip(args).all(|(ty, arg)| ty.accepts(arg))
    });
    match found {
        Some((_, types, function)) => {
            // An argument of unknown type is read as the type of its place.
            let cast_args = types
                .iter()
                .zip(args)
                .map(|(ty, arg)| {
                    matches!(arg, OperandType::StringLiteral(_) | OperandType::Untyped).then(|| {
                        type_named(match ty {
                            NetworkArg::Inet | NetworkArg::Cidr => "inet",
                            NetworkArg::Integer => "integer",
                        })
                    })
                })
                .collect();
            Ok(FunctionChoice::Chosen(ChosenFunction {
                function: Some((*function).to_string()),
                cast_args,
                cast_result: None,
            }))
        }
        None => {
            let names: Vec<String> = args.iter().map(operand_type_name).collect();
            let names: Vec<&str> = names.iter().map(String::as_str).collect();
            Err(undefined_function(name, &names))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn registered(name: &str) -> OperandType {
        OperandType::Registered(type_named(name))
    }

    fn chosen(name: &str, args: &[OperandType]) -> Option<String> {
        match choose_function(name, false, &|| args.to_vec()).unwrap() {
            FunctionChoice::Chosen(chosen) => chosen.function,
            FunctionChoice::LeftToTheEngine => None,
        }
    }

    #[test]
    fn a_cidr_has_a_function_of_its_own_where_postgresql_has_one() {
        assert_eq!(
            chosen("abbrev", &[registered("cidr")]).as_deref(),
            Some("cidr_abbrev")
        );
        assert_eq!(
            chosen("abbrev", &[registered("inet")]).as_deref(),
            Some("inet_abbrev")
        );
        assert_eq!(
            chosen("host", &[registered("cidr")]).as_deref(),
            Some("network_host")
        );
        let integer = OperandType::Engine {
            ty: EngineType::Integer,
            array_dimensions: 0,
        };
        assert_eq!(
            chosen("set_masklen", &[registered("cidr"), integer]).as_deref(),
            Some("cidr_set_masklen")
        );
    }

    #[test]
    fn a_function_that_has_no_row_for_an_inet_fails_with_42883() {
        let literal = OperandType::StringLiteral("x".to_string());
        for (name, args) in [
            ("lower", vec![registered("inet")]),
            ("concat", vec![registered("inet"), literal.clone()]),
            ("host", vec![registered("inet"), literal]),
        ] {
            let error = choose_function(name, false, &|| args.clone()).expect_err("a refusal");
            assert!(error.to_string().contains("does not exist"), "{name}");
        }
    }

    #[test]
    fn the_functions_that_take_any_type_are_left_to_the_engine() {
        for name in ["count", "min", "max", "coalesce", "nullif", "array_agg"] {
            assert_eq!(chosen(name, &[registered("inet")]), None, "{name}");
        }
    }
}
