//! Applies the casts of casts.rs to the expressions of a statement.
//!
//! FIXME(pg-catalog): This file is temporary. An expression does not carry its type, so this file reads the type of a cast operand from the type core gives it, which for a type that is not registered is only a name (`cast_rule`, `named_cast_type`), and it has no way to convert a value where the cast is but to rewrite the expression into a call of the function `pg_cast` (`conversion_call`). Once text is a registered type and the expression tree is typed, the engine asks the target type for the cast with the source type in hand, calls `resolve` and `convert` of casts.rs itself, and this file goes away.

mod arrays;

pub(crate) use arrays::convert_array;

use crate::casts::{
    convert, modifier_coercion_function, resolve, CastType, CastType::*, Resolution,
};
use crate::error::{sqlstate_error, sqlstate_error_with_hint};
use crate::functions::format_type;
use crate::text::output_function_call;
use std::sync::Arc;
use turso_core::ast;
use turso_core::dialect::{CastContext, CastDecision, CastSource, TypeIdentity, TypeRef};
use turso_core::{Connection, DialectError, LimboError, Register, Result, Value};
use turso_pg_parser::sqlstate::{
    SQLSTATE_CANNOT_COERCE, SQLSTATE_DATATYPE_MISMATCH, SQLSTATE_FEATURE_NOT_SUPPORTED,
};

/// Decides a CAST of `operand` to `target` as PostgreSQL does when `CASTS`
/// covers both types, and fails when PostgreSQL has no such cast.
pub(crate) fn apply_cast(
    operand: &ast::Expr,
    source: &dyn Fn() -> CastSource,
    target: &TypeRef,
    context: CastContext,
) -> Result<CastDecision> {
    check_enum_cast(source, target, context)?;
    if let Some(decision) = arrays::plan(operand, source, target, context)? {
        return Ok(decision);
    }
    let Some(cast) = table_cast(source, target, context)? else {
        return Ok(match numeric_to_domain_base(source, target) {
            Some(base) => CastDecision::Applied(conversion_call(operand, Numeric, base)),
            None => CastDecision::EngineRules,
        });
    };
    let resolution = resolve(cast.source, cast.target, cast.context)?;
    // FIXME(registered-types): The type of an integer that has no registered type is a guess, int4, and the bytes of a cast to bytea are the width of the source type. The guess is exact for a literal that fits in 32 bits, and is refused for any other. PostgreSQL types a literal by its value and a function by the prorettype of its pg_proc row, so `4294967296::bytea` is 8 bytes there. A typed expression tree replaces this.
    if cast.target == Bytea
        && cast.source.is_integer()
        && cast.source_is_a_guess
        && !is_int4_literal(operand)
    {
        return Err(sqlstate_error_with_hint(
            SQLSTATE_FEATURE_NOT_SUPPORTED,
            "cannot cast an integer of unknown type to bytea",
            "Cast the integer to smallint, integer or bigint first.",
        ));
    }
    let operand = match resolution {
        Resolution::Convert if needs_conversion(cast.source, cast.target) => {
            conversion_call(operand, cast.source, cast.target)
        }
        _ => operand.clone(),
    };
    Ok(CastDecision::Applied(coerce_to_modifier(
        operand,
        cast.target,
        target,
        context,
    )?))
}

/// `operand` cast to the type modifier of `target`, as the function that the
/// `pg_cast` row of the type from itself names does: `varchar(operand, typmod,
/// is_explicit)`, where the type modifier is the one that the modifiers of
/// `target` make. An explicit cast cuts a longer text, and any other cast
/// refuses it. `operand` as it is when the type has no such function or the
/// target has no modifier.
///
/// FIXME(pg-catalog): PostgreSQL applies the function wherever a value is coerced to a type with a type modifier, and the type of an expression carries the modifier, so that a value of `varchar(3)` is not coerced to `varchar(3)` again. Core types an expression without it, so the function is applied for every target that has a modifier, which gives the same value. The type modifier in the type of an expression replaces this.
fn coerce_to_modifier(
    operand: ast::Expr,
    ty: CastType,
    target: &TypeRef,
    context: CastContext,
) -> Result<ast::Expr> {
    if target.array_dimensions > 0 {
        return Ok(operand);
    }
    let Some((function, typmod)) = modifier_typmod(ty, target)? else {
        return Ok(operand);
    };
    let number = |value: i64| ast::Expr::Literal(ast::Literal::Numeric(value.to_string()));
    let mut args = vec![operand, number(typmod)];
    if function.arg_types.len() == 3 {
        args.push(number(i64::from(context == CastContext::Explicit)));
    }
    Ok(ast::Expr::FunctionCall {
        name: ast::Name::exact(function.name.to_string()),
        distinctness: None,
        args: args.into_iter().map(Box::new).collect(),
        order_by: vec![],
        within_group: vec![],
        filter_over: ast::FunctionTail {
            filter_clause: None,
            over_clause: None,
        },
        schema_expr: Default::default(),
    })
}

/// The function that coerces to the type `ty`, and the type modifier that
/// `target` writes for it, when `ty` has such a function.
fn modifier_typmod(
    ty: CastType,
    target: &TypeRef,
) -> Result<Option<(&'static crate::procs::Proc, i64)>> {
    let Some(function) = modifier_coercion_function(ty) else {
        return Ok(None);
    };
    let Some(modifiers) = target
        .modifiers
        .iter()
        .map(crate::catalog::type_parameter_value)
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(None);
    };
    Ok(crate::pg_type::type_modifier(ty.oid(), &modifiers)?.map(|typmod| (function, typmod)))
}

/// Fails for a cast of a typed value from or to an enum type, unless it is a cast to the same enum
/// or through the text of the value: to a string type in an explicit or an assignment cast, and
/// from a string type in an explicit cast. An implicit cast, and a cast of a value with no type of
/// its own, is left to the engine.
fn check_enum_cast(
    source: &dyn Fn() -> CastSource,
    target: &TypeRef,
    context: CastContext,
) -> Result<()> {
    if context == CastContext::Implicit {
        return Ok(());
    }
    let CastSource::Typed(source, _) = source() else {
        return Ok(());
    };
    let (source_enum, target_enum) = (source.enum_type(), target.enum_type());
    if source_enum.is_none() && target_enum.is_none() {
        return Ok(());
    }
    let same_enum = matches!((source_enum, target_enum),
        (Some(source), Some(target)) if source.stored_name().eq_ignore_ascii_case(target.stored_name()));
    let is_string = |ty: &TypeRef, place| -> Result<bool> {
        Ok(ty.array_dimensions == 0
            && matches!(cast_rule(ty, place)?, CastRule::Table(ty) if ty.is_string()))
    };
    let allowed = same_enum
        || match (source_enum, target_enum) {
            (Some(_), None) => is_string(target, NamePlace::CastTarget)?,
            (None, Some(_)) => {
                context == CastContext::Explicit && is_string(&source, NamePlace::Value)?
            }
            _ => false,
        };
    if allowed {
        return Ok(());
    }
    Err(cannot_cast(
        type_in_message(&source),
        type_in_message(target),
        context,
    ))
}

/// The error of a cast that PostgreSQL has no cast for, written with the
/// names of the two types.
fn cannot_cast(source: String, target: String, context: CastContext) -> LimboError {
    match context {
        CastContext::Assignment => sqlstate_error(
            SQLSTATE_DATATYPE_MISMATCH,
            format!("a value of type {source} cannot be assigned to type {target}"),
            None,
        ),
        _ => sqlstate_error(
            SQLSTATE_CANNOT_COERCE,
            format!("cannot cast type {source} to {target}"),
            None,
        ),
    }
}

/// The name of `ty` as PostgreSQL writes it in an error message.
///
/// FIXME(pg-search-path): PostgreSQL (format_type_be) writes the schema of a
/// type made by CREATE TYPE or CREATE DOMAIN when search_path does not find
/// the type, such as `es.col`. The callers have no connection, so they cannot
/// read search_path, and this function leaves the schema out.
/// `custom_type_name` of catalog.rs, which takes a connection, writes the
/// schema.
pub(crate) fn type_in_message(ty: &TypeRef) -> String {
    let element = match &ty.identity {
        TypeIdentity::Registered(type_def) if !type_def.is_builtin => {
            turso_pg_parser::quote_identifier(type_def.display_name())
        }
        _ => crate::catalog::element_type_oid(ty)
            .map_or_else(|| ty.name().to_string(), |oid| format_type(oid, None)),
    };
    // PostgreSQL writes one pair of brackets for an array type of any number
    // of dimensions.
    if ty.array_dimensions > 0 {
        format!("{element}[]")
    } else {
        element
    }
}

/// FIXME(pg-catalog): The engine casts a domain by its own rules, which read the text of a numeric as input of the base type. PostgreSQL casts a domain as the type it is based on. pg_type rows with typbasetype let the cast table decide a domain.
/// The number type under a domain that a numeric is cast to, so that the value
/// is converted as a cast to that type does before the domain takes it.
fn numeric_to_domain_base(source: &dyn Fn() -> CastSource, target: &TypeRef) -> Option<CastType> {
    let TypeIdentity::Registered(type_def) = &target.identity else {
        return None;
    };
    if !type_def.is_domain || target.array_dimensions > 0 {
        return None;
    }
    let CastSource::Typed(source, _) = source() else {
        return None;
    };
    let source = match cast_rule(&source, NamePlace::Value) {
        Ok(CastRule::Table(source)) => source,
        _ => return None,
    };
    let base = type_def.base().to_ascii_lowercase();
    let base = registered_cast_type(&base).or_else(|| named_cast_type(&base, NamePlace::Column))?;
    (source == Numeric && (base.is_integer() || matches!(base, Float4 | Float8))).then_some(base)
}

/// Whether `expr` is an integer written in the statement that PostgreSQL types
/// integer, which is one that fits in 32 bits.
fn is_int4_literal(expr: &ast::Expr) -> bool {
    match expr {
        ast::Expr::Parenthesized(inner) if inner.len() == 1 => is_int4_literal(&inner[0]),
        ast::Expr::Unary(ast::UnaryOperator::Negative, inner) => is_int4_literal(inner),
        ast::Expr::Literal(ast::Literal::Numeric(text)) => {
            text.parse::<i64>().is_ok_and(|n| i32::try_from(n).is_ok())
        }
        _ => false,
    }
}

/// Fails as PostgreSQL does when the DEFAULT of the column `column_name` has a
/// type with no assignment cast to `column_type`.
pub(crate) fn check_column_default(
    column_name: &str,
    source: &dyn Fn() -> CastSource,
    column_type: &TypeRef,
) -> Result<()> {
    arrays::check_default(column_name, source, column_type)?;
    let Some(cast) = table_cast(source, column_type, CastContext::Assignment)? else {
        return Ok(());
    };
    if resolve(cast.source, cast.target, cast.context).is_ok() {
        return Ok(());
    }
    let type_oid = |name: &str| {
        crate::catalog::pg_type_oid(name).expect("a type with casts has a pg_type oid")
    };
    Err(default_type_mismatch(
        column_name,
        &format_type(type_oid(column_type.name()), None),
        &format_type(type_oid(cast.source.name()), None),
    ))
}

/// The error for a DEFAULT whose type cannot be assigned to the column.
fn default_type_mismatch(column_name: &str, column_type: &str, default_type: &str) -> LimboError {
    LimboError::Dialect(Box::new(DialectError {
        code: SQLSTATE_DATATYPE_MISMATCH,
        message: format!(
            "column \"{column_name}\" is of type {column_type} but default expression is of type {default_type}"
        ),
        detail: None,
        hint: Some("You will need to rewrite or cast the expression.".to_string()),
    }))
}

/// Fails as PostgreSQL does when `condition` has a type with no assignment cast
/// to `boolean`, the type of conditions. `condition` is the condition of
/// `construct`, such as CHECK, or an argument of `construct`, such as NOT.
/// `domain` gives the name of the domain that is the type of `condition`, if it
/// is one.
///
/// FIXME(pg-catalog): The typer applies the same rule (coerce_to_boolean in
/// parse_coerce.c) with the pg_cast rows, in `Typer::boolean`, and it runs
/// first: a CHECK is typed when it is bound. So this function decides only
/// the arguments that the typer can't type, such as domains, enums, arrays,
/// NULL and string constants. When the typer types these, `Typer::boolean`
/// replaces this function and the CASTS table it reads.
pub(crate) fn check_condition_type(
    construct: &str,
    condition: &ast::Expr,
    source: &dyn Fn() -> CastSource,
    domain: &dyn Fn() -> Option<String>,
    boolean: &TypeRef,
) -> Result<()> {
    // A NULL or a string constant has no type of its own, so PostgreSQL reads
    // it as a boolean.
    match condition {
        ast::Expr::Literal(ast::Literal::Null) => return Ok(()),
        ast::Expr::Literal(ast::Literal::String(quoted)) => {
            return check_condition_constant(construct, quoted);
        }
        _ => {}
    }
    // Each call of `source` finds the type of the condition again.
    let source = source();
    // FIXME(pg-catalog): PostgreSQL gives the type text to a combination of values that have no type, such as a CASE of string constants or `coalesce(NULL, NULL)`. Core gives such a CASE the type text only as the operand of an operator (`dialect_operand_type`). As the source of a cast, such a combination has no type. So this code hand-codes the PostgreSQL rule. An expression tree that carries PostgreSQL types replaces this code.
    let source_type = if matches!(source, CastSource::Untyped) {
        Text.formatted_name()
    } else {
        match table_cast(&|| source.clone(), boolean, CastContext::Assignment)? {
            Some(cast) if resolve(cast.source, cast.target, cast.context).is_ok() => {
                return Ok(());
            }
            Some(cast) => cast.source.formatted_name(),
            None => match type_without_boolean_cast(&source) {
                Some(name) => name,
                None => return Ok(()),
            },
        }
    };
    // PostgreSQL names the domain, not the type under it.
    let source_type = domain().unwrap_or(source_type);
    Err(sqlstate_error(
        SQLSTATE_DATATYPE_MISMATCH,
        format!("argument of {construct} must be type boolean, not type {source_type}"),
        None,
    ))
}

/// The name of the type that `source` gives, if that type is an array or a type
/// that CREATE TYPE made. The engine decides the casts of these types, and
/// PostgreSQL has no cast of them to boolean. Returns None for other types.
fn type_without_boolean_cast(source: &CastSource) -> Option<String> {
    let CastSource::Typed(ty, _) = source else {
        return None;
    };
    // FIXME(pg-catalog): pg_cast has no cast to boolean from an array or an enum. Its casts to boolean are only from integer and jsonb, and both casts are explicit. The engine casts arrays and enums by its own rules, so this code hand-codes that pg_cast has no such row. Array and enum types in pg_type, with their pg_cast rows, let `table_cast` decide these casts.
    let name = match &ty.identity {
        TypeIdentity::Registered(type_def) if !type_def.is_builtin => {
            type_def.display_name().to_string()
        }
        _ if ty.array_dimensions > 0 => crate::catalog::pg_type_oid(ty.name())
            .map_or_else(|| ty.name().to_string(), |oid| format_type(oid, None)),
        _ => return None,
    };
    // PostgreSQL writes one pair of brackets after the name of an array type,
    // also for an array with two or more dimensions.
    Some(if ty.array_dimensions > 0 {
        format!("{name}[]")
    } else {
        name
    })
}

/// Fails for the string constant `quoted` that is the condition of `construct`,
/// or an argument of `construct`. PostgreSQL reads the constant with the input
/// function of boolean. So text that is not a boolean fails as that input
/// function fails.
fn check_condition_constant(construct: &str, quoted: &str) -> Result<()> {
    let text = crate::deparse::unquote(quoted).expect("a string literal is quoted");
    let read = crate::pg_type::type_input(Bool.oid()).expect("boolean has an INPUT");
    read(None, &text)?;
    // FIXME(pg-catalog): PostgreSQL gives the type boolean to a string constant that is a condition, or an argument of NOT, AND or OR, so `CHECK ('t')` is true. The engine reads the constant as text, and for the engine the text 't' is false. An expression tree that carries PostgreSQL types gives the constant its type and removes this error.
    Err(sqlstate_error_with_hint(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        format!("a string constant as an argument of {construct} is not supported"),
        "Use true or false instead.",
    ))
}

/// A cast between two types of `CASTS`, in the context it is resolved in.
struct TableCast {
    source: CastType,
    target: CastType,
    context: CastContext,
    /// Whether `source` is the type that the engine gives an integer that has
    /// no registered type, which is not the type PostgreSQL gives it.
    source_is_a_guess: bool,
}

/// The cast from the type `source` gives to `target`, written in `context`,
/// or None when the engine decides the cast of one of the two types.
fn table_cast(
    source: &dyn Fn() -> CastSource,
    target: &TypeRef,
    context: CastContext,
) -> Result<Option<TableCast>> {
    let target_place = match context {
        CastContext::Assignment => NamePlace::Column,
        _ => NamePlace::CastTarget,
    };
    let target = match cast_rule(target, target_place)? {
        CastRule::Table(target) => target,
        // FIXME(pg-catalog): The translator lowers a CAST to numeric without a
        // modifier to a CAST to REAL, which the engine decides. A cast from
        // jsonb has its own rules (`from_jsonb`), and a date or a timestamp
        // has no cast to numeric, so those are the casts of `CASTS` to
        // numeric. A numeric type that needs no modifier removes this case.
        CastRule::Engine
            if target_place == NamePlace::CastTarget
                && is_lowered_numeric(target)
                && (is_jsonb(source()) || is_time_type(source())) =>
        {
            Numeric
        }
        CastRule::Engine if is_numeric(source()) && is_engine_named(target, target_place) => {
            return Err(sqlstate_error(
                SQLSTATE_FEATURE_NOT_SUPPORTED,
                "a cast from numeric to this type is not supported".to_string(),
                None,
            ))
        }
        CastRule::Engine => return Ok(None),
    };
    let mut source_is_a_guess = false;
    let (source, context) = match source() {
        // A string literal or a parameter takes the input of the target type.
        CastSource::Untyped => (Text, CastContext::Explicit),
        CastSource::Typed(source, _) => match cast_rule(&source, NamePlace::Value)? {
            CastRule::Table(cast_type) => {
                source_is_a_guess = matches!(
                    &source.identity,
                    TypeIdentity::Name(name) if name.eq_ignore_ascii_case("integer")
                );
                (cast_type, context)
            }
            CastRule::Engine => {
                if matches!(target, Int2Vector | OidVector) && source.array_dimensions > 0 {
                    return Err(array_to_vector_error(&source, target));
                }
                return Ok(None);
            }
        },
        // FIXME(pg-catalog): Core cannot name the type of every expression, such as the result of most functions, so such a value is cast by the rules of the engine. `bool_cast` of pg_type/boolean.rs still decides its cast to boolean. A typed expression tree, where every expression has a registered type, removes this case.
        CastSource::Unnamed => return Ok(None),
    };
    Ok(Some(TableCast {
        source,
        target,
        context,
        source_is_a_guess,
    }))
}

/// PostgreSQL has no cast from an array to int2vector or oidvector.
fn array_to_vector_error(source: &TypeRef, target: CastType) -> LimboError {
    let element = crate::catalog::pg_type_oid(source.name())
        .map_or_else(|| source.name().to_string(), |oid| format_type(oid, None));
    sqlstate_error(
        SQLSTATE_CANNOT_COERCE,
        format!("cannot cast type {element}[] to {}", target.name()),
        None,
    )
}

/// Whether `target` is the REAL that a CAST to numeric without a modifier is
/// lowered to.
fn is_lowered_numeric(target: &TypeRef) -> bool {
    target.array_dimensions == 0
        && matches!(&target.identity, TypeIdentity::Name(name) if name.eq_ignore_ascii_case("real"))
}

/// Whether `target` is a SQLite type name, or a built-in type whose casts the
/// engine decides, and not a domain or an enum.
fn is_engine_named(target: &TypeRef, place: NamePlace) -> bool {
    target.array_dimensions == 0
        && matches!(&target.identity, TypeIdentity::Name(name)
        if {
            let name = name.to_ascii_lowercase();
            is_lowered_type_name(&name, place) || ENGINE_RULE_TYPES.contains(&name.as_str())
        })
}

fn is_numeric(source: CastSource) -> bool {
    match source {
        CastSource::Typed(source, _) => {
            source.array_dimensions == 0
                && matches!(&source.identity, TypeIdentity::Registered(type_def) if type_def.stored_name() == "numeric")
        }
        _ => false,
    }
}

fn is_time_type(source: CastSource) -> bool {
    match source {
        CastSource::Typed(source, _) => {
            source.array_dimensions == 0
                && matches!(&source.identity, TypeIdentity::Registered(type_def)
                    if matches!(type_def.stored_name(), "date" | "timestamp" | "timestamptz" | "interval"))
        }
        _ => false,
    }
}

fn is_jsonb(source: CastSource) -> bool {
    match source {
        CastSource::Typed(source, _) => {
            source.array_dimensions == 0
                && matches!(&source.identity, TypeIdentity::Registered(type_def) if type_def.stored_name() == "jsonb")
        }
        _ => false,
    }
}

fn conversion_call(operand: &ast::Expr, source: CastType, target: CastType) -> ast::Expr {
    conversion_call_by_name(operand, source.name(), target.name())
}

fn conversion_call_by_name(operand: &ast::Expr, source: &str, target: &str) -> ast::Expr {
    let name = |name: &str| ast::Expr::Literal(ast::Literal::String(format!("'{name}'")));
    let args = [operand.clone(), name(source), name(target)]
        .into_iter()
        .map(Box::new)
        .collect();
    ast::Expr::FunctionCall {
        name: ast::Name::exact("pg_cast".to_string()),
        distinctness: None,
        args,
        order_by: vec![],
        within_group: vec![],
        filter_over: ast::FunctionTail {
            filter_clause: None,
            over_clause: None,
        },
        schema_expr: Default::default(),
    }
}

/// `pg_cast(value, source, target)`: the value converted from the type named
/// `source` to the type named `target`.
pub(crate) fn exec_pg_cast(connection: &Arc<Connection>, args: &[Register]) -> Result<Value> {
    let value = args[0].get_value();
    if let Some(target) = array_cast_arg(&args[2]) {
        let Some(source) = array_cast_arg(&args[1]) else {
            return Err(LimboError::InternalError(
                "pg_cast needs the names of two array types".to_string(),
            ));
        };
        let modifier = match args {
            [_, _, _] => None,
            [_, _, _, typmod, is_explicit] => {
                let (Some(typmod), Some(is_explicit)) = (
                    typmod.get_value().as_int(),
                    is_explicit.get_value().as_int(),
                ) else {
                    return Err(LimboError::InternalError(
                        "pg_cast needs a type modifier and a flag that are integers".to_string(),
                    ));
                };
                Some((typmod, is_explicit != 0))
            }
            _ => unreachable!("pg_cast takes three or five arguments"),
        };
        return arrays::convert_array(connection, value, source, target, modifier);
    }
    if args.len() != 3 {
        return Err(LimboError::InternalError(
            "pg_cast takes three arguments for a cast of anything but an array to an array"
                .to_string(),
        ));
    }
    if let (Some(array), Some(target)) = (array_type_arg(&args[1]), type_arg(&args[2])) {
        assert!(target.is_string(), "an array is only cast to a string type");
        return Ok(
            output_function_call(connection, value, &array)?.map_or(Value::Null, Value::build_text)
        );
    }
    let (Some(source), Some(target)) = (type_arg(&args[1]), type_arg(&args[2])) else {
        return Err(LimboError::InternalError(
            "pg_cast needs the names of two types".to_string(),
        ));
    };
    if matches!(value, Value::Null) {
        return Ok(Value::Null);
    }
    convert(connection, value, source, target)
}

fn array_cast_arg(arg: &Register) -> Option<CastType> {
    match arg.get_value() {
        Value::Text(name) => arrays::array_type_of_name(name.as_str()),
        _ => None,
    }
}

fn array_type_arg(arg: &Register) -> Option<String> {
    match arg.get_value() {
        Value::Text(name) => {
            arrays::split_array_name(name.as_str()).map(|_| name.as_str().to_string())
        }
        _ => None,
    }
}

fn type_arg(arg: &Register) -> Option<CastType> {
    match arg.get_value() {
        Value::Text(name) => CastType::from_name(name.as_str()),
        _ => None,
    }
}

/// Whether the engine's own store of the value as the target type gives the
/// right value, which makes the conversion function unnecessary: the type
/// checks and encodes a value that is text.
fn needs_conversion(source: CastType, target: CastType) -> bool {
    !matches!(
        (source, target),
        (Timestamp | TimestampTz, Timestamp | TimestampTz)
    )
}

/// Who decides a cast from or to a type.
enum CastRule {
    /// `CASTS` decides, and a pair of types it does not list has no cast.
    Table(CastType),
    /// The rules of the engine decide, as before there was a cast table.
    Engine,
}

/// Who decides a cast from or to `ty`. Every type is in one of four groups:
/// a type of `CASTS`, a type of `ENGINE_RULE_TYPES`, a type that is not
/// built in, or a built-in type that tursopg cannot cast, which fails with
/// 0A000. `place` says where the name of a type that is not registered is
/// written.
fn cast_rule(ty: &TypeRef, place: NamePlace) -> Result<CastRule> {
    // FIXME(pg-catalog): pg_cast has no row for an array: PostgreSQL casts an array through the cast of its elements, or through `array_out` and `array_in` for a string type, which `arrays::plan` does for the types of `CASTS`. An array of an enum, a domain or another type the engine decides is cast by the engine, and so is a string read as an array. Array types registered in pg_type, with typelem, let this find the element cast.
    if ty.array_dimensions > 0 {
        return Ok(CastRule::Engine);
    }
    let (cast_type, name) = match &ty.identity {
        // FIXME(pg-catalog): The engine casts a type made by CREATE TYPE or CREATE DOMAIN by its own rules, where PostgreSQL casts a domain as its base type, and an enum, in an assignment or implicit context, only to or from the same enum and the string types. pg_type rows for these types, with typtype and typbasetype, let this lookup decide them.
        TypeIdentity::Registered(type_def) if !type_def.is_builtin => return Ok(CastRule::Engine),
        TypeIdentity::Registered(type_def) => (
            registered_cast_type(type_def.stored_name()),
            type_def.stored_name().to_ascii_lowercase(),
        ),
        TypeIdentity::Name(name) => {
            let name = name.to_ascii_lowercase();
            if is_lowered_type_name(&name, place) {
                return Ok(CastRule::Engine);
            }
            (named_cast_type(&name, place), name)
        }
    };
    if let Some(cast_type) = cast_type {
        return Ok(CastRule::Table(cast_type));
    }
    if ENGINE_RULE_TYPES.contains(&name.as_str()) {
        return Ok(CastRule::Engine);
    }
    Err(sqlstate_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        format!("casts of type {name} are not supported"),
        None,
    ))
}

/// The type of `CASTS` that is the built-in registered type `name`. A
/// registered type has one name here, whatever alias the statement wrote and
/// wherever it wrote it.
fn registered_cast_type(name: &str) -> Option<CastType> {
    Some(match name {
        "smallint" => Int2,
        "int4" => Int4,
        "bigint" => Int8,
        "boolean" => Bool,
        "oid" => Oid,
        "regclass" => RegClass,
        "uuid" => Uuid,
        "name" => Name,
        "text" => Text,
        "regtype" => RegType,
        "int2vector" => Int2Vector,
        "oidvector" => OidVector,
        "bytea" => Bytea,
        "date" => Date,
        "time" => Time,
        "timestamp" => Timestamp,
        "timestamptz" => TimestampTz,
        "interval" => Interval,
        "json" => Json,
        "jsonb" => Jsonb,
        "float4" => Float4,
        "float8" => Float8,
        "macaddr" => MacAddr,
        "macaddr8" => MacAddr8,
        "inet" => Inet,
        "cidr" => Cidr,
        "numeric" => Numeric,
        "varchar" => Varchar,
        "bpchar" => BpChar,
        "char" => Char,
        _ => return None,
    })
}

/// Where the name of a type that is not registered is written. The translator
/// and core lower several PostgreSQL types to one SQLite type name, and which
/// types a name stands for depends on the place.
#[derive(Clone, Copy, PartialEq, Eq)]
enum NamePlace {
    /// The type of a column, as the schema keeps it.
    Column,
    /// The type a CAST names.
    CastTarget,
    /// The type core gives an expression.
    Value,
}

/// FIXME(pg-catalog): This guesses a PostgreSQL type from the name of a type that is not registered. Core gives an expression the SQLite name of its type, so the same name is a different type in a different place. Once text is a registered type, as the integer types and floats are, they are read by `registered_cast_type`, and this function and `NamePlace` go away.
/// The type of `CASTS` that the lowercase name `name` of a type that is not
/// registered stands for.
fn named_cast_type(name: &str, place: NamePlace) -> Option<CastType> {
    use NamePlace::{CastTarget, Column, Value};
    Some(match (name, place) {
        // FIXME(pg-catalog): An integer written in the statement and the result of a function have no registered type, and core types them INTEGER. They are read as int4, also when PostgreSQL types them bigint, so `count(*)::boolean` is accepted where PostgreSQL has no cast from bigint. The target type still checks its range. Result types from pg_proc, and a literal typed by its size, give the expression its real type.
        ("integer", Value) => Int4,
        ("bytea", _) => Bytea,
        // FIXME(pg-catalog): A money column is REAL in the schema, and core names the result of a function that PostgreSQL types float8 or numeric REAL. Both are read as float8. Result types from pg_proc, and a registered money type, give them their real type.
        ("real", Column | Value) => Float8,
        // A decimal literal, which core types NUMERIC.
        ("numeric", Value) => Numeric,
        // FIXME(pg-catalog): The translator lowers a CAST to xml, bit, varbit, tsvector and tsquery to a CAST to TEXT, so all of them are cast as text here. Registered types that keep their name in the CAST replace this.
        ("text", _) => Text,
        (_, Column | CastTarget | Value) => return None,
    })
}

/// FIXME(pg-catalog): These built-in types have no rows in `CASTS`, so the engine decides their casts by `Dialect::text_input_types_refuse_other_kinds` and `check_cast_from_text_input_type` of core, and by the CAST function of the type. A type moves from this list to `CASTS` when its pg_cast rows and their conversions are written: time first. bytea and the reg types other than regclass and regtype need a registered type first. The list is empty when every built-in type is in pg_type and pg_cast.
/// The built-in types whose casts the engine decides.
const ENGINE_RULE_TYPES: &[&str] = &[
    "time",
    "regproc",
    "regprocedure",
    "regoper",
    "regoperator",
    "regconfig",
    "regdictionary",
    "regnamespace",
    "regrole",
    "regcollation",
];

/// FIXME(pg-catalog): These are SQLite type names that the translator writes for PostgreSQL types `named_cast_type` cannot tell apart: an INTEGER column is a reg type or an array of oids, a CAST to INTEGER is a cast to one of those or to a serial type, a CAST to REAL is a cast to money, and BLOB is bytea. The engine casts them as it did before. Registered bytea and reg types, whose names reach the cast, replace this.
/// Whether the lowercase `name`, written at `place`, is a SQLite type name
/// that stands for a PostgreSQL type whose casts the engine decides.
fn is_lowered_type_name(name: &str, place: NamePlace) -> bool {
    match name {
        "integer" => place != NamePlace::Value,
        "real" => place == NamePlace::CastTarget,
        "blob" | "any" => true,
        _ => false,
    }
}
