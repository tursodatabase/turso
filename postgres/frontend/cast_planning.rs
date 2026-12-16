//! Emit the conversion between the dialect types selected during binding.
//! Schema expressions and casts synthesized by core can also arrive here
//! with declarations only. Only those need a check of the cast context.

mod arrays;

pub(crate) use arrays::{convert_array, is_array_constructor};

use crate::casts::{convert, modifier_coercion_function, resolve, CastType, CastType::*};
use crate::error::{sqlstate_error, sqlstate_error_with_hint};
use crate::functions::format_type;
use crate::text::output_function_call;
use std::sync::Arc;
use turso_core::ast;
use turso_core::dialect::{CastContext, CastDecision, CastSource, TypeIdentity, TypeRef};
use turso_core::{Connection, LimboError, Register, Result, Value};
use turso_pg_parser::sqlstate::{
    SQLSTATE_CANNOT_COERCE, SQLSTATE_DATATYPE_MISMATCH, SQLSTATE_FEATURE_NOT_SUPPORTED,
};

pub(crate) fn apply_cast(
    operand: &ast::Expr,
    source: &dyn Fn() -> CastSource,
    target: &TypeRef,
    context: CastContext,
) -> Result<CastDecision> {
    let source = &source();
    if !matches!(&target.identity, TypeIdentity::Registered(_))
        || crate::catalog::element_type_oid(target).is_none()
    {
        return Err(crate::error::not_supported(format!(
            "a cast to {} without a PostgreSQL type",
            target.name()
        )));
    }
    // A stored expression can have only the declared input function left.
    // No source type can be recovered from the value in a register.
    if matches!(source, CastSource::Unnamed) {
        return Ok(CastDecision::RegisteredInput(None));
    }
    if let CastSource::Unsupported(ty) = source {
        // FIXME(pg-catalog): Until the catalog returns native values,
        // ACLs already hold array_out text and some regproc fields hold
        // the display name instead of the procedure OID.
        let result = crate::catalog::element_type_oid(target);
        if target.array_dimensions == 0 {
            match (ty.id.0, result) {
                (1034, Some(25)) => return Ok(CastDecision::Applied(operand.clone())),
                (24, Some(26)) => {
                    return Ok(CastDecision::Applied(conversion_call_by_name(
                        operand, "regproc", "oid",
                    )))
                }
                _ => {}
            }
        }
    }
    let analyzed = matches!(source, CastSource::Typed(_, Some(_)));
    if let CastSource::Typed(source, None) = source {
        check_enum_cast(source, target, context)?;
    }
    if let Some(decision) = arrays::plan(operand, source, target, context)? {
        return Ok(decision);
    }
    let Some(cast) = table_cast(source, target, context)? else {
        // An enum or an array can use the registered I/O functions.
        let output = match source {
            CastSource::Typed(ty, _) if ty.array_dimensions == target.array_dimensions => {
                let TypeIdentity::Registered(def) = &ty.identity else {
                    return Err(crate::error::not_supported(format!(
                        "cast from {}",
                        ty.name()
                    )));
                };
                Some(Arc::clone(def))
            }
            _ => None,
        };
        return Ok(CastDecision::RegisteredInput(output));
    };
    if analyzed {
        crate::casts::require_conversion(cast.source, cast.target)?;
    } else {
        resolve(cast.source, cast.target, cast.context)?;
    }
    let operand = if needs_conversion(cast.source, cast.target) {
        conversion_call(operand, cast.source, cast.target)
    } else {
        operand.clone()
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
/// from a string type in an explicit cast. The binder checks implicit casts.
fn check_enum_cast(source: &TypeRef, target: &TypeRef, context: CastContext) -> Result<()> {
    if context == CastContext::Implicit {
        return Ok(());
    }
    let (source_enum, target_enum) = (source.enum_type(), target.enum_type());
    if source_enum.is_none() && target_enum.is_none() {
        return Ok(());
    }
    let same_enum = matches!((source_enum, target_enum),
        (Some(source), Some(target)) if source.stored_name().eq_ignore_ascii_case(target.stored_name()));
    let is_string = |ty: &TypeRef| -> Result<bool> {
        Ok(ty.array_dimensions == 0
            && matches!(cast_rule(ty)?, CastRule::Table(ty) if ty.is_string()))
    };
    let allowed = same_enum
        || match (source_enum, target_enum) {
            (Some(_), None) => is_string(target)?,
            (None, Some(_)) => context == CastContext::Explicit && is_string(source)?,
            _ => false,
        };
    if allowed {
        return Ok(());
    }
    Err(cannot_cast(
        type_in_message(source),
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

/// Fails as PostgreSQL does when `condition` has a type with no assignment cast
/// to `boolean`, the type of conditions. `condition` is the condition of
/// `construct`, such as CHECK, or an argument of `construct`, such as NOT.
/// `domain` gives the name of the domain that is the type of `condition`, if it
/// is one.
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
        match table_cast(&source, boolean, CastContext::Assignment)? {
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
/// that CREATE TYPE made. These types have their own I/O functions and
/// PostgreSQL has no cast of them to boolean. Returns None for other types.
fn type_without_boolean_cast(source: &CastSource) -> Option<String> {
    let CastSource::Typed(ty, _) = source else {
        return None;
    };
    // FIXME(pg-catalog): pg_cast has no cast to boolean from an array or an enum. Its casts to boolean are only from integer and jsonb, and both casts are explicit. The scalar cast table omits arrays and enums, so this code checks them separately. Array and enum types in pg_type, with their pg_cast rows, let `table_cast` decide these casts.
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
}

/// The cast from the type `source` gives to `target`, written in `context`,
/// or None when the engine decides the cast of one of the two types.
fn table_cast(
    source: &CastSource,
    target: &TypeRef,
    context: CastContext,
) -> Result<Option<TableCast>> {
    if let CastSource::Unsupported(ty) = source {
        return Err(crate::error::not_supported(format!(
            "cast from type OID {}",
            ty.id.0
        )));
    }
    let CastRule::Table(target) = cast_rule(target)? else {
        return Ok(None);
    };
    let (source, context) = match source {
        // A string literal or a parameter takes the input of the target type.
        CastSource::Untyped => (Text, CastContext::Explicit),
        CastSource::Typed(source, _) => match cast_rule(source)? {
            CastRule::Table(cast_type) => (cast_type, context),
            CastRule::RegisteredInput => {
                if matches!(target, Int2Vector | OidVector) && source.array_dimensions > 0 {
                    return Err(array_to_vector_error(source, target));
                }
                return Ok(None);
            }
        },
        // A condition check can have no cast operand.
        CastSource::Unnamed => return Ok(None),
        CastSource::Unsupported(_) => unreachable!("checked before the target"),
        CastSource::Converted | CastSource::Assignment(_) => {
            unreachable!("assignment has already selected the target")
        }
    };
    Ok(Some(TableCast {
        source,
        target,
        context,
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
    if args[1].get_value().to_text() == Some("regproc") && type_arg(&args[2]) == Some(Oid) {
        return catalog_procedure_oid(value);
    }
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

fn catalog_procedure_oid(value: &Value) -> Result<Value> {
    match value {
        Value::Null => Ok(Value::Null),
        Value::Numeric(_) => crate::pg_type::check_oid_range(value),
        Value::Text(name) if name.as_str() == "-" => Ok(Value::from_i64(0)),
        Value::Text(name) => {
            let mut rows = turso_pg_catalog::PG_PROC
                .iter()
                .filter(|p| p.proname == name.as_str());
            if let (Some(row), None) = (rows.next(), rows.next()) {
                return Ok(Value::from_i64(i64::from(row.oid)));
            }
            Err(crate::error::not_supported(format!("regproc value {name}")))
        }
        _ => Err(crate::error::not_supported("regproc value")),
    }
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
    source != target
        && !matches!(
            (source, target),
            (Timestamp | TimestampTz, Timestamp | TimestampTz)
        )
}

/// Who decides a cast from or to a type.
enum CastRule {
    /// `CASTS` decides, and a pair of types it does not list has no cast.
    Table(CastType),
    /// Arrays and user types have their own input and output functions.
    RegisteredInput,
}

/// Only the registered PostgreSQL declaration identifies a conversion.
/// The engine can still store a value whose type has no conversion here.
fn cast_rule(ty: &TypeRef) -> Result<CastRule> {
    if ty.array_dimensions > 0 {
        return Ok(CastRule::RegisteredInput);
    }
    let unsupported = || {
        sqlstate_error(
            SQLSTATE_FEATURE_NOT_SUPPORTED,
            format!("casts of type {} are not supported", ty.name()),
            None,
        )
    };
    let TypeIdentity::Registered(def) = &ty.identity else {
        return Err(unsupported());
    };
    if !def.is_builtin {
        return Ok(CastRule::RegisteredInput);
    }
    let name = def.stored_name();
    if let Some(cast_type) = registered_cast_type(name) {
        return Ok(CastRule::Table(cast_type));
    }
    Err(unsupported())
}

fn registered_cast_type(name: &str) -> Option<CastType> {
    let oid = crate::catalog::registered_type_oid(name)?;
    CastType::from_name(crate::catalog::pg_type_name(oid)?)
}
