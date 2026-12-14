//! Casts that have an array on either side.

use super::{
    cannot_cast, cast_rule, check_enum_cast, coerce_to_modifier, conversion_call_by_name,
    default_type_mismatch, modifier_typmod, needs_conversion, type_in_message, CastRule, NamePlace,
};
use crate::casts::{cast_proc_function, convert, resolve, CastType, Resolution};
use crate::error::not_supported;
use crate::pg_type::type_input;
use crate::proc_functions::ProcFunction;
use std::sync::Arc;
use turso_core::ast;
use turso_core::dialect::{CastContext, CastDecision, CastSource, TypeIdentity, TypeRef};
use turso_core::{read_text_array_of_texts, ArrayValue, Connection, LimboError, Result, Value};
use turso_pg_parser::sqlstate::SQLSTATE_DATATYPE_MISMATCH;

/// The decision about a cast with an array on either side, or None when the
/// cast has none or the engine decides it.
pub(super) fn plan(
    operand: &ast::Expr,
    source: &dyn Fn() -> CastSource,
    target: &TypeRef,
    context: CastContext,
) -> Result<Option<CastDecision>> {
    if context == CastContext::Implicit {
        return Ok(None);
    }
    let source = match source() {
        CastSource::Typed(mut source, _) => {
            let unknown_element = source.array_dimensions > 0
                && matches!(&source.identity, TypeIdentity::Name(name) if name == "ANY");
            if unknown_element
                && !is_array_constructor(operand)
                && target.array_dimensions == 0
                && context == CastContext::Explicit
            {
                return Err(not_supported(
                    "a cast of an array whose element type is not known".to_string(),
                ));
            }
            if unknown_element {
                source.identity = TypeIdentity::Name("TEXT".to_string());
            }
            source
        }
        CastSource::Untyped if target.array_dimensions > 0 && context == CastContext::Explicit => {
            return reads_text_as_array(operand, target, context);
        }
        _ => return Ok(None),
    };
    if is_vector(&source) {
        return Ok(None);
    }
    match (source.array_dimensions > 0, target.array_dimensions > 0) {
        (false, false) => Ok(None),
        (true, false) => from_array(operand, &source, target, context),
        (false, true) => to_array(operand, &source, target, context),
        (true, true) => between_arrays(operand, &source, target, context),
    }
}

/// Fails as PostgreSQL does when the DEFAULT of the column `column_name` is an
/// array, or the column is one, and there is no assignment cast between them.
pub(super) fn check_default(
    column_name: &str,
    source: &dyn Fn() -> CastSource,
    column_type: &TypeRef,
) -> Result<()> {
    let CastSource::Typed(default_type, _) = source() else {
        return Ok(());
    };
    let unused_operand = ast::Expr::Literal(ast::Literal::Null);
    let planned = plan(
        &unused_operand,
        &|| CastSource::Typed(default_type.clone(), None),
        column_type,
        CastContext::Assignment,
    );
    match planned {
        Err(LimboError::Dialect(error)) if error.code == SQLSTATE_DATATYPE_MISMATCH => {
            Err(default_type_mismatch(
                column_name,
                &type_in_message(column_type),
                &type_in_message(&default_type),
            ))
        }
        Err(error) => Err(error),
        Ok(_) => Ok(()),
    }
}

fn from_array(
    operand: &ast::Expr,
    source: &TypeRef,
    target: &TypeRef,
    context: CastContext,
) -> Result<Option<CastDecision>> {
    if is_vector(target) && is_array_constructor(operand) {
        return Err(not_supported(
            "a cast of an ARRAY constructor to a vector".to_string(),
        ));
    }
    match cast_rule(target, target_place(context))? {
        CastRule::Table(string) if string.is_string() => {
            let call = conversion_call_by_name(operand, &output_array_name(source), string.name());
            Ok(Some(CastDecision::Applied(coerce_to_modifier(
                call, string, target, context,
            )?)))
        }
        _ => Err(no_cast(source, target, context)),
    }
}

fn to_array(
    operand: &ast::Expr,
    source: &TypeRef,
    target: &TypeRef,
    context: CastContext,
) -> Result<Option<CastDecision>> {
    let reads_text = matches!(
        cast_rule(source, NamePlace::Value)?,
        CastRule::Table(string) if string.is_string()
    );
    if !reads_text || context != CastContext::Explicit {
        return Err(no_cast(source, target, context));
    }
    reads_text_as_array(operand, target, context)
}

/// A string cast to an array, which the engine reads as the input of the
/// array, and which takes the type modifier of the target for each element.
fn reads_text_as_array(
    operand: &ast::Expr,
    target: &TypeRef,
    context: CastContext,
) -> Result<Option<CastDecision>> {
    let target_element = element_of(target, true);
    let CastRule::Table(element) = cast_rule(&target_element, NamePlace::Column)? else {
        return Ok(None);
    };
    let name = array_name_of(element, target.array_dimensions);
    let call = match modifier_typmod(element, &target_element)? {
        Some((_, typmod)) => element_call(operand, &name, &name, typmod, context),
        None if !element.is_string() && type_input(element.oid()).is_some() => {
            conversion_call_by_name(operand, &name, &name)
        }
        None => return Ok(None),
    };
    Ok(Some(CastDecision::Applied(call)))
}

fn between_arrays(
    operand: &ast::Expr,
    source: &TypeRef,
    target: &TypeRef,
    context: CastContext,
) -> Result<Option<CastDecision>> {
    let source_element = element_of(source, false);
    let target_element = element_of(target, true);
    let enum_cast = check_enum_cast(
        &|| CastSource::Typed(source_element.clone(), None),
        &target_element,
        context,
    );
    if enum_cast.is_err() {
        return Err(no_cast(source, target, context));
    }
    if source_element.enum_type().is_some() || target_element.enum_type().is_some() {
        return Ok(None);
    }
    let (CastRule::Table(source_type), CastRule::Table(target_type)) = (
        cast_rule(&source_element, NamePlace::Value)?,
        cast_rule(&target_element, NamePlace::Column)?,
    ) else {
        return Ok(None);
    };
    let resolution =
        resolve(source_type, target_type, context).map_err(|_| no_cast(source, target, context))?;
    let converts =
        matches!(resolution, Resolution::Convert) && needs_conversion(source_type, target_type);
    let typmod = modifier_typmod(target_type, &target_element)?.map(|(_, typmod)| typmod);
    if !converts && typmod.is_none() {
        return Ok(None);
    }
    let from = if converts { source_type } else { target_type };
    let from_name = array_name_of(from, source.array_dimensions);
    let to_name = array_name_of(target_type, target.array_dimensions);
    let call = match typmod {
        Some(typmod) => element_call(operand, &from_name, &to_name, typmod, context),
        None => conversion_call_by_name(operand, &from_name, &to_name),
    };
    Ok(Some(CastDecision::Applied(call)))
}

/// A call of `pg_cast` that also gives the type modifier that each element of
/// the result takes.
fn element_call(
    operand: &ast::Expr,
    from: &str,
    to: &str,
    typmod: i64,
    context: CastContext,
) -> ast::Expr {
    let mut call = conversion_call_by_name(operand, from, to);
    if let ast::Expr::FunctionCall { args, .. } = &mut call {
        let number =
            |value: i64| Box::new(ast::Expr::Literal(ast::Literal::Numeric(value.to_string())));
        args.push(number(typmod));
        args.push(number(i64::from(context == CastContext::Explicit)));
    }
    call
}

/// Whether `ty` is int2vector or oidvector.
fn is_vector(ty: &TypeRef) -> bool {
    ty.array_dimensions == 0
        && matches!(
            cast_rule(ty, NamePlace::Value),
            Ok(CastRule::Table(CastType::Int2Vector | CastType::OidVector))
        )
}

fn is_array_constructor(expr: &ast::Expr) -> bool {
    match expr {
        ast::Expr::Parenthesized(inner) if inner.len() == 1 => is_array_constructor(&inner[0]),
        ast::Expr::FunctionCall { name, .. } => name.as_str().eq_ignore_ascii_case("array"),
        _ => false,
    }
}

fn target_place(context: CastContext) -> NamePlace {
    match context {
        CastContext::Assignment => NamePlace::Column,
        _ => NamePlace::CastTarget,
    }
}

fn element_of(array: &TypeRef, keeps_modifiers: bool) -> TypeRef {
    TypeRef {
        identity: array.identity.clone(),
        array_dimensions: 0,
        modifiers: if keeps_modifiers {
            array.modifiers.clone()
        } else {
            Vec::new()
        },
    }
}

/// The error of a cast that PostgreSQL has no cast for.
fn no_cast(source: &TypeRef, target: &TypeRef, context: CastContext) -> LimboError {
    if is_domain(source) || is_domain(target) {
        return not_supported(format!(
            "a cast of {} to {}",
            type_in_message(source),
            type_in_message(target)
        ));
    }
    cannot_cast(type_in_message(source), type_in_message(target), context)
}

fn is_domain(ty: &TypeRef) -> bool {
    matches!(&ty.identity, TypeIdentity::Registered(type_def) if type_def.is_domain)
}

/// The name of `array` that its output function is looked up by: a type of
/// `CASTS` has one name, whatever the engine calls it.
fn output_array_name(array: &TypeRef) -> String {
    match cast_rule(&element_of(array, false), NamePlace::Value) {
        Ok(CastRule::Table(element)) => array_name_of(element, array.array_dimensions),
        _ => format!("{}{}", array.name(), brackets(array.array_dimensions)),
    }
}

fn array_name_of(element: CastType, dimensions: u32) -> String {
    format!("{}{}", element.name(), brackets(dimensions))
}

fn brackets(dimensions: u32) -> String {
    "[]".repeat(dimensions as usize)
}

/// The name of the element and the number of dimensions of an array type
/// named as `pg_cast` names it: the name of the element and a pair of
/// brackets for each dimension.
pub(super) fn split_array_name(name: &str) -> Option<(&str, usize)> {
    let element = name.trim_end_matches("[]");
    let dimensions = (name.len() - element.len()) / 2;
    (dimensions > 0).then_some((element, dimensions))
}

pub(super) fn array_type_of_name(name: &str) -> Option<CastType> {
    CastType::from_name(split_array_name(name)?.0)
}

/// The type modifier that a cast to an array applies to each element, and
/// whether the cast is explicit.
pub(super) type ElementModifier = (i64, bool);

/// `array` cast element by element, as `ArrayCoerceExpr` does.
pub(crate) fn convert_array(
    connection: &Arc<Connection>,
    array: &Value,
    source: CastType,
    target: CastType,
    modifier: Option<ElementModifier>,
) -> Result<Value> {
    let (array, from_text) = match array {
        Value::Null => return Ok(Value::Null),
        Value::Blob(blob) => (ArrayValue::decode(blob)?, false),
        Value::Text(text) => {
            let parsed = read_text_array_of_texts(text.as_str())
                .map_err(|error| error.into_error(text.as_str()))?;
            (parsed, true)
        }
        _ => {
            return Err(LimboError::InternalError(
                "pg_cast was given a value that is not an array".to_string(),
            ))
        }
    };
    let function = cast_proc_function(source, target).map(|(_, function)| function);
    let cast = ElementCast {
        source,
        target,
        function,
        modifier,
    };
    convert_level(connection, array, from_text, &cast)
}

/// The cast of each element of an array, with the function that `pg_cast`
/// names for it, found once for the array.
struct ElementCast {
    source: CastType,
    target: CastType,
    function: Option<ProcFunction>,
    modifier: Option<ElementModifier>,
}

/// One level of `array`, with each element of an array of more dimensions cast as an array.
fn convert_level(
    connection: &Arc<Connection>,
    array: ArrayValue,
    from_text: bool,
    cast: &ElementCast,
) -> Result<Value> {
    let elements = array
        .elements
        .iter()
        .map(|element| match (element, array.dimensions) {
            (Value::Null, _) => Ok(Value::Null),
            (Value::Blob(blob), 2..) => {
                convert_level(connection, ArrayValue::decode(blob)?, from_text, cast)
            }
            (Value::Text(_), _) if from_text && !cast.source.is_string() => {
                let read = convert(connection, element, CastType::Text, cast.source)?;
                convert_element(connection, &read, cast)
            }
            _ => convert_element(connection, element, cast),
        })
        .collect::<Result<Vec<_>>>()?;
    ArrayValue {
        dimensions: array.dimensions,
        lower_bound: array.lower_bound,
        elements,
    }
    .encode()
}

fn convert_element(
    connection: &Arc<Connection>,
    element: &Value,
    cast: &ElementCast,
) -> Result<Value> {
    let converted = match cast.function {
        _ if cast.source == cast.target => element.clone(),
        Some(function) => function(std::slice::from_ref(element))?,
        None => convert(connection, element, cast.source, cast.target)?,
    };
    let Some((typmod, is_explicit)) = cast.modifier else {
        return Ok(converted);
    };
    match cast.target {
        CastType::Varchar => {
            crate::pg_type::varchar_length_coercion(&converted, typmod, is_explicit)
        }
        CastType::BpChar => crate::pg_type::bpchar_length_coercion(&converted, typmod, is_explicit),
        CastType::Numeric => crate::pg_type::numeric_modifier_coercion(&converted, typmod),
        other => Err(not_supported(format!(
            "a type modifier on an array of {}",
            other.name()
        ))),
    }
}
