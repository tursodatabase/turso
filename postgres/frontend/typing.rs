//! Storage types for the execution planner. The prepared statement carries the PostgreSQL types.

use crate::resolve::{resolve_call_result, ArgType, CallResult, PgCatalog};
use turso_core::ast;
use turso_core::dialect::{
    array_valued_type, cast_type, field_type, first_and_third_arguments, iif_values, is_domain,
    literal_default_value, same_type_def, without_domain, BuiltinType, ExprType, ExprTyper,
};
use turso_core::function::{AggFunc, Func, ResultType, ReturnType, ScalarFunc, WindowFunc};
use turso_core::schema::{Schema, TypeDef};
use turso_core::sync::Arc;
use turso_core::{Numeric, Value};
use turso_pg_parser::role_keyword::RoleKeyword;

/// The type of `expr`. `expr` has no parentheses, unary plus or COLLATE around it.
pub fn type_of(expr: &ast::Expr, typer: &ExprTyper) -> ExprType {
    match expr {
        ast::Expr::Resolved { ty, .. } => registered_type_of(ty.id, typer),
        ast::Expr::FunctionCall {
            schema_expr: ast::CallBinding { result: Some(ty), .. },
            ..
        }
        | ast::Expr::FunctionCallStar {
            schema_expr: ast::CallBinding { result: Some(ty), .. },
            ..
        } => registered_type_of(ty.id, typer),
        ast::Expr::Literal(literal) => literal_type(literal, typer),
        ast::Expr::TypedConst { ty, .. } => registered_type_of(ty.id, typer),
        ast::Expr::TypedCall { result, .. } => registered_type_of(*result, typer),
        ast::Expr::Column { table, column, .. } => typer
            .column_reference_type(*table, *column)
            .unwrap_or(ExprType::NotKnownYet),
        ast::Expr::RowId { .. } => ExprType::Builtin(BuiltinType::Integer),
        ast::Expr::Register { .. } | ast::Expr::Parameter(_) => {
            match typer.column_custom_type(expr) {
                Some(ty) => match expr {
                    ast::Expr::Parameter(p) => ExprType::array(ty, p.custom_type().unwrap().array_dimensions),
                    _ => ty,
                },
                None => typer
                    .register_column_type(expr)
                    .unwrap_or(ExprType::NotKnownYet),
            }
        }
        ast::Expr::Cast {
            type_name: Some(type_name),
            ..
        } => cast_type(type_name, typer.schema()),
        ast::Expr::Unary(op, inner) => match op {
            ast::UnaryOperator::Not | ast::UnaryOperator::TruthTest{..} => registered(typer, "bool"),
            ast::UnaryOperator::BitwiseNot => {
                custom_operator_type(expr, &[typer.type_of(inner)], typer)
                    .unwrap_or(ExprType::Builtin(BuiltinType::Integer))
            }
            ast::UnaryOperator::Negative => {
                let inner_type = typer.type_of(inner);
                custom_operator_type(expr, core::slice::from_ref(&inner_type), typer)
                    .unwrap_or_else(|| negated_type(inner_type))
            }
            ast::UnaryOperator::Positive => {
                unreachable!("without_wrappers looks through unary +")
            }
        },
        ast::Expr::Binary(lhs, op, rhs) => binary_type(lhs, op, rhs, expr, typer),
        ast::Expr::Case {
            when_then_pairs,
            else_expr,
            ..
        } => common_type(
            when_then_pairs
                .iter()
                .map(|(_, then)| then.as_ref())
                .chain(else_expr.as_deref()),
            typer,
        ),
        ast::Expr::FunctionCall {
            name,
            args,
            within_group,
            ..
        } => function_type(name, args, within_group, typer),
        ast::Expr::AggregateOfEnclosingQuery { call, .. } => typer.type_of(call),
        ast::Expr::SubqueryResult {
            subquery_id,
            query_type:
                ast::SubqueryType::RowValue {
                    num_regs: 1,
                    column,
                    ..
                },
            ..
        } => typer
            .row_value_subquery_type(*subquery_id, *column)
            .unwrap_or(ExprType::Unknown),
        // FULL JOIN ... USING (d): the value of `d` from whichever side has one.
        ast::Expr::MergedColumn(columns) => common_type(columns.iter().map(|c| c.as_ref()), typer),
        ast::Expr::FieldAccess {
            base,
            resolved: resolution,
            ..
        } => field_type(&typer.type_of(base), resolution, typer.schema()),
        // Like a comparison, these give 1, 0 or NULL. `x LIKE p` and `x GLOB p`
        // call like() and glob(), which do the same.
        ast::Expr::Between { .. }
        | ast::Expr::InList { .. }
        | ast::Expr::InSelect { .. }
        | ast::Expr::InTable { .. }
        | ast::Expr::IsNull(_)
        | ast::Expr::NotNull(_)
        | ast::Expr::Like {
            op: ast::LikeOperator::Like | ast::LikeOperator::Glob,
            ..
        }
        | ast::Expr::Exists(_)
        | ast::Expr::SubqueryResult {
            query_type: ast::SubqueryType::Exists { .. } | ast::SubqueryType::In { .. },
            ..
        } => registered(typer, "bool"),
        // `x REGEXP p` calls regexp(p, x), which an extension may define.
        ast::Expr::Like {
            op: ast::LikeOperator::Regexp,
            lhs,
            rhs,
            ..
        } => function_type(
            &ast::Name::exact(String::from("regexp")),
            &[rhs.clone(), lhs.clone()],
            &[],
            typer,
        ),
        // MATCH is only allowed as an FTS index query, which gives no value.
        ast::Expr::Like {
            op: ast::LikeOperator::Match,
            ..
        } => ExprType::Unknown,
        // RAISE stops the statement and gives no value, so like NULL it adds no
        // kind to a CASE or coalesce: `coalesce(CAST(value AS integer),
        // RAISE(ABORT, 'bad'))` is an integer.
        ast::Expr::Raise(..) => ExprType::Null,
        ast::Expr::FunctionCallStar { name, .. } if name.as_str().eq_ignore_ascii_case("count") => {
            pg_proc_type(name.as_str(), &[], typer).unwrap_or(ExprType::NotKnownYet)
        }
        ast::Expr::FunctionCallStar { .. }
        // `CAST(x AS)`, a SQLite cast with no type name.
        | ast::Expr::Cast {
            type_name: None, ..
        } => ExprType::NotKnownYet,
        ast::Expr::Id(name) | ast::Expr::Name(name) => typer.name_type(name.as_str()),
        // Not bound or planned yet: subqueries and `DEFAULT`.
        ast::Expr::Qualified(..)
        | ast::Expr::DoublyQualified(..)
        | ast::Expr::Subquery(_)
        | ast::Expr::Default => ExprType::NotKnownYet,
        ast::Expr::Parenthesized(_)
        | ast::Expr::SubqueryResult {
            query_type: ast::SubqueryType::RowValue { .. },
            ..
        } => ExprType::RowValue,
        ast::Expr::Collate(..) => unreachable!("without_wrappers looks through COLLATE"),
        ast::Expr::Array { .. } | ast::Expr::Subscript { .. } => {
            unreachable!("Array and Subscript are desugared into function calls by the parser")
        }
    }
}

fn literal_type(literal: &ast::Literal, typer: &ExprTyper) -> ExprType {
    match literal {
        ast::Literal::Null => ExprType::Null,
        ast::Literal::String(_) => ExprType::Untyped,
        ast::Literal::Blob(_) => registered(typer, "bytea"),
        ast::Literal::True | ast::Literal::False => registered(typer, "bool"),
        ast::Literal::Numeric(_) => match literal_default_value(literal) {
            Ok(Value::Numeric(Numeric::Integer(value))) => registered(
                typer,
                if i32::try_from(value).is_ok() {
                    "int4"
                } else {
                    "int8"
                },
            ),
            _ => registered(typer, "numeric"),
        },
        ast::Literal::CurrentDate => registered(typer, "date"),
        ast::Literal::CurrentTimestamp => registered(typer, "timestamptz"),
        // FIXME(pg-aggregate-argument-cast): PostgreSQL gives a role keyword
        // the type name (transformSQLValueFunction in parse_expr.c). tursopg
        // gives it text, the type that the functions that ran these keywords
        // returned, because a call that casts an argument of type name to
        // text fails inside an aggregate, such as sum(length(n)) for a name
        // column. The type name replaces text when that call works.
        ast::Literal::Keyword(word) if RoleKeyword::from_word(word).is_some() => {
            ExprType::Builtin(BuiltinType::Text)
        }
        ast::Literal::CurrentTime | ast::Literal::Keyword(_) => ExprType::Unknown,
    }
}

/// Map an analyzed OID to the storage type registered in this schema.
/// A dialect can describe a result even if the engine has no named type for it.
fn registered_type_of(ty: ast::TypeId, typer: &ExprTyper) -> ExprType {
    let Some((type_def, dimensions)) = registered_type(ty, typer.schema()) else {
        return ExprType::NotKnownYet;
    };
    ExprType::array(
        ExprType::Custom {
            type_def,
            params: Vec::new(),
        },
        dimensions,
    )
}

pub(crate) fn registered_type(ty: ast::TypeId, schema: &Schema) -> Option<(Arc<TypeDef>, u32)> {
    use turso_pg_typing::resolve::Catalog;
    let oid = i64::from(ty.0);
    // Vectors have an array subscript handler but their own output function.
    if let Some(scalar) = turso_pg_catalog::PgType::by_oid(ty.0)
        .and_then(|row| schema.get_type_def_unchecked(row.typname))
    {
        return Some((Arc::clone(scalar), 0));
    }
    if let Some(ty) = crate::catalog::custom_type(schema, oid) {
        return Some((Arc::clone(ty.def), u32::from(ty.array_oid == oid)));
    }
    let element = turso_pg_typing::Builtins
        .pg_type(oid)
        .and_then(|row| crate::pg_type::built_in_type(row.array_element))?;
    Some((Arc::clone(schema.get_type_def_unchecked(element.name)?), 1))
}

fn registered(typer: &ExprTyper, name: &str) -> ExprType {
    typer
        .registered_type(name)
        .unwrap_or_else(|| panic!("the schema registers {name}"))
}

fn binary_type(
    lhs: &ast::Expr,
    op: &ast::Operator,
    rhs: &ast::Expr,
    expr: &ast::Expr,
    typer: &ExprTyper,
) -> ExprType {
    use ast::Operator;
    match op {
        Operator::Add
        | Operator::Subtract
        | Operator::Multiply
        | Operator::Divide
        | Operator::Modulus => {
            let types = [typer.type_of(lhs), typer.type_of(rhs)];
            custom_operator_type(expr, &types, typer).unwrap_or(ExprType::NotKnownYet)
        }
        Operator::BitwiseAnd | Operator::BitwiseOr | Operator::LeftShift | Operator::RightShift => {
            custom_operator_type(expr, &[typer.type_of(lhs), typer.type_of(rhs)], typer)
                .unwrap_or(ExprType::Builtin(BuiltinType::Integer))
        }
        Operator::BitwiseNot => ExprType::Builtin(BuiltinType::Integer),
        Operator::Equals
        | Operator::NotEquals
        | Operator::Less
        | Operator::LessEquals
        | Operator::Greater
        | Operator::GreaterEquals
        | Operator::Is
        | Operator::IsNot
        | Operator::And
        | Operator::Or
        | Operator::ArrayContains
        | Operator::ArrayOverlap => registered(typer, "bool"),
        // `||` joins arrays when either side is an array.
        Operator::Concat => {
            let types = [typer.type_of(lhs), typer.type_of(rhs)];
            if let Some(ty) = custom_operator_type(expr, &types, typer) {
                return ty;
            }
            let [lhs, rhs] = types.map(|ty| array_valued_type(ty, typer.schema()));
            if lhs.is_array() {
                return lhs;
            }
            if rhs.is_array() {
                return rhs;
            }
            // `||` of two blobs is a blob at runtime (`Value::exec_concat`).
            if matches!(lhs, ExprType::Builtin(BuiltinType::Blob))
                && matches!(rhs, ExprType::Builtin(BuiltinType::Blob))
            {
                return rhs;
            }
            registered(typer, "text")
        }
        // `->` gives the JSON text of what it extracts, or NULL (SQLite's
        // json.c registers it with JSON_JSON, "Result is always JSON").
        Operator::ArrowRight => ExprType::Builtin(BuiltinType::Text),
        // `->>` gives the SQL value it extracts, whose kind varies.
        Operator::ArrowRightShift => ExprType::NotKnownYet,
    }
}

/// The type of the operator expression `expr` when a custom type's function runs
/// it: what the function returns. `None` means SQLite's operator runs. An
/// operator that does not exist, such as `date * 2`, has no type: emitting it
/// fails. `types` are the operands' types.
fn custom_operator_type(
    expr: &ast::Expr,
    types: &[ExprType],
    typer: &ExprTyper,
) -> Option<ExprType> {
    match typer.operator_call_result(expr, types) {
        Ok(Some(result)) => Some(call_result_type(&result, typer.schema())),
        Ok(None) => None,
        Err(_) => Some(ExprType::Unknown),
    }
}

fn function_type(
    name: &ast::Name,
    args: &[Box<ast::Expr>],
    within_group: &[ast::SortedColumn],
    typer: &ExprTyper,
) -> ExprType {
    let ty = declared_function_type(name, args, typer);
    if !matches!(ty, ExprType::Builtin(BuiltinType::Any)) {
        return ty;
    }
    let arguments: Vec<&ast::Expr> = args
        .iter()
        .map(|arg| arg.as_ref())
        .chain(within_group.iter().map(|sorted| sorted.expr.as_ref()))
        .collect();
    pg_proc_type(name.as_str(), &arguments, typer).unwrap_or(ty)
}

/// The type that the row of `pg_proc` for the call gives the result, when the
/// type of every argument is known. The arguments of an ordered-set aggregate
/// are its arguments and then the sorted expressions, as in `pg_proc`.
///
/// FIXME(pg-numeric-wire): the engine's functions return an integer or a real
/// where pg_proc says numeric, and the server describes numeric as float8.
///
/// FIXME(pg-catalog): `declared_function_type` hand-codes the result types of
/// functions. It is asked first, and this answers for every call that it
/// leaves untyped. A rule of `declared_function_type` goes away when this
/// gives the same type.
fn pg_proc_type(name: &str, args: &[&ast::Expr], typer: &ExprTyper) -> Option<ExprType> {
    let types = args
        .iter()
        .map(|arg| pg_proc_argument_type(arg, typer))
        .collect::<Option<Vec<_>>>()?;
    match resolve_call_result(
        &PgCatalog,
        crate::resolve::FunctionName::built_in(name.to_ascii_lowercase().as_str()),
        &types,
    )? {
        CallResult::Argument(index) => Some(argument_without_domain(args[index], typer)),
        CallResult::Type(result) => {
            let row = turso_pg_catalog::PgType::by_oid(u32::try_from(result).ok()?)?;
            typer.registered_type(row.typname)
        }
    }
}

/// The type of `arg`, as its base type when it is a domain: PostgreSQL
/// resolves a domain argument as its base type.
fn argument_without_domain(arg: &ast::Expr, typer: &ExprTyper) -> ExprType {
    let ty = typer.type_of(arg);
    if typer.in_statement() {
        without_domain(ty, typer.schema())
    } else {
        ty
    }
}

fn pg_proc_argument_type(arg: &ast::Expr, typer: &ExprTyper) -> Option<ArgType> {
    match argument_without_domain(arg, typer) {
        ExprType::Untyped | ExprType::Null => Some(ArgType::Unknown),
        ExprType::Custom { type_def, .. } => {
            crate::catalog::registered_type_oid(type_def.stored_name()).map(ArgType::Known)
        }
        ExprType::Array { element, .. } => match element.as_ref() {
            ExprType::Custom { type_def, .. } => {
                let element = crate::catalog::registered_type_oid(type_def.stored_name())?;
                let array = crate::pg_type::built_in_type(element)?.array_oid;
                (array != 0).then_some(ArgType::Known(array))
            }
            _ => None,
        },
        _ => None,
    }
}

fn declared_function_type(
    name: &ast::Name,
    args: &[Box<ast::Expr>],
    typer: &ExprTyper,
) -> ExprType {
    let Ok(Some(func)) = typer.resolve_function(name.as_str(), args.len()) else {
        return ExprType::Builtin(BuiltinType::Any);
    };
    match func {
        Func::Scalar(ScalarFunc::Array) => {
            let element = common_type(args.iter().map(|arg| arg.as_ref()), typer);
            ExprType::array(
                match element {
                    ExprType::Null | ExprType::Untyped if !args.is_empty() => {
                        registered(typer, "text")
                    }
                    ty => ty,
                },
                1,
            )
        }
        Func::Scalar(ScalarFunc::StringToArray) => {
            ExprType::array(ExprType::Builtin(BuiltinType::Text), 1)
        }
        Func::Scalar(ScalarFunc::Record) => typer.record_type(args),
        Func::Agg(AggFunc::ArrayAgg) => ExprType::array(
            args.first()
                .map_or(ExprType::Builtin(BuiltinType::Any), |arg| {
                    typer.type_of(arg)
                }),
            1,
        ),
        Func::Window(WindowFunc::FirstValue | WindowFunc::LastValue | WindowFunc::NthValue) => args
            .first()
            .map_or(ExprType::Builtin(BuiltinType::Any), |arg| {
                typer.type_of(arg)
            }),
        func => result_type(func.result_type(), args, typer),
    }
}

/// The type of a call to a function, from the way its result type follows
/// from its arguments.
fn result_type(result_type: ResultType, args: &[Box<ast::Expr>], typer: &ExprTyper) -> ExprType {
    let any = ExprType::Builtin(BuiltinType::Any);
    // A call with the wrong number of arguments is reported when it is translated.
    let first_argument = || args.first().map(|arg| typer.type_of(arg));
    match result_type {
        ResultType::Declared(return_type) => declared_return_type(return_type, args, typer),
        ResultType::FirstArgument => first_argument().unwrap_or(any),
        // PostgreSQL resolves a domain argument as its base type.
        ResultType::Argument(index) => args.get(index).map_or(any, |arg| {
            let ty = typer.type_of(arg);
            if typer.in_statement() {
                without_domain(ty, typer.schema())
            } else {
                ty
            }
        }),
        ResultType::OneOfTheArguments => common_type(args.iter().map(|arg| arg.as_ref()), typer),
        ResultType::OneOfTheIifValues => {
            common_type(iif_values(args).map(|arg| arg.as_ref()), typer)
        }
        ResultType::OneOfTheFirstAndThirdArguments => common_type(
            first_and_third_arguments(args).map(|arg| arg.as_ref()),
            typer,
        ),
        ResultType::NumberOfTheFirstArgumentsType => match first_argument() {
            Some(ty) => negated_type(ty),
            None => any,
        },
        ResultType::AbsOfTheFirstArgument => match first_argument() {
            Some(ExprType::Builtin(BuiltinType::Text | BuiltinType::Blob) | ExprType::Untyped) => {
                ExprType::Builtin(BuiltinType::Real)
            }
            // abs of a custom type has the type of `-x`, so numeric's operators
            // still apply to `n + abs(n)`.
            Some(ty) => negated_type(ty),
            None => any,
        },
        ResultType::RealForARealArgument => {
            let is_real = |arg: &ast::Expr| {
                matches!(typer.type_of(arg), ExprType::Builtin(BuiltinType::Real))
            };
            // A text or blob is not an exact number, so it is converted to a real.
            let first_is_not_a_number = matches!(
                first_argument(),
                Some(ExprType::Builtin(BuiltinType::Text | BuiltinType::Blob))
            );
            if first_is_not_a_number || args.iter().any(|arg| is_real(arg)) {
                ExprType::Builtin(BuiltinType::Real)
            } else {
                any
            }
        }
        ResultType::TextOrBlobLikeTheFirstArgument => match first_argument() {
            Some(ty @ (ExprType::Builtin(BuiltinType::Blob) | ExprType::Null)) => ty,
            Some(
                ExprType::Builtin(
                    BuiltinType::Integer
                    | BuiltinType::Boolean
                    | BuiltinType::Real
                    | BuiltinType::Numeric
                    | BuiltinType::Decimal
                    | BuiltinType::Text,
                )
                | ExprType::Untyped,
            ) => ExprType::Builtin(BuiltinType::Text),
            _ => any,
        },
        ResultType::ElementOfTheFirstArgument => match first_argument() {
            Some(ExprType::Array { element, .. }) => *element,
            Some(element) if args.first().is_some_and(|arg| is_subscript(arg)) => element,
            _ => any,
        },
        ResultType::Unknown => any,
    }
}

/// Whether `expr` is a subscript of an array. An array type does not tell its dimensions in
/// PostgreSQL, so a second subscript of a value whose type has one dimension reads the element.
fn is_subscript(expr: &ast::Expr) -> bool {
    matches!(expr, ast::Expr::FunctionCall { name, .. } if name.as_str().eq_ignore_ascii_case("array_element"))
}

/// The type of a call to a function that declares the type it returns.
fn declared_return_type(
    return_type: ReturnType,
    args: &[Box<ast::Expr>],
    typer: &ExprTyper,
) -> ExprType {
    match return_type {
        ReturnType::Integer => ExprType::Builtin(BuiltinType::Integer),
        ReturnType::Boolean => registered(typer, "bool"),
        ReturnType::Real => ExprType::Builtin(BuiltinType::Real),
        ReturnType::Text => ExprType::Builtin(BuiltinType::Text),
        ReturnType::Blob => ExprType::Builtin(BuiltinType::Blob),
        // A function may name a type created with CREATE TYPE that this
        // schema doesn't have; then nothing is known about its values.
        ReturnType::Custom(type_name) => match typer.schema().get_type_def_unchecked(type_name) {
            Some(type_def) => ExprType::Custom {
                type_def: Arc::clone(type_def),
                params: Vec::new(),
            },
            None => ExprType::Unknown,
        },
        // An array of the type of the array argument: array_prepend(element,
        // array) and array_cat(array1, array2) take it second when the first
        // is not one.
        ReturnType::Array => args
            .iter()
            .map(|arg| typer.type_of(arg))
            .find(ExprType::is_array)
            .unwrap_or_else(|| ExprType::array(ExprType::Builtin(BuiltinType::Any), 1)),
    }
}

/// The type of a value that comes from one of several expressions, such as the
/// branches of a CASE or the arguments of COALESCE, under SQLite's rules. The
/// PostgreSQL frontend will choose its own common type through the dialect.
///
/// NULLs don't count. An array wins over anything else, as main has always decoded
/// such a value as an array. Two arrays give an array of the common type of
/// their elements, where elements of unknown type take the other array's
/// element type. Numbers widen as in arithmetic, except that a decimal
/// written in the statement mixed with an integer stays a decimal: both are
/// exact, as in PostgreSQL. String literals count
/// as text. The same custom type with different parameters, such as numeric(10,2)
/// and numeric(5,1), is that type without parameters. A type that computes with
/// exact numbers, such as numeric, mixed with an integer or a decimal is that
/// type without parameters. A custom type mixed with any other type counts as
/// the type it is stored as. Any other mix is `Any`.
fn common_type<'e>(exprs: impl Iterator<Item = &'e ast::Expr>, typer: &ExprTyper) -> ExprType {
    let exprs: Vec<&ast::Expr> = exprs.collect();
    if let Some(ty) = typer.chosen_common_type(&exprs) {
        return ty;
    }
    common_of_types(
        exprs.into_iter().map(|expr| typer.type_of(expr)),
        typer.schema(),
    )
}

fn common_of_types(types: impl Iterator<Item = ExprType>, schema: &Schema) -> ExprType {
    let mut common: Option<ExprType> = None;
    for ty in types {
        common = Some(match (common, ty) {
            (None, ty) | (Some(ExprType::Null), ty) => ty,
            (Some(common), ExprType::Null) => common,
            (
                Some(ExprType::Array {
                    element: a,
                    dimensions: a_dimensions,
                }),
                ExprType::Array {
                    element: b,
                    dimensions: b_dimensions,
                },
            ) => ExprType::array(
                common_element_type(*a, *b, schema),
                a_dimensions.max(b_dimensions),
            ),
            (Some(common @ ExprType::Array { .. }), _) => common,
            (_, ty @ ExprType::Array { .. }) => ty,
            (Some(common), ty) => common_scalar_type(common, ty, schema),
        });
    }
    common.unwrap_or(ExprType::Null)
}

fn common_element_type(a: ExprType, b: ExprType, schema: &Schema) -> ExprType {
    match (a, b) {
        (a, b) if a.is_unknown_element() => b,
        (a, b) if b.is_unknown_element() => a,
        (a, b) => common_scalar_type(a, b, schema),
    }
}

fn common_scalar_type(a: ExprType, b: ExprType, schema: &Schema) -> ExprType {
    use BuiltinType::{Decimal, Integer, Numeric, Real, Text};
    match (a, b) {
        (ExprType::Unknown | ExprType::RowValue | ExprType::Record { .. }, _)
        | (_, ExprType::Unknown | ExprType::RowValue | ExprType::Record { .. }) => {
            ExprType::Unknown
        }
        (ExprType::NotKnownYet, _) | (_, ExprType::NotKnownYet) => ExprType::NotKnownYet,
        (ExprType::Untyped, ExprType::Untyped) => ExprType::Untyped,
        (
            ExprType::Untyped | ExprType::Builtin(Text),
            ExprType::Untyped | ExprType::Builtin(Text),
        ) => ExprType::Builtin(Text),
        (ExprType::Builtin(a), ExprType::Builtin(b)) if a == b => ExprType::Builtin(a),
        // The result of a comparison mixed with a value of the schema's type
        // for conditions is a value of that type: `coalesce(a < b, flag)`.
        (ExprType::Builtin(BuiltinType::Boolean), conditions @ ExprType::Custom { .. })
        | (conditions @ ExprType::Custom { .. }, ExprType::Builtin(BuiltinType::Boolean))
            if matches!(&conditions, ExprType::Custom { type_def, .. } if type_def.is_type_of_conditions) =>
        {
            conditions
        }
        // Mixed with another type it is an integer, as it is to SQLite:
        // `CASE WHEN c THEN a < b ELSE 5 END`.
        (ExprType::Builtin(BuiltinType::Boolean), other)
        | (other, ExprType::Builtin(BuiltinType::Boolean)) => {
            common_scalar_type(ExprType::Builtin(Integer), other, schema)
        }
        (ExprType::Builtin(Decimal), ExprType::Builtin(Integer))
        | (ExprType::Builtin(Integer), ExprType::Builtin(Decimal)) => ExprType::Builtin(Decimal),
        (
            ExprType::Builtin(Integer | Real | Decimal | Numeric),
            ExprType::Builtin(Integer | Real | Decimal | Numeric),
        ) => ExprType::NotKnownYet,
        (
            ExprType::Custom {
                type_def,
                params: a_params,
            },
            ExprType::Custom {
                type_def: b_type_def,
                params: b_params,
            },
        ) if same_type_def(&type_def, &b_type_def) => ExprType::Custom {
            type_def,
            params: if a_params == b_params {
                a_params
            } else {
                Vec::new()
            },
        },
        // A string literal is a value of the custom type it is mixed with, as in
        // PostgreSQL: coalesce(date_column, '2024-01-01') is a date.
        (custom @ ExprType::Custom { .. }, ExprType::Untyped)
        | (ExprType::Untyped, custom @ ExprType::Custom { .. }) => custom,
        // As in PostgreSQL, a domain mixed with any other type is a value of the
        // type it is based on: with `CREATE DOMAIN money AS numeric`,
        // coalesce(money_column, 2) is a numeric.
        (a, b) if is_domain(&a) || is_domain(&b) => {
            common_scalar_type(without_domain(a, schema), without_domain(b, schema), schema)
        }
        // A number mixed with a type that computes with exact numbers is a value
        // of that type without parameters: coalesce(numeric_column, 0) is a
        // numeric, and in `SELECT n FROM t UNION SELECT 10` and `SELECT n FROM t
        // UNION SELECT real_column` the column compares in numeric order. Its
        // stored form, a blob, would not compare with the other SELECT's numbers.
        (
            ExprType::Custom { type_def, .. },
            ExprType::Builtin(Integer | Decimal | Real | Numeric),
        )
        | (
            ExprType::Builtin(Integer | Decimal | Real | Numeric),
            ExprType::Custom { type_def, .. },
        ) if type_def.computes_with_exact_numbers() => ExprType::Custom {
            type_def,
            params: Vec::new(),
        },
        // Mixed with anything else, a custom type that does not compute with
        // exact numbers is a value of the kind its type reads as:
        // coalesce(smallint_column, 0) is an integer, and
        // coalesce(numeric_column, bigint_column) is a numeric.
        (a, b) if lacks_exact_numbers(&a) || lacks_exact_numbers(&b) => common_scalar_type(
            stored_type_unless_exact_numbers(a),
            stored_type_unless_exact_numbers(b),
            schema,
        ),
        // Two different types that compute with exact numbers.
        (ExprType::Custom { type_def, .. }, other) | (other, ExprType::Custom { type_def, .. }) => {
            common_scalar_type(stored_type(&type_def), other, schema)
        }
        _ => ExprType::Builtin(BuiltinType::Any),
    }
}

/// The type of `-x` and `abs(x)`. Negating a decimal written in the statement
/// gives a decimal, as `-0.5` is one.
fn negated_type(ty: ExprType) -> ExprType {
    match ty {
        ExprType::Builtin(BuiltinType::Decimal) | ExprType::Custom { .. } => ty,
        _ => ExprType::NotKnownYet,
    }
}

/// The type a function returns. Unlike a CAST target, a custom type needs no
/// arguments: `numeric_add` returns a numeric of any precision and scale.
fn call_result_type(type_name: &ast::Type, schema: &Schema) -> ExprType {
    match schema.get_type_def_unchecked(&type_name.name) {
        Some(type_def) => ExprType::Custom {
            type_def: Arc::clone(type_def),
            params: Vec::new(),
        },
        None => cast_type(type_name, schema),
    }
}

fn stored_type_unless_exact_numbers(ty: ExprType) -> ExprType {
    match &ty {
        ExprType::Custom { type_def, .. } if lacks_exact_numbers(&ty) => stored_type(type_def),
        ExprType::Custom { .. }
        | ExprType::Builtin(_)
        | ExprType::Array { .. }
        | ExprType::Untyped
        | ExprType::Null
        | ExprType::Unknown
        | ExprType::NotKnownYet
        | ExprType::RowValue
        | ExprType::Record { .. } => ty,
    }
}

fn lacks_exact_numbers(ty: &ExprType) -> bool {
    matches!(ty, ExprType::Custom { type_def, .. } if !type_def.computes_with_exact_numbers())
}

/// The built-in type of the values a custom type stores.
fn stored_type(type_def: &TypeDef) -> ExprType {
    ExprType::Builtin(type_def.stored_type())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mixed_storage_classes_do_not_imply_a_real_result() {
        let ty = common_scalar_type(
            ExprType::Builtin(BuiltinType::Integer),
            ExprType::Builtin(BuiltinType::Real),
            &Schema::new(),
        );
        assert!(matches!(ty, ExprType::NotKnownYet));
    }

    #[test]
    fn negation_needs_more_than_a_storage_class() {
        assert!(matches!(
            negated_type(ExprType::Builtin(BuiltinType::Integer)),
            ExprType::NotKnownYet
        ));
    }

    #[test]
    fn an_unresolved_extraction_cannot_declare_a_table_column() {
        let conn = connect();
        // The JSON record scan uses the engine's extraction operator.
        let sql = "CREATE TABLE result AS SELECT NULL ->> 'key' AS x";
        let Err(error) = conn.inner().prepare_sqlite(sql) else {
            panic!("unresolved type accepted")
        };
        assert!(
            error.to_string().contains("type cannot be determined"),
            "{error}"
        );
    }

    #[test]
    fn a_declared_input_never_uses_a_storage_type_as_its_target() {
        use turso_core::dialect::{CastContext, CastDecision, CastSource, TypeIdentity, TypeRef};
        let target = connect()
            .inner()
            .with_schema(turso_core::MAIN_DB_ID, |schema| TypeRef {
                identity: TypeIdentity::Registered(
                    schema.get_type_def_unchecked("int4").unwrap().clone(),
                ),
                modifiers: vec![],
                array_dimensions: 0,
            });
        for context in [CastContext::Explicit, CastContext::Assignment] {
            let apply = |target: &TypeRef| {
                crate::cast_planning::apply_cast(
                    &ast::Expr::register(1),
                    &|| CastSource::Unnamed,
                    target,
                    context,
                )
            };
            assert!(matches!(
                apply(&target),
                Ok(CastDecision::RegisteredInput(None))
            ));
            for array_dimensions in [0, 1] {
                let storage = TypeRef {
                    identity: TypeIdentity::Name("INTEGER".into()),
                    modifiers: vec![],
                    array_dimensions,
                };
                let Err(error) = apply(&storage) else {
                    panic!("accepted a storage type as a PostgreSQL cast target")
                };
                assert_eq!(crate::error::sqlstate(&error), "0A000");
            }
        }
    }

    #[test]
    fn declared_array_parameters_keep_their_dimensions() {
        let ty = ast::Type {
            name: "int4".into(),
            size: None,
            array_dimensions: 1,
        };
        let parameter = ast::Parameter::declared(1.try_into().unwrap(), ty);
        let stmt = prepare(ast::Expr::Parameter(parameter));
        let info = stmt.get_column_type_info(0).unwrap().unwrap();
        assert_eq!(info.array_dimensions, 1);
    }

    #[test]
    fn a_typed_array_uses_the_storage_type_of_its_element() {
        let stmt = prepare(constant(ast::Literal::Null, 1007)); // int4[]
        let info = stmt.get_column_type_info(0).unwrap().unwrap();
        assert_eq!(info.declared_name, "int4");
        assert_eq!(info.array_dimensions, 1);
    }

    #[test]
    fn a_dialect_type_can_have_no_storage_name() {
        let stmt = prepare(constant(ast::Literal::Null, 3904)); // int4range has no storage type.
        assert!(stmt.get_column_type_info(0).unwrap().is_none());
    }

    #[test]
    #[should_panic(expected = "a rewrite changed a typed argument")]
    fn a_rewrite_cannot_strip_a_call_argument_type() {
        let mut call = ast::Expr::typed_call(
            ast::FunctionId(177),
            vec![
                Box::new(constant(ast::Literal::Numeric("40".into()), 23)),
                Box::new(constant(ast::Literal::Numeric("2".into()), 23)),
            ],
            ast::TypeId(23),
            None,
        );
        let ast::Expr::TypedCall { args, .. } = &mut call else {
            unreachable!()
        };
        *args[1] = ast::Expr::Literal(ast::Literal::Numeric("2".into()));
        // Simulate a rewrite after statement typing. Running the typer
        // again would restore the type of the numeric literal.
        let cmd = ast::Cmd::Stmt(ast::Stmt::Select(select(call)));
        let _ = connect()
            .inner()
            .prepare_generated_cmd(cmd, "SELECT int4pl(40, 2)")
            .unwrap();
    }

    #[test]
    fn a_typed_call_can_take_a_scalar_subquery() {
        let query = select(ast::Expr::Literal(ast::Literal::Numeric("40".into())));
        let mut stmt = prepare(ast::Expr::typed_call(
            ast::FunctionId(177), // int4pl
            vec![
                Box::new(ast::Expr::Subquery(Box::new(query))),
                Box::new(constant(ast::Literal::Numeric("2".into()), 23)),
            ],
            ast::TypeId(23),
            None,
        ));
        assert_eq!(stmt.run_collect_rows().unwrap()[0][0].as_int(), Some(42));
    }

    #[test]
    fn the_cast_target_cannot_lose_its_information_schema_qualifier() {
        let conn = connect();
        let result = crate::pg_type::resolve_user_type(
            conn.inner(),
            Some("information_schema"),
            "cardinal_number",
            turso_pg_parser::translator::TypeResolution::CastTarget { dimensions: 0 },
        );
        assert!(matches!(
            result,
            Err(turso_pg_parser::ParseError::Sqlstate {
                sqlstate: "0A000",
                ..
            })
        ));
    }

    fn connect() -> crate::Connection {
        let (_io, db) = crate::open_database(
            ":memory:",
            None,
            crate::OpenFlags::default(),
            crate::DatabaseOpts::new(),
        )
        .unwrap();
        crate::Connection::connect(&db).unwrap()
    }

    fn prepare(expr: ast::Expr) -> turso_core::Statement {
        connect()
            .inner()
            .prepare_ast_stmt(ast::Stmt::Select(select(expr)))
            .unwrap()
    }

    fn select(expr: ast::Expr) -> ast::Select {
        ast::Select {
            with: None,
            body: ast::SelectBody {
                select: ast::OneSelect::Select {
                    distinctness: None,
                    columns: vec![ast::ResultColumn::Expr(Box::new(expr), None)],
                    from: None,
                    where_clause: None,
                    group_by: None,
                    window_clause: vec![],
                },
                compounds: vec![],
            },
            order_by: vec![],
            limit: None,
        }
    }

    fn constant(value: ast::Literal, oid: u32) -> ast::Expr {
        ast::Expr::TypedConst {
            value,
            ty: ast::DialectType {
                id: ast::TypeId(oid),
                modifier: ast::TypeMod::NONE,
            },
        }
    }
}
