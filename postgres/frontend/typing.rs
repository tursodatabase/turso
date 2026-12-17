//! The type of an expression, by the rules of SQLite.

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
        ast::Expr::Literal(literal) => literal_type(literal, typer),
        ast::Expr::TypedConst { ty, .. } => registered_type_of(ty.id, typer),
        ast::Expr::TypedCall { result, .. } => registered_type_of(*result, typer),
        ast::Expr::Column { table, column, .. } => typer
            .column_reference_type(*table, *column)
            .unwrap_or_else(|| typer.affinity_type(expr)),
        ast::Expr::RowId { .. } => ExprType::Builtin(BuiltinType::Integer),
        ast::Expr::Register { .. } | ast::Expr::Parameter(_) => {
            match typer.column_custom_type(expr) {
                Some(ty) => ty,
                None => typer
                    .register_column_type(expr)
                    .unwrap_or_else(|| typer.affinity_type(expr)),
            }
        }
        ast::Expr::Cast {
            type_name: Some(type_name),
            ..
        } => cast_type(type_name, typer.schema()),
        ast::Expr::Unary(op, inner) => match op {
            ast::UnaryOperator::Not => registered(typer, "bool"),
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
        ast::Expr::Typed(_) | ast::Expr::Unresolved(_) => {
            unreachable!("only a dialect with a typer constructs typed or unresolved nodes")
        }
        ast::Expr::SubqueryResult {
            query_type: ast::SubqueryType::Array { .. },
            ..
        } => unreachable!("only a dialect with a typer plans an ARRAY sublink"),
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
        // Expressions whose value is never a custom-type value. SQLite's affinity
        // gives their built-in type.
        ast::Expr::FunctionCallStar { name, .. } if name.as_str().eq_ignore_ascii_case("count") => {
            pg_proc_type(name.as_str(), &[], typer).unwrap_or_else(|| typer.affinity_type(expr))
        }
        ast::Expr::FunctionCallStar { .. }
        // `CAST(x AS)`, a SQLite cast with no type name.
        | ast::Expr::Cast {
            type_name: None, ..
        } => typer.affinity_type(expr),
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

/// The engine's type for pg_type oid `ty`, looked up by its typname.
// FIXME(pg-catalog): exists only because the hand-written type_of still runs on
// typed nodes and the schema registers types by name. Remove it with type_of
// once the typer types every node.
fn registered_type_of(ty: ast::TypeId, typer: &ExprTyper) -> ExprType {
    let row = turso_pg_catalog::PgType::by_oid(ty.0).expect("the typer gives only pg_type oids");
    registered(typer, row.typname)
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
            custom_operator_type(expr, &types, typer).unwrap_or_else(|| {
                let [lhs_type, rhs_type] = types;
                arithmetic_type(
                    &sqlite_operand_type(lhs_type),
                    &sqlite_operand_type(rhs_type),
                )
            })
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
            ExprType::Builtin(BuiltinType::Text)
        }
        // `->` gives the JSON text of what it extracts, or NULL (SQLite's
        // json.c registers it with JSON_JSON, "Result is always JSON").
        Operator::ArrowRight => ExprType::Builtin(BuiltinType::Text),
        // `->>` gives the SQL value it extracts, whose kind varies.
        Operator::ArrowRightShift => typer.affinity_type(expr),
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
            ExprType::array(common_type(args.iter().map(|arg| arg.as_ref()), typer), 1)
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
            a @ ExprType::Builtin(Integer | Real | Decimal | Numeric),
            b @ ExprType::Builtin(Integer | Real | Decimal | Numeric),
        ) => arithmetic_type(&sqlite_operand_type(a), &sqlite_operand_type(b)),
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
        ExprType::Builtin(BuiltinType::Decimal) => ty,
        ExprType::Builtin(_)
        | ExprType::Custom { .. }
        | ExprType::Array { .. }
        | ExprType::Untyped
        | ExprType::Null
        | ExprType::Unknown
        | ExprType::NotKnownYet
        | ExprType::RowValue
        | ExprType::Record { .. } => arithmetic_type(
            &ExprType::Builtin(BuiltinType::Integer),
            &sqlite_operand_type(ty),
        ),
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

/// The result of SQLite's arithmetic: `INTEGER + INTEGER` is an integer, an
/// integer or real mixed with a real is a real, and any other mix of built-in
/// values is some number. With an array, a row value or an unknown value on
/// either side the result is unknown. Otherwise, with a value whose type is
/// not known yet on either side, the result's type is not known yet either.
fn arithmetic_type(lhs: &ExprType, rhs: &ExprType) -> ExprType {
    use BuiltinType::{Integer, Numeric, Real};
    let is_custom_or_decimal = |ty: &ExprType| {
        matches!(
            ty,
            ExprType::Custom { .. } | ExprType::Builtin(BuiltinType::Decimal)
        )
    };
    assert!(
        !is_custom_or_decimal(lhs) && !is_custom_or_decimal(rhs),
        "operands of SQLite arithmetic must be typed as SQLite sees them first"
    );
    let has_no_number_type = |ty: &ExprType| {
        matches!(
            ty,
            ExprType::Array { .. }
                | ExprType::RowValue
                | ExprType::Record { .. }
                | ExprType::Unknown
        )
    };
    if has_no_number_type(lhs) || has_no_number_type(rhs) {
        return ExprType::Unknown;
    }
    if matches!(lhs, ExprType::NotKnownYet) || matches!(rhs, ExprType::NotKnownYet) {
        return ExprType::NotKnownYet;
    }
    ExprType::Builtin(match (lhs, rhs) {
        (ExprType::Builtin(Integer), ExprType::Builtin(Integer)) => Integer,
        (ExprType::Builtin(Integer | Real), ExprType::Builtin(Integer | Real)) => Real,
        _ => Numeric,
    })
}

/// The type an operand has for SQLite's own arithmetic. A custom value that no
/// function of its type runs goes to SQLite's operator as the kind of value its
/// type stores: `smallint * 2` is an integer. A decimal written in the
/// statement is a REAL to SQLite.
fn sqlite_operand_type(ty: ExprType) -> ExprType {
    operand_type(ty, stored_type)
}

/// The type an operand has for SQLite's own arithmetic, where `custom_type`
/// gives the type of a custom value.
fn operand_type(ty: ExprType, custom_type: impl FnOnce(&TypeDef) -> ExprType) -> ExprType {
    match &ty {
        ExprType::Custom { type_def, .. } => custom_type(type_def),
        ExprType::Builtin(BuiltinType::Decimal) => ExprType::Builtin(BuiltinType::Real),
        ExprType::Builtin(BuiltinType::Boolean) => ExprType::Builtin(BuiltinType::Integer),
        ExprType::Builtin(_)
        | ExprType::Array { .. }
        | ExprType::Untyped
        | ExprType::Null
        | ExprType::Unknown
        | ExprType::NotKnownYet
        | ExprType::RowValue
        | ExprType::Record { .. } => ty,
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

#[allow(
    dead_code,
    reason = "the ports of PostgreSQL's functions have no caller until a later pull request of the stack wires them into the frontend"
)]
mod builtins;
#[allow(
    dead_code,
    reason = "the ports of PostgreSQL's functions have no caller until a later pull request of the stack wires them into the frontend"
)]
mod catalog;
#[allow(
    dead_code,
    reason = "the typer has no caller until a later pull request of the stack switches the frontend to it"
)]
mod coerce;
#[allow(
    dead_code,
    reason = "the typer has no caller until a later pull request of the stack switches the frontend to it"
)]
mod collate;
#[allow(
    dead_code,
    reason = "the typer has no caller until a later pull request of the stack switches the frontend to it"
)]
mod env;
#[allow(
    dead_code,
    reason = "the typer has no caller until a later pull request of the stack switches the frontend to it"
)]
mod error;
#[allow(
    dead_code,
    reason = "the typer has no caller until a later pull request of the stack switches the frontend to it"
)]
mod expr;
#[allow(
    dead_code,
    reason = "the typer has no caller until a later pull request of the stack switches the frontend to it"
)]
mod func;
#[allow(
    dead_code,
    reason = "the typer has no caller until a later pull request of the stack switches the frontend to it"
)]
mod funcapi;
#[allow(
    dead_code,
    reason = "the typer has no caller until a later pull request of the stack switches the frontend to it"
)]
mod keywords;
#[allow(
    dead_code,
    reason = "the typer has no caller until a later pull request of the stack switches the frontend to it"
)]
mod lsyscache;
#[allow(
    dead_code,
    reason = "the typer has no caller until a later pull request of the stack switches the frontend to it"
)]
mod namespace;
#[allow(
    dead_code,
    reason = "the typer has no caller until a later pull request of the stack switches the frontend to it"
)]
mod nodes;
#[allow(
    dead_code,
    reason = "the typer has no caller until a later pull request of the stack switches the frontend to it"
)]
mod oids;
#[allow(
    dead_code,
    reason = "the typer has no caller until a later pull request of the stack switches the frontend to it"
)]
mod oper;
#[allow(
    dead_code,
    reason = "the typer has no caller until a later pull request of the stack switches the frontend to it"
)]
mod parse_type;
#[allow(
    dead_code,
    reason = "the typer has no caller until a later pull request of the stack switches the frontend to it"
)]
mod pg_proc;
#[allow(
    dead_code,
    reason = "the typer has no caller until a later pull request of the stack switches the frontend to it"
)]
mod ruleutils;
#[allow(
    dead_code,
    reason = "the typer has no caller until a later pull request of the stack switches the frontend to it"
)]
mod statement;
#[allow(
    dead_code,
    reason = "the typer has no caller until a later pull request of the stack switches the frontend to it"
)]
mod subscript;
#[allow(
    dead_code,
    reason = "the typer has no caller until a later pull request of the stack switches the frontend to it"
)]
mod tablecmds;
#[allow(
    dead_code,
    reason = "the typer has no caller until a later pull request of the stack switches the frontend to it"
)]
mod typcache;
#[allow(
    dead_code,
    reason = "the typer has no caller until a later pull request of the stack switches the frontend to it"
)]
mod typer;

pub(crate) use builtins::Builtins;
pub(crate) use catalog::AggregateRow;
pub(crate) use catalog::Catalog;
#[allow(
    unused_imports,
    reason = "the typer has no caller until a later pull request of the stack switches the frontend to it"
)]
pub(crate) use catalog::Oid;
pub(crate) use catalog::ProcRow;
pub(crate) use catalog::TypeRow;
#[allow(
    unused_imports,
    reason = "the typer has no caller until a later pull request of the stack switches the frontend to it"
)]
pub(crate) use coerce::CoercionContext;
#[allow(
    unused_imports,
    reason = "the typer has no caller until a later pull request of the stack switches the frontend to it"
)]
pub(crate) use env::Environment;
#[allow(
    unused_imports,
    reason = "the typer has no caller until a later pull request of the stack switches the frontend to it"
)]
pub(crate) use error::{Error, Result};
#[allow(
    unused_imports,
    reason = "the typer has no caller until a later pull request of the stack switches the frontend to it"
)]
pub(crate) use namespace::SearchPath;
#[allow(
    unused_imports,
    reason = "the typer has no caller until a later pull request of the stack switches the frontend to it"
)]
pub(crate) use tablecmds::ForeignKeyOperators;
#[allow(
    unused_imports,
    reason = "the typer has no caller until a later pull request of the stack switches the frontend to it"
)]
pub(crate) use typer::{StatementTyper, Typer};

#[cfg(test)]
mod tests;
