//! The type of an expression, by the rules of SQLite.

use turso_core::ast;
use turso_core::dialect::{
    cast_type, first_and_third_arguments, iif_values, literal_default_value, BuiltinType, ExprType,
    ExprTyper,
};
use turso_core::function::{AggFunc, Func, ResultType, ReturnType, ScalarFunc, WindowFunc};

/// The type of `expr`. `expr` has no parentheses, unary plus or COLLATE around it.
pub fn type_of(expr: &ast::Expr, typer: &ExprTyper) -> ExprType {
    match expr {
        ast::Expr::Literal(literal) => literal_type(literal),
        ast::Expr::Column { table, column, .. } => typer
            .column_reference_type(*table, *column)
            .unwrap_or_else(|| typer.affinity_type(expr)),
        ast::Expr::RowId { .. } => ExprType::Builtin(BuiltinType::Integer),
        ast::Expr::Register { .. } | ast::Expr::Parameter(_) => typer
            .register_column_type(expr)
            .unwrap_or_else(|| typer.affinity_type(expr)),
        ast::Expr::Cast {
            type_name: Some(type_name),
            ..
        } => cast_type(type_name, typer.schema()),
        ast::Expr::Unary(op, inner) => match op {
            ast::UnaryOperator::Not => ExprType::Builtin(BuiltinType::Boolean),
            ast::UnaryOperator::BitwiseNot => ExprType::Builtin(BuiltinType::Integer),
            ast::UnaryOperator::Negative => negated_type(typer.type_of(inner)),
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
        ast::Expr::FunctionCall { name, args, .. } => function_type(name, args, typer),
        ast::Expr::TypedConst { .. } | ast::Expr::TypedCall { .. } => {
            unreachable!("SQLite does not construct typed nodes")
        }
        ast::Expr::Typed(_) | ast::Expr::Unresolved(_) => {
            unreachable!("SQLite does not construct typed or unresolved nodes")
        }
        ast::Expr::SubqueryResult {
            query_type: ast::SubqueryType::Array { .. },
            ..
        } => unreachable!("SQLite has no ARRAY sublink"),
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
        ast::Expr::FieldAccess { .. } => ExprType::Unknown,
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
        } => ExprType::Builtin(BuiltinType::Boolean),
        // `x REGEXP p` calls regexp(p, x), which an extension may define.
        ast::Expr::Like {
            op: ast::LikeOperator::Regexp,
            lhs,
            rhs,
            ..
        } => function_type(
            &ast::Name::exact(String::from("regexp")),
            &[rhs.clone(), lhs.clone()],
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

fn literal_type(literal: &ast::Literal) -> ExprType {
    match literal {
        ast::Literal::Null => ExprType::Null,
        ast::Literal::String(_) => ExprType::Untyped,
        ast::Literal::Blob(_) => ExprType::Builtin(BuiltinType::Blob),
        ast::Literal::True | ast::Literal::False => ExprType::Builtin(BuiltinType::Boolean),
        _ => match literal_default_value(literal).map(|v| v.value_type()) {
            Ok(turso_core::types::ValueType::Integer) => ExprType::Builtin(BuiltinType::Integer),
            Ok(turso_core::types::ValueType::Float) => ExprType::Builtin(BuiltinType::Decimal),
            Ok(turso_core::types::ValueType::Text) => ExprType::Builtin(BuiltinType::Text),
            _ => ExprType::Builtin(BuiltinType::Any),
        },
    }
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
        | Operator::Modulus => arithmetic_type(
            &sqlite_operand_type(typer.type_of(lhs)),
            &sqlite_operand_type(typer.type_of(rhs)),
        ),
        Operator::BitwiseAnd | Operator::BitwiseOr | Operator::LeftShift | Operator::RightShift => {
            ExprType::Builtin(BuiltinType::Integer)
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
        | Operator::ArrayOverlap => ExprType::Builtin(BuiltinType::Boolean),
        // `||` joins arrays when either side is an array.
        Operator::Concat => {
            let lhs = typer.type_of(lhs);
            if lhs.is_array() {
                return lhs;
            }
            let rhs = typer.type_of(rhs);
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

fn function_type(name: &ast::Name, args: &[Box<ast::Expr>], typer: &ExprTyper) -> ExprType {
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
        ResultType::Argument(index) => args.get(index).map_or(any, |arg| typer.type_of(arg)),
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
            Some(ExprType::Array {
                element,
                dimensions,
            }) => ExprType::array(*element, dimensions - 1),
            _ => any,
        },
        ResultType::Unknown => any,
    }
}

/// The type of a call to a function that declares the type it returns.
fn declared_return_type(
    return_type: ReturnType,
    args: &[Box<ast::Expr>],
    typer: &ExprTyper,
) -> ExprType {
    match return_type {
        ReturnType::Integer => ExprType::Builtin(BuiltinType::Integer),
        ReturnType::Boolean => ExprType::Builtin(BuiltinType::Boolean),
        ReturnType::Real => ExprType::Builtin(BuiltinType::Real),
        ReturnType::Text => ExprType::Builtin(BuiltinType::Text),
        ReturnType::Blob => ExprType::Builtin(BuiltinType::Blob),
        ReturnType::Custom(_) => ExprType::Unknown,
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
/// branches of a CASE or the arguments of COALESCE.
///
/// NULLs don't count. An array wins over anything else. Two arrays give an
/// array of the common type of their elements, where elements of unknown type
/// take the other array's element type. Numbers widen as in arithmetic, except
/// that a decimal written in the statement mixed with an integer stays a
/// decimal. String literals count as text. Any other mix is `Any`.
fn common_type<'e>(exprs: impl Iterator<Item = &'e ast::Expr>, typer: &ExprTyper) -> ExprType {
    let exprs: Vec<&ast::Expr> = exprs.collect();
    // The type of each expression is computed one time. A CASE in a branch of
    // a CASE computes the types of its own branches, so a second computation
    // would double the work at each level of nesting.
    let types: Vec<ExprType> = exprs.iter().map(|expr| typer.type_of(expr)).collect();
    if let Some(ty) = typer.chosen_common_type(&exprs, &types) {
        return ty;
    }
    common_of_types(types.into_iter())
}

fn common_of_types(types: impl Iterator<Item = ExprType>) -> ExprType {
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
            ) => ExprType::array(common_element_type(*a, *b), a_dimensions.max(b_dimensions)),
            (Some(common @ ExprType::Array { .. }), _) => common,
            (_, ty @ ExprType::Array { .. }) => ty,
            (Some(common), ty) => common_scalar_type(common, ty),
        });
    }
    common.unwrap_or(ExprType::Null)
}

fn common_element_type(a: ExprType, b: ExprType) -> ExprType {
    match (a, b) {
        (a, b) if a.is_unknown_element() => b,
        (a, b) if b.is_unknown_element() => a,
        (a, b) => common_scalar_type(a, b),
    }
}

fn common_scalar_type(a: ExprType, b: ExprType) -> ExprType {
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
        // Mixed with another type it is an integer, as it is to SQLite:
        // `CASE WHEN c THEN a < b ELSE 5 END`.
        (ExprType::Builtin(BuiltinType::Boolean), other)
        | (other, ExprType::Builtin(BuiltinType::Boolean)) => {
            common_scalar_type(ExprType::Builtin(Integer), other)
        }
        (ExprType::Builtin(Decimal), ExprType::Builtin(Integer))
        | (ExprType::Builtin(Integer), ExprType::Builtin(Decimal)) => ExprType::Builtin(Decimal),
        (
            a @ ExprType::Builtin(Integer | Real | Decimal | Numeric),
            b @ ExprType::Builtin(Integer | Real | Decimal | Numeric),
        ) => arithmetic_type(&sqlite_operand_type(a), &sqlite_operand_type(b)),
        _ => ExprType::Builtin(BuiltinType::Any),
    }
}

/// The type of `-x` and `abs(x)`. Negating a decimal written in the statement
/// gives a decimal, as `-0.5` is one.
fn negated_type(ty: ExprType) -> ExprType {
    match ty {
        ExprType::Builtin(BuiltinType::Decimal) => ty,
        ty => arithmetic_type(
            &ExprType::Builtin(BuiltinType::Integer),
            &sqlite_operand_type(ty),
        ),
    }
}

/// The result of SQLite's arithmetic: `INTEGER + INTEGER` is an integer, an
/// integer or real mixed with a real is a real, and any other mix of built-in
/// values is some number. With an array, a row value or an unknown value on
/// either side the result is unknown. Otherwise, with a value whose type is
/// not known yet on either side, the result's type is not known yet either.
fn arithmetic_type(lhs: &ExprType, rhs: &ExprType) -> ExprType {
    use BuiltinType::{Integer, Numeric, Real};
    let is_decimal = |ty: &ExprType| matches!(ty, ExprType::Builtin(BuiltinType::Decimal));
    assert!(
        !is_decimal(lhs) && !is_decimal(rhs),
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

/// The type an operand has for SQLite's own arithmetic. A decimal written in
/// the statement is a REAL to SQLite.
fn sqlite_operand_type(ty: ExprType) -> ExprType {
    match ty {
        ExprType::Builtin(BuiltinType::Decimal) => ExprType::Builtin(BuiltinType::Real),
        ExprType::Builtin(BuiltinType::Boolean) => ExprType::Builtin(BuiltinType::Integer),
        ty => ty,
    }
}
