// Translated from PostgreSQL 18.4, src/backend/nodes/nodeFuncs.c and src/backend/nodes/makefuncs.c. See licenses/postgres-license.md.

//! Port of nodeFuncs.c and makefuncs.c: a typed node's type, typmod and collation, and
//! constructors for the nodes that the typer writes.

use turso_ast::{
    self as ast, CoercionForm, CollationId, ColumnTypes, Datum, DialectType, Expr, Operator,
    SubqueryType, TypeId, TypeMod, Typed, UnaryOperator,
};

use crate::functions::error::Report;
use crate::functions::lsyscache::{BOOLOID, INT4OID, INT8OID, NAMEOID};
use crate::functions::pg_locale::C_COLLATION_OID;
use crate::functions::INVALID_OID;
use crate::typing::catalog::Oid;
use turso_core::{LimboError, Result};

/// Wraps a typed node as an expression.
pub(super) fn typed(node: Typed) -> Expr {
    Expr::Typed(Box::new(node))
}

/// Returns the AST's [DialectType] for a type oid and typmod.
pub(super) fn dialect_type(typid: Oid, typmod: i32) -> DialectType {
    DialectType {
        id: TypeId(typid),
        modifier: TypeMod(typmod),
    }
}

/// Port of `makeConst`. The value can be NULL.
pub(super) fn make_const_node(typid: Oid, typmod: i32, collation: Oid, value: Datum) -> Expr {
    typed(Typed::Const {
        value,
        ty: dialect_type(typid, typmod),
        collation: CollationId(collation),
    })
}

/// An int4 constant, as `makeConst(INT4OID, ...)` writes it.
pub(super) fn make_int4_const(value: i32) -> Expr {
    make_const_node(INT4OID, -1, INVALID_OID, Datum::Integer(i64::from(value)))
}

/// `makeBoolConst` for a value that is not NULL.
pub(super) fn make_bool_const(value: bool) -> Expr {
    make_const_node(BOOLOID, -1, INVALID_OID, Datum::Integer(i64::from(value)))
}

/// `makeBoolExpr` for AND and OR.
pub(super) fn make_bool_expr(or: bool, left: Expr, right: Expr) -> Expr {
    let operator = if or { Operator::Or } else { Operator::And };
    Expr::Binary(Box::new(left), operator, Box::new(right))
}

/// `makeBoolExpr(NOT_EXPR, ...)`.
pub(super) fn make_not(arg: Expr) -> Expr {
    Expr::Unary(UnaryOperator::Not, Box::new(arg))
}

pub(super) fn as_typed(expr: &Expr) -> Option<&Typed> {
    match expr {
        Expr::Typed(node) => Some(node),
        _ => None,
    }
}

/// `IsA(node, Const)`.
pub(super) fn is_const(expr: &Expr) -> bool {
    matches!(as_typed(expr), Some(Typed::Const { .. }))
}

/// `IsA(node, Param)`.
pub(super) fn is_param(expr: &Expr) -> bool {
    matches!(as_typed(expr), Some(Typed::Param { .. }))
}

/// The `exprType` error for a node that has no type.
pub(super) fn unrecognized(expr: &Expr) -> LimboError {
    // FIXME(pg-typed-call): window and set-returning calls have no typed node. They stay
    // core's untyped call nodes. A typed node for these calls would replace this 0A000 error.
    if matches!(
        expr,
        Expr::FunctionCall { .. } | Expr::FunctionCallStar { .. }
    ) {
        return Report::unsupported(
            "a window function call or a set-returning function call is not supported in this place",
        ).into();
    }
    let name: &'static str = expr.into();
    Report::unsupported(format!("the expression {name} is not supported")).into()
}

/// Port of `expression_returns_set`.
// FIXME(pg-typed-call): hand-codes the result for a tree with no set-returning node.
// Set-returning calls stay core's untyped call nodes, and `make_op` rejects set-returning
// operators. A typed node for a set-returning call replaces this constant false.
pub(super) fn expression_returns_set(_expr: &Expr) -> bool {
    false
}

/// Port of `exprType`.
pub(super) fn expr_type(cx: &dyn ColumnTypes, expr: &Expr) -> Result<Oid> {
    Ok(match expr {
        Expr::Column { table, column, .. } => cx.column_type(*table, *column).ty.id.0,
        Expr::RowId { .. } => INT8OID,
        Expr::Binary(_, Operator::And | Operator::Or, _)
        | Expr::Unary(UnaryOperator::Not, _)
        | Expr::IsNull(_)
        | Expr::NotNull(_) => BOOLOID,
        Expr::SubqueryResult {
            subquery_id,
            query_type,
            ..
        } => match sublink_column(cx, *subquery_id, query_type) {
            // For ARRAY, the column that it collects. The ArraySubLink has the array type.
            Some(column) => column.ty.id.0,
            None => BOOLOID,
        },
        Expr::Typed(node) => match &**node {
            Typed::Const { ty, .. }
            | Typed::Param { ty, .. }
            | Typed::ExecParam { ty, .. }
            | Typed::Relabel { ty, .. }
            | Typed::ArrayCoerce { ty, .. }
            | Typed::CaseTest { ty, .. }
            | Typed::CoerceToDomainValue { ty, .. }
            | Typed::SqlValueFunction { ty, .. } => ty.id.0,
            Typed::Func { result, .. }
            | Typed::NullIf { result, .. }
            | Typed::Aggregate { result, .. }
            | Typed::WindowFunc { result, .. }
            | Typed::SubscriptingRef { result, .. } => result.id.0,
            Typed::Op { result, .. } => result.0,
            Typed::CoerceViaIo { ty, .. }
            | Typed::CoerceToDomain { ty, .. }
            | Typed::Case { ty, .. }
            | Typed::Array { ty, .. }
            | Typed::Row { ty, .. }
            | Typed::WholeRow { ty, .. }
            | Typed::Coalesce { ty, .. }
            | Typed::MinMax { ty, .. }
            | Typed::ArraySubLink { ty, .. } => ty.0,
            Typed::Collate { arg, .. } => expr_type(cx, arg)?,
            Typed::InlinableCall { call, body: _ } => expr_type(cx, call)?,
            Typed::DistinctFrom { .. }
            | Typed::ScalarArrayOp { .. }
            | Typed::BooleanTest { .. }
            | Typed::RowNullTest { .. }
            | Typed::RowCompare { .. } => BOOLOID,
        },
        _ => return Err(unrecognized(expr)),
    })
}

/// Port of `exprTypmod`. Returns -1 when there is none.
pub(super) fn expr_typmod(cx: &dyn ColumnTypes, expr: &Expr) -> Result<i32> {
    Ok(match expr {
        Expr::Column { table, column, .. } => cx.column_type(*table, *column).ty.modifier.0,
        Expr::SubqueryResult {
            subquery_id,
            query_type,
            ..
        } => sublink_column(cx, *subquery_id, query_type).map_or(-1, |column| column.ty.modifier.0),
        Expr::Typed(node) => match &**node {
            Typed::Const { ty, .. }
            | Typed::Param { ty, .. }
            | Typed::ExecParam { ty, .. }
            | Typed::Relabel { ty, .. }
            | Typed::ArrayCoerce { ty, .. }
            | Typed::CaseTest { ty, .. }
            | Typed::CoerceToDomainValue { ty, .. }
            | Typed::SqlValueFunction { ty, .. } => ty.modifier.0,
            Typed::SubscriptingRef { result, .. } => result.modifier.0,
            // Only a length coercion has a typmod. The typer stores it in the node.
            Typed::Func { result, .. } => result.modifier.0,
            Typed::NullIf { left, .. } => expr_typmod(cx, left)?,
            Typed::Collate { arg, .. } => expr_typmod(cx, arg)?,
            Typed::InlinableCall { call, body: _ } => expr_typmod(cx, call)?,
            Typed::ArraySubLink { subquery, .. } => expr_typmod(cx, subquery)?,
            Typed::Case {
                ty, whens, default, ..
            } => {
                let Some(default) = default else {
                    return Ok(-1);
                };
                let results = std::iter::once(default).chain(whens.iter().map(|when| &when.1));
                select_common_typmod(ty.0, results.map(|result| (cx, result)))?
            }
            Typed::Array {
                ty,
                element,
                elements,
                multidims,
                ..
            } => {
                let commontype = if *multidims { ty.0 } else { element.0 };
                select_common_typmod(commontype, elements.iter().map(|element| (cx, element)))?
            }
            Typed::Coalesce { ty, args, .. } | Typed::MinMax { ty, args, .. } => {
                select_common_typmod(ty.0, args.iter().map(|arg| (cx, arg)))?
            }
            Typed::Op { .. }
            | Typed::Aggregate { .. }
            | Typed::WindowFunc { .. }
            | Typed::DistinctFrom { .. }
            | Typed::ScalarArrayOp { .. }
            | Typed::CoerceViaIo { .. }
            | Typed::Row { .. }
            | Typed::WholeRow { .. }
            | Typed::BooleanTest { .. }
            | Typed::RowNullTest { .. }
            | Typed::RowCompare { .. } => -1,
            Typed::CoerceToDomain { .. } => -1,
        },
        _ => -1,
    })
}

/// Port of `select_common_typmod`: the typmod that all inputs of type `common_type` share,
/// or -1. Each input is read with its own columns.
pub(super) fn select_common_typmod<'c, 'e>(
    common_type: Oid,
    inputs: impl IntoIterator<Item = (&'c dyn ColumnTypes, &'e Expr)>,
) -> Result<i32> {
    let mut result = None;
    for (cx, expr) in inputs {
        if expr_type(cx, expr)? != common_type {
            return Ok(-1);
        }
        let typmod = expr_typmod(cx, expr)?;
        if *result.get_or_insert(typmod) != typmod {
            return Ok(-1);
        }
    }
    Ok(result.unwrap_or(-1))
}

/// Port of `exprCollation`. 0 when the type has none.
pub(super) fn expr_collation(cx: &dyn ColumnTypes, expr: &Expr) -> Result<Oid> {
    Ok(match expr {
        Expr::Column { table, column, .. } => cx.column_type(*table, *column).collation.0,
        Expr::Binary(_, Operator::And | Operator::Or, _)
        | Expr::Unary(UnaryOperator::Not, _)
        | Expr::IsNull(_)
        | Expr::NotNull(_)
        | Expr::RowId { .. } => INVALID_OID,
        Expr::SubqueryResult {
            subquery_id,
            query_type,
            ..
        } => sublink_column(cx, *subquery_id, query_type)
            .map_or(INVALID_OID, |column| column.collation.0),
        Expr::Typed(node) => match &**node {
            Typed::Const { collation, .. }
            | Typed::Param { collation, .. }
            | Typed::ExecParam { collation, .. }
            | Typed::Func { collation, .. }
            | Typed::Aggregate { collation, .. }
            | Typed::WindowFunc { collation, .. }
            | Typed::Op { collation, .. }
            | Typed::NullIf { collation, .. }
            | Typed::Relabel { collation, .. }
            | Typed::CoerceViaIo { collation, .. }
            | Typed::ArrayCoerce { collation, .. }
            | Typed::Collate { collation, .. }
            | Typed::Case { collation, .. }
            | Typed::CaseTest { collation, .. }
            | Typed::CoerceToDomain { collation, .. }
            | Typed::CoerceToDomainValue { collation, .. }
            | Typed::Array { collation, .. }
            | Typed::Coalesce { collation, .. }
            | Typed::MinMax { collation, .. }
            | Typed::SubscriptingRef { collation, .. }
            | Typed::ArraySubLink { collation, .. } => collation.0,
            Typed::InlinableCall { call, body: _ } => expr_collation(cx, call)?,
            Typed::SqlValueFunction { ty, .. } => {
                if ty.id.0 == NAMEOID {
                    C_COLLATION_OID
                } else {
                    INVALID_OID
                }
            }
            Typed::DistinctFrom { .. }
            | Typed::ScalarArrayOp { .. }
            | Typed::Row { .. }
            | Typed::WholeRow { .. }
            | Typed::BooleanTest { .. }
            | Typed::RowNullTest { .. }
            | Typed::RowCompare { .. } => INVALID_OID,
        },
        _ => return Err(unrecognized(expr)),
    })
}

/// The subquery result column that an `Expr::SubqueryResult` reads. None for EXISTS and IN,
/// which return a boolean.
pub(super) fn sublink_column(
    cx: &dyn ColumnTypes,
    subquery_id: ast::TableInternalId,
    query_type: &SubqueryType,
) -> Option<ast::ValueType> {
    let column = match query_type {
        SubqueryType::RowValue { column, .. } => *column,
        SubqueryType::Array { .. } => 0,
        SubqueryType::Exists { .. } | SubqueryType::In { .. } => return None,
    };
    Some(
        *cx.subquery_columns(subquery_id)
            .get(column)
            .expect("core gives a subquery all the columns that a node reads"),
    )
}

/// Port of `applyRelabelType` with `overwrite_ok`.
pub(super) fn apply_relabel_type(
    cx: &dyn ColumnTypes,
    mut arg: Expr,
    rtype: Oid,
    rtypmod: i32,
    rcollid: Oid,
    rformat: CoercionForm,
) -> Result<Expr> {
    loop {
        match arg {
            Expr::Typed(node) if matches!(*node, Typed::Relabel { .. }) => {
                let Typed::Relabel { arg: inner, .. } = *node else {
                    unreachable!("the guard matched a Relabel");
                };
                arg = inner;
            }
            other => {
                arg = other;
                break;
            }
        }
    }
    if let Expr::Typed(node) = &mut arg {
        if let Typed::Const { ty, collation, .. } = &mut **node {
            *ty = dialect_type(rtype, rtypmod);
            *collation = CollationId(rcollid);
            return Ok(arg);
        }
    }
    if expr_type(cx, &arg)? == rtype
        && expr_typmod(cx, &arg)? == rtypmod
        && expr_collation(cx, &arg)? == rcollid
    {
        return Ok(arg);
    }
    Ok(typed(Typed::Relabel {
        arg,
        ty: dialect_type(rtype, rtypmod),
        collation: CollationId(rcollid),
        format: rformat,
    }))
}

/// Calls `visit` on each direct child of a typed tree's node (`expression_tree_walker`).
/// A subquery's query is not a child. A window or set-returning call stays core's call node,
/// and its arguments and FILTER are its children, as those of WindowFunc and FuncExpr are.
pub(super) fn for_each_child<'a>(expr: &'a Expr, visit: &mut dyn FnMut(&'a Expr)) {
    match expr {
        Expr::Binary(left, _, right) => {
            visit(left);
            visit(right);
        }
        Expr::Unary(_, arg) | Expr::IsNull(arg) | Expr::NotNull(arg) => visit(arg),
        Expr::SubqueryResult { lhs: Some(lhs), .. } => visit(lhs),
        Expr::Typed(node) => node.for_each_child(visit),
        Expr::FunctionCall {
            args, filter_over, ..
        } => {
            args.iter().for_each(|arg| visit(arg));
            if let Some(filter) = &filter_over.filter_clause {
                visit(filter);
            }
        }
        Expr::FunctionCallStar { filter_over, .. } => {
            if let Some(filter) = &filter_over.filter_clause {
                visit(filter);
            }
        }
        // The other kinds in a typed tree are leaves: a column, DEFAULT, or a subquery with
        // no left operand.
        _ => {}
    }
}

/// [for_each_child] with mutable sub-expressions.
pub(super) fn for_each_child_mut<'a>(
    expr: &'a mut Expr,
    visit: &mut dyn FnMut(&'a mut Expr) -> Result<()>,
) -> Result<()> {
    match expr {
        Expr::Binary(left, _, right) => {
            visit(left)?;
            visit(right)?;
        }
        Expr::Unary(_, arg) | Expr::IsNull(arg) | Expr::NotNull(arg) => visit(arg)?,
        Expr::SubqueryResult { lhs: Some(lhs), .. } => visit(lhs)?,
        Expr::Typed(node) => node.for_each_child_mut(visit)?,
        Expr::FunctionCall {
            args, filter_over, ..
        } => {
            for arg in args.iter_mut() {
                visit(arg)?;
            }
            if let Some(filter) = &mut filter_over.filter_clause {
                visit(filter)?;
            }
        }
        Expr::FunctionCallStar { filter_over, .. } => {
            if let Some(filter) = &mut filter_over.filter_clause {
                visit(filter)?;
            }
        }
        // The other kinds in a typed tree are leaves, as in [for_each_child].
        _ => {}
    }
    Ok(())
}
