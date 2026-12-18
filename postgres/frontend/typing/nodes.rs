// Translated from PostgreSQL 18.4, src/backend/nodes/nodeFuncs.c and src/backend/nodes/makefuncs.c. See licenses/postgres-license.md.

//! What a typed expression node says of itself: its type, its type modifier
//! and its collation (`nodeFuncs.c`), and the constructors of the nodes that
//! the typer writes.

use turso_ast::{
    self as ast, BoundTypes, CoercionForm, CollationId, Datum, DialectType, Expr, Operator,
    SubqueryType, TypeId, TypeMod, Typed, UnaryOperator,
};

use crate::typing::catalog::Oid;
use crate::typing::error::{Error, Result};
use crate::typing::oids::*;

/// Wraps a typed node as an expression.
pub(super) fn typed(node: Typed) -> Expr {
    Expr::Typed(Box::new(node))
}

/// A type and a modifier as the AST writes them.
pub(super) fn dialect_type(typid: Oid, typmod: i32) -> DialectType {
    DialectType {
        id: TypeId(typid),
        modifier: TypeMod(typmod),
    }
}

/// `makeConst` for a value that is not NULL.
pub(super) fn make_const(typid: Oid, typmod: i32, collation: Oid, value: Datum) -> Expr {
    typed(Typed::Const {
        value,
        ty: dialect_type(typid, typmod),
        collation: CollationId(collation),
    })
}

/// A constant of type int4, as `makeConst(INT4OID, -1, InvalidOid, ...,
/// Int32GetDatum(value))` writes it.
pub(super) fn make_int4_const(value: i32) -> Expr {
    make_const(INT4OID, -1, INVALID_OID, Datum::Integer(i64::from(value)))
}

/// `makeBoolConst` for a value that is not NULL.
pub(super) fn make_bool_const(value: bool) -> Expr {
    make_const(BOOLOID, -1, INVALID_OID, Datum::Integer(i64::from(value)))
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

/// The typed node of `expr`, when it is one.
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

/// The error of `exprType` and its siblings for a node that has no type.
pub(super) fn unrecognized(expr: &Expr) -> Error {
    // FIXME(pg-typed-call): a call of a window function or of a
    // set-returning function is a WindowFunc or a FuncExpr in PostgreSQL,
    // with the type of its result. The typed tree has no node for them: the
    // call stays a call node of the engine, which has no type.
    if matches!(
        expr,
        Expr::FunctionCall { .. } | Expr::FunctionCallStar { .. }
    ) {
        return Error::unsupported(
            "a window function call or a set-returning function call is not supported in this place",
        );
    }
    let name: &'static str = expr.into();
    Error::internal(format!("unrecognized node type: {name}"))
}

/// `expression_returns_set`: whether the value of `expr` is a set of rows.
// FIXME(pg-typed-call): PostgreSQL searches `expr` for a FuncExpr or an
// OpExpr that returns a set. The typed tree has no node that returns a set:
// the call of a set-returning function stays a call node of the engine, which
// [unrecognized] refuses, and `make_op` refuses a set-returning operator. So
// no expression that has a type returns a set.
pub(super) fn expression_returns_set(_expr: &Expr) -> bool {
    false
}

/// `exprType`: the type of the value of a typed expression.
pub(super) fn expr_type(cx: &dyn BoundTypes, expr: &Expr) -> Result<Oid> {
    Ok(match expr {
        Expr::Column { table, column, .. } => cx.column_type(*table, *column).ty.id.0,
        Expr::Binary(_, Operator::And | Operator::Or, _)
        | Expr::Unary(UnaryOperator::Not, _)
        | Expr::IsNull(_)
        | Expr::NotNull(_) => BOOLOID,
        Expr::SubqueryResult {
            subquery_id,
            query_type,
            ..
        } => match query_type {
            SubqueryType::RowValue { column, .. } => {
                sublink_column(cx, *subquery_id, *column)?.ty.id.0
            }
            // The column that an ARRAY sublink collects: the
            // Typed::ArraySubLink around it has the array type.
            SubqueryType::Array { .. } => sublink_column(cx, *subquery_id, 0)?.ty.id.0,
            SubqueryType::Exists { .. } | SubqueryType::In { .. } => BOOLOID,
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
            | Typed::SubscriptingRef { result, .. } => result.id.0,
            Typed::Op { result, .. } => result.0,
            Typed::CoerceViaIo { ty, .. }
            | Typed::CoerceToDomain { ty, .. }
            | Typed::Case { ty, .. }
            | Typed::Array { ty, .. }
            | Typed::Row { ty, .. }
            | Typed::Coalesce { ty, .. }
            | Typed::MinMax { ty, .. }
            | Typed::ArraySubLink { ty, .. } => ty.0,
            Typed::Collate { arg, .. } => expr_type(cx, arg)?,
            // The node is the FuncExpr or OpExpr of parse analysis.
            Typed::InlinableCall { call, body: _ } => expr_type(cx, call)?,
            Typed::DistinctFrom { .. }
            | Typed::ScalarArrayOp { .. }
            | Typed::BooleanTest { .. }
            | Typed::RowNullTest { .. } => BOOLOID,
        },
        _ => return Err(unrecognized(expr)),
    })
}

/// `exprTypmod`: the type modifier of the value of a typed expression, or
/// -1 when the expression gives none.
pub(super) fn expr_typmod(cx: &dyn BoundTypes, expr: &Expr) -> Result<i32> {
    Ok(match expr {
        Expr::Column { table, column, .. } => cx.column_type(*table, *column).ty.modifier.0,
        Expr::SubqueryResult {
            subquery_id,
            query_type: SubqueryType::RowValue { column, .. },
            ..
        } => sublink_column(cx, *subquery_id, *column)?.ty.modifier.0,
        Expr::SubqueryResult {
            subquery_id,
            query_type: SubqueryType::Array { .. },
            ..
        } => sublink_column(cx, *subquery_id, 0)?.ty.modifier.0,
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
            // A function node has a modifier only when it is a length
            // coercion (exprIsLengthCoercion). The typer writes the modifier
            // of the coercion into the node when it builds the node.
            Typed::Func { result, .. } => result.modifier.0,
            Typed::NullIf { left, .. } => expr_typmod(cx, left)?,
            Typed::Collate { arg, .. } => expr_typmod(cx, arg)?,
            Typed::InlinableCall { call, body: _ } => expr_typmod(cx, call)?,
            // The modifier of the first column of the subquery, as for an
            // EXPR sublink.
            Typed::ArraySubLink { subquery, .. } => expr_typmod(cx, subquery)?,
            Typed::Case {
                ty, whens, default, ..
            } => {
                // The modifier that the default and every result share.
                let Some(default) = default else {
                    return Ok(-1);
                };
                let mut results = std::iter::once(default).chain(whens.iter().map(|when| &when.1));
                common_typmod(cx, ty.0, &mut results)?
            }
            Typed::Array {
                ty,
                element,
                elements,
                multidims,
                ..
            } => {
                let commontype = if *multidims { ty.0 } else { element.0 };
                common_typmod(cx, commontype, &mut elements.iter())?
            }
            Typed::Coalesce { ty, args, .. } | Typed::MinMax { ty, args, .. } => {
                common_typmod(cx, ty.0, &mut args.iter())?
            }
            Typed::Op { .. }
            | Typed::Aggregate { .. }
            | Typed::DistinctFrom { .. }
            | Typed::ScalarArrayOp { .. }
            | Typed::CoerceViaIo { .. }
            | Typed::Row { .. }
            | Typed::BooleanTest { .. }
            | Typed::RowNullTest { .. } => -1,
            // PostgreSQL gives a domain no modifier (coerce_to_domain).
            Typed::CoerceToDomain { .. } => -1,
        },
        _ => -1,
    })
}

/// The modifier that all of `exprs` have with type `commontype`, or -1: the
/// rule of `exprTypmod` for CASE, ARRAY, COALESCE, GREATEST and LEAST.
fn common_typmod(
    cx: &dyn BoundTypes,
    commontype: Oid,
    exprs: &mut dyn Iterator<Item = &Expr>,
) -> Result<i32> {
    let Some(first) = exprs.next() else {
        return Ok(-1);
    };
    if expr_type(cx, first)? != commontype {
        return Ok(-1);
    }
    let typmod = expr_typmod(cx, first)?;
    if typmod < 0 {
        return Ok(-1);
    }
    for expr in exprs {
        if expr_type(cx, expr)? != commontype || expr_typmod(cx, expr)? != typmod {
            return Ok(-1);
        }
    }
    Ok(typmod)
}

/// `exprCollation`: the collation of the value of a typed expression, or 0
/// for a value of a type that has none.
pub(super) fn expr_collation(cx: &dyn BoundTypes, expr: &Expr) -> Result<Oid> {
    Ok(match expr {
        Expr::Column { table, column, .. } => cx.column_type(*table, *column).collation.0,
        Expr::Binary(_, Operator::And | Operator::Or, _)
        | Expr::Unary(UnaryOperator::Not, _)
        | Expr::IsNull(_)
        | Expr::NotNull(_) => INVALID_OID,
        Expr::SubqueryResult {
            subquery_id,
            query_type,
            ..
        } => match query_type {
            SubqueryType::RowValue { column, .. } => {
                sublink_column(cx, *subquery_id, *column)?.collation.0
            }
            SubqueryType::Array { .. } => sublink_column(cx, *subquery_id, 0)?.collation.0,
            SubqueryType::Exists { .. } | SubqueryType::In { .. } => INVALID_OID,
        },
        Expr::Typed(node) => match &**node {
            Typed::Const { collation, .. }
            | Typed::Param { collation, .. }
            | Typed::ExecParam { collation, .. }
            | Typed::Func { collation, .. }
            | Typed::Aggregate { collation, .. }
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
            | Typed::BooleanTest { .. }
            | Typed::RowNullTest { .. } => INVALID_OID,
        },
        _ => return Err(unrecognized(expr)),
    })
}

/// The result column of a subquery that an `Expr::SubqueryResult` reads
/// (the first target entry of a SubLink's query, or the column that a split
/// row value names).
fn sublink_column(
    cx: &dyn BoundTypes,
    subquery_id: ast::TableInternalId,
    column: usize,
) -> Result<ast::ValueType> {
    cx.subquery_columns(subquery_id)
        .get(column)
        .copied()
        .ok_or_else(|| Error::internal("subquery has too few columns"))
}

/// `applyRelabelType` with `overwrite_ok`: gives `arg` the type, modifier
/// and collation, without a second RelabelType over an existing one.
pub(super) fn apply_relabel_type(
    cx: &dyn BoundTypes,
    mut arg: Expr,
    rtype: Oid,
    rtypmod: i32,
    rcollid: Oid,
    rformat: CoercionForm,
) -> Result<Expr> {
    // Strip the RelabelType nodes that the new one makes useless.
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
            // A constant takes the new type in place.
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

/// Calls `visit` on each direct sub-expression of a node of a typed tree
/// (`expression_tree_walker`). The query of a subquery is not a
/// sub-expression.
pub(super) fn for_each_child<'a>(expr: &'a Expr, visit: &mut dyn FnMut(&'a Expr)) {
    match expr {
        Expr::Binary(left, _, right) => {
            visit(left);
            visit(right);
        }
        Expr::Unary(_, arg) | Expr::IsNull(arg) | Expr::NotNull(arg) => visit(arg),
        Expr::SubqueryResult { lhs: Some(lhs), .. } => visit(lhs),
        Expr::Typed(node) => node.for_each_child(visit),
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
        _ => {}
    }
    Ok(())
}
