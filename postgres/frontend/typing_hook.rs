//! `DialectTyping::type_expr` for PostgreSQL.

use turso_core::{ast, walk_expr_mut, Result, WalkControl};
use turso_pg_parser::sqlstate::SQLSTATE_DATATYPE_MISMATCH;
use turso_pg_typing::resolve::Catalog as ResolverCatalog;
use turso_pg_typing::{Builtins, CastRow, Catalog, Error, FunctionRow, OperatorRow};

use crate::catalog::TypingMode;
use crate::function_resolution::resolve_error;
use crate::resolve::PgCatalog;

/// Types `expr` with the PostgreSQL 18 typer. If the typer can't type all of
/// `expr`, strict `typing` refuses `expr`, and fallback `typing` types each
/// operator and cast in `expr` that the typer can type.
///
/// PostgreSQL types an operator or a cast from its operands only
/// (transformExpr works from the leaves up). A string literal or a parameter
/// is the exception: it gets its type from where it is used. The typer types
/// neither, so a subexpression that it types has the type that PostgreSQL
/// gives it in any place.
///
/// An expression that PostgreSQL rejects fails with the error of PostgreSQL in
/// both modes.
pub(crate) fn type_expr(
    expr: &mut ast::Expr,
    context: &dyn ast::TypingContext,
    typing: TypingMode,
) -> Result<()> {
    match turso_pg_typing::type_expr(expr, &RegisteredNames, context) {
        Ok((typed, _)) => {
            *expr = typed;
            return Ok(());
        }
        Err(Error::Rejected(error)) => return Err(resolve_error(&error)),
        Err(Error::Unsupported(reason)) if typing == TypingMode::Strict => {
            return Err(crate::error::not_supported(format_args!(
                "an expression that the PostgreSQL typer can't type ({reason:?})"
            )));
        }
        Err(Error::Unsupported(_)) => {}
        Err(Error::NotBoolean { construct, found }) => {
            return Err(not_boolean(construct, found));
        }
    }
    // FIXME(pg-catalog): the parts that the typer can't type fall back to the
    // hand-written rules (read_literal_operands, check_custom_types,
    // typing::type_of). Remove TypingMode::Fallback once the typer covers every
    // node, so that strict typing is the only mode.
    walk_expr_mut(expr, &mut |node| {
        // A constant or a column alone keeps its node, because the
        // hand-written rules of the expression that holds it read that node.
        match turso_pg_typing::type_expr(node, &RegisteredNames, context) {
            Ok((typed @ (ast::Expr::TypedCall { .. } | ast::Expr::Coalesce { .. }), _)) => {
                *node = typed;
                Ok(WalkControl::SkipChildren)
            }
            Ok(_) | Err(Error::Unsupported(_)) => Ok(WalkControl::Continue),
            Err(Error::Rejected(error)) => Err(resolve_error(&error)),
            Err(Error::NotBoolean { construct, found }) => Err(not_boolean(construct, found)),
        }
    })?;
    Ok(())
}

/// The 42804 error of coerce_to_boolean (parse_coerce.c): an argument of
/// `construct` has type `found`, which PostgreSQL can't convert to boolean.
fn not_boolean(construct: &str, found: ast::DialectType) -> turso_core::LimboError {
    crate::error::sqlstate_error(
        SQLSTATE_DATATYPE_MISMATCH,
        format!(
            "argument of {construct} must be type boolean, not type {}",
            crate::functions::format_type(i64::from(found.id.0), None)
        ),
        None,
    )
}

/// The type of the bound expression `expr` by the PostgreSQL 18 rules
/// (exprType).
pub(crate) fn expr_type(
    expr: &ast::Expr,
    context: &dyn ast::TypingContext,
) -> Option<ast::DialectType> {
    turso_pg_typing::expr_type(expr, &RegisteredNames, context)
}

/// The type that a column declared as `name` has: the built-in type that
/// tursopg registers under that name.
pub(crate) fn declared_type(name: &str) -> Option<ast::DialectType> {
    let oid = RegisteredNames.type_oid(name)?;
    Some(ast::DialectType {
        id: ast::TypeId(oid),
        modifier: ast::TypeMod::NONE,
    })
}

/// The PostgreSQL catalog, where a type name is found as tursopg registers
/// it. The translator writes the names of the registered types, such as
/// bigint, not the pg_type names, such as int8.
struct RegisteredNames;

impl Catalog for RegisteredNames {
    fn type_oid(&self, name: &str) -> Option<u32> {
        let oid = crate::catalog::registered_type_oid(&name.to_lowercase())?;
        Some(u32::try_from(oid).expect("a built-in type oid fits in 32 bits"))
    }

    fn operator(&self, name: &str, left: Option<u32>, right: u32) -> Option<OperatorRow> {
        Builtins.operator(name, left, right)
    }

    fn cast(&self, source: u32, target: u32) -> Option<CastRow> {
        Builtins.cast(source, target)
    }

    fn type_category(&self, oid: u32) -> Option<(char, bool)> {
        Builtins.type_category(oid)
    }

    fn function(&self, oid: u32) -> Option<FunctionRow> {
        Builtins.function(oid)
    }

    fn comparison(&self, operator: u32) -> Option<ast::Operator> {
        Builtins.comparison(operator)
    }
}

#[turso_macros::delegate(to = PgCatalog)]
impl ResolverCatalog for RegisteredNames {}
