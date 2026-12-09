//! `DialectTyping::type_expr` for PostgreSQL.

use turso_core::ast;
use turso_pg_typing::{Builtins, CastRow, Catalog, FunctionRow, OperatorRow};

/// Types `expr` with the PostgreSQL 18 typer. Leaves it unchanged if the typer
/// can't type all of it.
pub(crate) fn type_expr(expr: &mut ast::Expr, context: &dyn ast::TypingContext) {
    // FIXME(pg-catalog): an expression the typer can't type falls back to the
    // hand-written rules (read_literal_operands, check_custom_types,
    // typing::type_of). Return SQLSTATE 0A000 instead once the typer covers
    // every node.
    if let Ok((typed, _)) = turso_pg_typing::type_expr(expr, &RegisteredNames, context) {
        *expr = typed;
    }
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
}
