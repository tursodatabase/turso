//! `DialectTyping::type_expr` for PostgreSQL.

use turso_core::ast;
use turso_pg_typing::Builtins;

/// Types `expr` with the PostgreSQL 18 typer. Leaves it unchanged if the typer
/// can't type all of it.
pub(crate) fn type_expr(expr: &mut ast::Expr, context: &dyn ast::TypingContext) {
    // FIXME(pg-catalog): an expression the typer can't type falls back to the
    // hand-written rules (read_literal_operands, check_custom_types,
    // typing::type_of). Return SQLSTATE 0A000 instead once the typer covers
    // every node.
    if let Ok((typed, _)) = turso_pg_typing::type_expr(expr, &Builtins, context) {
        *expr = typed;
    }
}
