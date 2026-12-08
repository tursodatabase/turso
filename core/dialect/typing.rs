//! How a dialect types expressions.

use crate::{ast, Result};

/// How a dialect types expressions with its own types.
///
/// No method has a default implementation, so each dialect decides each of
/// these. `scripts/lint/run.sh` refuses a default here.
///
/// A dialect returns its implementation from [super::Dialect::typing].
pub trait DialectTyping {
    /// Replaces parts of the bound expression `expr` with typed nodes. The
    /// engine runs typed nodes as they are, and the rest by its own rules.
    /// `expr` can hold typed nodes that an earlier call of this method wrote,
    /// such as in the arguments of an aggregate call, and the method keeps
    /// them.
    fn type_expr(&self, expr: &mut ast::Expr, context: &dyn ast::TypingContext) -> Result<()>;

    /// Whether `function` returns NULL when any of its arguments is NULL
    /// (pg_proc.proisstrict in PostgreSQL). The engine calls it only with
    /// functions of typed calls that this dialect wrote.
    fn is_strict(&self, function: ast::FunctionId) -> bool;

    /// The type the dialect assigns to the declared type `name` (written
    /// without parameters), or None.
    // FIXME(pg-catalog): exists only because columns store a type name.
    // PostgreSQL stores an oid and a typmod (pg_attribute.atttypid, atttypmod).
    // Remove it when columns do too.
    fn declared_type(&self, name: &str) -> Option<ast::DialectType>;
}
