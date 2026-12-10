//! How a dialect types expressions.

use super::CastContext;
use crate::schema::Schema;
use crate::{ast, Result};

/// How a dialect types expressions with its own types.
///
/// No method has a default implementation, so each dialect decides each of
/// these. `scripts/lint/run.sh` refuses a default here.
///
/// A dialect returns its implementation from [super::Dialect::typing].
///
/// The methods that take a `schema` read from it the types that users made,
/// such as domains.
pub trait DialectTyping {
    /// Replaces parts of the bound expression `expr` with typed nodes. The
    /// engine runs typed nodes as they are, and the rest by its own rules.
    /// `expr` can hold typed nodes that an earlier call of this method wrote,
    /// such as in the arguments of an aggregate call, and the method keeps
    /// them.
    fn type_expr(
        &self,
        expr: &mut ast::Expr,
        context: &dyn ast::TypingContext,
        schema: &Schema,
    ) -> Result<()>;

    /// The type of the bound expression `expr`, a node that stores no type
    /// (not a typed constant, a typed call or a column), or None to leave it
    /// to the engine's rules (exprType in PostgreSQL). `context` gives the
    /// types of the columns in `expr`. A call that gets a type must already
    /// have its arguments converted, because the engine then adds no casts
    /// to them.
    fn expr_type(
        &self,
        expr: &ast::Expr,
        context: &dyn ast::TypingContext,
        schema: &Schema,
    ) -> Option<ast::DialectType>;

    /// What the engine knows of `function` (its pg_proc row in PostgreSQL).
    /// The engine calls it only with functions of typed calls that this
    /// dialect wrote.
    fn function(&self, function: ast::FunctionId) -> FunctionInfo;

    /// Called where the engine's rules are about to type a part of a statement
    /// that this dialect did not type. Returns an error to refuse the
    /// statement, or Ok to let the engine's rules run.
    fn untyped(&self, part: Untyped) -> Result<()>;

    /// The type the dialect assigns to the declared type `name` (written
    /// without parameters), or None.
    // FIXME(pg-catalog): exists only because columns store a type name.
    // PostgreSQL stores an oid and a typmod (pg_attribute.atttypid, atttypmod).
    // Remove it when columns do too.
    fn declared_type(&self, name: &str, schema: &Schema) -> Option<ast::DialectType>;

    /// The common type of values of types `inputs`, as of a column of a UNION
    /// or a VALUES list, or None to leave the column to the engine's rules.
    /// The engine calls it only with types that this dialect assigned.
    fn common_type(&self, inputs: &[ast::DialectType], schema: &Schema)
        -> Option<ast::DialectType>;

    /// `expr`, of type `from`, converted to `to` as the dialect does in
    /// `context`, or None to leave the conversion to the engine's rules.
    /// The engine calls it only with types that this dialect assigned.
    fn coerce(
        &self,
        expr: &ast::Expr,
        from: ast::DialectType,
        to: ast::DialectType,
        context: CastContext,
        engine: &dyn ast::TypingContext,
        schema: &Schema,
    ) -> Option<ast::Expr>;
}

/// What the engine knows of the function of a typed call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FunctionInfo {
    /// The function returns NULL when any of its arguments is NULL
    /// (pg_proc.proisstrict in PostgreSQL).
    pub strict: bool,
    pub volatility: Volatility,
    /// The function fails on no argument values (pg_proc.proleakproof in
    /// PostgreSQL), so the engine may run it on rows that the original plan
    /// does not read.
    pub leakproof: bool,
}

/// For how long calls of a function with the same arguments return the same
/// value (pg_proc.provolatile in PostgreSQL).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Volatility {
    /// Always.
    Immutable,
    /// For the whole statement.
    Stable,
    /// Not even for two calls in one statement.
    Volatile,
}

/// A part of a statement that the dialect did not type, which the engine's
/// rules would type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Untyped {
    /// A column of a compound SELECT or of a VALUES list that has an input
    /// with no dialect type.
    SetInput,
    /// A VALUES list that is a part of a compound SELECT.
    ValuesInCompound,
    /// Inputs of these two types, which the dialect gives no common type.
    CommonType(ast::DialectType, ast::DialectType),
    /// A conversion that the dialect doesn't make.
    Conversion {
        from: ast::DialectType,
        to: ast::DialectType,
        context: CastContext,
    },
    /// A value stored in a column, when the value or the column has no
    /// dialect type.
    Assignment,
}
