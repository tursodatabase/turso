//! How a dialect types expressions.

use super::CastContext;
use crate::{ast, Result};

/// How a dialect types expressions with its own types.
///
/// No method has a default implementation, so each dialect decides each of
/// these. `scripts/lint/run.sh` refuses a default here.
///
/// A dialect returns its implementation from [super::Dialect::typing].
#[turso_macros::delegatable(module = crate::dialect)]
pub trait DialectTyping {
    /// State shared by all expressions of one statement, including its subqueries.
    fn begin_statement(
        &self,
        connection: &std::sync::Arc<crate::Connection>,
        statement: &ast::Stmt,
    ) -> Result<Option<Box<dyn StatementTyping>>>;
    /// Replaces parts of the bound expression `expr` with typed nodes. The
    /// engine runs typed nodes as they are, and the rest by its own rules.
    /// `expr` can hold typed nodes that an earlier call of this method wrote,
    /// such as in the arguments of an aggregate call, and the method keeps
    /// them.
    fn type_expr(&self, expr: &mut ast::Expr, context: &dyn ast::TypingContext) -> Result<()>;

    /// Resolve an index key or predicate after binding its table columns.
    fn bind_index_expression(
        &self,
        expr: &mut crate::ast::Expr,
        table: &crate::schema::Table,
        predicate: bool,
        schema: &crate::schema::Schema,
        syms: &crate::SymbolTable,
    ) -> crate::Result<()>;

    /// Check a predicate after ADD CONSTRAINT binds the target row.
    fn check_constraint(
        &self,
        connection: &std::sync::Arc<crate::Connection>,
        expr: &ast::Expr,
        table: &crate::schema::Table,
    ) -> Result<()>;

    /// Type a column default before binding calls for execution. When
    /// restoring a definition from stored SQL there is no connection.
    fn bind_column_default(
        &self,
        expr: &mut ast::Expr,
        column: &crate::schema::Column,
        connection: Option<&std::sync::Arc<crate::Connection>>,
        schema: &crate::schema::Schema,
        syms: &crate::SymbolTable,
    ) -> Result<()>;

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
    fn declared_type(&self, name: &str) -> Option<ast::DialectType>;

    /// Resolve a bound target to its storage implementation and parameters.
    fn cast_target(
        &self,
        ty: crate::ast::DialectType,
        schema: &crate::schema::Schema,
    ) -> Result<(crate::schema::ResolvedType, crate::ast::Type)>;

    /// The declaration for a type chosen by analysis. An expression can
    /// have a dialect type even when the engine has no type for its value.
    fn cast_source(
        &self,
        ty: ast::DialectType,
        schema: &crate::schema::Schema,
    ) -> crate::dialect::CastSource;

    /// The common type of values of types `inputs`, as of a column of a UNION
    /// or a VALUES list, or None to leave the column to the engine's rules.
    /// The engine calls it only with types that this dialect assigned.
    fn common_type(&self, inputs: &[ast::DialectType]) -> Option<ast::DialectType>;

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

/// Type decisions made while core binds a statement.
#[derive(Debug, Clone, Default)]
pub struct StatementTypes {
    pub results: Vec<ast::DialectType>,
    pub parameters: Vec<u32>,
}

pub use crate::translate::plan::SubqueryOrigin;

/// Bind one operand in the current scope. The dialect chooses the order
/// because a parameter in a later operand can depend on an earlier one.
pub type BindOperand<'a> = dyn FnMut(&mut ast::Expr) -> Result<()> + 'a;

/// The binder supplies the same table ids, column numbers and subquery ids
/// that the plan reads. The dialect only has to resolve their types.
pub trait StatementTyping {
    fn insert_columns(&self, table: &crate::schema::Table, columns: &[usize]) -> Result<()>;
    /// DEFAULT already has a binding in the schema. Only its position is
    /// needed to type the row of an INSERT.
    fn insert_default(&self, position: usize) -> Result<()>;
    fn update_column(
        &self,
        table: &crate::schema::Table,
        index: usize,
        duplicate: bool,
        default: bool,
    ) -> Result<()>;
    fn start_query(&self, compound: bool, insert: bool);
    fn start_arm(&self, select: &ast::OneSelect, order_by: &[ast::SortedColumn]);
    fn finish_arm(
        &self,
        signature: &mut StatementTypes,
        names: Vec<String>,
        sources: &[(ast::TableInternalId, &str, &str)],
    ) -> Result<Vec<ast::DialectType>>;
    fn combine(&self, operator: ast::CompoundOperator) -> Result<()>;
    fn finish_query(&self, signature: &mut StatementTypes) -> Result<Vec<ast::DialectType>>;
    fn values_row(&self) -> Result<()>;
    fn group_target(&self, index: usize) -> Result<()>;
    fn lower_limit(&self, value: &mut ast::Expr, offset: bool);
    fn recursive(&self, id: ast::TableInternalId, operator: ast::CompoundOperator) -> Result<()>;
    fn subquery(&self, id: ast::TableInternalId, exists: bool);
    fn copy_subquery(&self, source: ast::TableInternalId, target: ast::TableInternalId);
    fn record_source(
        &self,
        id: ast::TableInternalId,
        table: &crate::schema::Table,
        recursive: bool,
    ) -> Result<()>;
    fn column(&self, table: ast::TableInternalId, context: &dyn BoundColumns) -> Result<()>;
    fn expression(
        &self,
        expr: &mut ast::Expr,
        place: SubqueryOrigin,
        insert_value: bool,
        bind: &mut BindOperand<'_>,
    ) -> Result<()>;
    /// Implement a fully bound expression without resolving its names again.
    fn lower_expression(&self, expr: &mut ast::Expr) -> Result<()>;
    /// Resolve the OVER clauses of a bound expression after LIMIT.
    fn window_definitions(&self, expr: &mut ast::Expr, bind: &mut BindOperand<'_>) -> Result<()>;
    fn finish(&self) -> Result<StatementTypes>;
    fn column_types(&self, types: &[ast::DialectType]) -> Result<Vec<ast::Type>>;
    /// Save an execution failure until the enclosing query has a type.
    fn execution_error(&self, depth: usize, error: crate::LimboError) -> Result<()>;
    /// A failed implementation lookup leaves no expression to emit.
    fn has_execution_error(&self) -> bool;
    fn table_function(
        &self,
        id: ast::TableInternalId,
        table: &crate::schema::Table,
        args: &mut [Box<ast::Expr>],
        bind: &mut BindOperand<'_>,
    ) -> Result<()>;
    fn query_depth(&self) -> usize;
    fn check_order(&self, expr: &ast::Expr) -> Result<()>;
    fn invalid_compound_order(&self, expr: &ast::Expr) -> Result<()>;
    /// Whether two result columns refer to the same analyzed expression.
    fn same_target(&self, left: usize, right: usize) -> bool;
    fn order_target(&self, index: usize) -> Result<()>;
    /// Index of the first equal expression for each ORDER BY and DISTINCT ON term.
    fn sort_key_indexes(&self) -> Vec<usize>;
}

pub trait BoundColumns: ast::TypingContext {
    fn join_type(&self, id: ast::TableInternalId) -> Option<ast::JoinType>;
    fn source(&self, id: ast::TableInternalId) -> Option<(&crate::schema::Table, usize)>;
}
