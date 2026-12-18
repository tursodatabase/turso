//! The typing hooks of a dialect that has its own type system.
//!
//! The engine binds the names of a statement. While it binds, it calls
//! [StatementTyper], which replaces each node of SQL syntax with an
//! [ast::Typed] node. [super::code] has the code that runs the typed nodes.

use std::sync::Arc;

use super::code::{
    AggregateCode, AggregateRequest, ArrayCode, ComparisonCode, IoCoercion, ScalarCode,
    ScalarRequest, TableFunctionCode,
};
use crate::namespace::NamespaceRef;
use crate::security::roles::UsageRole;
pub use crate::translate::optimizer::constraints::BinaryExprSide;
use crate::{ast, Result};

pub use ast::typed::{
    AssignKind, AssignTarget, CallKind, CallShape, CallTarget, ChosenCall, ExprPlace,
    FunctionProperties, FunctionVolatility, KeyNeed, KeyOrder, OperatorFamily, ResultListUse,
    SequenceFunction, Strategy, UnifyPlace,
};

/// A dialect's type system ([super::Dialect::typer]). SQLite has none.
/// A `*_code` hook fails with SQLSTATE 0A000 when the dialect has no code for the request.
#[turso_macros::delegatable(module = crate::dialect::typer)]
pub trait DialectTyper {
    /// Returns the typer for one statement.
    /// - `search_order`: where to look up an unqualified name (PostgreSQL's search_path).
    /// - `usage_role`: the role that needs USAGE on the schema of a qualified name. It can
    ///   change while the statement compiles, so read it at each lookup.
    fn statement_typer(
        &self,
        search_order: &[NamespaceRef],
        usage_role: &UsageRole,
    ) -> Box<dyn StatementTyper>;

    /// Resolves a declared column type, such as `varchar(10)`, to a type and a collation.
    fn type_of_declaration(
        &self,
        ty: &ast::Type,
        collation: Option<&ast::Name>,
        search_order: &[NamespaceRef],
        usage_role: &UsageRole,
    ) -> Result<ast::ValueType>;

    /// How CREATE TABLE AS writes a column type. Reverse of [DialectTyper::type_of_declaration].
    fn declaration_of_type(&self, column: &str, ty: ast::ValueType) -> Result<DeclaredType>;

    /// The type of a condition.
    fn boolean_type(&self) -> ast::TypeId;

    /// What the planner needs to know about a function, such as strict and volatile.
    fn function_info(&self, function: ast::FunctionId) -> FunctionProperties;

    /// The schema name that a stored definition must write before this call, if any.
    /// A stored definition is read with no search path.
    fn call_schema_qualifier(&self, target: CallTarget) -> Option<String>;

    /// The default order and equality of a type, for ORDER BY, GROUP BY and index keys.
    fn key_order(&self, ty: ast::ValueType, need: KeyNeed) -> Result<KeyOrder>;

    /// Whether a single-column PRIMARY KEY of this type can be the row id of the table.
    /// True only for a type that is stored and ordered as an integer. False is always safe.
    fn primary_key_is_row_id(&self, ty: ast::ValueType) -> Result<bool>;

    /// Whether an index on a key of type `key` can serve `operator`, and with which strategy.
    /// None: the statement tests each row.
    fn key_search(
        &self,
        operator: ast::OperatorId,
        input_collation: ast::CollationId,
        key: ast::ValueType,
        key_side: BinaryExprSide,
    ) -> Result<Option<KeySearch>>;

    /// The hash join keys for `operator`, or None when it cannot be hashed.
    /// Equal keys are no proof: the engine also runs the operator on each match.
    fn hash_keys(
        &self,
        operator: ast::OperatorId,
        input_collation: ast::CollationId,
        lhs: (&ast::Expr, ast::ValueType),
        rhs: (&ast::Expr, ast::ValueType),
    ) -> Result<Option<HashKeys>>;

    /// The operator of `family` for `strategy` on these two types.
    /// The planner needs it to write a comparison that it derives.
    fn family_operator(
        &self,
        family: OperatorFamily,
        left: ast::TypeId,
        right: ast::TypeId,
        strategy: Strategy,
    ) -> Option<ast::OperatorId>;

    /// How a foreign key compares a child column with its parent column.
    fn foreign_key_comparison(
        &self,
        fk: &crate::schema::ForeignKey,
        child_table: &str,
        child_column: &str,
        child: ast::ValueType,
        parent_column: &str,
        parent: ast::ValueType,
    ) -> Result<crate::dialect::ForeignKeyComparison>;

    /// The body of a function written in SQL, or None for any other function.
    /// The engine inlines the body at each call. `$n` in the body is parameter n.
    fn sql_function_body(&self, function: ast::FunctionId) -> Result<Option<SqlBody>>;

    /// The code that computes one value: a function, or a typed node that names no function.
    fn scalar_code(&self, request: ScalarRequest) -> Result<Arc<dyn ScalarCode>>;

    /// The sequence that the constant first argument of a sequence function names.
    fn sequence_of(&self, value: &ast::Datum) -> Result<(NamespaceRef, String)>;

    /// The code of the comparison function of a [KeyOrder], for sorts, groups and indexes.
    fn comparison_code(&self, function: ast::FunctionId) -> Result<Arc<dyn ComparisonCode>>;

    /// The code of an aggregate function, or of `ARRAY(subquery)`.
    fn aggregate_code(&self, request: AggregateRequest) -> Result<Arc<dyn AggregateCode>>;

    /// The code of a function that a statement calls in FROM.
    fn table_function_code(&self, function: ast::FunctionId) -> Result<Arc<dyn TableFunctionCode>>;

    /// The code that reads and builds arrays of the type `array`.
    fn array_code(&self, array: ast::ValueType) -> Result<Arc<dyn ArrayCode>>;

    /// The output function of `source` and the input function of `target`, for a cast through text.
    fn io_coercion(&self, source: ast::TypeId, target: ast::TypeId) -> IoCoercion;

    /// The function that prints a value of `ty` as text, and the type of that text.
    fn output_function(&self, ty: ast::TypeId) -> (ast::FunctionId, ast::ValueType);

    /// True when an [ast::Typed::Relabel] to `ty` must run code: the stored form can differ.
    fn relabel_changes_stored_form(&self, ty: ast::TypeId) -> bool;

    /// The NOT NULL and CHECK constraints of a domain, for [ast::Typed::CoerceToDomain].
    fn domain_constraints(&self, domain: ast::TypeId) -> Result<DomainConstraints>;
}

/// The answer of [DialectTyper::key_search].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KeySearch {
    /// Read as `key <strategy> other operand`.
    pub strategy: Strategy,
    /// The order of the keys.
    pub order: KeyOrder,
}

/// The answer of [DialectTyper::hash_keys]: one key expression for each operand.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HashKeys {
    pub lhs: ast::Expr,
    pub rhs: ast::Expr,
}

/// The answer of [DialectTyper::domain_constraints].
#[derive(Debug, Clone)]
pub struct DomainConstraints {
    /// The value must not be NULL. The engine checks it before the checks.
    pub not_null: bool,
    /// The CHECK constraints, in the order in which the engine runs them.
    pub checks: Vec<DomainCheck>,
}

/// One CHECK constraint of a domain.
#[derive(Debug, Clone)]
pub struct DomainCheck {
    /// For error messages.
    pub name: String,
    /// Not bound yet. Reads the value as [ast::Typed::CoerceToDomainValue]. NULL passes.
    pub expr: ast::Expr,
}

/// A column type as a definition writes it ([DialectTyper::declaration_of_type]).
#[derive(Debug, Clone)]
pub struct DeclaredType {
    pub ty: ast::Type,
    /// None when it is the collation of the type.
    pub collation: Option<ast::Name>,
}

/// The answer of [DialectTyper::sql_function_body].
#[derive(Debug, Clone)]
pub struct SqlBody {
    /// For error messages.
    pub name: String,
    pub body: ast::Expr,
}

/// The 0A000 error for a statement part that has no typing hook yet.
// FIXME(pg-typer-hooks): every use of this is a hook that is not wired.
// Remove the function with its last use.
pub(crate) fn not_wired(part: &str) -> crate::LimboError {
    crate::LimboError::NotSupported(format!("the dialect's typer does not type {part} yet"))
}

/// The typer of one statement. It holds the types of the parameters.
pub trait StatementTyper {
    /// Replaces `node` with an [ast::Typed] node. Its children are already typed.
    /// Aggregate and window calls go to [StatementTyper::resolve_call].
    fn type_node(&mut self, node: &mut ast::Expr, context: &dyn ast::BoundTypes) -> Result<()>;

    /// Chooses the function of a call from its argument types, and converts the arguments.
    /// Binding asks first, because only the chosen function says whether the call is an aggregate.
    /// A scalar call becomes a typed node. Any other call stays a call node.
    fn resolve_call(
        &mut self,
        call: &mut ast::Expr,
        shape: CallShape,
        context: &dyn ast::BoundTypes,
    ) -> Result<ChosenCall>;

    /// Last step for an expression in `place`. For example, a condition becomes boolean.
    fn finish_expr(
        &mut self,
        expr: &mut ast::Expr,
        place: ExprPlace,
        context: &dyn ast::BoundTypes,
    ) -> Result<()>;

    /// Converts `expr` to the type of the column that stores it.
    fn coerce_to_column(
        &mut self,
        expr: &mut ast::Expr,
        target: &AssignTarget<'_>,
        context: &dyn ast::BoundTypes,
    ) -> Result<()>;

    /// Converts the inlined body of an SQL function to the result type of the function.
    fn coerce_sql_body_to_result(
        &mut self,
        body: &mut ast::Expr,
        result: ast::ValueType,
        context: &dyn ast::BoundTypes,
    ) -> Result<()>;

    /// Makes the inlined body of a strict SQL function give NULL when an argument is NULL.
    /// - `parameters`: the type of `$n` is `parameters[n - 1]`.
    fn make_sql_body_strict(
        &mut self,
        body: &mut ast::Expr,
        parameters: &[ast::DialectType],
        context: &dyn ast::BoundTypes,
    ) -> Result<()>;

    /// Chooses one type for `inputs` and converts each to it.
    /// Used for the rows of VALUES, the arms of a set operation and JOIN USING.
    fn unify(
        &mut self,
        inputs: &mut [&mut ast::Expr],
        contexts: &[&dyn ast::BoundTypes],
        place: UnifyPlace,
    ) -> Result<ast::ValueType>;

    /// Last step for a result list. In a query, a column with no type yet becomes text.
    fn finish_result_list(
        &mut self,
        columns: &mut [&mut ast::Expr],
        usage: ResultListUse,
        context: &dyn ast::BoundTypes,
    ) -> Result<()>;

    /// The table name and the columns of a function call in FROM, with its aliases applied.
    fn function_columns(
        &self,
        call: &ast::Expr,
        name: &str,
        alias: Option<&str>,
        columns: Option<&ast::TableCallColumns>,
        context: &dyn ast::BoundTypes,
    ) -> Result<(String, Vec<(String, ast::ValueType)>)>;

    /// The type and the collation of a typed expression.
    fn value_type(&self, expr: &ast::Expr, context: &dyn ast::BoundTypes) -> ast::ValueType;

    /// The type that the recursive term of a CTE reads for a column of the non-recursive term.
    /// A column with no type yet is text.
    fn recursive_column_type(&self, non_recursive: ast::ValueType) -> ast::ValueType;

    /// Fails when the recursive term changed the type of column `index` of the CTE `name`.
    fn check_recursive_column(
        &self,
        name: &str,
        index: usize,
        declared: ast::ValueType,
        overall: ast::ValueType,
    ) -> Result<()>;

    /// Ends the statement and returns the type of each parameter. Fails when one has no type.
    fn finish_statement(&mut self) -> Result<Vec<ast::DialectType>>;
}
