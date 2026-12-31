//! Hooks that let a dialect bring its own type system.
//!
//! While core binds the names in a statement, it calls [StatementTyper] to turn each
//! expression into an [ast::Typed] node. [super::funcs] is the runtime side: the functions that
//! those nodes call.

use std::sync::Arc;

use super::funcs::{
    AggregateRequest, DialectAggFunc, DialectArrayOps, DialectCompareFunc, DialectScalarFunc,
    DialectTableFunc, IoCoercion, ScalarRequest,
};
use crate::function::WindowFunc;
use crate::namespace::NamespaceRef;
use crate::security::roles::UsageRole;
pub use crate::translate::optimizer::constraints::BinaryExprSide;
use crate::{ast, Result};

pub use ast::typed::{
    AssignKind, AssignTarget, CallKind, CallResolution, CallTarget, ExprClauseKind,
    FunctionProperties, FunctionVolatility, KeyOrder, KeyRequirement, NodeProperties,
    OperatorFamily, ResultListUse, SequenceFunction, Strategy, UnifyKind,
};

/// A dialect's type system, returned by [super::Dialect::typer]. SQLite has none.
/// A `*_code` method returns a 0A000 error if the dialect cannot run what was asked for.
#[turso_macros::delegatable(module = crate::dialect::typer)]
pub trait DialectTyper {
    /// Creates the typer for one statement.
    /// - `search_order`: the schemas to search for an unqualified name (PostgreSQL's search_path).
    ///   Example: it decides which `lower` the call `lower('A')` means.
    /// - `usage_role`: the role that must have USAGE on the schema in `myschema.f()`. It can
    ///   change while the statement compiles, so read it at each lookup.
    /// - `clock`: the start times of the statement and its transaction. Example:
    ///   `'now'::timestamptz` is the start of the transaction. It has times only while core
    ///   binds the text of a query that runs at once, and none for a definition that the schema
    ///   stores, such as `DEFAULT 'today'`. So read it at each use.
    fn statement_typer(
        &self,
        search_order: &[NamespaceRef],
        usage_role: &UsageRole,
        clock: &super::StatementClock,
    ) -> Box<dyn StatementTyper>;

    /// Resolves a column type written in DDL to a type and a collation.
    /// Example: `varchar(10)` in `CREATE TABLE t (name varchar(10))`.
    fn type_of_declaration(
        &self,
        ty: &ast::Type,
        collation: Option<&ast::Name>,
        search_order: &[NamespaceRef],
        usage_role: &UsageRole,
    ) -> Result<ast::ValueType>;

    /// The inverse of [DialectTyper::type_of_declaration].
    /// Example: `CREATE TABLE t AS SELECT 1.5::numeric(5,2) AS x` must create `x numeric(5,2)`.
    fn declaration_of_type(&self, column: &str, ty: ast::ValueType) -> Result<DeclaredType>;

    /// The type id of the dialect's boolean type.
    /// Core uses it as the result type of checks that it emits itself.
    /// Example: the CHECK of `CREATE DOMAIN posint AS int CHECK (VALUE > 0)`.
    fn boolean_type(&self) -> ast::TypeId;

    /// The properties of a function that the planner needs.
    /// Example: `random()` is volatile, so the planner must not compute it once and reuse it.
    fn function_info(&self, function: ast::FunctionId) -> FunctionProperties;

    /// Whether a typed node can fail, and whether it gives the same value each time.
    /// It says nothing about the sub-expressions of `node`, which core asks about separately.
    /// Example: `a / b` can fail, and `a < b` cannot.
    fn node_properties(&self, node: &ast::Typed) -> NodeProperties;

    /// The schema to write in front of a function name when core stores an expression as SQL
    /// text. Stored SQL is parsed later with an empty search path.
    /// Example: `DEFAULT f(1)` is stored as `DEFAULT app.f(1)` when `f` is in the schema `app`.
    /// FIXME(pg-search-path): workaround. PostgreSQL stores the function's oid, not its name.
    fn call_schema_qualifier(&self, target: CallTarget) -> Option<String>;

    /// The default sort order and equality of a type.
    /// Example: `ORDER BY price` on a numeric column sorts with numeric's `<`, not as text.
    fn key_order(&self, ty: ast::ValueType, need: KeyRequirement) -> Result<KeyOrder>;

    /// The type `ty` with the collation of the clause `COLLATE collation`.
    /// Example: `CREATE INDEX ON t (s COLLATE "C")` sorts its keys in the order of "C",
    /// whatever the collation of the column `s` is.
    fn type_with_collation(
        &self,
        ty: ast::ValueType,
        collation: &ast::Name,
    ) -> Result<ast::ValueType>;

    /// Whether a single-column PRIMARY KEY of this type can also be the table's rowid.
    /// Example: true for `id int4 PRIMARY KEY`, false for `id numeric PRIMARY KEY`.
    /// False is always safe.
    fn primary_key_is_row_id(&self, ty: ast::ValueType) -> Result<bool>;

    /// Whether an index on a column of type `key` can serve `operator`, and how.
    /// Example: an index on an int4 column can serve `x < 5::int8`, because `int4 < int8` is in
    /// the same btree operator family. None means that the operator runs on each row instead.
    fn key_search(
        &self,
        operator: ast::OperatorId,
        input_collation: ast::CollationId,
        key: ast::ValueType,
        key_side: BinaryExprSide,
    ) -> Result<Option<KeySearch>>;

    /// The expression to hash on each side of `operator` for a hash join, or None.
    /// Example: `a.x = b.y` with int4 and int8 can hash join, because both hash the same way.
    /// A hash match is checked again with the operator itself.
    fn hash_keys(
        &self,
        operator: ast::OperatorId,
        input_collation: ast::CollationId,
        lhs: (&ast::Expr, ast::ValueType),
        rhs: (&ast::Expr, ast::ValueType),
    ) -> Result<Option<HashKeys>>;

    /// How a foreign key compares a child column with its parent column.
    /// Example: an int4 column that references an int8 key is compared with `int8 = int4`.
    fn foreign_key_comparison(
        &self,
        fk: &crate::schema::ForeignKey,
        child_table: &str,
        child_column: &str,
        child: ast::ValueType,
        parent_column: &str,
        parent: ast::ValueType,
    ) -> Result<crate::dialect::ForeignKeyComparison>;

    /// The body of a function written in SQL, or None for any other function. Core inlines it.
    /// Example: `CREATE FUNCTION add1(int) RETURNS int LANGUAGE sql AS 'SELECT $1 + 1'` gives
    /// `$1 + 1`, where `$1` is the first parameter.
    fn sql_function_body(&self, function: ast::FunctionId) -> Result<Option<SqlFunctionBody>>;

    /// Returns the function that computes a scalar value.
    /// Example: `lower(x)` is a function. `ARRAY[1, 2]` and `a[1]` are operations that have no
    /// function, so the request for them is a [super::NodeOp].
    fn scalar_func(&self, request: ScalarRequest) -> Result<Arc<dyn DialectScalarFunc>>;

    /// The sequence that the argument of a sequence function refers to.
    /// Example: `orders_id_seq` in `nextval('orders_id_seq')`. Core must know it at compile time.
    fn sequence_of(&self, value: &ast::Datum) -> Result<(NamespaceRef, String)>;

    /// Returns the comparison function of a [KeyOrder], which sorts, groups and index keys call.
    /// Example: PostgreSQL's `numeric_cmp` for a numeric column.
    fn compare_func(&self, function: ast::FunctionId) -> Result<Arc<dyn DialectCompareFunc>>;

    /// Returns an aggregate function.
    /// Example: `sum(price)`, or `ARRAY(SELECT x FROM t)`.
    fn agg_func(&self, request: AggregateRequest) -> Result<Arc<dyn DialectAggFunc>>;

    /// Which of the engine's window functions `function` is, such as `rank()`. Fails with 0A000
    /// when it is none of them.
    fn window_func(&self, function: ast::FunctionId) -> Result<DialectWindowFunc>;

    /// Returns a function that returns rows.
    /// Example: `SELECT * FROM generate_series(1, 3)`.
    fn table_func(&self, function: ast::FunctionId) -> Result<Arc<dyn DialectTableFunc>>;

    /// Returns the functions that split and build arrays of the type `array`.
    /// Example: `x = ANY('{1,2,3}'::int[])` compares `x` with each element.
    fn array_ops(&self, array: ast::ValueType) -> Result<Arc<dyn DialectArrayOps>>;

    /// The two functions of a cast that goes through text.
    /// Example: `42::text` has no cast function. It runs `int4out`, then `textin`.
    fn io_coercion(&self, source: ast::TypeId, target: ast::TypeId) -> IoCoercion;

    /// The function that prints a value of `ty` as text, and the type of that text.
    /// Example: core calls it to print 42 in the error `Key (id)=(42) already exists`.
    fn output_function(&self, ty: ast::TypeId) -> (ast::FunctionId, ast::ValueType);

    /// Whether an [ast::Typed::Relabel] to `ty` must convert the value.
    /// Example: PostgreSQL casts int4 to oid without code, but the stored forms of -1 and
    /// 4294967295 differ, so this cast converts.
    /// FIXME(pg-stored-form): workaround. In PostgreSQL both types have the same 4 bytes, so a
    /// relabel never converts. Storing them in one form replaces this.
    fn relabel_changes_stored_form(&self, ty: ast::TypeId) -> bool;

    /// The NOT NULL and CHECK constraints of a domain. Core emits the checks.
    /// Example: `(-1)::posint` fails for `CREATE DOMAIN posint AS int CHECK (VALUE > 0)`.
    fn domain_constraints(&self, domain: ast::TypeId) -> Result<DomainConstraints>;

    /// The DEFAULT of a type, as parsed, or None. Core binds and types it for a column of the
    /// type that has no DEFAULT of its own. Example: `CREATE DOMAIN d AS int DEFAULT 7`.
    fn type_default(&self, ty: ast::TypeId) -> Result<Option<ast::Expr>>;
}

/// The engine's code for a window function of a dialect.
#[derive(Debug)]
pub struct DialectWindowFunc {
    pub func: WindowFunc,
    /// Whether a bad offset in a frame that the function ignores is an error. Example:
    /// `lag(a) OVER (ORDER BY a ROWS -1 PRECEDING)` fails in PostgreSQL. `rank()` with the same
    /// frame works.
    pub checks_ignored_frame: bool,
}

/// The result of [DialectTyper::key_search].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KeySearch {
    /// How the index is searched. Example: `<` in `key < 5`.
    pub strategy: Strategy,
    /// The sort order of the index keys.
    pub order: KeyOrder,
}

/// The result of [DialectTyper::hash_keys]: the expression to hash on each side.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HashKeys {
    pub lhs: ast::Expr,
    pub rhs: ast::Expr,
}

/// The result of [DialectTyper::domain_constraints].
#[derive(Debug, Clone)]
pub struct DomainConstraints {
    /// Checked before the CHECK constraints.
    pub not_null: bool,
    /// The CHECK constraints, in run order.
    pub checks: Vec<DomainCheck>,
}

/// One CHECK constraint of a domain.
#[derive(Debug, Clone)]
pub struct DomainCheck {
    /// Used in error messages.
    pub name: String,
    /// Not bound yet. The checked value is [ast::Typed::CoerceToDomainValue] (`VALUE` in SQL).
    /// The check passes when the result is NULL.
    pub expr: ast::Expr,
}

/// A column type as DDL writes it. The result of [DialectTyper::declaration_of_type].
#[derive(Debug, Clone)]
pub struct DeclaredType {
    pub ty: ast::Type,
    /// None when it is the type's default collation.
    pub collation: Option<ast::Name>,
}

/// The result of [DialectTyper::sql_function_body].
#[derive(Debug, Clone)]
pub struct SqlFunctionBody {
    /// Used in error messages.
    pub name: String,
    pub body: ast::Expr,
}

/// The 0A000 error for a statement part that has no typing hook yet.
// FIXME(pg-typer-hooks): every use of this is a hook that is not wired.
// Remove the function with its last use.
pub(crate) fn typer_gap_error(part: &str) -> crate::LimboError {
    crate::LimboError::NotSupported(format!("the dialect's typer does not type {part} yet"))
}

/// One column of an arm of a set operation.
pub struct SetOperationArm<'a> {
    pub column: SetOperationColumn<'a>,
    pub context: &'a dyn ast::ColumnTypes,
}

pub enum SetOperationColumn<'a> {
    /// The column of a SELECT.
    Select(&'a mut ast::Expr),
    /// The values of the column of a VALUES list, one for each row. The operation sees them as one
    /// column of type `ty`, which each value already has.
    Values {
        values: Vec<&'a mut ast::Expr>,
        ty: ast::ValueType,
    },
    /// The column of a set operation that has its type already, such as the non-recursive term
    /// `SELECT 1 UNION ALL SELECT 5` of a recursive CTE. Nothing casts it again.
    Finished(ast::ValueType),
}

/// Types the expressions of one statement. It also infers the types of `$n` parameters.
pub trait StatementTyper {
    /// Replaces `node` with an [ast::Typed] node. Its children are already typed.
    /// Example: `a + 1` with an int4 column `a` becomes a call of `int4pl` that returns int4.
    /// Aggregate and window calls go to [StatementTyper::resolve_call] instead.
    fn type_node(&mut self, node: &mut ast::Expr, context: &dyn ast::ColumnTypes) -> Result<()>;

    /// Picks the function that a call means from its argument types, and casts the arguments.
    /// Example: `round(2.5)` means `round(numeric)`, not `round(float8)`.
    /// Core asks early in the bind, because only the picked function says if it is an aggregate.
    /// Fails for an aggregate or window call in an argument where the dialect does not allow it,
    /// as in `sum(count(*))`. Core does not check this.
    fn resolve_call(
        &mut self,
        call: &mut ast::Expr,
        context: &dyn ast::ColumnTypes,
    ) -> Result<CallResolution>;

    /// Empties the parts of `term`, an ORDER BY term of a set operation, that the dialect does not
    /// read before it refuses the term. Core calls it before it looks up the names in the term, and
    /// only for [super::CompoundOrderByTerms::FirstArmName]. It must not change which result column
    /// a term is. A dialect that reads the whole term does nothing here.
    /// Example: PostgreSQL refuses `row_number() OVER (ORDER BY nosuch)` and does not report `nosuch`.
    fn prepare_set_operation_sort_term(&self, term: &mut ast::Expr);

    /// Checks a frame before its offsets have names and types. `order_by` has no repeated keys.
    /// Example: `RANGE 1 PRECEDING` is an error without exactly one ORDER BY key.
    fn check_window_frame(
        &mut self,
        frame: &ast::FrameClause,
        order_by: &[&ast::Expr],
        context: &dyn ast::ColumnTypes,
    ) -> Result<()>;

    /// Checks one offset of a frame that [Self::check_window_frame] accepted, and casts it to the
    /// right type. Example: `ROWS 'x' PRECEDING` is an error.
    fn window_frame_offset(
        &mut self,
        offset: &mut ast::Expr,
        mode: ast::FrameMode,
        order_by: &[&ast::Expr],
        context: &dyn ast::ColumnTypes,
    ) -> Result<()>;

    /// Applies the rule of the clause that the expression is in (`place`).
    /// Example: PostgreSQL has no truthy values. `WHERE 't'` is cast to boolean and `WHERE 1`
    /// is an error.
    fn finish_expr(
        &mut self,
        expr: &mut ast::Expr,
        place: ExprClauseKind,
        context: &dyn ast::ColumnTypes,
    ) -> Result<()>;

    /// Casts `expr` to the type of the column that stores it.
    /// Example: `INSERT INTO t (price) VALUES ('1.50')` turns the literal into a numeric.
    fn coerce_to_column(
        &mut self,
        expr: &mut ast::Expr,
        target: &AssignTarget<'_>,
        context: &dyn ast::ColumnTypes,
    ) -> Result<()>;

    /// Starts the binding of the body of SQL function `function`, which core puts in place of
    /// a call. The names in the body are looked up as the function's definition says.
    /// Example: PostgreSQL looks up the names in the body of a built-in function in pg_catalog,
    /// whatever the session's search_path is.
    fn enter_sql_body(&mut self, function: ast::FunctionId);

    /// Ends the binding that the last [StatementTyper::enter_sql_body] started.
    fn leave_sql_body(&mut self);

    /// Simplifies a typed expression before core runs it, as the planner of the dialect does.
    /// A catalog or a printer reads the expression as written, before this step.
    /// Example: PostgreSQL's planner removes `1 / 0 = 1` from `true OR 1 / 0 = 1`, so the
    /// expression is true. pg_depend still says that `true OR b = 1` uses `b`.
    ///
    /// Core calls this one time for each part of an expression, before it inlines the SQL
    /// function calls of that part. So the step must not change an aggregate call, a window call
    /// or the body of an [ast::Typed::InlinableCall]: core ran the step on those when it bound
    /// them.
    fn simplify(&self, expr: &mut ast::Expr);

    /// Casts the inlined body of an SQL function to the function's return type.
    /// Example: the body `SELECT 1` of a function with `RETURNS numeric` gets a cast to numeric.
    fn coerce_sql_body_to_result(
        &mut self,
        body: &mut ast::Expr,
        result: ast::ValueType,
        context: &dyn ast::ColumnTypes,
    ) -> Result<()>;

    /// Makes the inlined body of a STRICT SQL function return NULL when an argument is NULL.
    /// Example: with the body `SELECT coalesce($1, 0)`, `f(NULL)` must be NULL and not 0.
    /// - `parameters`: the type of `$n` is `parameters[n - 1]`.
    fn make_sql_body_strict(
        &mut self,
        body: &mut ast::Expr,
        parameters: &[ast::DialectType],
        context: &dyn ast::ColumnTypes,
    ) -> Result<()>;

    /// Finds one common type for `inputs`, the values of a VALUES column or the two columns of
    /// JOIN USING, and casts each to it. Example: `VALUES (1), (2.5)` has a numeric column.
    fn unify(
        &mut self,
        inputs: &mut [&mut ast::Expr],
        contexts: &[&dyn ast::ColumnTypes],
        place: UnifyKind,
    ) -> Result<ast::ValueType>;

    /// Casts one column of the arms of a set operation to its type, and returns the type of the
    /// column after each operation. The operations run from left to right.
    /// Example: `SELECT 1 UNION SELECT 2 UNION SELECT 2.5` returns [int4, numeric].
    /// - `operations`: `operations[i]` is between `arms[i]` and `arms[i + 1]`.
    fn unify_set_operation(
        &mut self,
        arms: &mut [SetOperationArm<'_>],
        operations: &[ast::CompoundOperator],
    ) -> Result<Vec<ast::ValueType>>;

    /// Applies the rules of a SELECT list or a RETURNING list.
    /// Example: `SELECT 'abc'` returns a text column, because a query cannot return `unknown`.
    fn finish_result_list(
        &mut self,
        columns: &mut [&mut ast::Expr],
        usage: ResultListUse,
        context: &dyn ast::ColumnTypes,
    ) -> Result<()>;

    /// The table name and the columns of a function call in FROM.
    /// Example: `FROM generate_series(1, 3) AS g(n)` is a table `g` with one int4 column `n`.
    /// - `call`: the typed call, after [Self::finish_expr].
    /// - `clause`: [ExprClauseKind::FromFunction] for a call in FROM, or
    ///   [ExprClauseKind::Result] for a call that returns a set in a select list.
    fn function_columns(
        &self,
        call: &ast::Expr,
        name: &str,
        alias: Option<&str>,
        columns: Option<&ast::TableCallColumns>,
        clause: ExprClauseKind,
        context: &dyn ast::ColumnTypes,
    ) -> Result<(String, Vec<(String, ast::ValueType)>)>;

    /// The type and the collation of a typed expression.
    /// Example: int4 for `a + 1` when `a` is an int4 column.
    fn value_type(&self, expr: &ast::Expr, context: &dyn ast::ColumnTypes) -> ast::ValueType;

    /// The type that the recursive term of a CTE sees for a column of the non-recursive term.
    /// Example: in `WITH RECURSIVE r(x) AS (SELECT 'a' UNION ALL ..)`, `x` is text.
    fn recursive_column_type(&self, non_recursive: ast::ValueType) -> ast::ValueType;

    /// Fails when the recursive term changed the type of column `index` of the CTE `name`.
    /// Example: `WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1.5 FROM r)` fails,
    /// because `n` is integer in the first term and numeric in the second.
    fn check_recursive_column(
        &self,
        name: &str,
        index: usize,
        declared: ast::ValueType,
        overall: ast::ValueType,
    ) -> Result<()>;

    /// Ends the statement and returns the type of each `$n` parameter.
    /// Example: [int4] for `SELECT $1 + 1`. Fails when a parameter has no type.
    fn finish_statement(&mut self) -> Result<Vec<ast::DialectType>>;
}
