//! How a dialect with its own type system types a statement.
//!
//! Name binding is the engine's: it finds the table of each column, plans
//! subqueries and lists aggregates. Types are the dialect's: it chooses the
//! function of each operator, call and cast, and the type of each column of
//! each query. Name binding calls the dialect at the points where PostgreSQL's
//! parse analysis makes a type decision:
//!
//! - after it binds the children of a node ([StatementTyper::type_node]),
//! - when an expression is complete in its place ([StatementTyper::finish_expr]),
//! - where a value is stored in a column ([StatementTyper::coerce_to_column]),
//! - where several expressions supply one column ([StatementTyper::unify]),
//! - and when a query's result list is complete
//!   ([StatementTyper::finish_result_list]).
//!
//! After binding, an expression of a dialect that types holds only
//! [ast::Typed] nodes and nodes that mean the same in every dialect: columns,
//! `AND`, `OR` and `NOT` on booleans, NULL tests of values that are not rows,
//! and the results of subqueries. The planner and the code generator refuse
//! any other node with an assertion. No engine rule types or converts a value
//! of such a dialect. The code that computes each value is the dialect's
//! too: [super::code] has what the dialect gives the engine to run.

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

/// The dialect's type system. A dialect that has one returns it from
/// [super::Dialect::typer]. SQLite has no type system of this kind: it has
/// no typer, and the engine's rules run.
#[turso_macros::delegatable(module = crate::dialect::typer)]
pub trait DialectTyper {
    /// Starts the typing of one statement. The statement keeps the typer
    /// with its other state, which does not borrow the dialect, so the typer
    /// owns what it needs of the dialect. The declared type of a parameter
    /// (the Parse message or PREPARE in PostgreSQL) is in its node
    /// ([ast::ParameterKind::Declared]). The typer infers an undeclared type
    /// from the first use of the parameter.
    ///
    /// `search_order` is the order of the namespaces in which the statement
    /// looks up a name without a namespace: the search path of PostgreSQL,
    /// without the namespaces whose USAGE the role of the statement lacks.
    /// `usage_role` is the role whose USAGE a name with a namespace needs
    /// when the typer looks it up (LookupExplicitNamespace in PostgreSQL).
    /// The engine changes it while the statement compiles, such as for a
    /// definition that is stored, so the typer reads it at each lookup.
    fn statement_typer(
        &self,
        search_order: &[NamespaceRef],
        usage_role: &UsageRole,
    ) -> Box<dyn StatementTyper>;

    /// The type and the collation of a column declared as `ty` with
    /// `collation` (typenameTypeIdAndMod and GetColumnDefCollation in
    /// PostgreSQL). A name without a namespace is looked up in the
    /// namespaces of `search_order`, as in [DialectTyper::statement_typer]. A
    /// definition that the schema stores is read with no namespaces, so it
    /// must name each type that is not built in with its namespace. A name
    /// with a namespace needs USAGE of `usage_role` on it, as in
    /// [DialectTyper::statement_typer]. Fails when the dialect has no such type,
    /// the modifier is not valid for it, or the role lacks USAGE.
    fn type_of_declaration(
        &self,
        ty: &ast::Type,
        collation: Option<&ast::Name>,
        search_order: &[NamespaceRef],
        usage_role: &UsageRole,
    ) -> Result<ast::ValueType>;

    /// How CREATE TABLE AS declares its column `column`, whose values have
    /// the type `ty`: a type name and a collation that
    /// [DialectTyper::type_of_declaration] reads back as `ty` with no namespaces.
    /// Fails with the error of the dialect for a type that a column cannot
    /// have, such as a pseudo-type of PostgreSQL (42P16).
    fn declaration_of_type(&self, column: &str, ty: ast::ValueType) -> Result<DeclaredType>;

    /// The dialect's boolean type: the type of a condition.
    fn boolean_type(&self) -> ast::TypeId;

    /// What the planner and the code generator know of `function`: the
    /// facts of its pg_proc row in PostgreSQL, and the engine's code for it
    /// when it is a function of a sequence that the engine runs itself.
    fn function_info(&self, function: ast::FunctionId) -> FunctionProperties;

    /// The name of the schema that a stored definition writes before the
    /// name of a call that resolved to `target`, or None for a function or
    /// a type that a stored definition finds by its name alone (one of
    /// pg_catalog in PostgreSQL). The schema stores the text of a
    /// definition, and reads the text with the search path of no session.
    fn call_schema_qualifier(&self, target: CallTarget) -> Option<String>;

    /// How values of `ty` are ordered and compared for equality when the
    /// statement names no operator: the default btree operator class of the
    /// type, and its hash operator class (get_sort_group_operators and the
    /// type cache in PostgreSQL). Fails when the type has no order and
    /// `need` asks for one, with the error of PostgreSQL (42883).
    fn key_order(&self, ty: ast::ValueType, need: KeyNeed) -> Result<KeyOrder>;

    /// Whether a column of the type `ty` that is alone the PRIMARY KEY of a
    /// table is the row id of the table. The table then keeps no index for
    /// the key: its tree is in the order of the row ids. A row id is a 64-bit
    /// integer, and the engine orders row ids as integers. So the answer is
    /// yes only for a type whose stored value is an integer and whose order
    /// is the order of integers ([KeyOrder::engine_order]). False is always
    /// safe: the key then has an index.
    fn primary_key_is_row_id(&self, ty: ast::ValueType) -> Result<bool>;

    /// What `operator` tests about its operand on `key_side`, when a search
    /// in keys of the type `key` can run the operator. The keys are in the
    /// order of [DialectTyper::key_order] for that type. `input_collation`
    /// is the collation that the function of the operator uses. None when a
    /// search cannot run the operator: the statement then tests each row.
    ///
    /// In PostgreSQL this is match_opclause_to_indexcol: the operator, or its
    /// commutator when the key is the right operand, is a member of the
    /// operator family of the key (pg_amop), and the collation of the key is
    /// the input collation of the operator. The dialect must also say None
    /// when the engine cannot compare a key with the other operand as the
    /// comparison function of the family for their two types does
    /// (pg_amproc).
    fn key_search(
        &self,
        operator: ast::OperatorId,
        input_collation: ast::CollationId,
        key: ast::ValueType,
        key_side: BinaryExprSide,
    ) -> Result<Option<KeySearch>>;

    /// The keys with which a hash table finds the pairs of values for which
    /// `operator` is true: the key of a value of the left operand and the key
    /// of a value of the right operand. `lhs` and `rhs` are the operands
    /// with their types, and `input_collation` is the collation that the
    /// function of the operator uses. Each key is an expression that the
    /// dialect writes over the operand. For each pair of values for which
    /// the operator is true, no key is NULL, and the two keys are equal in
    /// the equality of [DialectTyper::key_order] for their type, which is
    /// one type for both keys. Equal keys do not say that the operator is
    /// true, so the engine also runs the operator on each pair that the
    /// hash table gives. None when the dialect has no such keys for the
    /// operator: the statement then tests each pair of rows.
    ///
    /// In PostgreSQL a hash join runs an operator that can be hashed
    /// (op_hashjoinable), and the key of an operand is the call of the hash
    /// support function of its type in a hash operator family that has the
    /// operator (get_op_hash_functions: pg_amop and pg_amproc).
    fn hash_keys(
        &self,
        operator: ast::OperatorId,
        input_collation: ast::CollationId,
        lhs: (&ast::Expr, ast::ValueType),
        rhs: (&ast::Expr, ast::ValueType),
    ) -> Result<Option<HashKeys>>;

    /// The operator of `family` that tests `strategy` between a left value of
    /// type `left` and a right value of type `right` (pg_amop). The planner
    /// uses it to write a comparison that it derives, such as the equality
    /// of two columns that are both equal to a third.
    fn family_operator(
        &self,
        family: OperatorFamily,
        left: ast::TypeId,
        right: ast::TypeId,
        strategy: Strategy,
    ) -> Option<ast::OperatorId>;

    /// How the foreign key `fk` of the table `child_table` compares a value
    /// of its column `child_column`, of type `child`, with a value of the
    /// column `parent_column` of the parent key, of type `parent` (the type
    /// checks of ATAddForeignKeyConstraint in PostgreSQL). The checks of the
    /// key and its actions compare so. Fails with the error of the dialect
    /// when the two types cannot be compared, and with SQLSTATE 0A000 when
    /// the engine cannot compare them as the dialect does.
    fn foreign_key_comparison(
        &self,
        fk: &crate::schema::ForeignKey,
        child_table: &str,
        child_column: &str,
        child: ast::ValueType,
        parent_column: &str,
        parent: ast::ValueType,
    ) -> Result<crate::dialect::ForeignKeyComparison>;

    /// The body of `function` when the function is written in SQL
    /// (pg_proc.prolang `sql` in PostgreSQL), or None when it is not. Name
    /// binding puts the body in place of each typed call of the function and
    /// of each operator whose function it is (inline_function in
    /// PostgreSQL). The body is one expression of SQL syntax, which reads
    /// parameter n of the function as the numbered parameter n. It can have
    /// a subquery, which reads the parameters too. Fails with SQLSTATE 0A000
    /// for a function written in SQL whose calls no such expression can
    /// stand for.
    fn sql_function_body(&self, function: ast::FunctionId) -> Result<Option<SqlBody>>;

    /// The code that gives one value for each call: the code of a function
    /// that a typed node names, or the code of a typed node that names no
    /// function. The engine asks when it prepares a statement that has the
    /// node. Fails with SQLSTATE 0A000 when the dialect has no code for
    /// `request`.
    fn scalar_code(&self, request: ScalarRequest) -> Result<Arc<dyn ScalarCode>>;

    /// The sequence that `value`, the constant first argument of a call of a
    /// function of a sequence ([FunctionProperties::sequence]), names: its
    /// namespace and its name. `value` is not NULL. Fails with the error of
    /// the dialect when the value names no relation or a relation that is
    /// not a sequence.
    fn sequence_of(&self, value: &ast::Datum) -> Result<(NamespaceRef, String)>;

    /// The code of `function`, the comparison function of an order
    /// ([KeyOrder::compare]), for the keys of a sort, a group or an index.
    /// The engine asks when it prepares a statement that compares such keys
    /// and when it reads the definition of an index. Fails with SQLSTATE
    /// 0A000 when the dialect has no code for the function.
    fn comparison_code(&self, function: ast::FunctionId) -> Result<Arc<dyn ComparisonCode>>;

    /// The code that gives one value for the rows of a group: the code of
    /// an aggregate function, or the code that builds the array of an
    /// `ARRAY(subquery)`. Fails with SQLSTATE 0A000 when the dialect has no
    /// code for `request`.
    fn aggregate_code(&self, request: AggregateRequest) -> Result<Arc<dyn AggregateCode>>;

    /// The code of `function` as a statement calls it in FROM: a function
    /// that returns a set, or one that returns one value or one row. Fails
    /// with SQLSTATE 0A000 when the dialect has no code for the function.
    fn table_function_code(&self, function: ast::FunctionId) -> Result<Arc<dyn TableFunctionCode>>;

    /// The code that reads the elements of an array of type `array` and
    /// that builds an array from converted elements. Fails with SQLSTATE
    /// 0A000 when the dialect has no code for the type.
    fn array_code(&self, array: ast::ValueType) -> Result<Arc<dyn ArrayCode>>;

    /// The functions that convert a value of type `source` to type `target`
    /// through text: the output function of `source` and the input function
    /// of `target` (getTypeOutputInfo and getTypeInputInfo in PostgreSQL).
    /// Neither function gets a type modifier or a collation. The typer wrote
    /// a cast from `source` to `target`, so both functions exist.
    /// [DialectTyper::scalar_code] fails for one that has no code.
    fn io_coercion(&self, source: ast::TypeId, target: ast::TypeId) -> IoCoercion;

    /// The output function of `ty` (getTypeOutputInfo in PostgreSQL) and the
    /// type of the text that it returns. Its one argument is a value of `ty`.
    /// Every type has one. [DialectTyper::scalar_code] fails for one that has
    /// no code.
    fn output_function(&self, ty: ast::TypeId) -> (ast::FunctionId, ast::ValueType);

    /// True when a [ast::Typed::Relabel] to the type `ty` can get a value
    /// whose stored form is not the stored form of `ty`, although the two
    /// types are binary-compatible. The engine then runs the code of
    /// [super::NodeCode::Relabel] on the value instead of copying it.
    fn relabel_changes_stored_form(&self, ty: ast::TypeId) -> bool;

    /// The constraints of the domain `domain` that a [ast::Typed::CoerceToDomain]
    /// node checks (the constraints of the domain in the type cache of
    /// PostgreSQL). The engine asks when it prepares a statement with such a
    /// node, so each statement binds and types the checks again from the
    /// catalog of the dialect.
    fn domain_constraints(&self, domain: ast::TypeId) -> Result<DomainConstraints>;
}

/// How a search on a key runs an operator ([DialectTyper::key_search]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KeySearch {
    /// What the operator tests, read as `key <strategy> probe`, where the
    /// probe is the operand that is not the key.
    pub strategy: Strategy,
    /// The order of the keys: the answer of [DialectTyper::key_order] for
    /// the type of the key and [KeyNeed::Order].
    pub order: KeyOrder,
}

/// The keys of the two operands of an operator for a hash table
/// ([DialectTyper::hash_keys]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HashKeys {
    /// The key of a value of the left operand.
    pub lhs: ast::Expr,
    /// The key of a value of the right operand.
    pub rhs: ast::Expr,
}

/// The constraints of a domain ([DialectTyper::domain_constraints]).
#[derive(Debug, Clone)]
pub struct DomainConstraints {
    /// The value must not be NULL. The engine checks it before the checks.
    pub(crate) not_null: bool,
    /// The CHECK constraints, in the order in which the engine runs them.
    pub(crate) checks: Vec<DomainCheck>,
}

/// One CHECK constraint of a domain.
#[derive(Debug, Clone)]
pub struct DomainCheck {
    /// The name of the constraint, which [super::NodeCode::DomainCheck]
    /// gives back to the dialect.
    pub name: String,
    /// The condition, not bound and not typed. It reads the value as
    /// [ast::Typed::CoerceToDomainValue]. A NULL or true result passes.
    pub expr: ast::Expr,
}

/// A type as a column definition declares it ([DialectTyper::declaration_of_type]).
#[derive(Debug, Clone)]
pub struct DeclaredType {
    pub ty: ast::Type,
    /// The COLLATE clause of the column, when the collation is not the one
    /// of the type.
    pub collation: Option<ast::Name>,
}

/// The body of a function written in SQL ([DialectTyper::sql_function_body]).
#[derive(Debug, Clone)]
pub struct SqlBody {
    /// The name of the function, as an error message names it.
    pub name: String,
    pub body: ast::Expr,
}

/// The error of a statement part that reaches an engine rule in a dialect
/// that types, because name binding does not call the typer for `part` yet.
/// It is a refusal of a feature that the engine does not support yet
/// (SQLSTATE 0A000 in PostgreSQL), not an internal error.
// FIXME(pg-typer-hooks): every use of this is a hook that is not wired.
// Remove the function with its last use.
pub(crate) fn not_wired(part: &str) -> crate::LimboError {
    crate::LimboError::NotSupported(format!("the dialect's typer does not type {part} yet"))
}

/// The typing of one statement (PostgreSQL's ParseState). It keeps the types
/// of the parameters of the statement.
pub trait StatementTyper {
    /// Types `node`, whose children are bound and typed. Replaces a node of
    /// SQL syntax by an [ast::Typed] node, and converts its children as the
    /// node needs: an operator converts its operands to the types of the
    /// function it chooses, and a constant with no type takes the type that
    /// the node wants. Leaves a node that needs no type (a column, `AND`,
    /// `IS NULL` of a value that is not a row, the result of a subquery) as
    /// it is, after it checks the types of the children.
    ///
    /// A function call that the engine lists as an aggregate or a window
    /// call is not typed here: [StatementTyper::resolve_call] does it.
    fn type_node(&mut self, node: &mut ast::Expr, context: &dyn ast::BoundTypes) -> Result<()>;

    /// Chooses the function of `call` (ParseFuncOrColumn in PostgreSQL), an
    /// [ast::Expr::FunctionCall] or an [ast::Expr::FunctionCallStar], from
    /// the types of its arguments, which are bound and typed, and converts
    /// the arguments to the types of its parameters. Name binding calls it
    /// before it decides what to do with the call, because only the chosen
    /// function says whether the call is an aggregate.
    ///
    /// With [CallKind::Scalar] the typer replaces `call` by the typed node.
    /// That node is not always an [ast::Typed::Func]: PostgreSQL reads
    /// `int4(x)` as a cast. With another kind the typer keeps the call node
    /// with the converted arguments. A call with OVER has
    /// [CallKind::Window], also when its function is an aggregate
    /// (PostgreSQL's ParseFuncOrColumn). Name binding writes the
    /// [ast::Typed::Aggregate] node from it and from the returned
    /// [ChosenCall], and refuses a call of [CallKind::Window], which has no
    /// typed node yet.
    fn resolve_call(
        &mut self,
        call: &mut ast::Expr,
        shape: CallShape,
        context: &dyn ast::BoundTypes,
    ) -> Result<ChosenCall>;

    /// Completes `expr`, which is typed, for `place`: a condition becomes a
    /// boolean, a LIMIT becomes a 64-bit integer, and each node gets its
    /// collation (coerce_to_boolean, coerce_to_specific_type and
    /// assign_expr_collations in PostgreSQL).
    fn finish_expr(
        &mut self,
        expr: &mut ast::Expr,
        place: ExprPlace,
        context: &dyn ast::BoundTypes,
    ) -> Result<()>;

    /// Converts `expr` to the type of the column `target` that stores it
    /// (transformAssignedExpr in PostgreSQL). Fails with the error of
    /// PostgreSQL when the type of `expr` has no assignment cast to it.
    fn coerce_to_column(
        &mut self,
        expr: &mut ast::Expr,
        target: &AssignTarget<'_>,
        context: &dyn ast::BoundTypes,
    ) -> Result<()>;

    /// Converts `body`, the typed body of an SQL function that name binding
    /// puts in place of a call, to `result`, the type of the call
    /// (check_sql_fn_retval in PostgreSQL). Fails with the error of the
    /// dialect when the body has a type that the function cannot return.
    fn coerce_sql_body_to_result(
        &mut self,
        body: &mut ast::Expr,
        result: ast::ValueType,
        context: &dyn ast::BoundTypes,
    ) -> Result<()>;

    /// Makes `body`, the typed body of a strict SQL function that name
    /// binding puts in place of a call, give NULL when an argument of the
    /// call is NULL. Parameter n of the function is in `body` a Param node
    /// of the type `parameters[n - 1]`, and name binding puts the argument
    /// in its place afterwards. The engine does not call the function, so
    /// the body must give what the call of a strict function gives. Fails
    /// with SQLSTATE 0A000 when the dialect cannot make the body so.
    fn make_sql_body_strict(
        &mut self,
        body: &mut ast::Expr,
        parameters: &[ast::DialectType],
        context: &dyn ast::BoundTypes,
    ) -> Result<()>;

    /// Chooses the common type of `inputs`, which all supply one column or
    /// one value, and converts each of them to it (select_common_type and
    /// coerce_to_common_type in PostgreSQL). The inputs are the values of one
    /// column in the rows of a VALUES list, the columns at one position of
    /// the arms of a set operation, or the two columns that a JOIN USING
    /// merges. `contexts` has the typing context of each input.
    fn unify(
        &mut self,
        inputs: &mut [&mut ast::Expr],
        contexts: &[&dyn ast::BoundTypes],
        place: UnifyPlace,
    ) -> Result<ast::ValueType>;

    /// Completes the result list of a query. With
    /// [ResultListUse::Query], a column that still has no type becomes text
    /// (resolveTargetListUnknowns in PostgreSQL). The arm of a set operation
    /// and the source of an INSERT keep such a column, because
    /// [StatementTyper::unify] or [StatementTyper::coerce_to_column] gives it the type
    /// of its target.
    fn finish_result_list(
        &mut self,
        columns: &mut [&mut ast::Expr],
        usage: ResultListUse,
        context: &dyn ast::BoundTypes,
    ) -> Result<()>;

    /// The name of the table of the call `call` in FROM, and its columns.
    /// `call` is a [ast::Typed::Func] that [StatementTyper::finish_expr] completed
    /// for [ExprPlace::FromFunction]. Each column has its name and its type,
    /// after `columns` renamed them and added the ordinality column
    /// (addRangeTableEntryForFunction in PostgreSQL).
    /// `name` is the name of the function as the statement writes it, and
    /// `alias` the name of the table. Fails with the error of PostgreSQL
    /// for a column definition list that the function does not take, or
    /// for too many column aliases.
    fn function_columns(
        &self,
        call: &ast::Expr,
        name: &str,
        alias: Option<&str>,
        columns: Option<&ast::TableCallColumns>,
        context: &dyn ast::BoundTypes,
    ) -> Result<(String, Vec<(String, ast::ValueType)>)>;

    /// The type and the collation of `expr`, which is typed (exprType,
    /// exprTypmod and exprCollation in PostgreSQL).
    fn value_type(&self, expr: &ast::Expr, context: &dyn ast::BoundTypes) -> ast::ValueType;

    /// The type that the recursive term of a recursive CTE reads for a
    /// column that has the type `non_recursive` in the non-recursive term. A
    /// column with no type yet is text, and any other column keeps its type
    /// (determineRecursiveColTypes in PostgreSQL). The non-recursive term
    /// itself keeps the column with no type, as an arm of a set operation
    /// does.
    fn recursive_column_type(&self, non_recursive: ast::ValueType) -> ast::ValueType;

    /// Checks column `index` of the recursive CTE `name`: `declared` is its
    /// type in the non-recursive term, which the recursive term read, and
    /// `overall` is the type that the union of both terms gave it. PostgreSQL
    /// fails when they differ (analyzeCTE in parse_cte.c).
    fn check_recursive_column(
        &self,
        name: &str,
        index: usize,
        declared: ast::ValueType,
        overall: ast::ValueType,
    ) -> Result<()>;

    /// Ends the statement. Returns the type of each parameter. Fails when a
    /// parameter has no type (check_variable_parameters in PostgreSQL).
    fn finish_statement(&mut self) -> Result<Vec<ast::DialectType>>;
}
