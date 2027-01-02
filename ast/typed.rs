//! Expression nodes for a typed dialect.
//!
//! The parser writes [Unresolved] nodes for syntax whose meaning depends on types, such as an
//! operator. During binding the dialect replaces each one with a [Typed] node, which says
//! which function runs and what type the result has. The typed nodes follow PostgreSQL's
//! `primnodes.h`.

use std::num::NonZeroU32;

use crate::{Expr, Parameter, Select, SortedColumn, TableInternalId};

/// A dialect's type id (a pg_type oid in PostgreSQL).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct TypeId(pub u32);

/// A type modifier (PostgreSQL's typmod), such as the length in `varchar(5)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct TypeMod(pub i32);

impl TypeMod {
    /// No modifier (-1 in PostgreSQL).
    pub const NONE: TypeMod = TypeMod(-1);
}

/// A type and its modifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct DialectType {
    pub id: TypeId,
    pub modifier: TypeMod,
}

impl DialectType {
    /// The type `id` with no modifier.
    pub const fn plain(id: TypeId) -> Self {
        Self {
            id,
            modifier: TypeMod::NONE,
        }
    }
}

/// A dialect's collation id (a pg_collation oid in PostgreSQL).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct CollationId(pub u32);

impl CollationId {
    /// The value's type is not collatable.
    pub const NONE: CollationId = CollationId(0);
}

/// A dialect's function id (a pg_proc oid in PostgreSQL).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct FunctionId(pub u32);

/// A dialect's operator id (a pg_operator oid in PostgreSQL).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct OperatorId(pub u32);

/// The type and the collation of a value: of a column, or of an expression.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ValueType {
    pub ty: DialectType,
    pub collation: CollationId,
}

/// How `left IN (subquery)` or `left op ANY (subquery)`, or ALL, compares its left side with one
/// column of the subquery.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct InSubqueryColumnTest {
    /// The operator `op`. It is `=` for IN.
    pub operator: OperatorId,
    /// The function of `operator`. With [crate::SubqueryColumnTests::Order], the btree comparison
    /// function of the pair.
    pub function: FunctionId,
    pub input_collation: CollationId,
    /// The subquery's column, read as a [Typed::CaseTest], with any conversion around it.
    pub value: Expr,
}

/// A value in stored form (PostgreSQL's Datum). Only the dialect's functions read it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Datum {
    Null,
    Integer(i64),
    /// The bits of an f64, so that NaN and -0 compare as themselves.
    Float(u64),
    Text(String),
    Blob(Vec<u8>),
}

impl Datum {
    pub fn is_null(&self) -> bool {
        matches!(self, Datum::Null)
    }
}

/// The name of an operator as written: `+`, or `OPERATOR(pg_catalog.+)`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct OperatorName {
    pub schema: Option<String>,
    pub name: String,
}

impl OperatorName {
    pub fn unqualified(name: impl Into<String>) -> Self {
        Self {
            schema: None,
            name: name.into(),
        }
    }
}

/// How a printer shows a call, a cast or a row (PostgreSQL's CoercionForm). The engine ignores it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum CoercionForm {
    /// `f(x)`.
    ExplicitCall,
    /// `x::t` or `CAST(x AS t)`.
    ExplicitCast,
    /// A cast that the typer added (COERCE_IMPLICIT_CAST).
    ImplicitCast,
    /// SQL's special syntax, such as `EXTRACT(x FROM y)`.
    SqlSyntax,
}

/// What `IS [NOT] TRUE | FALSE | UNKNOWN` tests for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum BooleanTest {
    IsTrue,
    IsNotTrue,
    IsFalse,
    IsNotFalse,
    IsUnknown,
    IsNotUnknown,
}

/// A function that SQL writes as a keyword, such as CURRENT_DATE.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum SqlValueFunction {
    CurrentDate,
    CurrentTime,
    CurrentTimestamp,
    LocalTime,
    LocalTimestamp,
    CurrentRole,
    CurrentUser,
    User,
    SessionUser,
    CurrentCatalog,
    CurrentSchema,
}

// The types that core and the dialect's typer pass to each other.
// The hook traits are in `core/dialect/typer.rs`.

/// The result of `StatementTyper::resolve_call`: the function that a call means.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallResolution {
    pub target: CallTarget,
    pub kind: CallKind,
    pub result: ValueType,
    pub input_collation: CollationId,
}

/// What the name of a call resolved to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallTarget {
    Function(FunctionId),
    /// A type: the call is a cast written as a call, such as `int4(x)`.
    Cast(TypeId),
}

/// What kind of function a call runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallKind {
    /// One value per call, such as `lower(x)`.
    Scalar,
    /// A normal aggregate: one value per group, such as `sum(x)`. Not used for calls with OVER.
    Aggregate,
    /// A call with OVER: one value per row, such as `row_number() OVER ()`. `aggregate` is true
    /// for `sum(x) OVER ()`.
    Window { aggregate: bool },
    /// A set of rows, such as `generate_series(1, 3)`.
    SetReturning,
}

/// Where an expression is in a statement (PostgreSQL's ParseExprKind).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExprClauseKind {
    /// WHERE, HAVING, JOIN ON, FILTER, CHECK and so on. `clause` names it in the error.
    Condition { clause: &'static str },
    /// LIMIT, OFFSET, or a ROWS frame offset.
    LimitOffset { clause: &'static str },
    /// A result column of a query, or of RETURNING.
    Result,
    /// A term of GROUP BY, ORDER BY, DISTINCT ON or PARTITION BY.
    SortOrGroup,
    /// An argument of a function in FROM.
    FromFunction,
    /// The expression of an index key.
    IndexKey,
    /// A value that a column stores, already converted to the column's type.
    Stored,
    /// A value in a VALUES row, after its column got a common type.
    ValuesRow,
}

/// The column that an assignment stores a value in.
#[derive(Debug, Clone, Copy)]
pub struct AssignTarget<'a> {
    pub column: &'a str,
    pub ty: ValueType,
    pub kind: AssignKind,
}

/// Which statement part stores the value. The error names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AssignKind {
    Insert,
    Update,
    /// The DEFAULT of the column.
    Default,
    /// The expression of a generated column.
    Generated,
    /// A value that the body of a trigger assigns to a column of the NEW row, such as the
    /// value of `NEW.b := 1` in PL/pgSQL.
    NewRow,
}

/// What [StatementTyper::unify] unifies. The error names it.
/// A chain of set operations calls the hook once per operation, from the left.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnifyKind {
    Union,
    /// Its inputs can have different collations, and the column then has none.
    UnionAll,
    Intersect,
    Except,
    Values,
    JoinUsing,
}

/// How a query's result list is used.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResultListUse {
    /// The result of a statement, of a subquery in FROM, or of a CTE.
    Query,
    /// An arm of a set operation.
    SetOperationArm,
    /// The query of a subquery that is an input of a set operation
    /// ([crate::SelectTable::Select::set_operation_input]).
    SetOperationInput,
    /// The source of an INSERT.
    InsertSource,
}

/// What the planner needs to know about a function.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FunctionProperties {
    /// Returns NULL when an argument is NULL. The engine then skips the call.
    pub strict: bool,
    pub volatility: FunctionVolatility,
    /// The declared result type. The call node can have another type.
    /// Example: the cast `x::varchar(5)` has the type varchar(5), but its function returns varchar.
    pub result: DialectType,
    /// Set for a sequence function that the engine runs itself.
    pub sequence: Option<SequenceFunction>,
}

/// What the planner needs to know about a typed node, apart from its sub-expressions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NodeProperties {
    /// The volatility of the functions that the node runs.
    pub volatility: FunctionVolatility,
    /// The node can fail for some values. Example: `a / b` fails when `b` is 0. The planner must
    /// not run it for a row that the original plan does not run it for.
    pub can_fail: bool,
}

/// A sequence function that the engine runs itself, because sequence state is in engine storage.
/// The first argument is a constant that names the sequence ([DialectTyper::sequence_of]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SequenceFunction {
    /// nextval.
    NextVal,
    /// setval. With a false third argument, the next nextval gives this value.
    SetVal,
}

/// How long a call with the same arguments gives the same value. An expression is as volatile as
/// its most volatile call, which is the greatest value here.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum FunctionVolatility {
    /// Always. Example: `lower('A')`.
    Immutable,
    /// For the whole statement. Example: `now()`.
    Stable,
    /// Not even for two calls in one statement. Example: `random()`.
    Volatile,
}

/// A btree operator family (a pg_opfamily oid): operators that agree on one order.
/// Example: integer_ops has `<`, `=` and `>` for every pair of int2, int4 and int8.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct OperatorFamily(pub u32);

/// What an operator tests in a btree family's order (pg_amop.amopstrategy).
/// Example: `Less` for `<`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Strategy {
    Less,
    LessEqual,
    Equal,
    GreaterEqual,
    Greater,
}

/// What a caller of [DialectTyper::key_order] needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyRequirement {
    /// An order: ORDER BY, an index key, MIN and MAX.
    Order,
    /// Only equality: GROUP BY, DISTINCT, set operations. A type with no order can have it.
    Equality,
    /// Equality for a recursive UNION. The type needs a hash function too.
    RecursiveUnion,
}

/// How the engine orders and compares a key: index, sort, group or hash.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KeyOrder {
    /// None when the type has only equality.
    pub family: Option<OperatorFamily>,
    /// The type's `=` operator.
    pub equal: OperatorId,
    /// The type's `<` operator.
    pub less: Option<OperatorId>,
    /// The comparison function. It returns negative, zero or positive.
    pub compare: Option<FunctionId>,
    /// The hash function, if the type has one. Equal values have the same hash.
    pub hash: Option<FunctionId>,
    /// The collation that `compare` and `hash` use.
    pub collation: CollationId,
    /// True when core's own comparison of stored values agrees with `compare`, so core
    /// compares without a call. Example: int4 is stored as an integer.
    /// Claim it only when a test proves it.
    pub native_order: bool,
}

/// Syntax that needs types to resolve. Binding replaces each one with a [Typed] node,
/// so the planner never sees one.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Unresolved {
    /// `left name right`, or the prefix operator `name right`.
    /// LIKE, ILIKE and SIMILAR TO are operators too.
    Operator {
        name: OperatorName,
        left: Option<Expr>,
        right: Expr,
    },
    /// `left name ANY (right)` or `left name ALL (right)`. `right` is an array.
    /// It can be an array that a subquery returns: `1 = ANY ((SELECT nums FROM t)::int[])`.
    Quantified {
        name: OperatorName,
        all: bool,
        left: Expr,
        right: Expr,
    },
    /// `left name ANY (SELECT ..)` or `left name ALL (SELECT ..)`.
    /// It compares `left` with each row of `subquery`. In the condition of a policy, the value of
    /// `(SELECT value)` replaces the subquery before the typer runs.
    QuantifiedSubLink {
        name: OperatorName,
        all: bool,
        left: Expr,
        subquery: Expr,
    },
    /// `arg IS [NOT] TRUE | FALSE | UNKNOWN`.
    BooleanTest { arg: Expr, test: BooleanTest },
    /// `NULLIF(left, right)`.
    NullIf { left: Expr, right: Expr },
    /// `COALESCE(args)`.
    Coalesce(Vec<Expr>),
    /// `GREATEST(args)` or `LEAST(args)`.
    MinMax { greatest: bool, args: Vec<Expr> },
    /// `lhs [NOT] BETWEEN SYMMETRIC start AND end`. Without SYMMETRIC the
    /// parser writes [Expr::Between].
    BetweenSymmetric {
        lhs: Expr,
        not: bool,
        start: Expr,
        end: Expr,
    },
    /// `ROW(args)` or `(a, b)`.
    Row(Vec<Expr>),
    /// `ARRAY[a, b]`. In `ARRAY[[1, 2], [3, 4]]` each inner array is an element.
    Array(Vec<Expr>),
    /// The row of a table of the query as one value: `t` or `t.*` in `SELECT to_json(t) FROM t`.
    /// No parser writes it. Name binding writes it when the dialect accepts the name
    /// (`DialectChecks::check_whole_row_reference`).
    WholeRow(WholeRow),
    /// A bit-string constant: `B'0101'` is `b0101` and `X'1F'` is `x1F`.
    BitString(String),
    /// `CURRENT_DATE` and the other keyword functions.
    SqlValueFunction {
        function: SqlValueFunction,
        precision: Option<i32>,
    },
    /// `base[..][..]`. `a[1][2]` is one node, and `(a[1])[2]` is two.
    Subscript {
        base: Expr,
        indices: Vec<SubscriptIndex>,
    },
    /// `(base).field`.
    FieldSelect { base: Expr, field: String },
    /// `ARRAY(subquery)`.
    ArraySubLink(Box<Select>),
    /// A call in SQL's own syntax, such as `EXTRACT(f FROM x)`. It wraps the plain call. The typed
    /// node gets [CoercionForm::SqlSyntax], so that a printer writes the syntax again.
    SqlSyntaxCall(Expr),
}

/// The row of a table of the query ([Unresolved::WholeRow]).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct WholeRow {
    pub table: TableInternalId,
    /// The name that the query gives the table.
    pub refname: String,
    pub source: RowSource,
    /// The bound row id of the table, when it has one.
    pub row_id: Option<Expr>,
    /// The bound columns, in the order of `SELECT t.*`.
    pub fields: Vec<Expr>,
    /// The name of each field in the query. Two fields can have one name, as in
    /// `SELECT to_json(s) FROM (SELECT 1 AS a, 2 AS a) s`.
    pub colnames: Vec<String>,
}

/// What a table of the query reads, for the row of the table ([WholeRow]).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum RowSource {
    Stored(StoredTable),
    /// One function call, with the type that the call returns. Example:
    /// `generate_series(1, 3) AS g(n)`.
    Function(TypeId),
    /// A subquery, a CTE, VALUES or a function WITH ORDINALITY: no catalog has a type of its rows.
    Query,
    /// A virtual table that is not a function call, by its name. Example: `pg_class` in the
    /// PostgreSQL frontend.
    Virtual(String),
}

/// A table that a database stores.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct StoredTable {
    /// The database of the connection, as in [Expr::Column].
    pub database: usize,
    /// The namespace id of the table. 0 is the namespace of the database itself.
    pub namespace: u32,
    pub name: String,
}

/// One subscript: `[upper]` or `[lower:upper]`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct SubscriptIndex {
    /// The written lower bound of a slice.
    pub lower: Option<Expr>,
    /// The subscript, or the written upper bound of a slice.
    pub upper: Option<Expr>,
    /// The subscript has a colon.
    pub slice: bool,
}

/// An expression after typing. It says which function runs and what type the result has.
/// The PostgreSQL node that a variant follows is in parentheses.
/// Its children are typed nodes, or nodes that mean the same in every dialect, such as a column.
#[derive(Debug, Clone, PartialEq, Eq, strum::IntoStaticStr)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Typed {
    /// A constant (Const). Example: `1.5` is a numeric constant.
    /// `value` holds it in the stored form of `ty`.
    Const {
        value: Datum,
        ty: DialectType,
        collation: CollationId,
    },
    /// A statement parameter with its type (Param).
    /// Example: `$1` in `WHERE id = $1` is int4 when `id` is int4.
    Param {
        parameter: Parameter,
        ty: DialectType,
        collation: CollationId,
        /// The number that the typer gave this use of a parameter that has no type yet. None when
        /// the parameter has a type. A stored expression does not have it, because each parameter
        /// in it has a type.
        #[cfg_attr(feature = "serde", serde(skip))]
        untyped_use: Option<NonZeroU32>,
    },
    /// A value that core already computed and keeps in `register`.
    /// Example: a foreign key check compares the parent key with the child's value in a register.
    ExecParam {
        register: usize,
        ty: DialectType,
        collation: CollationId,
    },
    /// A function call (FuncExpr). Example: `lower(name)`.
    /// A cast that calls a function is one too: `1::numeric` calls `int4_numeric`.
    Func {
        function: FunctionId,
        args: Vec<Expr>,
        result: DialectType,
        /// The collation of the result.
        collation: CollationId,
        /// The collation that the function uses.
        input_collation: CollationId,
        format: CoercionForm,
    },
    /// An operator (OpExpr). Example: `a < 5`.
    /// It keeps the operator id and not only the function, because the planner looks the
    /// operator up to see if an index can serve it.
    Op {
        operator: OperatorId,
        function: FunctionId,
        /// One operand for a prefix operator, else two.
        args: Vec<Expr>,
        result: TypeId,
        collation: CollationId,
        input_collation: CollationId,
    },
    /// `left IS DISTINCT FROM right` (DistinctExpr). `operator` is the `=` of the operand types.
    DistinctFrom {
        operator: OperatorId,
        function: FunctionId,
        left: Expr,
        right: Expr,
        input_collation: CollationId,
    },
    /// `NULLIF(left, right)` (NullIfExpr). `operator` is the `=` of the
    /// operand types.
    NullIf {
        operator: OperatorId,
        function: FunctionId,
        left: Expr,
        right: Expr,
        result: DialectType,
        collation: CollationId,
        input_collation: CollationId,
    },
    /// `x = ANY (arr)` or `x < ALL (arr)` (ScalarArrayOpExpr).
    /// `x IN (1, 2)` is `x = ANY (ARRAY[1, 2])`.
    ScalarArrayOp {
        operator: OperatorId,
        function: FunctionId,
        /// True for ANY, false for ALL.
        any: bool,
        scalar: Expr,
        array: Expr,
        input_collation: CollationId,
    },
    /// A cast that converts nothing, because both types have the same binary form (RelabelType).
    /// Example: `name::text` when `name` is varchar.
    Relabel {
        arg: Expr,
        ty: DialectType,
        collation: CollationId,
        format: CoercionForm,
    },
    /// A cast through text (CoerceViaIO). Example: `42::text`.
    /// It calls the output function of the source type, then the input function of `ty`.
    CoerceViaIo {
        arg: Expr,
        source: TypeId,
        ty: TypeId,
        collation: CollationId,
        format: CoercionForm,
    },
    /// A cast of each element of an array (ArrayCoerceExpr). Example: `ARRAY[1, 2]::text[]`.
    /// `element` casts one element, which it reads as a [Typed::CaseTest].
    ArrayCoerce {
        arg: Expr,
        element: Expr,
        ty: DialectType,
        collation: CollationId,
        format: CoercionForm,
    },
    /// `arg COLLATE collation` (CollateExpr). `ty` is the type of `arg`.
    Collate {
        arg: Expr,
        ty: DialectType,
        collation: CollationId,
    },
    /// `CASE` (CaseExpr). In `CASE x WHEN 1 THEN 'a' WHEN 2 THEN 'b' END`, `arg` is `x`.
    /// Each WHEN condition reads `x` as a [Typed::CaseTest], so `x` is computed once.
    Case {
        ty: TypeId,
        collation: CollationId,
        arg: Option<Expr>,
        /// The condition and the result of each WHEN.
        whens: Vec<(Expr, Expr)>,
        default: Option<Expr>,
    },
    /// A placeholder for a value that the node around it computed (CaseTestExpr).
    /// Example: in `CASE x WHEN 1 ..`, the condition is `CaseTest = 1`, and CaseTest is `x`.
    CaseTest {
        ty: DialectType,
        collation: CollationId,
    },
    /// A cast to the domain `ty` (CoerceToDomain). `arg` has the base type.
    /// Example: `5::posint` checks `VALUE > 0` when the statement runs.
    CoerceToDomain {
        arg: Expr,
        ty: TypeId,
        collation: CollationId,
        format: CoercionForm,
    },
    /// `VALUE` in a domain's CHECK (CoerceToDomainValue). `ty` is the domain's base type.
    CoerceToDomainValue {
        ty: DialectType,
        collation: CollationId,
    },
    /// `ARRAY[elements]` (ArrayExpr).
    Array {
        /// The array type.
        ty: TypeId,
        /// The element type.
        element: TypeId,
        elements: Vec<Expr>,
        /// The elements are arrays, and the result has one more dimension.
        /// Example: `ARRAY[ARRAY[1, 2], ARRAY[3, 4]]`.
        multidims: bool,
        collation: CollationId,
    },
    /// `ROW(args)` (RowExpr).
    Row {
        args: Vec<Expr>,
        ty: TypeId,
        format: CoercionForm,
    },
    /// The row of table `table` of the query as one value of type `ty` (a Var with attribute
    /// number 0). The value is the row of `fields`. It is NULL when an outer join left the row
    /// out, which the engine sees as a NULL `row_id`.
    /// - `colnames`: the names of the fields when `ty` does not have them, as PostgreSQL's
    ///   `record` does not.
    WholeRow {
        table: TableInternalId,
        row_id: Option<Expr>,
        fields: Vec<Expr>,
        colnames: Option<Vec<String>>,
        ty: TypeId,
    },
    /// `COALESCE(args)` (CoalesceExpr). The arguments have type `ty`.
    Coalesce {
        ty: TypeId,
        collation: CollationId,
        args: Vec<Expr>,
    },
    /// `GREATEST(args)` or `LEAST(args)` (MinMaxExpr). `compare` compares two values of `ty`.
    MinMax {
        greatest: bool,
        ty: TypeId,
        compare: FunctionId,
        args: Vec<Expr>,
        collation: CollationId,
        input_collation: CollationId,
    },
    /// `arg IS [NOT] TRUE | FALSE | UNKNOWN` (BooleanTest).
    BooleanTest { arg: Expr, test: BooleanTest },
    /// `row IS [NOT] NULL`. It tests every field.
    /// Example: `ROW(1, NULL) IS NULL` and `ROW(1, NULL) IS NOT NULL` are both false.
    RowNullTest { arg: Expr, is_null: bool },
    /// `(a, b) < (c, d)` with `<`, `<=`, `>` or `>=` (RowCompareExpr).
    /// The first pair that is not equal decides. A NULL in a pair that the comparison reaches
    /// returns NULL. Example: `(1, NULL) < (2, 0)` is true and `(1, NULL) < (1, 0)` is NULL.
    /// `(a, b) = (c, d)` is not a RowCompare. It becomes `a = c AND b = d`, and `<>` becomes
    /// `a <> c OR b <> d`.
    /// The vectors have one item for each pair, and there are at least two pairs.
    RowCompare {
        /// What the operator of every pair means, such as `Less` for `<`.
        strategy: Strategy,
        /// The operator of each pair. Only a printer reads it.
        operators: Vec<OperatorId>,
        /// The btree comparison function of each pair (pg_amproc support function 1).
        /// It returns a negative, zero or positive integer.
        compares: Vec<FunctionId>,
        input_collations: Vec<CollationId>,
        left: Vec<Expr>,
        right: Vec<Expr>,
    },
    /// A function that SQL writes as a keyword (SQLValueFunction). Example: `CURRENT_DATE`.
    SqlValueFunction {
        function: SqlValueFunction,
        ty: DialectType,
    },
    /// An aggregate call (Aggref). Example: `sum(x) FILTER (WHERE x > 0)`.
    /// Binding builds it from the function that the typer picked.
    Aggregate {
        function: FunctionId,
        /// `f(*)`.
        star: bool,
        /// `f(DISTINCT ...)`.
        distinct: bool,
        args: Vec<Expr>,
        /// The ORDER BY inside the call, or of WITHIN GROUP.
        order_by: Vec<SortedColumn>,
        /// `order_by` is from WITHIN GROUP, and `args` are the direct arguments.
        within_group: bool,
        /// The condition of FILTER, a boolean.
        filter: Option<Expr>,
        /// How many queries up the aggregate is computed (Aggref.agglevelsup).
        /// Example: 1 for `count(o.id)` in `SELECT (SELECT count(o.id) FROM t) FROM o`.
        levels_up: usize,
        result: DialectType,
        collation: CollationId,
        input_collation: CollationId,
    },
    /// A call with OVER, such as `rank() OVER w` or `sum(x) OVER ()`.
    WindowFunc {
        function: FunctionId,
        /// `f(*)`.
        star: bool,
        args: Vec<Expr>,
        /// The condition in `FILTER (WHERE ...)`.
        filter: Option<Expr>,
        /// Which window of the query this call uses, as an index. It is the only difference
        /// between `sum(x) OVER (ORDER BY a)` and `sum(x) OVER (ORDER BY b)`.
        window: usize,
        result: DialectType,
        collation: CollationId,
        input_collation: CollationId,
    },
    /// An element or a slice of an array (SubscriptingRef). Example: `a[1]` or `a[2:3]`.
    /// `upper` has one item per subscript, and `lower` is empty for an element.
    /// A None item is a bound that the slice leaves out, as in `a[:3]`.
    SubscriptingRef {
        container: Expr,
        /// The container's type, with a domain replaced by its base type.
        container_type: TypeId,
        /// The element type.
        element: TypeId,
        /// The element type for an element, the container type for a slice.
        result: DialectType,
        collation: CollationId,
        upper: Vec<Option<Expr>>,
        lower: Vec<Option<Expr>>,
    },
    /// `ARRAY(subquery)`. `subquery` is its [Expr::SubqueryResult], and `ty` is the array type.
    ArraySubLink {
        subquery: Expr,
        ty: TypeId,
        collation: CollationId,
    },
    /// A call of an SQL function before it is inlined. Example: `add1(x)` with the body `$1 + 1`.
    /// `call` is the [Typed::Func] or [Typed::Op], which a printer shows. It holds the only copy
    /// of the arguments.
    /// `body` is the bound function body. Each `$n` in it is a [Typed::Param]. Inlining puts
    /// argument n in place of each `$n` and the body in place of the node. The body does not
    /// hold copies of the arguments, so that a call nested in an argument is kept one time and
    /// not one time for each level of calls around it.
    InlinableCall { call: Expr, body: Expr },
}

impl Typed {
    /// The node's type and collation.
    /// - `boolean`: the dialect's boolean type. A node such as `x IS DISTINCT FROM y` returns
    ///   a boolean and does not store its type.
    pub fn value_type(&self, boolean: TypeId) -> ValueType {
        let plain = |id: TypeId, collation: CollationId| ValueType {
            ty: DialectType::plain(id),
            collation,
        };
        match self {
            Typed::Const { ty, collation, .. }
            | Typed::Param { ty, collation, .. }
            | Typed::ExecParam { ty, collation, .. }
            | Typed::Collate { ty, collation, .. }
            | Typed::Relabel { ty, collation, .. }
            | Typed::ArrayCoerce { ty, collation, .. }
            | Typed::CaseTest { ty, collation }
            | Typed::CoerceToDomainValue { ty, collation } => ValueType {
                ty: *ty,
                collation: *collation,
            },
            Typed::Func {
                result, collation, ..
            }
            | Typed::Aggregate {
                result, collation, ..
            }
            | Typed::WindowFunc {
                result, collation, ..
            }
            | Typed::NullIf {
                result, collation, ..
            }
            | Typed::SubscriptingRef {
                result, collation, ..
            } => ValueType {
                ty: *result,
                collation: *collation,
            },
            Typed::Op {
                result, collation, ..
            } => plain(*result, *collation),
            Typed::CoerceViaIo { ty, collation, .. }
            | Typed::CoerceToDomain { ty, collation, .. }
            | Typed::Case { ty, collation, .. }
            | Typed::Array { ty, collation, .. }
            | Typed::Coalesce { ty, collation, .. }
            | Typed::MinMax { ty, collation, .. }
            | Typed::ArraySubLink { ty, collation, .. } => plain(*ty, *collation),
            Typed::Row { ty, .. } | Typed::WholeRow { ty, .. } => plain(*ty, CollationId::NONE),
            Typed::SqlValueFunction { ty, .. } => ValueType {
                ty: *ty,
                collation: CollationId::NONE,
            },
            Typed::DistinctFrom { .. }
            | Typed::ScalarArrayOp { .. }
            | Typed::BooleanTest { .. }
            | Typed::RowNullTest { .. }
            | Typed::RowCompare { .. } => plain(boolean, CollationId::NONE),
            Typed::InlinableCall { call, body: _ } => inlinable_call_node(call).value_type(boolean),
        }
    }

    /// The functions that the node names and calls. Example: `int4lt` for `a < 5`. A
    /// [Typed::CoerceViaIo] names types, and the dialect finds its two functions.
    pub fn functions(&self) -> &[FunctionId] {
        match self {
            Typed::Func { function, .. }
            | Typed::Op { function, .. }
            | Typed::DistinctFrom { function, .. }
            | Typed::NullIf { function, .. }
            | Typed::Aggregate { function, .. }
            | Typed::WindowFunc { function, .. }
            | Typed::ScalarArrayOp { function, .. }
            | Typed::MinMax {
                compare: function, ..
            } => std::slice::from_ref(function),
            Typed::RowCompare { compares, .. } => compares,
            Typed::Const { .. }
            | Typed::Param { .. }
            | Typed::ExecParam { .. }
            | Typed::Relabel { .. }
            | Typed::CoerceViaIo { .. }
            | Typed::ArrayCoerce { .. }
            | Typed::Collate { .. }
            | Typed::Case { .. }
            | Typed::CaseTest { .. }
            | Typed::CoerceToDomain { .. }
            | Typed::CoerceToDomainValue { .. }
            | Typed::Array { .. }
            | Typed::Row { .. }
            | Typed::WholeRow { .. }
            | Typed::Coalesce { .. }
            | Typed::BooleanTest { .. }
            | Typed::RowNullTest { .. }
            | Typed::SqlValueFunction { .. }
            | Typed::SubscriptingRef { .. }
            | Typed::ArraySubLink { .. }
            | Typed::InlinableCall { .. } => &[],
        }
    }

    /// True when the two nodes are equal except for their sub-expressions.
    pub fn same_apart_from_children(&self, other: &Typed) -> bool {
        use Typed::*;
        match (self, other) {
            (
                Aggregate {
                    function: f1,
                    star: s1,
                    distinct: d1,
                    args: _,
                    order_by: o1,
                    within_group: w1,
                    filter: _,
                    levels_up: l1,
                    result: r1,
                    collation: c1,
                    input_collation: i1,
                },
                Aggregate {
                    function: f2,
                    star: s2,
                    distinct: d2,
                    args: _,
                    order_by: o2,
                    within_group: w2,
                    filter: _,
                    levels_up: l2,
                    result: r2,
                    collation: c2,
                    input_collation: i2,
                },
            ) => {
                f1 == f2
                    && s1 == s2
                    && d1 == d2
                    && w1 == w2
                    && l1 == l2
                    && r1 == r2
                    && c1 == c2
                    && i1 == i2
                    && o1.len() == o2.len()
                    && o1
                        .iter()
                        .zip(o2)
                        .all(|(a, b)| a.order == b.order && a.nulls == b.nulls)
            }
            (
                WindowFunc {
                    function: f1,
                    star: s1,
                    args: _,
                    filter: _,
                    window: w1,
                    result: r1,
                    collation: c1,
                    input_collation: i1,
                },
                WindowFunc {
                    function: f2,
                    star: s2,
                    args: _,
                    filter: _,
                    window: w2,
                    result: r2,
                    collation: c2,
                    input_collation: i2,
                },
            ) => f1 == f2 && s1 == s2 && w1 == w2 && r1 == r2 && c1 == c2 && i1 == i2,
            (
                Const {
                    value: v1,
                    ty: t1,
                    collation: c1,
                },
                Const {
                    value: v2,
                    ty: t2,
                    collation: c2,
                },
            ) => v1 == v2 && t1 == t2 && c1 == c2,
            (
                Param {
                    parameter: p1,
                    ty: t1,
                    collation: c1,
                    untyped_use: _,
                },
                Param {
                    parameter: p2,
                    ty: t2,
                    collation: c2,
                    untyped_use: _,
                },
            ) => p1 == p2 && t1 == t2 && c1 == c2,
            (
                Func {
                    function: f1,
                    args: a1,
                    result: r1,
                    collation: c1,
                    input_collation: i1,
                    format: _,
                },
                Func {
                    function: f2,
                    args: a2,
                    result: r2,
                    collation: c2,
                    input_collation: i2,
                    format: _,
                },
            ) => f1 == f2 && a1.len() == a2.len() && r1 == r2 && c1 == c2 && i1 == i2,
            (
                Op {
                    operator: o1,
                    function: f1,
                    args: a1,
                    result: r1,
                    collation: c1,
                    input_collation: i1,
                },
                Op {
                    operator: o2,
                    function: f2,
                    args: a2,
                    result: r2,
                    collation: c2,
                    input_collation: i2,
                },
            ) => o1 == o2 && f1 == f2 && a1.len() == a2.len() && r1 == r2 && c1 == c2 && i1 == i2,
            (
                DistinctFrom {
                    operator: o1,
                    function: f1,
                    left: _,
                    right: _,
                    input_collation: i1,
                },
                DistinctFrom {
                    operator: o2,
                    function: f2,
                    left: _,
                    right: _,
                    input_collation: i2,
                },
            ) => o1 == o2 && f1 == f2 && i1 == i2,
            (
                NullIf {
                    operator: o1,
                    function: f1,
                    left: _,
                    right: _,
                    result: r1,
                    collation: c1,
                    input_collation: i1,
                },
                NullIf {
                    operator: o2,
                    function: f2,
                    left: _,
                    right: _,
                    result: r2,
                    collation: c2,
                    input_collation: i2,
                },
            ) => o1 == o2 && f1 == f2 && r1 == r2 && c1 == c2 && i1 == i2,
            (
                ScalarArrayOp {
                    operator: o1,
                    function: f1,
                    any: n1,
                    scalar: _,
                    array: _,
                    input_collation: i1,
                },
                ScalarArrayOp {
                    operator: o2,
                    function: f2,
                    any: n2,
                    scalar: _,
                    array: _,
                    input_collation: i2,
                },
            ) => o1 == o2 && f1 == f2 && n1 == n2 && i1 == i2,
            (
                Relabel {
                    arg: _,
                    ty: t1,
                    collation: c1,
                    format: _,
                },
                Relabel {
                    arg: _,
                    ty: t2,
                    collation: c2,
                    format: _,
                },
            )
            | (
                ArrayCoerce {
                    arg: _,
                    element: _,
                    ty: t1,
                    collation: c1,
                    format: _,
                },
                ArrayCoerce {
                    arg: _,
                    element: _,
                    ty: t2,
                    collation: c2,
                    format: _,
                },
            )
            | (
                Collate {
                    arg: _,
                    ty: t1,
                    collation: c1,
                },
                Collate {
                    arg: _,
                    ty: t2,
                    collation: c2,
                },
            )
            | (
                CaseTest {
                    ty: t1,
                    collation: c1,
                },
                CaseTest {
                    ty: t2,
                    collation: c2,
                },
            )
            | (
                CoerceToDomainValue {
                    ty: t1,
                    collation: c1,
                },
                CoerceToDomainValue {
                    ty: t2,
                    collation: c2,
                },
            ) => t1 == t2 && c1 == c2,
            (
                CoerceToDomain {
                    arg: _,
                    ty: t1,
                    collation: c1,
                    format: _,
                },
                CoerceToDomain {
                    arg: _,
                    ty: t2,
                    collation: c2,
                    format: _,
                },
            ) => t1 == t2 && c1 == c2,
            (
                ExecParam {
                    register: r1,
                    ty: t1,
                    collation: c1,
                },
                ExecParam {
                    register: r2,
                    ty: t2,
                    collation: c2,
                },
            ) => r1 == r2 && t1 == t2 && c1 == c2,
            (
                CoerceViaIo {
                    arg: _,
                    source: s1,
                    ty: t1,
                    collation: c1,
                    format: _,
                },
                CoerceViaIo {
                    arg: _,
                    source: s2,
                    ty: t2,
                    collation: c2,
                    format: _,
                },
            ) => s1 == s2 && t1 == t2 && c1 == c2,
            (
                Case {
                    ty: t1,
                    collation: c1,
                    arg: a1,
                    whens: w1,
                    default: d1,
                },
                Case {
                    ty: t2,
                    collation: c2,
                    arg: a2,
                    whens: w2,
                    default: d2,
                },
            ) => {
                t1 == t2
                    && c1 == c2
                    && a1.is_some() == a2.is_some()
                    && w1.len() == w2.len()
                    && d1.is_some() == d2.is_some()
            }
            (
                Array {
                    ty: t1,
                    element: e1,
                    elements: l1,
                    multidims: m1,
                    collation: c1,
                },
                Array {
                    ty: t2,
                    element: e2,
                    elements: l2,
                    multidims: m2,
                    collation: c2,
                },
            ) => t1 == t2 && e1 == e2 && l1.len() == l2.len() && m1 == m2 && c1 == c2,
            (
                Row {
                    args: a1, ty: t1, ..
                },
                Row {
                    args: a2, ty: t2, ..
                },
            ) => a1.len() == a2.len() && t1 == t2,
            (
                WholeRow {
                    table: r1,
                    row_id: i1,
                    fields: f1,
                    colnames: n1,
                    ty: t1,
                },
                WholeRow {
                    table: r2,
                    row_id: i2,
                    fields: f2,
                    colnames: n2,
                    ty: t2,
                },
            ) => {
                r1 == r2
                    && i1.is_some() == i2.is_some()
                    && f1.len() == f2.len()
                    && n1 == n2
                    && t1 == t2
            }
            (
                Coalesce {
                    ty: t1,
                    collation: c1,
                    args: a1,
                },
                Coalesce {
                    ty: t2,
                    collation: c2,
                    args: a2,
                },
            ) => t1 == t2 && c1 == c2 && a1.len() == a2.len(),
            (
                MinMax {
                    greatest: g1,
                    ty: t1,
                    compare: f1,
                    args: a1,
                    collation: c1,
                    input_collation: i1,
                },
                MinMax {
                    greatest: g2,
                    ty: t2,
                    compare: f2,
                    args: a2,
                    collation: c2,
                    input_collation: i2,
                },
            ) => g1 == g2 && t1 == t2 && f1 == f2 && a1.len() == a2.len() && c1 == c2 && i1 == i2,
            (BooleanTest { arg: _, test: t1 }, BooleanTest { arg: _, test: t2 }) => t1 == t2,
            (
                RowNullTest {
                    arg: _,
                    is_null: n1,
                },
                RowNullTest {
                    arg: _,
                    is_null: n2,
                },
            ) => n1 == n2,
            (
                RowCompare {
                    strategy: s1,
                    operators: o1,
                    compares: f1,
                    input_collations: i1,
                    left: l1,
                    right: _,
                },
                RowCompare {
                    strategy: s2,
                    operators: o2,
                    compares: f2,
                    input_collations: i2,
                    left: l2,
                    right: _,
                },
            ) => s1 == s2 && o1 == o2 && f1 == f2 && i1 == i2 && l1.len() == l2.len(),
            (
                SqlValueFunction {
                    function: f1,
                    ty: t1,
                },
                SqlValueFunction {
                    function: f2,
                    ty: t2,
                },
            ) => f1 == f2 && t1 == t2,
            (
                SubscriptingRef {
                    container: _,
                    container_type: k1,
                    element: e1,
                    result: r1,
                    collation: c1,
                    upper: u1,
                    lower: l1,
                },
                SubscriptingRef {
                    container: _,
                    container_type: k2,
                    element: e2,
                    result: r2,
                    collation: c2,
                    upper: u2,
                    lower: l2,
                },
            ) => {
                // Which bounds are present decides which child is which.
                let given = |bounds: &[Option<Expr>]| {
                    bounds.iter().map(Option::is_some).collect::<Vec<_>>()
                };
                k1 == k2
                    && e1 == e2
                    && r1 == r2
                    && c1 == c2
                    && given(u1) == given(u2)
                    && given(l1) == given(l2)
            }
            (
                ArraySubLink {
                    subquery: _,
                    ty: t1,
                    collation: c1,
                },
                ArraySubLink {
                    subquery: _,
                    ty: t2,
                    collation: c2,
                },
            ) => t1 == t2 && c1 == c2,
            (InlinableCall { call: c1, body: _ }, InlinableCall { call: c2, body: _ }) => c1 == c2,
            (
                Const { .. }
                | Param { .. }
                | ExecParam { .. }
                | Func { .. }
                | Op { .. }
                | DistinctFrom { .. }
                | NullIf { .. }
                | ScalarArrayOp { .. }
                | Relabel { .. }
                | CoerceViaIo { .. }
                | ArrayCoerce { .. }
                | Collate { .. }
                | Case { .. }
                | CaseTest { .. }
                | CoerceToDomain { .. }
                | CoerceToDomainValue { .. }
                | Array { .. }
                | Row { .. }
                | WholeRow { .. }
                | Coalesce { .. }
                | MinMax { .. }
                | BooleanTest { .. }
                | RowNullTest { .. }
                | RowCompare { .. }
                | SqlValueFunction { .. }
                | Aggregate { .. }
                | WindowFunc { .. }
                | SubscriptingRef { .. }
                | ArraySubLink { .. }
                | InlinableCall { .. },
                _,
            ) => false,
        }
    }

    /// Calls `visit` on each direct sub-expression, in the order that the
    /// engine computes them.
    pub fn for_each_child<'a>(&'a self, visit: &mut dyn FnMut(&'a Expr)) {
        match self {
            Typed::Const { .. }
            | Typed::Param { .. }
            | Typed::ExecParam { .. }
            | Typed::CaseTest { .. }
            | Typed::CoerceToDomainValue { .. }
            | Typed::SqlValueFunction { .. } => {}
            Typed::Func { args, .. }
            | Typed::Op { args, .. }
            | Typed::Row { args, .. }
            | Typed::Coalesce { args, .. }
            | Typed::MinMax { args, .. } => args.iter().for_each(visit),
            Typed::WholeRow { row_id, fields, .. } => row_id.iter().chain(fields).for_each(visit),
            Typed::Array { elements, .. } => elements.iter().for_each(visit),
            Typed::Aggregate {
                args,
                order_by,
                filter,
                ..
            } => {
                args.iter().for_each(&mut *visit);
                for term in order_by {
                    visit(&term.expr);
                }
                if let Some(filter) = filter {
                    visit(filter);
                }
            }
            Typed::WindowFunc { args, filter, .. } => {
                args.iter().for_each(&mut *visit);
                if let Some(filter) = filter {
                    visit(filter);
                }
            }
            Typed::DistinctFrom { left, right, .. } | Typed::NullIf { left, right, .. } => {
                visit(left);
                visit(right);
            }
            // ExecInitExprRec computes the fields pair by pair.
            Typed::RowCompare { left, right, .. } => {
                for (left, right) in left.iter().zip(right) {
                    visit(left);
                    visit(right);
                }
            }
            Typed::ScalarArrayOp { scalar, array, .. } => {
                visit(scalar);
                visit(array);
            }
            Typed::ArrayCoerce { arg, element, .. } => {
                visit(arg);
                visit(element);
            }
            Typed::Relabel { arg, .. }
            | Typed::CoerceViaIo { arg, .. }
            | Typed::CoerceToDomain { arg, .. }
            | Typed::Collate { arg, .. }
            | Typed::BooleanTest { arg, .. }
            | Typed::RowNullTest { arg, .. }
            | Typed::ArraySubLink { subquery: arg, .. } => visit(arg),
            Typed::InlinableCall { call, body } => {
                // The arguments and the body, which reads them as `$n`. The call node itself
                // is not a child, because the body is what runs.
                inlinable_call_node(call).for_each_child(&mut *visit);
                visit(body);
            }
            Typed::SubscriptingRef {
                container,
                upper,
                lower,
                ..
            } => {
                // ExecInitSubscriptingRef computes the container, then the
                // upper subscripts, then the lower ones.
                visit(container);
                upper.iter().flatten().for_each(&mut *visit);
                lower.iter().flatten().for_each(visit);
            }
            Typed::Case {
                arg,
                whens,
                default,
                ..
            } => {
                if let Some(arg) = arg {
                    visit(arg);
                }
                for (condition, result) in whens {
                    visit(condition);
                    visit(result);
                }
                if let Some(default) = default {
                    visit(default);
                }
            }
        }
    }

    /// [Typed::for_each_child] with mutable sub-expressions.
    pub fn for_each_child_mut<'a, E>(
        &'a mut self,
        visit: &mut dyn FnMut(&'a mut Expr) -> Result<(), E>,
    ) -> Result<(), E> {
        match self {
            Typed::Const { .. }
            | Typed::Param { .. }
            | Typed::ExecParam { .. }
            | Typed::CaseTest { .. }
            | Typed::CoerceToDomainValue { .. }
            | Typed::SqlValueFunction { .. } => {}
            Typed::Func { args, .. }
            | Typed::Op { args, .. }
            | Typed::Row { args, .. }
            | Typed::Coalesce { args, .. }
            | Typed::MinMax { args, .. } => {
                for arg in args {
                    visit(arg)?;
                }
            }
            Typed::WholeRow { row_id, fields, .. } => {
                for arg in row_id.iter_mut().chain(fields) {
                    visit(arg)?;
                }
            }
            Typed::Array { elements, .. } => {
                for element in elements {
                    visit(element)?;
                }
            }
            Typed::Aggregate {
                args,
                order_by,
                filter,
                ..
            } => {
                for arg in args {
                    visit(arg)?;
                }
                for term in order_by {
                    visit(&mut term.expr)?;
                }
                if let Some(filter) = filter {
                    visit(filter)?;
                }
            }
            Typed::WindowFunc { args, filter, .. } => {
                for arg in args {
                    visit(arg)?;
                }
                if let Some(filter) = filter {
                    visit(filter)?;
                }
            }
            Typed::DistinctFrom { left, right, .. } | Typed::NullIf { left, right, .. } => {
                visit(left)?;
                visit(right)?;
            }
            Typed::RowCompare { left, right, .. } => {
                for (left, right) in left.iter_mut().zip(right) {
                    visit(left)?;
                    visit(right)?;
                }
            }
            Typed::ScalarArrayOp { scalar, array, .. } => {
                visit(scalar)?;
                visit(array)?;
            }
            Typed::ArrayCoerce { arg, element, .. } => {
                visit(arg)?;
                visit(element)?;
            }
            Typed::Relabel { arg, .. }
            | Typed::CoerceViaIo { arg, .. }
            | Typed::CoerceToDomain { arg, .. }
            | Typed::Collate { arg, .. }
            | Typed::BooleanTest { arg, .. }
            | Typed::RowNullTest { arg, .. }
            | Typed::ArraySubLink { subquery: arg, .. } => visit(arg)?,
            Typed::InlinableCall { call, body } => {
                inlinable_call_node_mut(call).for_each_child_mut(&mut *visit)?;
                visit(body)?;
            }
            Typed::SubscriptingRef {
                container,
                upper,
                lower,
                ..
            } => {
                visit(container)?;
                for bound in upper.iter_mut().chain(lower.iter_mut()).flatten() {
                    visit(bound)?;
                }
            }
            Typed::Case {
                arg,
                whens,
                default,
                ..
            } => {
                if let Some(arg) = arg {
                    visit(arg)?;
                }
                for (condition, result) in whens {
                    visit(condition)?;
                    visit(result)?;
                }
                if let Some(default) = default {
                    visit(default)?;
                }
            }
        }
        Ok(())
    }
}

/// The [Typed::Func] or [Typed::Op] of the `call` of a [Typed::InlinableCall].
fn inlinable_call_node(call: &Expr) -> &Typed {
    match call {
        Expr::Typed(call) => call,
        _ => unreachable!("the call of an inlinable call is a typed node"),
    }
}

/// [inlinable_call_node] for a mutable call.
fn inlinable_call_node_mut(call: &mut Expr) -> &mut Typed {
    match call {
        Expr::Typed(call) => call,
        _ => unreachable!("the call of an inlinable call is a typed node"),
    }
}

impl Unresolved {
    /// Calls `visit` on each direct sub-expression, in the order that they
    /// are written.
    pub fn for_each_child<'a>(&'a self, visit: &mut dyn FnMut(&'a Expr)) {
        match self {
            Unresolved::Operator { left, right, .. } => {
                if let Some(left) = left {
                    visit(left);
                }
                visit(right);
            }
            Unresolved::Quantified { left, right, .. }
            | Unresolved::QuantifiedSubLink {
                left,
                subquery: right,
                ..
            }
            | Unresolved::NullIf { left, right } => {
                visit(left);
                visit(right);
            }
            Unresolved::BooleanTest { arg, .. }
            | Unresolved::FieldSelect { base: arg, .. }
            | Unresolved::SqlSyntaxCall(arg) => visit(arg),
            Unresolved::Coalesce(args)
            | Unresolved::MinMax { args, .. }
            | Unresolved::Row(args)
            | Unresolved::Array(args) => args.iter().for_each(visit),
            Unresolved::WholeRow(WholeRow { row_id, fields, .. }) => {
                row_id.iter().chain(fields).for_each(visit)
            }
            Unresolved::BetweenSymmetric {
                lhs, start, end, ..
            } => {
                visit(lhs);
                visit(start);
                visit(end);
            }
            // The binder binds the subquery as a query of its own.
            Unresolved::BitString(_)
            | Unresolved::SqlValueFunction { .. }
            | Unresolved::ArraySubLink(_) => {}
            Unresolved::Subscript { base, indices } => {
                visit(base);
                for index in indices {
                    if let Some(lower) = &index.lower {
                        visit(lower);
                    }
                    if let Some(upper) = &index.upper {
                        visit(upper);
                    }
                }
            }
        }
    }

    /// [Unresolved::for_each_child] with mutable sub-expressions.
    pub fn for_each_child_mut<'a, E>(
        &'a mut self,
        visit: &mut dyn FnMut(&'a mut Expr) -> Result<(), E>,
    ) -> Result<(), E> {
        match self {
            Unresolved::Operator { left, right, .. } => {
                if let Some(left) = left {
                    visit(left)?;
                }
                visit(right)?;
            }
            Unresolved::Quantified { left, right, .. }
            | Unresolved::QuantifiedSubLink {
                left,
                subquery: right,
                ..
            }
            | Unresolved::NullIf { left, right } => {
                visit(left)?;
                visit(right)?;
            }
            Unresolved::BooleanTest { arg, .. }
            | Unresolved::FieldSelect { base: arg, .. }
            | Unresolved::SqlSyntaxCall(arg) => visit(arg)?,
            Unresolved::Coalesce(args)
            | Unresolved::MinMax { args, .. }
            | Unresolved::Row(args)
            | Unresolved::Array(args) => {
                for arg in args {
                    visit(arg)?;
                }
            }
            Unresolved::WholeRow(WholeRow { row_id, fields, .. }) => {
                for arg in row_id.iter_mut().chain(fields) {
                    visit(arg)?;
                }
            }
            Unresolved::BetweenSymmetric {
                lhs, start, end, ..
            } => {
                visit(lhs)?;
                visit(start)?;
                visit(end)?;
            }
            Unresolved::BitString(_)
            | Unresolved::SqlValueFunction { .. }
            | Unresolved::ArraySubLink(_) => {}
            Unresolved::Subscript { base, indices } => {
                visit(base)?;
                for index in indices {
                    if let Some(lower) = &mut index.lower {
                        visit(lower)?;
                    }
                    if let Some(upper) = &mut index.upper {
                        visit(upper)?;
                    }
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Name, OneSelect, SelectBody};

    /// `for_each_child` and `for_each_child_mut` visit the same children of each variant,
    /// once each and in the order that they are written.
    #[test]
    fn child_walkers_visit_each_child_in_written_order() {
        let mut names = Vec::new();
        for (mut sample, children) in samples() {
            names.push(variant_name(&sample));
            let expected: Vec<String> = (1..=children).map(|n| format!("m{n}")).collect();
            let mut visited = Vec::new();
            sample.for_each_child(&mut |child| visited.push(marker_name(child)));
            assert_eq!(visited, expected, "for_each_child of {sample:?}");
            let mut visited_mut = Vec::new();
            sample
                .for_each_child_mut(&mut |child| {
                    visited_mut.push(marker_name(child));
                    Ok::<(), ()>(())
                })
                .unwrap();
            assert_eq!(visited_mut, expected, "for_each_child_mut of {sample:?}");
        }
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), 17, "each variant needs a sample: {names:?}");
    }

    /// One value of each variant, with the number of its children. The children are
    /// `m1`, `m2`, ... in the order that SQL writes them.
    fn samples() -> Vec<(Unresolved, usize)> {
        let m = |n: usize| Expr::Id(Name::exact(format!("m{n}")));
        let operator = OperatorName::unqualified("+");
        // The column of the subquery is not a child: the binder binds a subquery on its own.
        let subquery = Select {
            with: None,
            body: SelectBody {
                select: OneSelect::Values(vec![vec![Box::new(Expr::Id(Name::exact(
                    "sub".into(),
                )))]]),
                compounds: Vec::new(),
            },
            order_by: Vec::new(),
            limit: None,
        };
        vec![
            (
                Unresolved::Operator {
                    name: operator.clone(),
                    left: Some(m(1)),
                    right: m(2),
                },
                2,
            ),
            (
                Unresolved::Quantified {
                    name: operator,
                    all: false,
                    left: m(1),
                    right: m(2),
                },
                2,
            ),
            (
                Unresolved::BooleanTest {
                    arg: m(1),
                    test: BooleanTest::IsTrue,
                },
                1,
            ),
            (
                Unresolved::QuantifiedSubLink {
                    name: OperatorName::unqualified("="),
                    all: false,
                    left: m(1),
                    subquery: m(2),
                },
                2,
            ),
            (
                Unresolved::NullIf {
                    left: m(1),
                    right: m(2),
                },
                2,
            ),
            (Unresolved::Coalesce(vec![m(1), m(2)]), 2),
            (
                Unresolved::MinMax {
                    greatest: true,
                    args: vec![m(1), m(2), m(3)],
                },
                3,
            ),
            (
                Unresolved::BetweenSymmetric {
                    lhs: m(1),
                    not: false,
                    start: m(2),
                    end: m(3),
                },
                3,
            ),
            (Unresolved::Row(vec![m(1), m(2)]), 2),
            (Unresolved::Array(vec![m(1), m(2)]), 2),
            (
                Unresolved::WholeRow(WholeRow {
                    table: TableInternalId::from(0),
                    refname: "t".into(),
                    source: RowSource::Query,
                    row_id: Some(m(1)),
                    fields: vec![m(2), m(3)],
                    colnames: vec!["a".into(), "b".into()],
                }),
                3,
            ),
            (Unresolved::BitString("b0101".into()), 0),
            (
                Unresolved::SqlValueFunction {
                    function: SqlValueFunction::CurrentDate,
                    precision: None,
                },
                0,
            ),
            // `m1[m2:m3][m4]`
            (
                Unresolved::Subscript {
                    base: m(1),
                    indices: vec![
                        SubscriptIndex {
                            lower: Some(m(2)),
                            upper: Some(m(3)),
                            slice: true,
                        },
                        SubscriptIndex {
                            lower: None,
                            upper: Some(m(4)),
                            slice: false,
                        },
                    ],
                },
                4,
            ),
            (
                Unresolved::FieldSelect {
                    base: m(1),
                    field: "a".into(),
                },
                1,
            ),
            (Unresolved::ArraySubLink(Box::new(subquery)), 0),
            (Unresolved::SqlSyntaxCall(m(1)), 1),
        ]
    }

    /// The variant's name. The match has no wildcard, so a new variant does not compile
    /// until it has a name here and a sample in [samples].
    fn variant_name(unresolved: &Unresolved) -> &'static str {
        match unresolved {
            Unresolved::Operator { .. } => "Operator",
            Unresolved::Quantified { .. } => "Quantified",
            Unresolved::QuantifiedSubLink { .. } => "QuantifiedSubLink",
            Unresolved::BooleanTest { .. } => "BooleanTest",
            Unresolved::NullIf { .. } => "NullIf",
            Unresolved::Coalesce(_) => "Coalesce",
            Unresolved::MinMax { .. } => "MinMax",
            Unresolved::BetweenSymmetric { .. } => "BetweenSymmetric",
            Unresolved::Row(_) => "Row",
            Unresolved::Array(_) => "Array",
            Unresolved::WholeRow(_) => "WholeRow",
            Unresolved::BitString(_) => "BitString",
            Unresolved::SqlValueFunction { .. } => "SqlValueFunction",
            Unresolved::Subscript { .. } => "Subscript",
            Unresolved::FieldSelect { .. } => "FieldSelect",
            Unresolved::ArraySubLink(_) => "ArraySubLink",
            Unresolved::SqlSyntaxCall(_) => "SqlSyntaxCall",
        }
    }

    fn marker_name(expr: &Expr) -> String {
        let Expr::Id(name) = expr else {
            panic!("a child is not a marker: {expr:?}");
        };
        name.as_str().to_string()
    }
}
