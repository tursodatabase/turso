//! Expression nodes for a dialect that has its own type system.
//!
//! A parser of such a dialect writes [Unresolved] nodes for the syntax whose
//! meaning depends on types: an operator is only a name until the types of
//! its operands choose the function that runs it. Name binding gives each
//! node to the dialect when the children of the node are bound and typed, and
//! the dialect writes a [Typed] node in its place.
//!
//! The typed nodes are those of PostgreSQL's analyzed expression tree
//! (`src/include/nodes/primnodes.h`). Each one says which function the engine
//! runs and what type the result has. The engine does not choose either.

use crate::{Expr, Parameter, Select, SortedColumn};

/// A dialect's type id (a pg_type oid in PostgreSQL). The engine only stores
/// and compares it.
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
    /// No collation: the type of the value is not collatable (InvalidOid in
    /// PostgreSQL).
    pub const NONE: CollationId = CollationId(0);
}

/// A dialect's function id (a pg_proc oid in PostgreSQL). A typed node runs
/// the function that the dialect registered under this id.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct FunctionId(pub u32);

/// A dialect's operator id (a pg_operator oid in PostgreSQL). The planner
/// asks the dialect what an operator means for an index (pg_amop).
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

/// How `left IN (subquery)` compares its left side with one column of the
/// subquery in a dialect that types: the part of the test expression of
/// PostgreSQL's SubLink for that column.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct InColumnTest {
    /// The `=` operator that compares the left side with `value`.
    pub operator: OperatorId,
    /// The collation that the function of the operator uses.
    pub input_collation: CollationId,
    /// The value that the subquery stores for the column. It reads the
    /// column as a [Typed::CaseTest] (PostgreSQL's Param of the kind
    /// PARAM_SUBLINK). It is that node alone, or that node with the
    /// conversion that the operator needs around it.
    pub value: Expr,
}

/// A value of a dialect type in the form that the engine stores (PostgreSQL's
/// Datum). The dialect defines the form of each type, and only functions of
/// the dialect read it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Datum {
    Null,
    Integer(i64),
    /// The bits of an f64, so that NaN and -0 keep their identity and the
    /// node has an equality.
    Float(u64),
    Text(String),
    Blob(Vec<u8>),
}

impl Datum {
    pub fn float(value: f64) -> Self {
        Datum::Float(value.to_bits())
    }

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

/// How a printer of the tree shows a call, a cast or a row (CoercionForm in
/// PostgreSQL). A dialect that prints its stored expressions reads it; the
/// engine does not.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum CoercionForm {
    /// A call written as a call: `f(x)` (COERCE_EXPLICIT_CALL).
    ExplicitCall,
    /// A cast written as a cast: `x::t` or `CAST(x AS t)`
    /// (COERCE_EXPLICIT_CAST).
    ExplicitCast,
    /// A cast that the typer added (COERCE_IMPLICIT_CAST).
    ImplicitCast,
    /// A call written in the special syntax of SQL, such as
    /// `EXTRACT(x FROM y)` (COERCE_SQL_SYNTAX).
    SqlSyntax,
}

/// The truth value that `IS [NOT] TRUE | FALSE | UNKNOWN` tests for
/// (BoolTestType in PostgreSQL).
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

/// A function that SQL writes as a keyword (SQLValueFunctionOp in
/// PostgreSQL).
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

// What name binding and the dialect's typer say to each other. The engine's
// hook traits are in `core/dialect/typer.rs`.

/// The parts of a call besides its name and its arguments, which decide
/// which functions can be the call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CallShape {
    /// `f(*)`.
    pub star: bool,
    /// `f(DISTINCT ...)`.
    pub distinct: bool,
    /// `f(... ORDER BY ...)`.
    pub ordered: bool,
    /// `f(...) WITHIN GROUP (ORDER BY ...)`.
    pub within_group: bool,
    /// `f(...) FILTER (WHERE ...)`.
    pub filter: bool,
    /// `f(...) OVER ...`.
    pub over: bool,
}

/// What the dialect chose for a call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChosenCall {
    pub target: CallTarget,
    pub kind: CallKind,
    pub result: ValueType,
    /// The collation that the function uses.
    pub input_collation: CollationId,
}

/// What the name of a call resolved to (func_get_detail in PostgreSQL).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallTarget {
    /// A function (FUNCDETAIL_NORMAL, FUNCDETAIL_AGGREGATE and
    /// FUNCDETAIL_WINDOW).
    Function(FunctionId),
    /// A type: the call is the function-call form of a cast to this type
    /// (FUNCDETAIL_COERCION), such as `int4(x)`. The typed node is the
    /// coercion, which calls no function by the name of the call.
    Cast(TypeId),
}

/// What kind of function a call runs (pg_proc.prokind, and proretset).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallKind {
    /// One value for each call. The dialect wrote the [Typed::Func]
    /// node; the engine has nothing more to do.
    Scalar,
    /// One value for each group of rows.
    Aggregate,
    /// One value for each row of a window.
    Window,
    /// A set of rows.
    SetReturning,
}

/// The place of an expression in a statement (ParseExprKind in PostgreSQL).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExprPlace {
    /// A condition: WHERE, HAVING, JOIN ON, FILTER, a CHECK constraint, the
    /// WHERE of a partial index or of a policy. `clause` names it in the
    /// error for a value that is not a boolean.
    Condition { clause: &'static str },
    /// LIMIT or OFFSET, or the offset of a window frame in ROWS mode.
    RowCount { clause: &'static str },
    /// A column of the result list of a query, or of RETURNING.
    Result,
    /// A term of GROUP BY, ORDER BY, DISTINCT ON or PARTITION BY.
    SortOrGroup,
    /// An argument of a function in FROM.
    FromFunction,
    /// The expression of an index key.
    IndexKey,
    /// A value that a column stores: [AssignTarget] says which. The typer
    /// converted the value to the type of the column before.
    Stored,
    /// A value of a row of a VALUES list, after the typer gave the values of
    /// each column their common type.
    ValuesRow,
}

/// The column that an assignment stores a value in.
#[derive(Debug, Clone, Copy)]
pub struct AssignTarget<'a> {
    pub column: &'a str,
    pub ty: ValueType,
    pub kind: AssignKind,
}

/// The statement part that stores a value in a column. The error of a
/// failed assignment names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AssignKind {
    Insert,
    Update,
    /// The DEFAULT of the column.
    Default,
    /// The expression of a generated column.
    Generated,
}

/// What kind of inputs [StatementTyper::unify] unifies. The error for inputs
/// with no common type names it.
///
/// For a set operation of more than two queries the engine calls the hook
/// one time for each operation, from the left, with the inputs up to that
/// operation. The place is the operation of the last input: the calls before
/// it checked the other inputs with their operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnifyPlace {
    /// UNION, which removes duplicates.
    Union,
    /// UNION ALL. It compares no rows, so in PostgreSQL its inputs can have
    /// different collations, and the column then has none.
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
    /// The source of an INSERT.
    InsertSource,
}

/// What the planner and the code generator know of a function.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FunctionProperties {
    /// The function returns NULL when any of its arguments is NULL
    /// (pg_proc.proisstrict in PostgreSQL). The code generator then does not
    /// call it with a NULL argument.
    pub strict: bool,
    pub volatility: FunctionVolatility,
    /// The function fails on no argument values (pg_proc.proleakproof in
    /// PostgreSQL), so the engine may run it on rows that the original plan
    /// does not read.
    pub leakproof: bool,
    /// The type of the result of the function (pg_proc.prorettype in
    /// PostgreSQL). A node can have another type: a cast by a function has
    /// the type of the cast.
    pub result: DialectType,
    /// The engine's code for the function when it is a function of a
    /// sequence that the engine runs itself, or None. The code generator
    /// reads it for each call before it asks the dialect for the code of
    /// the function.
    pub sequence: Option<SequenceFunction>,
}

/// A function of a sequence that the engine runs with its own code, because
/// the state of a sequence is in the engine's storage. The dialect names it
/// in [FunctionProperties::sequence]. The first argument of a call is a constant
/// that names the sequence ([DialectTyper::sequence_of]). The engine reads
/// the other arguments and gives the result in these stored forms: a 64-bit
/// integer is an integer, and a boolean is 0 or 1. A call with a NULL
/// argument gives NULL and does nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SequenceFunction {
    /// Advances the sequence and gives its new value (nextval in
    /// PostgreSQL).
    NextVal,
    /// Sets the value of the sequence to the second argument and gives that
    /// value (setval in PostgreSQL). A third argument that is false says
    /// that the next [SequenceFunction::NextVal] gives the value itself, and the
    /// call then does not change the current value of the session.
    SetVal,
}

/// For how long calls of a function with the same arguments return the same
/// value (pg_proc.provolatile in PostgreSQL).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FunctionVolatility {
    /// Always.
    Immutable,
    /// For the whole statement.
    Stable,
    /// Not even for two calls in one statement.
    Volatile,
}

/// A btree operator family (a pg_opfamily oid in PostgreSQL): a set of
/// operators and comparison functions that agree on one order of the values
/// of its types.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct OperatorFamily(pub u32);

/// What an operator tests in the order of a btree operator family
/// (pg_amop.amopstrategy).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Strategy {
    Less,
    LessEqual,
    Equal,
    GreaterEqual,
    Greater,
}

/// What a caller of [DialectTyper::key_order] needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyNeed {
    /// An order: ORDER BY, an index key, MIN and MAX.
    Order,
    /// Only equality: GROUP BY, DISTINCT, a set operation. A type with no
    /// order can still have it, through a hash operator class.
    Equality,
    /// Equality for the rows that a recursive UNION saw. PostgreSQL finds
    /// them only in a hash table, so the type must have a hash function too
    /// (generate_recursion_path in PostgreSQL).
    RecursiveUnion,
}

/// How the engine orders and compares the values of a key: an index column,
/// a sort key, a grouping key or a hash key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KeyOrder {
    /// The btree operator family that gives the order, or None when the type
    /// has only equality.
    pub family: Option<OperatorFamily>,
    /// The `=` operator of the type in that family, or in its hash operator
    /// family.
    pub equal: OperatorId,
    /// The `<` operator of the type in the family.
    pub less: Option<OperatorId>,
    /// The comparison function of the family for the type (pg_amproc support
    /// function 1): negative, zero or positive.
    pub compare: Option<FunctionId>,
    /// The hash function of the type's hash operator class (pg_amproc
    /// support function 1 of a hash family), when it has one. Two values
    /// that `equal` accepts have the same hash.
    pub hash: Option<FunctionId>,
    /// The collation that `compare` and `hash` use.
    pub collation: CollationId,
    /// The engine's own comparison of two stored values gives the same
    /// result as `compare`, and equal values have the same stored bytes. The
    /// engine then compares without a call. The dialect states it for a
    /// family only when a test proves it against `compare`.
    pub engine_order: bool,
}

/// Syntax that the dialect resolves from the types of its parts. A parser
/// writes these nodes and name binding replaces every one of them by a
/// [Typed] node, so the planner and the code generator never see one.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Unresolved {
    /// `left name right`, or the prefix operator `name right` (A_Expr with
    /// AEXPR_OP). LIKE, ILIKE and SIMILAR TO are operators too (`~~`, `~~*`,
    /// `~`), as PostgreSQL's grammar writes them.
    Operator {
        name: OperatorName,
        left: Option<Expr>,
        right: Expr,
    },
    /// `left name ANY (right)` or `left name ALL (right)` (AEXPR_OP_ANY,
    /// AEXPR_OP_ALL, and a SubLink of ANY or ALL). `right` is an array, or an
    /// [Expr::Subquery].
    Quantified {
        name: OperatorName,
        all: bool,
        left: Expr,
        right: Expr,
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
    /// A bit-string constant: `B'0101'` is `b0101` and `X'1F'` is `x1F`, as
    /// PostgreSQL's scanner passes them on.
    BitString(String),
    /// `CURRENT_DATE` and the other keyword functions, with the precision of
    /// `CURRENT_TIME(n)`.
    SqlValueFunction {
        function: SqlValueFunction,
        precision: Option<i32>,
    },
    /// `base[..][..]`: one list of subscripts (the indirection list of an
    /// A_Indirection in PostgreSQL). PostgreSQL reads a list as one
    /// subscript operation of several dimensions, so `a[1][2]` is one node
    /// and not two. Parentheses end a list: `(a[1])[2]` is two nodes.
    Subscript {
        base: Expr,
        indices: Vec<SubscriptIndex>,
    },
    /// `ARRAY(subquery)` (a SubLink of the kind ARRAY_SUBLINK). Name binding
    /// binds the subquery as one whose rows build an array
    /// ([crate::SubqueryType::Array]).
    ArraySubLink(Box<Select>),
    /// A call that SQL writes in its own syntax, such as `EXTRACT(f FROM x)`
    /// or `TRIM(BOTH FROM x)` (a FuncCall with COERCE_SQL_SYNTAX). The
    /// expression is the [Expr::FunctionCall] of the function that the
    /// grammar names. The typer marks the [Typed::Func] of the call with
    /// [CoercionForm::SqlSyntax], so that a printer writes the syntax again.
    SqlSyntaxCall(Expr),
}

/// One item of a list of subscripts: `[upper]` or `[lower:upper]` (A_Indices
/// in PostgreSQL).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct SubscriptIndex {
    /// The written lower bound of a slice.
    pub lower: Option<Expr>,
    /// The subscript, or the written upper bound of a slice.
    pub upper: Option<Expr>,
    /// The item has a colon.
    pub slice: bool,
}

/// An expression that the dialect typed. Not SQL syntax.
///
/// The children of a typed node are typed nodes, or nodes that mean the same
/// in every dialect: a column, `AND`, `OR`, `NOT` on booleans, a NULL test of
/// a value that is not a row, and the result of a subquery.
#[derive(Debug, Clone, PartialEq, Eq, strum::IntoStaticStr)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Typed {
    /// A constant (Const). `value` is in the stored form of `ty`: the
    /// dialect read the written constant with the input function of the type
    /// when it typed the statement.
    Const {
        value: Datum,
        ty: DialectType,
        collation: CollationId,
    },
    /// A parameter of the statement with its type (Param).
    Param {
        parameter: Parameter,
        ty: DialectType,
        collation: CollationId,
    },
    /// A value that the statement computes once before its rows and keeps
    /// in `register` (Param of kind PARAM_EXEC, the output of an InitPlan).
    ExecParam {
        register: usize,
        ty: DialectType,
        collation: CollationId,
    },
    /// A call of a function (FuncExpr). A cast that runs a function is one
    /// too.
    Func {
        function: FunctionId,
        args: Vec<Expr>,
        result: DialectType,
        /// The collation of the result.
        collation: CollationId,
        /// The collation that the function uses.
        input_collation: CollationId,
        /// How a printer shows the node.
        format: CoercionForm,
    },
    /// An operator (OpExpr): a call of the function of the operator
    /// (pg_operator.oprcode). It keeps the operator, because the planner
    /// finds what the operator means for an index from it (pg_amop).
    Op {
        operator: OperatorId,
        function: FunctionId,
        /// One operand for a prefix operator, else two.
        args: Vec<Expr>,
        result: TypeId,
        collation: CollationId,
        input_collation: CollationId,
    },
    /// `left IS DISTINCT FROM right` (DistinctExpr). `operator` is the `=` of
    /// the operand types. NULL operands are compared here and never reach the
    /// function.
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
    /// `scalar operator ANY (array)` or `scalar operator ALL (array)`
    /// (ScalarArrayOpExpr). `IN (list)` is one with `=` and ANY.
    ScalarArrayOp {
        operator: OperatorId,
        function: FunctionId,
        /// True for ANY, false for ALL.
        any: bool,
        scalar: Expr,
        array: Expr,
        input_collation: CollationId,
    },
    /// The same stored value as another type (RelabelType): a cast between
    /// binary-compatible types.
    Relabel {
        arg: Expr,
        ty: DialectType,
        collation: CollationId,
        /// How a printer shows the node.
        format: CoercionForm,
    },
    /// A cast through the output function of the source type and the input
    /// function of `ty` (CoerceViaIO). `source` is the type of `arg`
    /// (exprType(arg) in PostgreSQL), which names the output function.
    CoerceViaIo {
        arg: Expr,
        source: TypeId,
        ty: TypeId,
        collation: CollationId,
        /// How a printer shows the node.
        format: CoercionForm,
    },
    /// A cast of each element of an array (ArrayCoerceExpr). `element`
    /// converts one element, which it reads as a [Typed::CaseTest].
    ArrayCoerce {
        arg: Expr,
        element: Expr,
        ty: DialectType,
        collation: CollationId,
        /// How a printer shows the node.
        format: CoercionForm,
    },
    /// `arg COLLATE collation` (CollateExpr). `ty` is the type of `arg`.
    Collate {
        arg: Expr,
        ty: DialectType,
        collation: CollationId,
    },
    /// `CASE` (CaseExpr). With `arg`, each WHEN condition compares it as a
    /// [Typed::CaseTest], so `arg` is computed once.
    Case {
        ty: TypeId,
        collation: CollationId,
        arg: Option<Expr>,
        /// The condition and the result of each WHEN.
        whens: Vec<(Expr, Expr)>,
        default: Option<Expr>,
    },
    /// The value that the node around it supplies: the `arg` of a CASE, or
    /// the element of an array cast (CaseTestExpr).
    CaseTest {
        ty: DialectType,
        collation: CollationId,
    },
    /// A value of the domain `ty` (CoerceToDomain). `arg` has the base type
    /// of the domain. When the statement runs, the value must pass the
    /// constraints of the domain, which the typer of the dialect gives, and
    /// then is the value of the node without change.
    CoerceToDomain {
        arg: Expr,
        ty: TypeId,
        collation: CollationId,
        /// How a printer shows the node.
        format: CoercionForm,
    },
    /// The value that a CHECK constraint of a domain tests (`VALUE`,
    /// CoerceToDomainValue). The [Typed::CoerceToDomain] node that checks
    /// the constraint supplies it. `ty` is the base type of the domain.
    CoerceToDomainValue {
        ty: DialectType,
        collation: CollationId,
    },
    /// `ARRAY[elements]` (ArrayExpr).
    Array {
        /// The array type.
        ty: TypeId,
        /// The type of the elements of the array type.
        element: TypeId,
        elements: Vec<Expr>,
        /// The elements are arrays, and the result has one more dimension.
        multidims: bool,
        collation: CollationId,
    },
    /// `ROW(args)` (RowExpr).
    Row {
        args: Vec<Expr>,
        ty: TypeId,
        /// `ROW(..)` is an explicit call; `(a, b)` is an implicit cast.
        format: CoercionForm,
    },
    /// `COALESCE(args)` (CoalesceExpr). The arguments have type `ty`.
    Coalesce {
        ty: TypeId,
        collation: CollationId,
        args: Vec<Expr>,
    },
    /// `GREATEST(args)` or `LEAST(args)` (MinMaxExpr). `compare` is the
    /// comparison function of the default btree operator class of `ty`
    /// (pg_amproc support function 1).
    MinMax {
        greatest: bool,
        ty: TypeId,
        compare: FunctionId,
        args: Vec<Expr>,
        collation: CollationId,
        input_collation: CollationId,
    },
    /// `arg IS [NOT] TRUE | FALSE | UNKNOWN` (BooleanTest). `arg` is a
    /// boolean.
    BooleanTest { arg: Expr, test: BooleanTest },
    /// `arg IS [NOT] NULL` of a row value (NullTest with argisrow): true when
    /// every field is NULL, or when every field is not NULL.
    RowNullTest { arg: Expr, is_null: bool },
    /// A keyword function (SQLValueFunction).
    SqlValueFunction {
        function: SqlValueFunction,
        ty: DialectType,
    },
    /// A call of an aggregate function (Aggref). Name binding writes it from
    /// the call that the typer chose an aggregate function for
    /// ([CallKind::Aggregate]), and lists it in the query that computes it.
    Aggregate {
        function: FunctionId,
        /// `f(*)`.
        star: bool,
        /// `f(DISTINCT ...)`.
        distinct: bool,
        args: Vec<Expr>,
        /// The ORDER BY inside the call, or of WITHIN GROUP.
        order_by: Vec<SortedColumn>,
        /// `order_by` is the ORDER BY of WITHIN GROUP, and `args` are the
        /// direct arguments (Aggref.aggdirectargs).
        within_group: bool,
        /// The condition of FILTER, a boolean.
        filter: Option<Expr>,
        /// The number of queries between the call and the query that
        /// computes it (Aggref.agglevelsup).
        levels_up: usize,
        result: DialectType,
        collation: CollationId,
        input_collation: CollationId,
    },
    /// An element or a slice of a container value (SubscriptingRef): of an
    /// array, or of a type that the subscript handler of its type reads
    /// (pg_type.typsubscript). There is one item of `upper` for each
    /// subscript. A slice has one item of `lower` for each subscript too; an
    /// element has no `lower`. A None item is a bound that the slice omits.
    SubscriptingRef {
        container: Expr,
        /// The type of `container`, with a domain replaced by its base type
        /// (refcontainertype).
        container_type: TypeId,
        /// The type of an element of the container (refelemtype).
        element: TypeId,
        /// The type of the value: the element type for an element, the
        /// container type for a slice (refrestype and reftypmod).
        result: DialectType,
        collation: CollationId,
        upper: Vec<Option<Expr>>,
        lower: Vec<Option<Expr>>,
    },
    /// `ARRAY(subquery)` (a SubLink of the kind ARRAY_SUBLINK). `subquery`
    /// is the [Expr::SubqueryResult] of the subquery, whose value is the
    /// array of the values of its one column. `ty` is the array type over
    /// the type of that column.
    ArraySubLink {
        subquery: Expr,
        ty: TypeId,
        collation: CollationId,
    },
    /// A call of a function written in SQL, after parse analysis and before
    /// the planner inlines it (inline_function in PostgreSQL). `call` is
    /// the [Typed::Func] or [Typed::Op] node of the call, which a printer
    /// shows. `body` is the bound body of the function with the arguments
    /// in it, converted to the type of the call. It takes the place of the
    /// node before the engine reads the expression, so `body` is the one
    /// sub-expression of the node.
    InlinableCall { call: Expr, body: Expr },
}

impl Typed {
    /// The type of the value of the node (exprType and exprTypmod in
    /// PostgreSQL's nodeFuncs.c). `boolean` is the dialect's boolean type.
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
            Typed::Row { ty, .. } => plain(*ty, CollationId::NONE),
            Typed::SqlValueFunction { ty, .. } => ValueType {
                ty: *ty,
                collation: CollationId::NONE,
            },
            Typed::DistinctFrom { .. }
            | Typed::ScalarArrayOp { .. }
            | Typed::BooleanTest { .. }
            | Typed::RowNullTest { .. } => plain(boolean, CollationId::NONE),
            Typed::InlinableCall { call, body: _ } => match call {
                Expr::Typed(call) => call.value_type(boolean),
                _ => unreachable!("the call of an inlinable call is a typed node"),
            },
        }
    }

    /// The function that the node runs on its sub-expressions, when it runs
    /// one. A cast through input and output functions runs functions that
    /// the node does not name.
    pub fn function(&self) -> Option<FunctionId> {
        match self {
            Typed::Func { function, .. }
            | Typed::Op { function, .. }
            | Typed::DistinctFrom { function, .. }
            | Typed::NullIf { function, .. }
            | Typed::Aggregate { function, .. }
            | Typed::ScalarArrayOp { function, .. } => Some(*function),
            Typed::MinMax { compare, .. } => Some(*compare),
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
            | Typed::Coalesce { .. }
            | Typed::BooleanTest { .. }
            | Typed::RowNullTest { .. }
            | Typed::SqlValueFunction { .. }
            | Typed::SubscriptingRef { .. }
            | Typed::ArraySubLink { .. }
            | Typed::InlinableCall { .. } => None,
        }
    }

    /// Whether `self` and `other` are the same node when their
    /// sub-expressions are the same: every other part of the two is equal.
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
                },
                Param {
                    parameter: p2,
                    ty: t2,
                    collation: c2,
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
                | Coalesce { .. }
                | MinMax { .. }
                | BooleanTest { .. }
                | RowNullTest { .. }
                | SqlValueFunction { .. }
                | Aggregate { .. }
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
            Typed::DistinctFrom { left, right, .. } | Typed::NullIf { left, right, .. } => {
                visit(left);
                visit(right);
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
            | Typed::ArraySubLink { subquery: arg, .. }
            | Typed::InlinableCall { call: _, body: arg } => visit(arg),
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
            Typed::DistinctFrom { left, right, .. } | Typed::NullIf { left, right, .. } => {
                visit(left)?;
                visit(right)?;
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
            | Typed::ArraySubLink { subquery: arg, .. }
            | Typed::InlinableCall { call: _, body: arg } => visit(arg)?,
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
            Unresolved::Quantified { left, right, .. } | Unresolved::NullIf { left, right } => {
                visit(left);
                visit(right);
            }
            Unresolved::BooleanTest { arg, .. } | Unresolved::SqlSyntaxCall(arg) => visit(arg),
            Unresolved::Coalesce(args)
            | Unresolved::MinMax { args, .. }
            | Unresolved::Row(args) => args.iter().for_each(visit),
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
            Unresolved::Quantified { left, right, .. } | Unresolved::NullIf { left, right } => {
                visit(left)?;
                visit(right)?;
            }
            Unresolved::BooleanTest { arg, .. } | Unresolved::SqlSyntaxCall(arg) => visit(arg)?,
            Unresolved::Coalesce(args)
            | Unresolved::MinMax { args, .. }
            | Unresolved::Row(args) => {
                for arg in args {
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
