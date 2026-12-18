//! The code that a dialect with its own type system gives the engine to run.
//!
//! The dialect's typer chooses the function of each operator, call and cast
//! ([super::typer]). The engine asks the dialect for the code of each chosen
//! function when it prepares the statement, and keeps the code in the
//! instruction that calls it. A function with no code fails the statement
//! before it runs.
//!
//! The engine decides nothing about a value of such a dialect. These are the
//! only facts that it knows about the stored form of a value:
//!
//! - A NULL of every type is [Value::Null].
//! - A value of the boolean type ([super::DialectTyper::boolean_type]) is the
//!   integer 0 or 1. The engine branches on it, and computes `AND`, `OR` and
//!   `NOT` on it.
//! - The comparison function of an [ast::Typed::MinMax] returns an integer.
//!   The engine reads only its sign. To order keys, the engine runs the same
//!   function through [ComparisonCode], which returns the order.
//! - The value of an [ast::Typed::Const] is in stored form. The value that a
//!   client binds to a parameter is in stored form: the frontend converts the
//!   wire value before it binds. A result column leaves in stored form, and
//!   the frontend converts it for the client.
//!
//! - The value of a LIMIT or an OFFSET is what [NodeCode::RowCount] returns
//!   for it: an integer that is not negative, or NULL. NULL is no LIMIT and
//!   no OFFSET.
//!
//! The engine reads no byte of any other value. Where a node builds or takes
//! apart a value (an array, a row), the dialect gives the code
//! ([super::DialectTyper::scalar_code] with [ScalarRequest::Node],
//! [super::DialectTyper::array_code]).

use std::cmp::Ordering;
use std::fmt::Debug;
use std::sync::Arc;

use crate::types::ValueRef;
use crate::vdbe::Register;
use crate::{ast, Connection, IOResult, Result, Value};

/// What one call knows about its place in the statement (the FmgrInfo and
/// the fn_expr of a call in PostgreSQL). The engine builds it one time, when
/// it prepares the statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallSite {
    /// The function that the call runs. None for the code of a node that
    /// names no function ([ScalarRequest::Node]).
    pub function: Option<ast::FunctionId>,
    /// The type of each argument expression (get_fn_expr_argtype in
    /// PostgreSQL).
    pub arguments: Vec<ast::ValueType>,
    /// The type of the result (get_fn_expr_rettype in PostgreSQL).
    pub result: ast::ValueType,
    /// The collation that the function uses (PG_GET_COLLATION in
    /// PostgreSQL).
    pub input_collation: ast::CollationId,
}

/// What a call can read besides its arguments.
pub struct CallContext<'a> {
    pub site: &'a CallSite,
    /// The connection that runs the statement. The code reads the settings
    /// of the session and the state that the frontend keeps for it
    /// ([Connection::context]).
    pub connection: &'a Arc<Connection>,
    /// When the statement and its transaction started (PostgreSQL's
    /// `statement_timestamp()` and `now()`).
    pub times: super::StatementTimes,
}

/// The code of a function that gives one value for each call, or of a node.
pub trait ScalarCode: Debug + Send + Sync {
    /// Runs the code on `args`, which are in the stored form of the types
    /// of [CallSite::arguments]. Returns the result in the stored form of
    /// [CallSite::result]. The engine does not call the code of a strict
    /// function ([super::FunctionProperties::strict]) when an argument is NULL.
    ///
    /// An error is the error of the statement. The engine passes a
    /// [crate::LimboError::Dialect] on without change.
    fn call(&self, context: &CallContext<'_>, args: &[Register]) -> Result<Value>;
}

/// The code of the comparison function of an operator family
/// ([super::KeyOrder::compare]), as the engine runs it to order and to
/// deduplicate keys.
///
/// The engine calls it for each comparison of a sort and of an index search,
/// on keys that lie in a page or in a sort buffer. So the keys are borrowed,
/// and not copied into registers as the arguments of [ScalarCode] are. It
/// gets no connection: the order of an index must be the same for each
/// connection that reads it, so it must not read the session. Code that needs
/// the catalog of the dialect keeps its own reference to it.
pub trait ComparisonCode: Debug + Send + Sync {
    /// Orders `lhs` and `rhs`, which are in the stored form of the types of
    /// [CallSite::arguments] and are not NULL. An error is the error of the
    /// statement.
    fn compare(&self, site: &CallSite, lhs: ValueRef<'_>, rhs: ValueRef<'_>) -> Result<Ordering>;

    /// Whether [Self::compare] at `site` gives an order for every two keys:
    /// it never returns an error. The dialect promises it for every value
    /// that the input of the type and the engine can store. A database in
    /// the MVCC journal mode keeps the new keys of an index in a list that
    /// compares through `Ord`, which cannot give an error to the statement,
    /// so it takes only keys with such a comparison. False is always safe:
    /// the engine then refuses the key in that journal mode.
    fn total(&self, site: &CallSite) -> bool;
}

/// The code of an aggregate function (its pg_aggregate row in PostgreSQL).
/// The engine owns the groups, the FILTER, and the DISTINCT and ORDER BY in
/// the call. The dialect owns everything about the values.
pub trait AggregateCode: Debug + Send + Sync {
    /// The state of a group that has no row yet (the initial value of the
    /// transition state in PostgreSQL).
    fn start(&self, context: &CallContext<'_>) -> Result<Box<dyn AggregateState>>;
}

/// What the engine asks [super::DialectTyper::aggregate_code] for. Each
/// kind of request gives code that computes one value from the rows of a
/// group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggregateRequest {
    /// The code of this aggregate function.
    Function(ast::FunctionId),
    /// The code that builds the array of an `ARRAY(subquery)` from its rows
    /// ([ast::SubqueryType::Array]), whose one column has the type
    /// `column`: each row is a step, and the value of the aggregate is the
    /// array, also when there is no row. The array type is the dialect's
    /// (the type of [ast::Typed::ArraySubLink]).
    ArraySubLink { column: ast::ValueType },
}

/// The state of one aggregate call for one group of rows.
pub trait AggregateState: Debug + Send + Sync {
    /// Adds one row of the group (the transition function in PostgreSQL).
    /// The engine calls it for each row of the group that FILTER and
    /// DISTINCT keep, also when an argument is NULL: the code decides what a
    /// NULL argument does.
    fn step(&mut self, context: &CallContext<'_>, args: &[Register]) -> Result<()>;

    /// The value of the aggregate for the group (the final function in
    /// PostgreSQL). The engine calls it one time, after the last row. A
    /// group with no row has the state that [AggregateCode::start] gave.
    fn finish(&mut self, context: &CallContext<'_>) -> Result<Value>;
}

/// The rows of one call of a function in FROM, in order. A row has one value
/// for each column of the function, in the stored form of the type of the
/// column.
///
/// An item can also be IO that the code waits for, such as the IO of a
/// statement that the code runs on the connection of the call. The engine
/// then gives the IO to the caller of the statement, and asks for the next
/// item again when the statement is entered again. The code keeps what it
/// needs to go on in the iterator. The engine drops the iterator when the
/// scan ends, and when the statement is reset or dropped during a wait.
pub type SetRows = Box<dyn Iterator<Item = Result<IOResult<Vec<Value>>>> + Send>;

/// The code of a function that a statement calls in FROM (FunctionScan in
/// PostgreSQL): a function that returns a set of rows, or one row.
pub trait TableFunctionCode: Debug + Send + Sync {
    /// Runs the code on `args`, which are in the stored form of the types
    /// of [CallSite::arguments]. `columns` has the type of each column of a
    /// row (the expected tuple descriptor of the call in PostgreSQL).
    /// `definitions` has the name of each column of the column definition
    /// list of the call, when the call has one: a function that returns
    /// `record`, such as `json_to_record`, finds its values by these names.
    /// The engine reads only the rows that the statement needs.
    ///
    /// The engine does not call the code of a strict function
    /// ([super::FunctionProperties::strict]) when an argument is NULL: the call
    /// then has no rows, or one row of NULLs for a function that returns
    /// one row (ExecMakeTableFunctionResult in PostgreSQL).
    fn rows(
        &self,
        context: &CallContext<'_>,
        columns: &[ast::ValueType],
        definitions: Option<&[String]>,
        args: &[Value],
    ) -> Result<SetRows>;
}

/// The code that takes an array value apart and builds one, for the nodes
/// that work on each element of an array: [ast::Typed::ScalarArrayOp] and
/// [ast::Typed::ArrayCoerce].
pub trait ArrayCode: Debug + Send + Sync {
    /// The type of an element of the array (pg_type.typelem in PostgreSQL).
    /// It is the type of the second argument at the call site of the
    /// function of an [ast::Typed::ScalarArrayOp].
    fn element(&self) -> ast::ValueType;

    /// The elements of `array`, which is not NULL, in the order that the
    /// array stores them. A NULL element is [Value::Null]. An array with
    /// more than one dimension gives the elements of all its dimensions
    /// (array_iter over ArrayGetNItems in PostgreSQL).
    fn elements(&self, context: &CallContext<'_>, array: &Value) -> Result<Vec<Value>>;

    /// An array with the dimensions of `source` and with `elements` in
    /// place of its elements (array_map in PostgreSQL). The type of the
    /// result is [CallSite::result]. `elements` has one value for each value
    /// that [ArrayCode::elements] gave for `source`.
    fn with_elements(
        &self,
        context: &CallContext<'_>,
        source: &Value,
        elements: Vec<Value>,
    ) -> Result<Value>;
}

/// What the engine asks [super::DialectTyper::scalar_code] for. Each kind
/// of request gives code that computes one value from the values of its
/// arguments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScalarRequest {
    /// The code of this function, which a typed node names.
    Function(ast::FunctionId),
    /// The code of a typed node that names no function.
    Node(NodeCode),
}

/// A typed node whose value only the dialect can compute, because the node
/// builds or reads a value in a stored form that the engine does not know,
/// or reads the session. The dialect gives its code with
/// [super::DialectTyper::scalar_code].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NodeCode {
    /// [ast::Typed::Array]: the arguments are the elements, and the value is
    /// the array of type `ty` (ExecEvalArrayExpr in PostgreSQL). With
    /// `multidims`, each argument is an array or NULL.
    Array {
        ty: ast::TypeId,
        element: ast::TypeId,
        multidims: bool,
    },
    /// [ast::Typed::SubscriptingRef]: the arguments are the container, then
    /// the upper bounds that `upper` says are given, then the lower bounds
    /// that `lower` says are given. `upper` has one item for each
    /// subscript; `lower` is empty for an element and has one item for each
    /// subscript of a slice. The value is the element or the slice
    /// (ExecEvalSubscriptingRef and the fetch methods of the subscript
    /// handler of `container` in PostgreSQL). The code runs also when an
    /// argument is NULL.
    Subscript {
        container: ast::TypeId,
        element: ast::TypeId,
        upper: Vec<bool>,
        lower: Vec<bool>,
    },
    /// [ast::Typed::Row]: the arguments are the fields, and the value is the
    /// row of type `ty` (ExecEvalRow in PostgreSQL).
    Row { ty: ast::TypeId },
    /// [ast::Typed::RowNullTest]: the argument is a row value or NULL, and
    /// the value is a boolean (ExecEvalRowNull and ExecEvalRowNotNull in
    /// PostgreSQL). The code runs also when the argument is NULL.
    RowNullTest { is_null: bool },
    /// [ast::Typed::SqlValueFunction]: no argument (ExecEvalSQLValueFunction in
    /// PostgreSQL). The value is the same for the whole statement.
    SqlValue {
        function: ast::SqlValueFunction,
        ty: ast::DialectType,
    },
    /// The test of a LIMIT or an OFFSET (recompute_limits in PostgreSQL).
    /// The argument is the value of the expression that
    /// [ast::ExprPlace::RowCount] completed, and `clause` is the clause of
    /// that place. The value is the count of rows, an integer that is not
    /// negative, or NULL for no LIMIT and no OFFSET. The code runs also when
    /// the argument is NULL, and fails for a count that the dialect refuses.
    RowCount { clause: &'static str },
    /// [ast::Typed::Relabel] to the type `ty`, when
    /// [super::DialectTyper::relabel_changes_stored_form] says that the stored form of
    /// the argument can differ from the stored form of `ty`. The argument is
    /// the value before the cast, and the value is the same datum in the
    /// stored form of `ty`. The code runs also when the argument is NULL.
    Relabel { ty: ast::TypeId },
    /// The NOT NULL constraint of the domain `domain` on the value of a
    /// [ast::Typed::CoerceToDomain]. The argument is the value. The code
    /// fails when it is NULL, and its result is not read. The code runs
    /// also when the argument is NULL.
    DomainNotNull { domain: ast::TypeId },
    /// The CHECK constraint `constraint` of the domain `domain`
    /// ([super::DomainCheck]). The argument is the result of the condition,
    /// a boolean or NULL. The code fails when it is false, and its result is
    /// not read. The code runs also when the argument is NULL.
    DomainCheck {
        domain: ast::TypeId,
        constraint: String,
    },
}

/// The functions that run a cast through text ([ast::Typed::CoerceViaIo],
/// ExecEvalCoerceViaIO in PostgreSQL). The engine calls `output` on a source
/// value that is not NULL. It then calls `input` on the text and on
/// `input_arguments`. When `input` is strict
/// ([super::FunctionProperties::strict]), a NULL source gives NULL with no call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IoCoercion {
    /// The output function of the source type (pg_type.typoutput). Its one
    /// argument is the source value.
    pub output: ast::FunctionId,
    /// The type of the text that `output` returns and that `input` reads
    /// (cstring in PostgreSQL).
    pub text: ast::ValueType,
    /// The input function of the target type (pg_type.typinput). Its first
    /// argument is the text.
    pub input: ast::FunctionId,
    /// The arguments of `input` after the text, each a constant in stored
    /// form with its type (pg_type.typioparam and the type modifier -1 in
    /// PostgreSQL).
    pub input_arguments: Vec<(ast::Datum, ast::ValueType)>,
}

/// One call of code of the dialect, as an instruction keeps it.
#[derive(Debug)]
pub struct DialectCall {
    pub site: CallSite,
    pub code: Arc<dyn ScalarCode>,
    /// The function returns NULL when an argument is NULL, and the
    /// instruction then does not call the code.
    pub(crate) strict: bool,
}

/// The order of the keys of one type of a dialect that types: the key
/// description of a sorter, a cursor or an instruction that compares keys
/// which the engine cannot compare itself ([super::KeyOrder::engine_order] is
/// false). The engine builds it one time, when it prepares the statement or
/// reads the schema.
///
/// The engine decides only the place of a NULL key. It calls the comparison
/// code on two keys that are not NULL. Two keys are equal when the code says
/// so.
#[derive(Debug)]
pub struct DialectOrdering {
    /// The type of the keys.
    pub ty: ast::ValueType,
    /// The order that the dialect gave for `ty`.
    pub(crate) order: super::KeyOrder,
    site: CallSite,
    code: Arc<dyn ComparisonCode>,
    /// What [ComparisonCode::total] said of the comparison.
    total: bool,
}

impl DialectOrdering {
    /// The order `order` of the keys of type `ty`, or None when the type has
    /// no comparison function. Fails when the dialect has no code for the
    /// function.
    pub(crate) fn new(
        typer: &dyn super::DialectTyper,
        ty: ast::ValueType,
        order: super::KeyOrder,
    ) -> Result<Option<Self>> {
        let Some(function) = order.compare else {
            return Ok(None);
        };
        let site = CallSite {
            function: Some(function),
            arguments: vec![ty, ty],
            // The comparison function returns an integer, whose type the
            // order does not name. The call site gives the type of the keys
            // as its result, as the call site of [ast::Typed::MinMax] does.
            result: ty,
            input_collation: order.collation,
        };
        let code = typer.comparison_code(function)?;
        let total = code.total(&site);
        Ok(Some(Self {
            ty,
            order,
            site,
            code,
            total,
        }))
    }

    /// Whether the comparison of two keys never fails
    /// ([ComparisonCode::total]).
    pub(crate) fn is_total(&self) -> bool {
        self.total
    }

    /// Orders two keys. A NULL is before each other key, and the caller then
    /// applies the NULLS order of its key.
    pub(crate) fn compare(&self, lhs: ValueRef<'_>, rhs: ValueRef<'_>) -> Result<Ordering> {
        match (lhs, rhs) {
            (ValueRef::Null, ValueRef::Null) => Ok(Ordering::Equal),
            (ValueRef::Null, _) => Ok(Ordering::Less),
            (_, ValueRef::Null) => Ok(Ordering::Greater),
            _ => self.code.compare(&self.site, lhs, rhs),
        }
    }

    /// What tells two orders apart: the type of the keys, the comparison
    /// function and its collation. The length that a type modifier sets does
    /// not change the comparison, but a key of another type or modifier has
    /// another description.
    fn identity(&self) -> (u32, i32, u32, Option<u32>, u32) {
        (
            self.ty.ty.id.0,
            self.ty.ty.modifier.0,
            self.ty.collation.0,
            self.order.compare.map(|function| function.0),
            self.order.collation.0,
        )
    }
}

impl PartialEq for DialectOrdering {
    fn eq(&self, other: &Self) -> bool {
        self.identity() == other.identity()
    }
}

impl Eq for DialectOrdering {}

impl std::hash::Hash for DialectOrdering {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.identity().hash(state);
    }
}

impl PartialOrd for DialectOrdering {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for DialectOrdering {
    fn cmp(&self, other: &Self) -> Ordering {
        self.identity().cmp(&other.identity())
    }
}

/// One aggregate call of the dialect, as the instructions that compute it
/// keep it.
#[derive(Debug)]
pub struct DialectAggregate {
    pub site: CallSite,
    pub code: Arc<dyn AggregateCode>,
}

/// The state of one aggregate call of the dialect for one group, as a
/// register keeps it.
#[derive(Debug)]
pub struct DialectAggregateState(pub(crate) Box<dyn AggregateState>);

impl PartialEq for DialectAggregateState {
    fn eq(&self, other: &Self) -> bool {
        std::ptr::eq(self.0.as_ref(), other.0.as_ref())
    }
}

/// The array code of one node, as the instructions of the node keep it.
#[derive(Debug)]
pub struct DialectArray {
    pub site: CallSite,
    pub code: Arc<dyn ArrayCode>,
}
