//! The runtime side of a typed dialect: the functions that core calls to compute values.
//!
//! Core asks the dialect for these functions when it prepares a statement, and stores each one
//! in the instruction that calls it. Core never looks inside a value. It only assumes that NULL is
//! [Value::Null] and that a boolean is the integer 0 or 1.

use std::cmp::Ordering;
use std::fmt::Debug;
use std::sync::Arc;

use crate::types::ValueRef;
use crate::vdbe::Register;
use crate::{ast, Connection, IOResult, Result, Value};

/// What is known about a call when the statement is prepared.
/// Example: for `lower(name)`, the function `lower`, a text argument, a text result and the
/// collation of `name`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallSite {
    /// None for an operation that has no function, such as `ARRAY[1, 2]`.
    pub function: Option<ast::FunctionId>,
    pub arguments: Vec<ast::ValueType>,
    pub result: ast::ValueType,
    pub input_collation: ast::CollationId,
}

/// What a call can read besides its arguments.
pub struct CallContext<'a> {
    pub site: &'a CallSite,
    /// For session settings and the frontend's own state ([Connection::context]).
    /// Example: the `TimeZone` setting, which `now()::text` reads.
    pub connection: &'a Arc<Connection>,
    /// When the statement and its transaction started (`statement_timestamp()`, `now()`).
    pub times: super::StatementTimes,
}

/// A scalar function, or an operation that has no function.
/// Example: `lower(x)`, or `ARRAY[1, 2]`.
pub trait DialectScalarFunc: Debug + Send + Sync {
    /// Computes the result. The arguments and the result are in stored form.
    /// Not called for a strict function when an argument is NULL.
    fn call(&self, context: &CallContext<'_>, args: &[Register]) -> Result<Value>;
}

/// The comparison function of a [super::KeyOrder]. Sorts and index keys call it.
/// It gets no connection, because an index must sort the same way on every connection.
pub trait DialectCompareFunc: Debug + Send + Sync {
    /// Compares two keys. Neither is NULL.
    fn compare(&self, site: &CallSite, lhs: ValueRef<'_>, rhs: ValueRef<'_>) -> Result<Ordering>;

    /// True when [Self::compare] never fails. Workaround for the MVCC index, which compares
    /// keys through `Ord` and cannot return an error. False is always safe: MVCC then refuses
    /// the key.
    fn infallible(&self, site: &CallSite) -> bool;
}

/// An aggregate function, such as `sum(x)`.
/// Core does the grouping, FILTER, DISTINCT and ORDER BY itself.
pub trait DialectAggFunc: Debug + Send + Sync {
    /// Creates the state of a new group that has no rows yet.
    fn start(&self, context: &CallContext<'_>) -> Result<Box<dyn AggregateState>>;

    /// Can [AggregateState::remove] take a row out? Then `sum(x) OVER (ORDER BY y ROWS 100
    /// PRECEDING)` subtracts the row that leaves the frame. Without it, core adds up the whole
    /// frame again.
    fn removes_rows(&self) -> bool;
}

/// The argument of [super::DialectTyper::agg_func].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggregateRequest {
    Function(ast::FunctionId),
    /// An aggregate with OVER whose rows can leave the frame, as in `ROWS 1 PRECEDING`. The code
    /// can remove rows when the dialect knows how ([DialectAggFunc::removes_rows]).
    Moving(ast::FunctionId),
    /// Builds the array of `ARRAY(subquery)`. `column` is the subquery's column type.
    ArraySubLink {
        column: ast::ValueType,
    },
}

/// The running state of one aggregate call for one group.
/// Example: the sum so far.
pub trait AggregateState: Debug + Send + Sync {
    /// Adds one row. Also called when an argument is NULL, because the aggregate decides what
    /// NULL does. Example: `count(x)` skips a NULL and `array_agg(x)` keeps it.
    ///
    /// A call with WITHIN GROUP gets its rows in key order, and `args` are the sorted arguments.
    /// Example: `x` in `percentile_cont(0.5) WITHIN GROUP (ORDER BY x)`.
    fn step(&mut self, context: &CallContext<'_>, args: &[Register]) -> Result<()>;

    /// Takes out the oldest row that is still in the state. `args` are the arguments that the row
    /// was added with. Returns false when that does not work. Example: after 1 and 1.00, taking
    /// out 1.00 does not say if the sum has 0 or 2 decimals. Core then throws the state away and
    /// adds the rows that are left to a new one. Called only when [DialectAggFunc::removes_rows]
    /// is true.
    fn remove(&mut self, context: &CallContext<'_>, args: &[Register]) -> Result<bool>;

    /// The aggregate's value for the group. Called once, after the last row.
    /// `direct_args` are the direct arguments of a call with WITHIN GROUP, and empty for other
    /// calls. Example: `0.5` in `percentile_cont(0.5) WITHIN GROUP (ORDER BY x)`.
    fn finish(&mut self, context: &CallContext<'_>, direct_args: &[Register]) -> Result<Value>;

    /// The aggregate's value so far. More rows can come after this, so do not throw away the
    /// state. `sum(x) OVER (ORDER BY y)` needs this to give a running total.
    fn value(&mut self, context: &CallContext<'_>) -> Result<Value>;
}

/// The rows of one call of a function in FROM.
/// An item can be IO to wait for. The engine passes it to the caller and asks for the
/// next item when the statement resumes. A reset or drop during a wait drops the iterator.
pub type TableFuncRows = Box<dyn Iterator<Item = Result<IOResult<Vec<Value>>>> + Send>;

/// A function that returns rows, such as `generate_series(1, 3)`.
pub trait DialectTableFunc: Debug + Send + Sync {
    /// Returns the rows of one call. The engine reads only the rows that it needs.
    /// - `columns`: the type of each result column.
    /// - `definitions`: the column names of `AS t(a int, ..)`, when the call has that list.
    fn rows(
        &self,
        context: &CallContext<'_>,
        columns: &[ast::ValueType],
        definitions: Option<&[String]>,
        args: &[Value],
    ) -> Result<TableFuncRows>;
}

/// Splits an array into its elements and builds an array from elements.
/// Example: `x = ANY(arr)` reads the elements, and `arr::text[]` casts each one.
pub trait DialectArrayOps: Debug + Send + Sync {
    /// The element type.
    fn element(&self) -> ast::ValueType;

    /// The elements of a non-NULL array in stored order, across all dimensions.
    fn elements(&self, context: &CallContext<'_>, array: &Value) -> Result<Vec<Value>>;

    /// A copy of `source` with `elements` in place of its elements.
    fn with_elements(
        &self,
        context: &CallContext<'_>,
        source: &Value,
        elements: Vec<Value>,
    ) -> Result<Value>;
}

/// The argument of [super::DialectTyper::scalar_func].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScalarRequest {
    Function(ast::FunctionId),
    /// An operation that has no function.
    Node(NodeOp),
}

/// An operation that has no function, so only the dialect can run it.
/// Example: `ARRAY[1, 2]`, `a[1]`, `ROW(1, 'x')`.
/// Core calls the dialect's function also when an argument is NULL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NodeOp {
    /// [ast::Typed::Array]: builds an array. With `multidims`, each element is an array.
    Array {
        ty: ast::TypeId,
        element: ast::TypeId,
        multidims: bool,
    },
    /// [ast::Typed::SubscriptingRef]. Arguments: the container, the upper bounds, the lower bounds.
    /// `upper` and `lower` say which bounds are given. `lower` is empty for an element.
    Subscript {
        container: ast::TypeId,
        element: ast::TypeId,
        upper: Vec<bool>,
        lower: Vec<bool>,
    },
    /// [ast::Typed::Row] and [ast::Typed::WholeRow]: builds a row from its fields. `colnames`
    /// has the names of the fields when `ty` does not have them ([ast::Typed::WholeRow]).
    Row {
        ty: ast::TypeId,
        colnames: Option<Vec<String>>,
    },
    /// [ast::Typed::RowNullTest]: IS NULL or IS NOT NULL on a row.
    RowNullTest { is_null: bool },
    /// [ast::Typed::SqlValueFunction]. No arguments.
    SqlValue {
        function: ast::SqlValueFunction,
        ty: ast::DialectType,
    },
    /// Checks a LIMIT or OFFSET value. Returns a non-negative count, or NULL for no limit.
    LimitOffsetCheck { clause: &'static str },
    /// Checks a frame offset. Runs once per query. Gives back the offset to use: a row count for
    /// ROWS, a group count for GROUPS, and a value for [NodeOp::RangeBound] for RANGE. Example:
    /// `ROWS -1 PRECEDING` fails with 22013 in PostgreSQL. Same job as PostgreSQL's
    /// calculate_frame_offsets.
    FrameOffset {
        mode: ast::FrameMode,
        bound: FrameBoundPosition,
    },
    /// Is this row inside the RANGE bound? Takes three arguments: the row's ORDER BY value, the
    /// current row's ORDER BY value, and the offset. Example: with `RANGE 2 PRECEDING` and
    /// current value 10, a row with 8 is inside and a row with 7 is not.
    RangeBound {
        bound: FrameBoundPosition,
        preceding: bool,
        order: ast::SortOrder,
        nulls: Option<ast::NullsOrder>,
        key: ast::TypeId,
        offset: ast::TypeId,
    },
    /// Checks the count n of `nth_value(x, n)`. Returns n, or NULL when the result is NULL.
    /// Example: `nth_value(x, 0)` fails with 22016 in PostgreSQL.
    NthValueCount,
    /// The value of `ntile(n)`. Takes n, the number of rows in the partition, and the number of
    /// rows before the current row, counted from the first row where n is not NULL.
    /// Example: `ntile(0)` fails with 22014 in PostgreSQL.
    Ntile,
    /// [ast::Typed::Relabel] to `ty`. See [super::DialectTyper::relabel_changes_stored_form].
    Relabel { ty: ast::TypeId },
    /// Fails when the value of an [ast::Typed::CoerceToDomain] is NULL.
    DomainNotNull { domain: ast::TypeId },
    /// Fails when a domain's CHECK condition is false. The argument is the condition's result.
    DomainCheck {
        domain: ast::TypeId,
        constraint: String,
    },
}

/// The two functions of a cast through text ([ast::Typed::CoerceViaIo]). `output` prints the
/// source value and `input` parses the text. A NULL source gives NULL when `input` is strict.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IoCoercion {
    pub output: ast::FunctionId,
    /// The type of the text between the two functions (cstring in PostgreSQL).
    pub text: ast::ValueType,
    pub input: ast::FunctionId,
    /// The constant arguments of `input` after the text.
    pub input_arguments: Vec<(ast::Datum, ast::ValueType)>,
}

/// One call of a dialect's function, as an instruction stores it.
#[derive(Debug)]
pub struct DialectCall {
    pub site: CallSite,
    pub func: Arc<dyn DialectScalarFunc>,
    /// Skip the call and give NULL when an argument is NULL.
    pub(crate) strict: bool,
}

/// A sort order for keys that core cannot compare itself, such as numeric.
/// Core places the NULL keys, and the dialect's comparison function orders the rest.
// FIXME(pg-opfamily): it compares two keys of one type only, so a timestamp index cannot be
// searched with a date. A search needs a second function, for the key type and the type of the
// searched value (`timestamp_cmp_date`). See https://github.com/tursodatabase/turso/issues/14119
#[derive(Debug)]
pub struct DialectOrdering {
    pub ty: ast::ValueType,
    pub(crate) order: super::KeyOrder,
    site: CallSite,
    func: Arc<dyn DialectCompareFunc>,
    /// The answer of [DialectCompareFunc::infallible].
    total: bool,
}

impl DialectOrdering {
    /// None when the type has no comparison function.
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
            // Nothing reads the result type of a comparison. [ast::Typed::MinMax] does the same.
            result: ty,
            input_collation: order.collation,
        };
        let code = typer.compare_func(function)?;
        let total = code.infallible(&site);
        Ok(Some(Self {
            ty,
            order,
            site,
            func: code,
            total,
        }))
    }

    /// See [DialectCompareFunc::infallible].
    pub(crate) fn is_infallible(&self) -> bool {
        self.total
    }

    /// Orders two keys. NULL sorts first here, and the caller applies NULLS FIRST or LAST.
    pub(crate) fn compare(&self, lhs: ValueRef<'_>, rhs: ValueRef<'_>) -> Result<Ordering> {
        match (lhs, rhs) {
            (ValueRef::Null, ValueRef::Null) => Ok(Ordering::Equal),
            (ValueRef::Null, _) => Ok(Ordering::Less),
            (_, ValueRef::Null) => Ok(Ordering::Greater),
            _ => self.func.compare(&self.site, lhs, rhs),
        }
    }

    /// What makes two orders the same: the key type, the comparison function and the collation.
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

/// One dialect aggregate call, as its instructions store it.
#[derive(Debug)]
pub struct DialectAggregate {
    /// Its `arguments` are the direct arguments, then the arguments of each row.
    pub site: CallSite,
    /// The number of direct arguments of a call with WITHIN GROUP. 0 for other calls.
    pub(crate) direct_count: usize,
    pub func: Arc<dyn DialectAggFunc>,
}

impl DialectAggregate {
    /// The number of arguments that [AggregateState::step] gets.
    pub(crate) fn row_arguments(&self) -> usize {
        self.site.arguments.len() - self.direct_count
    }
}

/// The state of one aggregate call for one group, as a register stores it.
#[derive(Debug)]
pub struct DialectAggregateState(pub(crate) Box<dyn AggregateState>);

impl PartialEq for DialectAggregateState {
    fn eq(&self, other: &Self) -> bool {
        std::ptr::eq(self.0.as_ref(), other.0.as_ref())
    }
}

/// The start or the end of a frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameBoundPosition {
    Start,
    End,
}

/// The array operations of one node, as its instructions store them.
#[derive(Debug)]
pub struct DialectArray {
    pub site: CallSite,
    pub ops: Arc<dyn DialectArrayOps>,
}
