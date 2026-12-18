//! The code that a typed dialect gives the engine to run.
//!
//! The engine asks for the code of each function when it prepares a statement, and stores it
//! in the instruction that calls it. The engine does not look inside a value. It only knows
//! that NULL is [Value::Null] and that a boolean is the integer 0 or 1.

use std::cmp::Ordering;
use std::fmt::Debug;
use std::sync::Arc;

use crate::types::ValueRef;
use crate::vdbe::Register;
use crate::{ast, Connection, IOResult, Result, Value};

/// The fixed facts of one call. Built once, when the statement is prepared.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallSite {
    /// None for a node that names no function ([ScalarRequest::Node]).
    pub function: Option<ast::FunctionId>,
    pub arguments: Vec<ast::ValueType>,
    pub result: ast::ValueType,
    pub input_collation: ast::CollationId,
}

/// What a call can read besides its arguments.
pub struct CallContext<'a> {
    pub site: &'a CallSite,
    /// For session settings and the frontend's own state ([Connection::context]).
    pub connection: &'a Arc<Connection>,
    /// When the statement and its transaction started (PostgreSQL's
    /// `statement_timestamp()` and `now()`).
    pub times: super::StatementTimes,
}

/// The code of a function or a node that gives one value per call.
pub trait ScalarCode: Debug + Send + Sync {
    /// Runs the code on stored values and returns a stored value.
    /// Not called for a strict function when an argument is NULL.
    fn call(&self, context: &CallContext<'_>, args: &[Register]) -> Result<Value>;
}

/// The comparison function of a [super::KeyOrder], for sorts and index keys.
/// It gets no connection, because an index must have the same order on every connection.
pub trait ComparisonCode: Debug + Send + Sync {
    /// Orders two keys. Neither is NULL.
    fn compare(&self, site: &CallSite, lhs: ValueRef<'_>, rhs: ValueRef<'_>) -> Result<Ordering>;

    /// True when [Self::compare] never fails. An MVCC index needs this, because it compares
    /// keys through `Ord`. False is always safe: MVCC then refuses the key.
    fn total(&self, site: &CallSite) -> bool;
}

/// The code of an aggregate function.
/// The engine does the grouping, FILTER, DISTINCT and ORDER BY.
pub trait AggregateCode: Debug + Send + Sync {
    /// The state of a group with no rows yet.
    fn start(&self, context: &CallContext<'_>) -> Result<Box<dyn AggregateState>>;
}

/// What [super::DialectTyper::aggregate_code] is asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggregateRequest {
    Function(ast::FunctionId),
    /// Builds the array of `ARRAY(subquery)`. `column` is the subquery's column type.
    ArraySubLink {
        column: ast::ValueType,
    },
}

/// The state of one aggregate call for one group.
pub trait AggregateState: Debug + Send + Sync {
    /// Adds one row. Also called when an argument is NULL: the code decides what NULL does.
    fn step(&mut self, context: &CallContext<'_>, args: &[Register]) -> Result<()>;

    /// The aggregate's value for the group. Called once, after the last row.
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

/// The code of a function that a statement calls in FROM.
pub trait TableFunctionCode: Debug + Send + Sync {
    /// Returns the rows of one call. The engine reads only the rows that it needs.
    /// - `columns`: the type of each result column.
    /// - `definitions`: the column names of `AS t(a int, ..)`, when the call has that list.
    fn rows(
        &self,
        context: &CallContext<'_>,
        columns: &[ast::ValueType],
        definitions: Option<&[String]>,
        args: &[Value],
    ) -> Result<SetRows>;
}

/// Takes an array apart and builds one.
/// For [ast::Typed::ScalarArrayOp] and [ast::Typed::ArrayCoerce].
pub trait ArrayCode: Debug + Send + Sync {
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

/// What [super::DialectTyper::scalar_code] is asked for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScalarRequest {
    Function(ast::FunctionId),
    /// A typed node that names no function.
    Node(NodeCode),
}

/// A typed node that only the dialect can compute.
/// The engine runs this code also when an argument is NULL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NodeCode {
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
    /// [ast::Typed::Row]: builds a row from its fields.
    Row { ty: ast::TypeId },
    /// [ast::Typed::RowNullTest]: IS NULL or IS NOT NULL on a row.
    RowNullTest { is_null: bool },
    /// [ast::Typed::SqlValueFunction]. No arguments.
    SqlValue {
        function: ast::SqlValueFunction,
        ty: ast::DialectType,
    },
    /// Checks a LIMIT or OFFSET value. Returns a non-negative count, or NULL for no limit.
    RowCount { clause: &'static str },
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

/// One call of dialect code, as an instruction stores it.
#[derive(Debug)]
pub struct DialectCall {
    pub site: CallSite,
    pub code: Arc<dyn ScalarCode>,
    /// Skip the call and give NULL when an argument is NULL.
    pub(crate) strict: bool,
}

/// The order of keys that the engine cannot compare itself.
/// The engine places NULL keys, and the dialect's comparison code orders the rest.
#[derive(Debug)]
pub struct DialectOrdering {
    pub ty: ast::ValueType,
    pub(crate) order: super::KeyOrder,
    site: CallSite,
    code: Arc<dyn ComparisonCode>,
    /// The answer of [ComparisonCode::total].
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

    /// See [ComparisonCode::total].
    pub(crate) fn is_total(&self) -> bool {
        self.total
    }

    /// Orders two keys. NULL sorts first here, and the caller applies NULLS FIRST or LAST.
    pub(crate) fn compare(&self, lhs: ValueRef<'_>, rhs: ValueRef<'_>) -> Result<Ordering> {
        match (lhs, rhs) {
            (ValueRef::Null, ValueRef::Null) => Ok(Ordering::Equal),
            (ValueRef::Null, _) => Ok(Ordering::Less),
            (_, ValueRef::Null) => Ok(Ordering::Greater),
            _ => self.code.compare(&self.site, lhs, rhs),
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

/// One aggregate call of the dialect, as its instructions store it.
#[derive(Debug)]
pub struct DialectAggregate {
    pub site: CallSite,
    pub code: Arc<dyn AggregateCode>,
}

/// The state of one aggregate call for one group, as a register stores it.
#[derive(Debug)]
pub struct DialectAggregateState(pub(crate) Box<dyn AggregateState>);

impl PartialEq for DialectAggregateState {
    fn eq(&self, other: &Self) -> bool {
        std::ptr::eq(self.0.as_ref(), other.0.as_ref())
    }
}

/// The array code of one node, as its instructions store it.
#[derive(Debug)]
pub struct DialectArray {
    pub site: CallSite,
    pub code: Arc<dyn ArrayCode>,
}
