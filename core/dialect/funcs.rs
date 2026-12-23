//! The runtime side of a typed dialect: the functions that core calls to compute values.
//!
//! Core asks the dialect for these functions when it prepares a statement, and stores each one
//! in the instruction that calls it. Core never looks inside a value. It only assumes that NULL is
//! [Value::Null] and that a boolean is the integer 0 or 1.

use std::cmp::Ordering;
use std::fmt::Debug;
use std::ops::Range;
use std::sync::Arc;

use crate::types::{KeyInfo, ValueRef};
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

/// A window function that the dialect brings, such as PostgreSQL's `rank()`. Core collects and
/// sorts the rows. The dialect computes the value.
pub trait DialectWindowFunc: Debug + Send + Sync {
    fn rows_read(&self) -> WindowRowsRead;

    /// Makes an empty state. Core calls this once per partition.
    fn start(&self, context: &CallContext<'_>) -> Result<Box<dyn WindowState>>;
}

/// Which rows a window function looks at.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowRowsRead {
    /// The whole partition. `lag(x)` looks at the row before, and does not care about the frame.
    Partition {
        /// Is a bad frame offset an error, even though the function ignores the frame? In
        /// PostgreSQL, `ROWS -1 PRECEDING` is an error for `lag(x)` but fine for `rank()`. `ROWS
        /// 1/0 PRECEDING` is an error for both.
        needs_valid_frame_offsets: bool,
    },
    /// The rows in the frame, as for `first_value(x)`. The function does not know how many rows
    /// the partition has.
    Frame,
}

/// What a window function remembers between rows.
pub trait WindowState: Debug + Send + Sync {
    /// The value for the current row, or the argument that the function must see first. Core
    /// goes through the rows in ORDER BY order.
    ///
    /// After [WindowAnswer::NeedsArgument], core computes the argument and calls this again for
    /// the same row. So ask for all arguments before you change `self`.
    fn value(&mut self, context: &CallContext<'_>, rows: &WindowRows<'_>) -> Result<WindowAnswer>;
}

/// What a window function says when core asks for a value.
#[derive(Debug)]
pub enum WindowAnswer {
    Value(Value),
    /// The function cannot go on without this argument. Example: `lag(x)` asks for `x` of the row
    /// before. Core computes only the arguments that a function asks for, so
    /// `lag(1 / x)` does not fail for a row that nobody reads.
    NeedsArgument(WindowArgument),
}

/// One argument of one row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WindowArgument {
    /// Which argument, from 0.
    pub index: usize,
    /// Where the row is in its partition, from 0.
    pub row: i64,
}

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
    /// [ast::Typed::Row] and [ast::Typed::WholeRow]: builds a row from its fields.
    Row { ty: ast::TypeId },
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

/// One call of a dialect window function, such as `rank() OVER w`.
#[derive(Debug, Clone)]
pub struct DialectWindowCall {
    pub site: CallSite,
    pub func: Arc<dyn DialectWindowFunc>,
    /// How to compare the ORDER BY keys, to see which rows tie. Set only for AggStep.
    pub(crate) peer_keys: Vec<KeyInfo>,
}

/// What one window call remembers in a partition. Lives in the call's accumulator register. The
/// rows themselves are in the buffer table of the window.
///
/// FIXME(pg-window-spill): `peer_groups` has a number for each row and stays in memory. See
/// https://github.com/tursodatabase/turso/issues/14187
#[derive(Debug)]
pub struct DialectWindowState {
    state: Box<dyn WindowState>,
    /// One number per row. Rows that tie in ORDER BY have the same number. Empty for a function
    /// that does not care about ties.
    peer_groups: Vec<i64>,
    /// The ORDER BY values of the last row, to see if the next row ties with it.
    last_keys: Vec<Value>,
    /// The argument that the function waits for.
    wanted: Option<WindowArgument>,
    /// The arguments that the function asked for, for the current row.
    arguments: Vec<(WindowArgument, Value)>,
}

impl DialectWindowState {
    pub(crate) fn start(func: &dyn DialectWindowFunc, context: &CallContext<'_>) -> Result<Self> {
        Ok(Self {
            state: func.start(context)?,
            peer_groups: Vec::new(),
            last_keys: Vec::new(),
            wanted: None,
            arguments: Vec::new(),
        })
    }

    /// Adds one row. `keys` has its ORDER BY values.
    pub(crate) fn add_row(&mut self, keys: &[Register], peer_keys: &[KeyInfo]) -> Result<()> {
        let keys = keys.iter().map(Register::get_value);
        let group = match self.peer_groups.last() {
            None => 0,
            Some(last) => {
                let order = crate::types::compare_immutable(
                    self.last_keys.iter(),
                    keys.clone(),
                    peer_keys,
                )?;
                last + i64::from(order != Ordering::Equal)
            }
        };
        self.peer_groups.push(group);
        self.last_keys.clear();
        self.last_keys.extend(keys.cloned());
        Ok(())
    }

    /// Asks the function for the value of the row at `position`. `frame` is None for a function
    /// that ignores its frame. `argument` has the argument that the last answer asked for.
    pub(crate) fn next_answer(
        &mut self,
        context: &CallContext<'_>,
        position: i64,
        frame: Option<WindowFrame>,
        argument: &Register,
    ) -> Result<WindowAnswer> {
        if let Some(wanted) = self.wanted.take() {
            self.arguments.push((wanted, argument.get_value().clone()));
        }
        let rows = match &frame {
            Some(frame) => frame.rows.clone(),
            None => 0..self.peer_groups.len() as i64,
        };
        let answer = self.state.value(
            context,
            &WindowRows {
                peer_groups: &self.peer_groups,
                arguments: &self.arguments,
                position,
                frame,
            },
        )?;
        match &answer {
            WindowAnswer::Value(_) => self.arguments.clear(),
            WindowAnswer::NeedsArgument(wanted) => {
                assert!(
                    wanted.index < context.site.arguments.len(),
                    "a window function asks only for the arguments of its call"
                );
                assert!(
                    wanted.row == position || rows.contains(&wanted.row),
                    "a window function asks only for the current row and rows that it can see"
                );
                assert!(
                    self.arguments.iter().all(|(known, _)| known != wanted),
                    "a window function asks for an argument once per row"
                );
                self.wanted = Some(*wanted);
            }
        }
        Ok(answer)
    }
}

impl PartialEq for DialectWindowState {
    fn eq(&self, other: &Self) -> bool {
        std::ptr::eq(self, other)
    }
}

/// The frame of the current row: `rows` without the rows that EXCLUDE drops.
#[derive(Debug, Clone)]
pub(crate) struct WindowFrame {
    pub(crate) rows: Range<i64>,
    pub(crate) exclude: ast::FrameExclude,
}

/// What a window function can see: a partition in ORDER BY order, and where the current row and
/// its frame are. PostgreSQL calls this the WindowObject.
#[derive(Debug)]
pub struct WindowRows<'a> {
    peer_groups: &'a [i64],
    arguments: &'a [(WindowArgument, Value)],
    position: i64,
    frame: Option<WindowFrame>,
}

impl WindowRows<'_> {
    /// Where the current row is in the partition, from 0.
    pub fn current_position(&self) -> i64 {
        self.position
    }

    /// How many rows the partition has. Panics for a function that reads its frame, because core
    /// can ask it for a value before it has seen all rows.
    pub fn row_count(&self) -> i64 {
        assert!(self.frame.is_none(), "the window function reads its frame");
        self.peer_groups.len() as i64
    }

    /// Do these two rows tie in ORDER BY? With no ORDER BY, all rows tie. Panics for a function
    /// that reads its frame.
    pub fn rows_are_peers(&self, first: i64, second: i64) -> bool {
        assert!(self.frame.is_none(), "the window function reads its frame");
        self.peer_groups[first as usize] == self.peer_groups[second as usize]
    }

    /// The position of frame row `n`, from 0. None when the frame has no such row. Panics for a
    /// function that ignores its frame.
    pub fn frame_row(&self, n: i64) -> Option<i64> {
        nth_row(self.frame_parts().into_iter(), n, |part, n| part.start + n)
    }

    /// Like [Self::frame_row], but counts back from the last row of the frame.
    pub fn frame_row_from_end(&self, n: i64) -> Option<i64> {
        nth_row(self.frame_parts().into_iter().rev(), n, |part, n| {
            part.end - 1 - n
        })
    }

    /// An argument that the function asked for. None when core has not computed it yet. Then
    /// return [WindowAnswer::NeedsArgument].
    pub fn argument(&self, wanted: WindowArgument) -> Option<&Value> {
        self.arguments
            .iter()
            .find(|(known, _)| *known == wanted)
            .map(|(_, value)| value)
    }

    /// The rows of the frame in order. EXCLUDE makes a hole, and EXCLUDE TIES keeps the current
    /// row in the middle of the hole, so there are at most three parts. A part can be empty.
    fn frame_parts(&self) -> [Range<i64>; 3] {
        let WindowFrame { rows, exclude } = self
            .frame
            .as_ref()
            .expect("the window function ignores its frame");
        let current = self.position..self.position + 1;
        let (hole, kept) = match exclude {
            ast::FrameExclude::NoOthers => (rows.end..rows.end, 0..0),
            ast::FrameExclude::CurrentRow => (current, 0..0),
            ast::FrameExclude::Group => (self.current_peers(), 0..0),
            ast::FrameExclude::Ties => (self.current_peers(), current),
        };
        [
            rows.start..rows.end.min(hole.start),
            rows.start.max(kept.start)..rows.end.min(kept.end),
            rows.start.max(hole.end)..rows.end,
        ]
    }

    /// The rows that tie with the current row, and the current row itself. Later rows can miss
    /// here. That is fine, because then the frame does not have them either.
    fn current_peers(&self) -> Range<i64> {
        let group = self.peer_groups[self.position as usize];
        let start = self.peer_groups.partition_point(|other| *other < group);
        let end = self.peer_groups.partition_point(|other| *other <= group);
        start as i64..end as i64
    }
}

/// Finds row `n` of `parts`, as if they were one list. `row_of_part` finds it in one part.
fn nth_row(
    parts: impl Iterator<Item = Range<i64>>,
    mut n: i64,
    row_of_part: impl Fn(&Range<i64>, i64) -> i64,
) -> Option<i64> {
    if n < 0 {
        return None;
    }
    for part in parts {
        let len = (part.end - part.start).max(0);
        if n < len {
            return Some(row_of_part(&part, n));
        }
        n -= len;
    }
    None
}

/// The array operations of one node, as its instructions store them.
#[derive(Debug)]
pub struct DialectArray {
    pub site: CallSite,
    pub ops: Arc<dyn DialectArrayOps>,
}
