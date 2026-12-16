use std::sync::Arc;
use turso_core::{
    native_ext::{VirtualTable, VirtualTableCursor, VirtualTableModule},
    types::IOResultOr,
    Connection, IOResult, LimboError, Result, Value,
};
use turso_ext::{
    ConstraintInfo, ConstraintOp, ConstraintUsage, IndexInfo, OrderByInfo, ResultCode,
};

/// A function that returns rows, as a table function. The table has the
/// columns of the result, and then one hidden column for each argument.
#[derive(Debug, Clone, Copy)]
pub(crate) struct SetReturningFunction {
    /// The CREATE TABLE statement that names the function and its columns.
    pub(crate) schema: &'static str,
    pub(crate) result_columns: usize,
    pub(crate) arguments: usize,
    /// The rows of the result for the arguments.
    pub(crate) rows: fn(&[Value]) -> Result<Vec<Vec<Value>>>,
}

impl VirtualTableModule for SetReturningFunction {
    type Table = Self;

    fn schema(&self, _args: &[Value]) -> Result<String> {
        Ok(self.schema.into())
    }

    fn create(&self, _args: &[Value]) -> Result<Self> {
        Ok(*self)
    }

    fn innocuous(&self) -> bool {
        true
    }
}

impl VirtualTable for SetReturningFunction {
    type Cursor = SetReturningCursor;

    fn open(&self, _conn: Arc<Connection>) -> Result<Self::Cursor> {
        Ok(SetReturningCursor {
            function: *self,
            arguments: Vec::new(),
            rows: Vec::new(),
            position: 0,
        })
    }

    /// A filter makes its rows from its arguments.
    fn vopen_keeps_cursor(&self) -> bool {
        true
    }

    fn best_index(
        &self,
        constraints: &[ConstraintInfo],
        _order_by: &[OrderByInfo],
    ) -> Result<IndexInfo, ResultCode> {
        let argument_of = |constraint: &ConstraintInfo| {
            (constraint.usable && constraint.op == ConstraintOp::Eq)
                .then(|| (constraint.column_index as usize).checked_sub(self.result_columns))
                .flatten()
        };
        let has_each_argument = (0..self.arguments).all(|argument| {
            constraints
                .iter()
                .any(|constraint| argument_of(constraint) == Some(argument))
        });
        if !has_each_argument {
            return Err(ResultCode::ConstraintViolation);
        }
        Ok(IndexInfo {
            constraint_usages: constraints
                .iter()
                .map(|constraint| {
                    let argument = argument_of(constraint);
                    ConstraintUsage {
                        argv_index: argument.map(|argument| argument as u32 + 1),
                        omit: argument.is_some(),
                    }
                })
                .collect(),
            estimated_cost: 1.0,
            estimated_rows: 10,
            ..Default::default()
        })
    }
}

pub(crate) struct SetReturningCursor {
    function: SetReturningFunction,
    arguments: Vec<Value>,
    rows: Vec<Vec<Value>>,
    position: usize,
}

impl VirtualTableCursor for SetReturningCursor {
    fn next(&mut self) -> IOResultOr<bool> {
        self.position += 1;
        Ok(IOResult::Done(self.position < self.rows.len()))
    }

    fn rowid(&self) -> i64 {
        self.position as i64
    }

    fn column(&mut self, column: usize) -> IOResultOr<Value> {
        let value = match column.checked_sub(self.function.result_columns) {
            None => self.rows[self.position][column].clone(),
            Some(argument) => self.arguments[argument].clone(),
        };
        Ok(IOResult::Done(value))
    }

    fn filter(
        &mut self,
        args: &[Value],
        _idx_str: Option<&str>,
        _idx_num: i32,
    ) -> IOResultOr<bool> {
        if args.len() != self.function.arguments {
            return Err(LimboError::InvalidArgument(format!(
                "the function takes {} arguments",
                self.function.arguments
            ))
            .into());
        }
        self.arguments = args.to_vec();
        self.rows = (self.function.rows)(args)?;
        self.position = 0;
        Ok(IOResult::Done(!self.rows.is_empty()))
    }
}

/// `pg_partition_ancestors(regclass)`. tursopg has no partitioned tables, so
/// no relation has an ancestor.
pub(crate) const PG_PARTITION_ANCESTORS: SetReturningFunction = SetReturningFunction {
    schema: "CREATE TABLE pg_partition_ancestors (relid regclass, partitionid regclass HIDDEN)",
    result_columns: 1,
    arguments: 1,
    rows: |_| Ok(Vec::new()),
};
