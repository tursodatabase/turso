use crate::{connection::ConnectionOperationGuard, Column, Error, Result, Statement, Step, Value};
use std::fmt::Debug;

/// Results of a prepared statement query.
pub struct Rows {
    inner: Statement,
    generation: u64,
    _operation_guard: Option<ConnectionOperationGuard>,
    exhausted: bool,
    last_insert_rowid: Option<i64>,
}

impl Rows {
    pub(crate) fn new(
        inner: Statement,
        generation: u64,
        operation_guard: Option<ConnectionOperationGuard>,
    ) -> Self {
        Self {
            inner,
            generation,
            _operation_guard: operation_guard,
            exhausted: false,
            last_insert_rowid: None,
        }
    }

    /// Returns the number of columns in the result set.
    pub fn column_count(&self) -> usize {
        self.inner.column_count()
    }

    /// Returns the name of the column at the given index.
    pub fn column_name(&self, idx: usize) -> Result<String> {
        self.inner.column_name(idx)
    }

    /// Returns the names of all columns in the result set.
    pub fn column_names(&self) -> Vec<String> {
        self.inner.column_names()
    }

    /// Returns the index of the column with the given name.
    pub fn column_index(&self, name: &str) -> Result<usize> {
        self.inner.column_index(name)
    }

    /// Returns columns of the result set.
    pub fn columns(&self) -> Vec<Column> {
        self.inner.columns()
    }

    /// Return the last row ID inserted by this statement after it completes.
    ///
    /// The statement completes only when [`Rows::next`] returns `Ok(None)`.
    /// Until then this returns `None`; it also returns `None` if the statement
    /// fails or did not insert a row.
    pub fn last_insert_rowid(&self) -> Option<i64> {
        self.last_insert_rowid
    }

    /// Fetch the next row of this result set.
    ///
    /// Resetting or reusing the statement invalidates unfinished rows.
    /// The next fetch on those rows returns [`Error::Misuse`].
    pub async fn next(&mut self) -> Result<Option<Row>> {
        if self.exhausted {
            return Ok(None);
        }
        let columns = self.inner.column_count();
        let next = std::future::poll_fn(|cx| self.inner.step(self.generation, columns, cx));
        match next.await {
            Ok(Step::Row(row)) => Ok(Some(row)),
            Ok(Step::Done(last_insert_rowid)) => {
                self.last_insert_rowid = last_insert_rowid;
                self.exhausted = true;
                self._operation_guard.take();
                Ok(None)
            }
            Err(error) => {
                self.exhausted = !matches!(&error, Error::Busy(_));
                self._operation_guard.take();
                Err(error)
            }
        }
    }
}

/// The number of values that a [Row] keeps inline. A row with more columns
/// keeps its values in a heap allocation.
const ROW_INLINE_VALUES: usize = 4;

/// Query result row.
#[derive(Debug, PartialEq)]
pub struct Row {
    /// Most rows have few columns, so a row keeps up to [ROW_INLINE_VALUES]
    /// values inline and needs no allocation for them.
    pub(crate) values: smallvec::SmallVec<[turso_sdk_kit::rsapi::Value; ROW_INLINE_VALUES]>,
}

impl Row {
    pub fn get_value(&self, idx: usize) -> Result<Value> {
        let val = self.values.get(idx).ok_or_else(|| {
            Error::Misuse(format!(
                "column index {idx} out of bounds (row has {} columns)",
                self.values.len()
            ))
        })?;
        match val {
            turso_sdk_kit::rsapi::Value::Numeric(turso_sdk_kit::rsapi::Numeric::Integer(i)) => {
                Ok(Value::Integer(*i))
            }
            turso_sdk_kit::rsapi::Value::Numeric(turso_sdk_kit::rsapi::Numeric::Float(f)) => {
                Ok(Value::Real(f64::from(*f)))
            }
            turso_sdk_kit::rsapi::Value::Null => Ok(Value::Null),
            turso_sdk_kit::rsapi::Value::Text(text) => {
                Ok(Value::Text(text.value.clone().into_owned()))
            }
            turso_sdk_kit::rsapi::Value::Blob(items) => Ok(Value::Blob(items.to_vec())),
        }
    }

    pub fn get<T>(&self, idx: usize) -> Result<T>
    where
        T: turso_sdk_kit::rsapi::FromValue,
    {
        let val = self.values.get(idx).ok_or_else(|| {
            Error::Misuse(format!(
                "column index {idx} out of bounds (row has {} columns)",
                self.values.len()
            ))
        })?;
        T::from_sql(val.clone()).map_err(|err| Error::ConversionFailure(err.to_string()))
    }

    pub fn column_count(&self) -> usize {
        self.values.len()
    }
}
