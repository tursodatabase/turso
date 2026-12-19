use crate::{
    assert_send_sync, connection::ConnectionOperationGuard, Column, Error, Result, Statement, Value,
};
use std::fmt::Debug;
use std::future::Future;
use std::sync::atomic::Ordering;

/// Results of a prepared statement query.
pub struct Rows {
    inner: Statement,
    generation: u64,
    _operation_guard: Option<ConnectionOperationGuard>,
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

    /// Exclude time spent consuming rows from the query timeout.
    ///
    /// Call this before the first `next()`. Each fetch uses the time left
    /// from the same statement timeout. A wait for database I/O still counts.
    /// Calling it after execution started, or on result rows from an earlier
    /// execution of the statement, returns [`Error::Misuse`].
    pub fn pause_timeout_between_rows(&mut self) -> Result<()> {
        let mut stmt = self.inner.inner.lock().unwrap();
        if self.generation != self.inner.execution_generation.load(Ordering::SeqCst) {
            return Err(Error::Misuse(
                "rows belong to an earlier execution of the statement".to_string(),
            ));
        }
        stmt.pause_timeout_between_rows()?;
        Ok(())
    }

    /// Fetch the next row of this result set.
    pub async fn next(&mut self) -> Result<Option<Row>> {
        struct Next {
            columns: usize,
            generation: u64,
            stmt: Statement,
        }

        impl Future for Next {
            type Output = Result<Option<Row>>;

            fn poll(
                self: std::pin::Pin<&mut Self>,
                cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<Self::Output> {
                self.stmt.step_rows(self.columns, self.generation, cx)
            }
        }

        assert_send_sync!(Next);

        let next = Next {
            columns: self.inner.inner.lock().unwrap().column_count(),
            generation: self.generation,
            stmt: self.inner.clone(),
        };

        let result = next.await;
        if !matches!(result, Ok(Some(_))) {
            self._operation_guard.take();
        }
        result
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
