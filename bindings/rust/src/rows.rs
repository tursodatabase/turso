use crate::{connection::ConnectionOperationGuard, Column, Error, Result, Statement, Value};
use std::fmt::Debug;
use std::task::Poll;
use turso_sdk_kit::rsapi::TursoStatusCode;

#[derive(PartialEq)]
enum Cursor {
    // The batch holds the connection for all of its statements.
    Batch,
    Bound,
    Reading,
    Done,
}

/// Results of a prepared statement query.
///
/// Dropping a partially read result closes its cursor even if the caller
/// keeps the prepared statement. If another operation is in progress, it
/// closes the cursor before releasing the connection. Closing a read that
/// started before `BEGIN` leaves the explicit transaction open.
///
/// Resetting or reusing the statement invalidates unfinished rows. A later
/// call to [`Rows::next`] on those rows returns [`Error::Misuse`].
pub struct Rows {
    inner: Statement,
    generation: u64,
    cursor: Cursor,
    // A cancelled next() can be resumed. Only this cursor can step the
    // suspended statement, until it returns a row or the cursor is dropped.
    operation: Option<ConnectionOperationGuard>,
}

impl Rows {
    pub(crate) fn new(
        inner: Statement,
        generation: u64,
        operation: Option<ConnectionOperationGuard>,
    ) -> Self {
        let cursor = if let Some(guard) = operation {
            guard.open_cursor();
            Cursor::Bound
        } else {
            Cursor::Batch
        };
        Self {
            inner,
            generation,
            cursor,
            operation: None,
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

    /// Fetch the next row of this result set.
    ///
    /// If this call is cancelled during I/O, resume it with `next()` or
    /// drop the rows to release the connection.
    pub async fn next(&mut self) -> Result<Option<Row>> {
        if self.operation.is_none() {
            match self.cursor {
                Cursor::Done => return Ok(None),
                Cursor::Batch => {}
                Cursor::Bound => {
                    // A transaction can drop between binding and the first
                    // step. Even a lazy COMMIT must run cleanup first.
                    self.operation = Some(self.inner.conn.start_statement().await?);
                    self.cursor = Cursor::Reading;
                }
                Cursor::Reading => {
                    // Let a write with RETURNING finish even when rollback
                    // is pending. Cleanup cannot run until the write ends.
                    self.operation = Some(self.inner.conn.reserve_statement()?);
                }
            }
        }
        let result = self.inner.next_row(self.generation).await;
        if !matches!(result, Ok(Some(_))) && self.cursor != Cursor::Batch {
            self.cursor = Cursor::Done;
            self.inner.conn.close_cursor(
                result
                    .is_err()
                    .then(|| (self.inner.state().clone(), self.generation)),
            );
        }
        self.operation = None;
        result
    }
}

impl Statement {
    pub(super) async fn next_row(&self, generation: u64) -> Result<Option<Row>> {
        std::future::poll_fn(|cx| {
            let mut state = self.state().lock().unwrap();
            if state.generation != generation {
                return Poll::Ready(Err(Error::Misuse("statement was reset".into())));
            }
            let stmt = &mut state.inner;
            match stmt.step(Some(cx.waker()))? {
                TursoStatusCode::Row => {
                    let columns = stmt.column_count();
                    let mut values = smallvec::SmallVec::with_capacity(columns);
                    for i in 0..columns {
                        values.push(stmt.row_value(i)?);
                    }
                    Poll::Ready(Ok(Some(Row { values })))
                }
                TursoStatusCode::Done => Poll::Ready(Ok(None)),
                TursoStatusCode::Io => self.conn.poll_statement_io(stmt, cx),
            }
        })
        .await
    }
}

impl Drop for Rows {
    fn drop(&mut self) {
        match self.cursor {
            Cursor::Bound => self.inner.conn.close_cursor(None),
            Cursor::Reading => self
                .inner
                .conn
                .close_cursor(Some((self.inner.state().clone(), self.generation))),
            Cursor::Batch | Cursor::Done => {}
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
