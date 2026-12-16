use crate::assert_send_sync;
use crate::batch::{BatchResult, BatchStatement, IntoBatchStatement};
use crate::transaction::DropBehavior;
use crate::transaction::TransactionBehavior;
use crate::Error;
use crate::IntoParams;
use crate::Row;
use crate::Rows;
use crate::Statement;
use std::collections::VecDeque;
use std::fmt::Debug;
use std::sync::Arc;
use std::sync::Mutex;
use std::task::{Context, Poll, Waker};
use turso_sdk_kit::rsapi::{TursoConnection, TursoStatement, TursoStatusCode};
pub type Result<T> = std::result::Result<T, Error>;

/// Each call that drives the engine owns the connection until it returns a
/// row or finishes. Only a batch also needs all cursors to be closed.
#[derive(Clone, Copy, PartialEq)]
enum Operation {
    Statement,
    Batch,
    EndTransaction(u64),
}

pub(crate) struct ConnectionOperationGuard {
    session: Arc<Session>,
}

struct Session {
    inner: Arc<TursoConnection>,
    extra_io: Option<Arc<dyn Fn(Waker) -> Result<()> + Send + Sync>>,
    state: Mutex<ConnectionState>,
}

#[derive(Default)]
struct ConnectionState {
    running: Option<u64>,
    cursors: usize,
    // Both resetting a cursor and dropping the last statement can enter
    // the SDK. Finish them before releasing the current operation.
    deferred: VecDeque<Cleanup>,
    /// The action to apply for a dropped `Transaction`, with the generation of
    /// the transaction that is open when the handle drops.
    pending: Option<(u64, DropBehavior)>,
    next_handle: u64,
    transaction: Option<ActiveTransaction>,
}

enum Cleanup {
    Reset(Arc<Mutex<crate::StatementState>>, u64),
    Drop(Box<TursoStatement>),
}

struct ActiveTransaction {
    handle: u64,
    // The Rust object keeps its original ID even if SQL on the same handle
    // ends the transaction and starts another one.
    id: u64,
    generation: u64,
}

/// A database connection.
///
/// Clones share a database session. Use [`crate::Database::connect`] for each
/// independent task. While one call waits for I/O, another call on the same
/// connection returns [`Error::Misuse`]. A cursor between rows lets another
/// statement run. A batch requires all cursors to finish or close.
///
/// Clones share transactions. A statement on a clone between calls joins
/// the open transaction. If a clone ends it and starts another one, the
/// original [`Transaction`](crate::transaction::Transaction) cannot finish
/// the new transaction.
pub struct Connection {
    handle: u64,
    session: Arc<Session>,
    pub(crate) transaction_behavior: TransactionBehavior,
}

assert_send_sync!(Connection);

impl Clone for Connection {
    fn clone(&self) -> Self {
        let mut state = self.session.state.lock().unwrap();
        state.next_handle += 1;
        Self {
            handle: state.next_handle,
            ..self.for_statement()
        }
    }
}

impl Connection {
    // A statement acts on behalf of the handle that prepared it.
    pub(crate) fn for_statement(&self) -> Self {
        Self {
            handle: self.handle,
            transaction_behavior: self.transaction_behavior,
            session: self.session.clone(),
        }
    }

    pub(crate) fn create(
        conn: Arc<TursoConnection>,
        extra_io: Option<Arc<dyn Fn(Waker) -> Result<()> + Send + Sync>>,
    ) -> Self {
        Self {
            handle: 0,
            transaction_behavior: TransactionBehavior::Deferred,
            session: Arc::new(Session {
                inner: conn,
                state: Mutex::new(ConnectionState::default()),
                extra_io,
            }),
        }
    }

    pub(crate) async fn start_statement(&self) -> Result<ConnectionOperationGuard> {
        self.begin_operation(Operation::Statement).await
    }

    async fn begin_operation(&self, operation: Operation) -> Result<ConnectionOperationGuard> {
        let guard = self.reserve(operation)?;
        self.finish_dropped_transaction().await?;
        Ok(guard)
    }

    pub(crate) fn reserve_statement(&self) -> Result<ConnectionOperationGuard> {
        self.reserve(Operation::Statement)
    }

    fn reserve(&self, operation: Operation) -> Result<ConnectionOperationGuard> {
        let mut state = self.session.state.lock().unwrap();
        if let Operation::EndTransaction(id) = operation {
            if state.transaction.as_ref().map(|tx| tx.id) != Some(id) {
                return Err(Error::Misuse("transaction is no longer active".into()));
            }
        }
        if state.running.is_some() || (operation == Operation::Batch && state.cursors != 0) {
            return Err(Error::Misuse(
                "connection is busy with another operation".to_string(),
            ));
        }
        state.running = Some(self.handle);
        Ok(ConnectionOperationGuard {
            session: self.session.clone(),
        })
    }

    pub(crate) fn close_cursor(&self, reset: Option<(Arc<Mutex<crate::StatementState>>, u64)>) {
        let mut state = self.session.state.lock().unwrap();
        state.cursors -= 1;
        if let Some((stmt, generation)) = reset {
            self.schedule_cleanup(state, Cleanup::Reset(stmt, generation));
        }
    }

    pub(crate) fn close_statement(&self, stmt: Box<TursoStatement>) {
        let state = self.session.state.lock().unwrap();
        self.schedule_cleanup(state, Cleanup::Drop(stmt));
    }

    fn schedule_cleanup(
        &self,
        mut state: std::sync::MutexGuard<'_, ConnectionState>,
        cleanup: Cleanup,
    ) {
        if state.running.is_some() {
            state.deferred.push_back(cleanup);
            return;
        }
        state.running = Some(self.handle);
        drop(state);
        let _operation = ConnectionOperationGuard {
            session: self.session.clone(),
        };
        cleanup.run();
    }

    pub(crate) async fn begin_transaction(&self, behavior: TransactionBehavior) -> Result<u64> {
        let _operation = self.start_statement().await?;
        // A previous handle can drop during BEGIN on the same connection
        // through unchecked_transaction(). Retire it before the engine can
        // turn off autocommit for the new transaction.
        if self.session.inner.get_auto_commit() {
            self.session.state.lock().unwrap().transaction = None;
        }
        self.step_transaction_control(behavior.begin_sql()).await?;
        let id = self.session.inner.explicit_transaction_generation();
        self.session.state.lock().unwrap().transaction = Some(ActiveTransaction {
            handle: self.handle,
            id,
            generation: id,
        });
        Ok(id)
    }

    pub(crate) async fn end_transaction(&self, id: u64, sql: &str) -> Result<()> {
        // A stale handle must not even trigger cleanup of its replacement.
        let _operation = self.reserve(Operation::EndTransaction(id))?;
        self.step_transaction_control(sql).await?;
        self.session.state.lock().unwrap().transaction = None;
        Ok(())
    }

    pub(crate) fn defer_transaction(&self, id: u64, behavior: DropBehavior) {
        let mut state = self.session.state.lock().unwrap();
        let conn = &self.session.inner;
        // Drop can race with a clone's statement while it waits for I/O.
        state.observe_transaction(conn);
        let Some(tx) = state.transaction.take_if(|tx| tx.id == id) else {
            return;
        };
        // The engine can roll back on its own, e.g. INSERT OR ROLLBACK.
        if !conn.get_auto_commit() && behavior != DropBehavior::Ignore {
            state.pending = Some((tx.generation, behavior));
        }
    }

    async fn step_transaction_control(&self, sql: &str) -> Result<()> {
        let mut stmt = self.session.inner.prepare_single(sql)?;
        std::future::poll_fn(|cx| self.poll_execute(&mut stmt, cx)).await?;
        Ok(())
    }

    pub(crate) fn poll_execute(
        &self,
        stmt: &mut TursoStatement,
        cx: &mut Context<'_>,
    ) -> Poll<Result<u64>> {
        let result = stmt.execute(Some(cx.waker()))?;
        match result.status {
            TursoStatusCode::Io => self.poll_statement_io(stmt, cx),
            TursoStatusCode::Done => Poll::Ready(Ok(result.rows_changed)),
            TursoStatusCode::Row => unreachable!("execute consumes all rows"),
        }
    }

    pub(crate) fn poll_statement_io<T>(
        &self,
        stmt: &TursoStatement,
        cx: &mut Context<'_>,
    ) -> Poll<Result<T>> {
        stmt.run_io()?;
        if let Some(extra_io) = &self.session.extra_io {
            extra_io(cx.waker().clone())?;
        }
        Poll::Pending
    }

    /// Query the database with SQL.
    pub async fn query(&self, sql: impl AsRef<str>, params: impl IntoParams) -> Result<Rows> {
        let operation = self.start_statement().await?;
        let mut stmt = self.prepare_inner(sql)?;
        stmt.query_with_operation_guard(params, Some(operation))
    }

    /// Execute SQL statement on the database.
    pub async fn execute(&self, sql: impl AsRef<str>, params: impl IntoParams) -> Result<u64> {
        let _operation = self.start_statement().await?;
        let mut stmt = self.prepare_inner(sql)?;
        let result = stmt.execute_without_operation_guard(params).await;
        stmt.drop_in_operation();
        result
    }

    /// Execute a batch of SQL statements on the database.
    pub async fn execute_batch(&self, sql: impl AsRef<str>) -> Result<()> {
        let _operation = self.begin_operation(Operation::Batch).await?;
        self.prepare_execute_batch(sql).await?;
        Ok(())
    }

    /// Execute multiple parameterized statements as a batch.
    ///
    /// The statements execute in order. Execution stops at the first
    /// statement that fails: the remaining statements are skipped and the
    /// returned [`Error::BatchStatementFailed`]
    /// carries the zero-based index of the failing statement together with
    /// the underlying error.
    ///
    /// The batch is not transactional: each statement commits as it
    /// executes, so statements that ran before a failure stay committed.
    /// For all-or-nothing execution use
    /// [`transactional_batch`](Connection::transactional_batch). If a
    /// transaction is open on this connection — including when calling
    /// through a [`Transaction`](crate::transaction::Transaction) — the
    /// statements join it instead of committing individually.
    ///
    /// Accepts plain SQL strings, `(sql, params)` pairs, and
    /// [`crate::BatchStatement`]s (see [`IntoBatchStatement`]). Returns one
    /// [`BatchResult`] per statement, in order.
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// # async fn run(conn: turso::Connection) -> turso::Result<()> {
    /// // Statements whose parameters have the same type can be passed
    /// // as (sql, params) pairs.
    /// conn.batch([
    ///     ("INSERT INTO users (name) VALUES (?1)", ("Alice",)),
    ///     ("INSERT INTO users (name) VALUES (?1)", ("Bob",)),
    /// ])
    /// .await?;
    ///
    /// // Batches mixing parameter shapes use `BatchStatement`.
    /// use turso::BatchStatement;
    /// let results = conn
    ///     .batch(vec![
    ///         BatchStatement::new("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)", ())?,
    ///         BatchStatement::new("INSERT INTO t (v) VALUES (?1)", ("x",))?,
    ///     ])
    ///     .await?;
    /// assert_eq!(results[1].rows_affected(), 1);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn batch<I>(&self, stmts: I) -> Result<Vec<BatchResult>>
    where
        I: IntoIterator,
        I::Item: IntoBatchStatement,
    {
        self.run_batch(stmts, None).await
    }

    /// Execute multiple parameterized statements atomically.
    ///
    /// Like [`batch`](Connection::batch), but the statements are wrapped in
    /// `BEGIN <behavior>` / `COMMIT`, with a `ROLLBACK` on failure: either
    /// every statement commits or none does. On failure the returned
    /// [`Error::BatchStatementFailed`]
    /// carries the zero-based index of the failing statement.
    ///
    /// This method owns the surrounding transaction, so the statements must
    /// not contain their own transaction-control SQL (`BEGIN`, `COMMIT`,
    /// `END`, `ROLLBACK`, `SAVEPOINT`, `RELEASE`); a user-supplied `COMMIT` would
    /// close the wrapper transaction mid-batch and leave earlier statements
    /// committed, defeating the all-or-nothing contract. If a transaction
    /// is already open on this connection, the wrapping is skipped and the
    /// statements join it, exactly as with [`batch`](Connection::batch).
    pub async fn transactional_batch<I>(
        &self,
        stmts: I,
        behavior: TransactionBehavior,
    ) -> Result<Vec<BatchResult>>
    where
        I: IntoIterator,
        I::Item: IntoBatchStatement,
    {
        self.run_batch(stmts, Some(behavior)).await
    }

    async fn run_batch<I>(
        &self,
        stmts: I,
        wrap: Option<TransactionBehavior>,
    ) -> Result<Vec<BatchResult>>
    where
        I: IntoIterator,
        I::Item: IntoBatchStatement,
    {
        let stmts = stmts
            .into_iter()
            .enumerate()
            .map(|(index, stmt)| {
                stmt.into_batch_statement()
                    .map_err(|error| Error::BatchStatementFailed {
                        index,
                        error: Box::new(error),
                        results: Vec::new(),
                    })
            })
            .collect::<Result<Vec<_>>>()?;
        if stmts.is_empty() {
            return Ok(Vec::new());
        }
        for (index, stmt) in stmts.iter().enumerate() {
            stmt.validate_params()
                .map_err(|error| Error::BatchStatementFailed {
                    index,
                    error: Box::new(error),
                    results: Vec::new(),
                })?;
        }
        let _operation = self.begin_operation(Operation::Batch).await?;
        // With a transaction already open on the connection, another BEGIN
        // would fail; the statements join the open transaction instead
        // (matching the serverless driver).
        let wrap = if self.is_autocommit()? { wrap } else { None };
        if wrap.is_some() {
            if let Some((index, _)) = stmts
                .iter()
                .enumerate()
                .find(|(_, stmt)| stmt.controls_transaction())
            {
                return Err(Error::BatchStatementFailed {
                    index,
                    error: Box::new(Error::Misuse(
                        "transactional batch statements must not control transactions".to_string(),
                    )),
                    results: Vec::new(),
                });
            }
        }
        if let Some(behavior) = wrap {
            self.step_transaction_control(behavior.begin_sql()).await?;
        }
        let statement_count = stmts.len();
        let mut results = Vec::with_capacity(statement_count);
        for (index, stmt) in stmts.into_iter().enumerate() {
            match self.execute_batch_statement(stmt).await {
                Ok(result) => results.push(result),
                Err(error) => {
                    // One entry per statement: the completed statements'
                    // results, None for the failing and skipped ones.
                    let mut partial: Vec<Option<BatchResult>> =
                        results.into_iter().map(Some).collect();
                    partial.resize_with(statement_count, || None);
                    let error = Error::BatchStatementFailed {
                        index,
                        error: Box::new(error),
                        results: partial,
                    };
                    return if wrap.is_some() {
                        self.rollback_batch(error).await
                    } else {
                        Err(error)
                    };
                }
            }
        }
        if wrap.is_some() {
            if let Err(error) = self.step_transaction_control("COMMIT").await {
                return self.rollback_batch(error).await;
            }
        }
        Ok(results)
    }

    /// Execute one statement of a batch, buffering its rows.
    async fn execute_batch_statement(&self, stmt: BatchStatement) -> Result<BatchResult> {
        let rowid_before = self.last_insert_rowid();
        let mut prepared = self.prepare_inner(&stmt.sql)?;
        let mut rows = prepared.query_without_operation_guard(stmt.params)?;
        let columns = rows.columns();
        let mut buffered = Vec::new();
        while let Some(row) = rows.next().await? {
            buffered.push(row);
        }
        let rowid_after = self.last_insert_rowid();
        // The engine tracks the inserted rowid per connection, not per
        // statement; a change across this statement means it inserted.
        let last_insert_rowid = (rowid_after != rowid_before).then_some(rowid_after);
        // n_change reports the connection's last change count, which a
        // row-returning statement does not update; report 0 for those
        // rather than the previous statement's count, matching the server.
        let rows_affected = if columns.is_empty() {
            prepared.n_change()
        } else {
            0
        };
        drop(rows);
        prepared.drop_in_operation();
        Ok(BatchResult::new(
            columns,
            buffered,
            rows_affected,
            last_insert_rowid,
        ))
    }

    /// Prepare a SQL statement for later execution.
    pub async fn prepare(&self, sql: impl AsRef<str>) -> Result<Statement> {
        let _operation = self.reserve_statement()?;
        self.prepare_inner(sql)
    }

    fn prepare_inner(&self, sql: impl AsRef<str>) -> Result<Statement> {
        let stmt = self.session.inner.prepare_single(sql)?;
        Ok(Statement::new(self, stmt))
    }

    /// Prepare a SQL statement for later execution, caching it in the connection.
    pub async fn prepare_cached(&self, sql: impl AsRef<str>) -> Result<Statement> {
        let _operation = self.reserve_statement()?;
        let stmt = self.session.inner.prepare_cached(sql)?;
        Ok(Statement::new(self, stmt))
    }

    async fn prepare_execute_batch(&self, sql: impl AsRef<str>) -> Result<()> {
        let conn = &self.session.inner;
        let mut sql = sql.as_ref();
        while let Some((stmt, offset)) = conn.prepare_first(sql)? {
            let mut stmt = Statement::new(self, stmt);
            let _ = stmt.execute_without_operation_guard(()).await?;
            stmt.drop_in_operation();
            sql = &sql[offset..];
        }
        Ok(())
    }

    async fn rollback_batch<T>(&self, error: Error) -> Result<T> {
        match self.step_transaction_control("ROLLBACK").await {
            Ok(_) => Err(error),
            Err(rollback_error) => Err(Error::BatchRollbackFailed {
                error: Box::new(error),
                rollback_error: Box::new(rollback_error),
            }),
        }
    }

    async fn finish_dropped_transaction(&self) -> Result<()> {
        let Some((generation, mut behavior)) = self.session.state.lock().unwrap().pending else {
            return Ok(());
        };
        let conn = &self.session.inner;
        // A cancelled commit can leave autocommit on before the result is
        // known. Report the uncertainty once, before running any more SQL.
        if conn.get_auto_commit() {
            self.session.state.lock().unwrap().pending = None;
            if behavior == DropBehavior::Commit {
                return Err(Error::Error(
                    "the dropped transaction's commit was interrupted; check whether it was committed"
                        .to_string(),
                ));
            }
            return Ok(());
        }
        let mut commit_error = None;
        while !conn.get_auto_commit() && conn.explicit_transaction_generation() == generation {
            let sql = match behavior {
                DropBehavior::Rollback => "ROLLBACK",
                DropBehavior::Commit => "COMMIT",
                DropBehavior::Ignore => {
                    unreachable!("ignore does not schedule transaction cleanup")
                }
                DropBehavior::Panic => panic!("Transaction dropped unexpectedly."),
            };
            match self.step_transaction_control(sql).await {
                Ok(_) => break,
                Err(error @ (Error::Constraint(_) | Error::BusySnapshot(_)))
                    if behavior == DropBehavior::Commit =>
                {
                    // This transaction cannot commit. Record the rollback before
                    // polling it so another call can finish it after cancellation.
                    let mut current = self.session.state.lock().unwrap();
                    if current.pending != Some((generation, behavior)) {
                        return Err(error);
                    }
                    behavior = DropBehavior::Rollback;
                    current.pending = Some((generation, behavior));
                    commit_error = Some(error);
                }
                Err(error) => {
                    // The engine ended the transaction, so the stored action
                    // cannot run. Report the error once instead of on every
                    // later call.
                    if conn.get_auto_commit() {
                        let mut current = self.session.state.lock().unwrap();
                        if current.pending == Some((generation, behavior)) {
                            current.pending = None;
                        }
                    }
                    return Err(commit_error.unwrap_or(error));
                }
            }
        }
        let mut current = self.session.state.lock().unwrap();
        if current.pending == Some((generation, behavior)) {
            current.pending = None;
        }
        commit_error.map_or(Ok(()), Err)
    }

    /// Query a pragma.
    pub async fn pragma_query<F>(&self, pragma_name: &str, mut f: F) -> Result<()>
    where
        F: FnMut(&Row) -> std::result::Result<(), turso_sdk_kit::rsapi::TursoError>,
    {
        let sql = format!("PRAGMA {pragma_name}");
        let mut stmt = self.prepare(&sql).await?;
        let mut rows = stmt.query(()).await?;
        while let Some(row) = rows.next().await? {
            f(&row)?;
        }
        Ok(())
    }

    /// Set a pragma value.
    pub async fn pragma_update<V: std::fmt::Display>(
        &self,
        pragma_name: &str,
        pragma_value: V,
    ) -> Result<Vec<Row>> {
        let sql = format!("PRAGMA {pragma_name} = {pragma_value}");
        let mut stmt = self.prepare(&sql).await?;
        let mut rows = stmt.query(()).await?;
        let mut collected = Vec::new();
        while let Some(row) = rows.next().await? {
            collected.push(row);
        }
        Ok(collected)
    }

    /// Returns the rowid of the last row inserted.
    pub fn last_insert_rowid(&self) -> i64 {
        let conn = &self.session.inner;
        conn.last_insert_rowid()
    }

    /// Flush dirty pages to disk.
    /// This will write the dirty pages to the WAL.
    pub fn cacheflush(&self) -> Result<()> {
        let _operation = self.reserve_statement()?;
        let conn = &self.session.inner;
        conn.cacheflush()?;
        Ok(())
    }

    /// For each column of materialized view `view_name`, the collation under
    /// which the view chose the value it shows among several values that
    /// compare equal, or `None` when the value is exact. For test oracles that
    /// compare a view with a fresh run of its definition.
    #[cfg(feature = "test_helper")]
    pub fn materialized_view_chosen_value_collations(
        &self,
        view_name: &str,
    ) -> Result<Vec<Option<String>>> {
        let conn = &self.session.inner;
        Ok(conn.materialized_view_chosen_value_collations(view_name)?)
    }

    pub fn is_autocommit(&self) -> Result<bool> {
        let conn = &self.session.inner;
        Ok(conn.get_auto_commit())
    }

    /// Sets maximum total accumuated timeout. If the duration is None or Zero, we unset the busy handler for this Connection
    ///
    /// This api defers slighty from: <https://www.sqlite.org/c3ref/busy_timeout.html>
    ///
    /// Instead of sleeping for linear amount of time specified by the user,
    /// we will sleep in phases, until the the total amount of time is reached.
    /// This means we first sleep of 1ms, then if we still return busy, we sleep for 2 ms, and repeat until a maximum of 100 ms per phase.
    ///
    /// Example:
    /// 1. Set duration to 5ms
    /// 2. Step through query -> returns Busy -> sleep/yield for 1 ms
    /// 3. Step through query -> returns Busy -> sleep/yield for 2 ms
    /// 4. Step through query -> returns Busy -> sleep/yield for 2 ms (totaling 5 ms of sleep)
    /// 5. Step through query -> returns Busy -> return Busy to user
    pub fn busy_timeout(&self, duration: std::time::Duration) -> Result<()> {
        let conn = &self.session.inner;
        conn.set_busy_timeout(duration);
        Ok(())
    }

    /// Sets a wall-clock limit for each statement run on this connection.
    ///
    /// The VM checks the deadline before every instruction, so a statement that
    /// runs past it fails with [`Error::Interrupt`] even when it never yields
    /// (for example a long aggregate over an in-memory or cached table).
    /// `Duration::ZERO` disables the limit, which is the default.
    pub fn set_query_timeout(&self, duration: std::time::Duration) -> Result<()> {
        let conn = &self.session.inner;
        conn.set_query_timeout(duration);
        Ok(())
    }

    /// Registers a callback invoked approximately every `ops` virtual machine
    /// instructions while a statement runs on this connection, like
    /// [`sqlite3_progress_handler`](https://www.sqlite.org/c3ref/progress_handler.html).
    ///
    /// A callback that returns `true` interrupts the running statement, which
    /// fails with [`Error::Interrupt`]. The callback runs on the thread
    /// executing the statement, so it stops one that never yields, and it can
    /// carry a cancellation signal such as a token checked on every call.
    /// Passing `None` or `ops == 0` removes the handler. One handler is set
    /// per connection; setting another replaces it.
    pub fn set_progress_handler<F>(&self, ops: u64, handler: Option<F>) -> Result<()>
    where
        F: Fn() -> bool + Send + Sync + 'static,
    {
        let conn = &self.session.inner;
        conn.set_progress_handler(
            ops,
            handler.map(|f| Box::new(f) as Box<dyn Fn() -> bool + Send + Sync>),
        );
        Ok(())
    }

    /// Interrupts the statement currently running on this connection, like
    /// [`sqlite3_interrupt`](https://www.sqlite.org/c3ref/interrupt.html).
    ///
    /// The running statement fails with [`Error::Interrupt`]. This is safe to
    /// call from another thread through a clone of the connection, and it is a
    /// no-op when no statement is running.
    pub fn interrupt(&self) -> Result<()> {
        let conn = &self.session.inner;
        conn.interrupt();
        Ok(())
    }
}

impl Debug for Connection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Connection").finish()
    }
}

impl ConnectionOperationGuard {
    pub(crate) fn open_cursor(&self) {
        self.session.state.lock().unwrap().cursors += 1;
    }
}

impl ConnectionState {
    fn observe_transaction(&mut self, conn: &TursoConnection) {
        let Some(tx) = &mut self.transaction else {
            return;
        };
        let generation = conn.explicit_transaction_generation();
        if generation != tx.generation {
            // A different BEGIN on a clone replaces the Rust transaction.
            // Ordinary reads and writes on that clone still belong to it.
            if self.running == Some(tx.handle) {
                tx.generation = generation;
            } else {
                self.transaction = None;
            }
        }
    }
}

impl Drop for ConnectionOperationGuard {
    fn drop(&mut self) {
        loop {
            let mut state = self.session.state.lock().unwrap();
            let Some(cleanup) = state.deferred.pop_front() else {
                state.observe_transaction(&self.session.inner);
                state.running = None;
                return;
            };
            // The engine can invoke callbacks during cleanup.
            drop(state);
            cleanup.run();
        }
    }
}

impl Cleanup {
    fn run(self) {
        match self {
            Self::Drop(stmt) => drop(stmt),
            Self::Reset(stmt, generation) => {
                let mut stmt = stmt.lock().unwrap();
                if stmt.generation == generation {
                    if let Err(err) = stmt.inner.reset() {
                        tracing::error!("failed to close cursor: {err}");
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Builder;

    #[tokio::test]
    async fn last_statement_handle_waits_for_the_current_operation() -> Result<()> {
        let db = Builder::new_local(":memory:").build().await?;
        let conn = db.connect()?;
        let stmt = conn.prepare("SELECT 1").await?;
        let alias = stmt.clone();
        let operation = conn.reserve_statement()?;
        drop(stmt);
        assert!(conn.session.state.lock().unwrap().deferred.is_empty());
        drop(alias);
        let queued = conn.session.state.lock().unwrap().deferred.len();
        assert_eq!(queued, 1);
        drop(operation);
        assert!(conn.session.state.lock().unwrap().deferred.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn rollback_batch_preserves_both_errors() {
        let db = Builder::new_local(":memory:").build().await.unwrap();
        let conn = db.connect().unwrap();

        let error = conn
            .rollback_batch::<()>(Error::Error("statement failed".to_string()))
            .await
            .unwrap_err();
        match error {
            Error::BatchRollbackFailed {
                error,
                rollback_error,
            } => {
                assert!(
                    matches!(*error, Error::Error(ref message) if message == "statement failed")
                );
                assert!(rollback_error.to_string().contains("transaction"));
            }
            other => panic!("expected BatchRollbackFailed, got {other:?}"),
        }
    }
}
