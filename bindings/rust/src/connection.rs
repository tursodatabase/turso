use crate::assert_send_sync;
use crate::batch::{BatchResult, BatchStatement, IntoBatchStatement};
use crate::transaction::DropBehavior;
use crate::transaction::TransactionBehavior;
use crate::Error;
use crate::IntoParams;
use crate::Row;
use crate::Rows;
use crate::Statement;
use std::fmt::Debug;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;
use std::task::{Context, Poll, Waker};
use turso_sdk_kit::rsapi::{TursoStatement, TursoStatusCode};
pub type Result<T> = std::result::Result<T, Error>;

// Low bits count active statements, including open Rows. Deferred cleanup can
// run alongside those statements, but only one cleanup may run at a time.
// A batch reserves the entire word, so it requires an idle connection.
const CLEANUP_BIT: usize = 1 << (usize::BITS - 1);

/// A caller's operation on the connection.
#[derive(Clone, Copy)]
enum Operation {
    Statement,
    Batch,
}

/// What a guard holds in the gate. A caller does not hold a cleanup
/// reservation directly: the connection takes it around deferred cleanup.
#[derive(Clone, Copy)]
enum Reservation {
    Statement,
    Cleanup,
    Batch,
}

struct ConnectionOperationGate {
    state: AtomicUsize,
}

pub(crate) struct ConnectionOperationGuard {
    gate: Arc<ConnectionOperationGate>,
    reservation: Reservation,
}

/// The transaction state that the clones of one connection share.
#[derive(Default)]
struct TransactionState {
    /// The action to apply for a dropped `Transaction`, with the generation of
    /// the transaction that is open when the handle drops.
    pending: Option<(u64, DropBehavior)>,
    /// Counts the transactions that `Transaction` handles started. A handle
    /// stops acting on its transaction when another handle starts one, because
    /// a `BEGIN` succeeds only after the first transaction ended.
    begins: u64,
}

// A database connection.
pub struct Connection {
    /// Inner is an Option so that when a Connection is dropped we can take the inner
    /// (Actual connection) out of it and put it back into the ConnectionPool
    /// the only time inner will be None is just before the Connection is freed after the
    /// inner connection has been recyled into the connection pool
    inner: Option<Arc<turso_sdk_kit::rsapi::TursoConnection>>,
    pub(crate) transaction_behavior: TransactionBehavior,
    /// The pending cleanup of a dropped `Transaction` and the generation of the
    /// transaction that a live handle started. Clones share this state because
    /// they all use the same inner connection.
    transaction_state: Arc<Mutex<TransactionState>>,
    pub(crate) extra_io: Option<Arc<dyn Fn(Waker) -> Result<()> + Send + Sync>>,
    operation_gate: Arc<ConnectionOperationGate>,
}

assert_send_sync!(Connection);

impl Clone for Connection {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            transaction_behavior: self.transaction_behavior,
            transaction_state: self.transaction_state.clone(),
            extra_io: self.extra_io.clone(),
            operation_gate: self.operation_gate.clone(),
        }
    }
}

impl Connection {
    pub(crate) fn create(
        conn: Arc<turso_sdk_kit::rsapi::TursoConnection>,
        extra_io: Option<Arc<dyn Fn(Waker) -> Result<()> + Send + Sync>>,
    ) -> Self {
        #[allow(clippy::arc_with_non_send_sync)]
        let connection = Connection {
            inner: Some(conn),
            transaction_behavior: TransactionBehavior::Deferred,
            transaction_state: Arc::new(Mutex::new(TransactionState::default())),
            extra_io,
            operation_gate: Arc::new(ConnectionOperationGate::new()),
        };
        connection
    }

    pub(crate) async fn start_statement(&self) -> Result<ConnectionOperationGuard> {
        self.begin_operation(Operation::Statement).await
    }

    /// Report an interrupted deferred commit, apply any deferred cleanup of a
    /// dropped `Transaction`, and take the guard for `operation`. Every SQL
    /// entry point starts here, so a new one cannot skip a step.
    async fn begin_operation(&self, operation: Operation) -> Result<ConnectionOperationGuard> {
        self.check_interrupted_commit()?;
        match operation {
            Operation::Batch => {
                let guard = self.operation_gate.acquire(Operation::Batch)?;
                self.maybe_handle_dangling_tx_without_operation_guard()
                    .await?;
                Ok(guard)
            }
            Operation::Statement => {
                if self.has_dangling_tx() {
                    let _cleanup = self.operation_gate.acquire_cleanup()?;
                    self.maybe_handle_dangling_tx_without_operation_guard()
                        .await?;
                }
                self.operation_gate.acquire(Operation::Statement)
            }
        }
    }

    /// Report a deferred commit that ended before it finished, once.
    fn check_interrupted_commit(&self) -> Result<()> {
        if self.take_interrupted_commit() {
            return Err(Error::Error(
                "the dropped transaction's commit was interrupted; check whether it was committed"
                    .to_string(),
            ));
        }
        Ok(())
    }

    fn has_dangling_tx(&self) -> bool {
        self.inner
            .as_ref()
            .is_some_and(|conn| !conn.get_auto_commit())
            && self.transaction_state.lock().unwrap().pending.is_some()
    }

    /// Report and clear a deferred commit whose transaction ended before the
    /// commit finished. A caller can cancel the call that runs the commit
    /// while it waits for I/O, and the commit then may or may not have reached
    /// the disk. Returning an error once stops later statements from
    /// continuing as if the commit had finished. A cleanup that is still
    /// running holds the cleanup bit, so its commit is not reported.
    fn take_interrupted_commit(&self) -> bool {
        let Some(inner) = self.inner.as_ref() else {
            return false;
        };
        if !inner.get_auto_commit() || self.operation_gate.cleanup_active() {
            return false;
        }
        let mut state = self.transaction_state.lock().unwrap();
        if matches!(state.pending, Some((_, DropBehavior::Commit))) {
            state.pending = None;
            return true;
        }
        false
    }

    /// Record that a `Transaction` handle started a transaction and return the
    /// number of that begin.
    pub(crate) fn note_transaction_begin(&self) -> u64 {
        let mut state = self.transaction_state.lock().unwrap();
        state.begins += 1;
        state.begins
    }

    /// The generation of the transaction that a handle may commit or roll
    /// back. SQL on the connection can end the handle's transaction and start
    /// another one; the handle acts on that one, as SQL and rusqlite do, but
    /// not after another handle started a transaction.
    pub(crate) fn transaction_target(&self, begins: u64) -> Result<u64> {
        let state = self.transaction_state.lock().unwrap();
        if state.begins != begins {
            return Err(Error::Misuse("transaction is no longer active".to_string()));
        }
        Ok(self
            .get_inner_connection()?
            .explicit_transaction_generation())
    }

    /// Store the cleanup of a dropped `Transaction` handle. A transaction that
    /// another handle started after this one stays untouched.
    pub(crate) fn defer_transaction(&self, begins: u64, behavior: DropBehavior) {
        let mut state = self.transaction_state.lock().unwrap();
        let Some(conn) = self.inner.as_ref() else {
            return;
        };
        // The engine already ended the transaction, so there is nothing to
        // clean up. A stored ROLLBACK would fail on every later call.
        if conn.get_auto_commit() {
            return;
        }
        if state.begins != begins {
            return;
        }
        // Clean up the transaction that is open now. SQL can have ended the
        // handle's transaction and started another one.
        state.pending = (behavior != DropBehavior::Ignore)
            .then_some((conn.explicit_transaction_generation(), behavior));
    }

    pub(crate) async fn transaction_control(&self, sql: &str, owner: Option<u64>) -> Result<u64> {
        let _operation = self.start_statement().await?;
        self.step_transaction_control(sql, owner).await
    }

    async fn step_transaction_control(&self, sql: &str, owner: Option<u64>) -> Result<u64> {
        let mut stmt = self.get_inner_connection()?.prepare_single(sql)?;
        std::future::poll_fn(|cx| {
            let (status, generation) = stmt.step_transaction_control(owner, Some(cx.waker()))?;
            match status {
                TursoStatusCode::Done => Poll::Ready(Ok(generation)),
                TursoStatusCode::Io => self.poll_statement_io(&stmt, cx),
                TursoStatusCode::Row => unreachable!("transaction control does not return rows"),
            }
        })
        .await
    }

    pub(crate) fn poll_statement_io<T>(
        &self,
        stmt: &TursoStatement,
        cx: &mut Context<'_>,
    ) -> Poll<Result<T>> {
        stmt.run_io()?;
        if let Some(extra_io) = &self.extra_io {
            extra_io(cx.waker().clone())?;
        }
        Poll::Pending
    }

    /// Query the database with SQL.
    pub async fn query(&self, sql: impl AsRef<str>, params: impl IntoParams) -> Result<Rows> {
        let operation = self.start_statement().await?;
        let mut stmt = self.prepare(sql).await?;
        stmt.query_with_operation_guard(params, Some(operation))
            .await
    }

    /// Execute SQL statement on the database.
    pub async fn execute(&self, sql: impl AsRef<str>, params: impl IntoParams) -> Result<u64> {
        let _operation = self.start_statement().await?;
        self.execute_without_operation_guard(sql, params).await
    }

    /// get the inner connection
    fn get_inner_connection(&self) -> Result<Arc<turso_sdk_kit::rsapi::TursoConnection>> {
        match &self.inner {
            Some(inner) => Ok(inner.clone()),
            None => Err(Error::Misuse("inner connection must be set".to_string())),
        }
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
            self.execute_without_operation_guard(behavior.begin_sql(), ())
                .await?;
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
            if let Err(error) = self.execute_without_operation_guard("COMMIT", ()).await {
                return self.rollback_batch(error).await;
            }
        }
        Ok(results)
    }

    /// Execute one statement of a batch, buffering its rows.
    async fn execute_batch_statement(&self, stmt: BatchStatement) -> Result<BatchResult> {
        let rowid_before = self.last_insert_rowid();
        let mut prepared = self.prepare(&stmt.sql).await?;
        let mut rows = prepared.query_without_operation_guard(stmt.params).await?;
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
        Ok(BatchResult::new(
            columns,
            buffered,
            rows_affected,
            last_insert_rowid,
        ))
    }

    /// Prepare a SQL statement for later execution.
    pub async fn prepare(&self, sql: impl AsRef<str>) -> Result<Statement> {
        let conn = self.get_inner_connection()?;
        let stmt = conn.prepare_single(sql)?;

        #[allow(clippy::arc_with_non_send_sync)]
        let statement = Statement {
            conn: self.clone(),
            inner: Arc::new(Mutex::new(stmt)),
        };
        Ok(statement)
    }

    /// Prepare a SQL statement for later execution, caching it in the connection.
    pub async fn prepare_cached(&self, sql: impl AsRef<str>) -> Result<Statement> {
        let conn = self.get_inner_connection()?;
        let stmt = conn.prepare_cached(sql)?;

        #[allow(clippy::arc_with_non_send_sync)]
        let statement = Statement {
            conn: self.clone(),
            inner: Arc::new(Mutex::new(stmt)),
        };
        Ok(statement)
    }

    async fn prepare_execute_batch(&self, sql: impl AsRef<str>) -> Result<()> {
        let conn = self.get_inner_connection()?;
        let mut sql = sql.as_ref();
        while let Some((stmt, offset)) = conn.prepare_first(sql)? {
            let mut stmt = Statement {
                conn: self.clone(),
                inner: Arc::new(Mutex::new(stmt)),
            };
            let _ = stmt.execute_without_operation_guard(()).await?;
            sql = &sql[offset..];
        }
        Ok(())
    }

    async fn rollback_batch<T>(&self, error: Error) -> Result<T> {
        match self.execute_without_operation_guard("ROLLBACK", ()).await {
            Ok(_) => Err(error),
            Err(rollback_error) => Err(Error::BatchRollbackFailed {
                error: Box::new(error),
                rollback_error: Box::new(rollback_error),
            }),
        }
    }

    async fn maybe_handle_dangling_tx_without_operation_guard(&self) -> Result<()> {
        let Some((generation, mut behavior)) = self.transaction_state.lock().unwrap().pending
        else {
            return Ok(());
        };
        let conn = self.get_inner_connection()?;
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
            match self.step_transaction_control(sql, Some(generation)).await {
                Ok(_) => break,
                Err(error @ (Error::Constraint(_) | Error::BusySnapshot(_)))
                    if behavior == DropBehavior::Commit =>
                {
                    // This transaction cannot commit. Record the rollback before
                    // polling it so another call can finish it after cancellation.
                    let mut current = self.transaction_state.lock().unwrap();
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
                        let mut current = self.transaction_state.lock().unwrap();
                        if current.pending == Some((generation, behavior)) {
                            current.pending = None;
                        }
                    }
                    return Err(commit_error.unwrap_or(error));
                }
            }
        }
        let mut current = self.transaction_state.lock().unwrap();
        if current.pending == Some((generation, behavior)) {
            current.pending = None;
        }
        commit_error.map_or(Ok(()), Err)
    }

    async fn execute_without_operation_guard(
        &self,
        sql: impl AsRef<str>,
        params: impl IntoParams,
    ) -> Result<u64> {
        let mut stmt = self.prepare(sql).await?;
        stmt.execute_without_operation_guard(params).await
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
        let conn = self.get_inner_connection().unwrap();
        conn.last_insert_rowid()
    }

    /// Flush dirty pages to disk.
    /// This will write the dirty pages to the WAL.
    pub fn cacheflush(&self) -> Result<()> {
        let conn = self.get_inner_connection()?;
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
        let conn = self.get_inner_connection()?;
        Ok(conn.materialized_view_chosen_value_collations(view_name)?)
    }

    pub fn is_autocommit(&self) -> Result<bool> {
        let conn = self.get_inner_connection()?;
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
        let conn = self.get_inner_connection()?;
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
        let conn = self.get_inner_connection()?;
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
        let conn = self.get_inner_connection()?;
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
        let conn = self.get_inner_connection()?;
        conn.interrupt();
        Ok(())
    }
}

impl Debug for Connection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Connection").finish()
    }
}

impl ConnectionOperationGate {
    fn new() -> Self {
        Self {
            state: AtomicUsize::new(0),
        }
    }

    /// Whether a deferred cleanup holds the gate.
    fn cleanup_active(&self) -> bool {
        self.state.load(Ordering::Acquire) & CLEANUP_BIT != 0
    }

    fn acquire(self: &Arc<Self>, operation: Operation) -> Result<ConnectionOperationGuard> {
        self.reserve(match operation {
            Operation::Statement => Reservation::Statement,
            Operation::Batch => Reservation::Batch,
        })
    }

    fn acquire_cleanup(self: &Arc<Self>) -> Result<ConnectionOperationGuard> {
        self.reserve(Reservation::Cleanup)
    }

    fn reserve(self: &Arc<Self>, reservation: Reservation) -> Result<ConnectionOperationGuard> {
        self.state
            .fetch_update(
                Ordering::AcqRel,
                Ordering::Acquire,
                |state| match reservation {
                    Reservation::Batch if state == 0 => Some(usize::MAX),
                    Reservation::Cleanup if state < CLEANUP_BIT - 1 => Some(state | CLEANUP_BIT),
                    Reservation::Statement if state < CLEANUP_BIT - 1 => Some(state + 1),
                    _ => None,
                },
            )
            .map_err(|_| Error::Misuse("connection is busy with another operation".to_string()))?;
        Ok(ConnectionOperationGuard {
            gate: self.clone(),
            reservation,
        })
    }
}

impl Drop for ConnectionOperationGuard {
    fn drop(&mut self) {
        let reservation = match self.reservation {
            Reservation::Statement => 1,
            Reservation::Cleanup => CLEANUP_BIT,
            Reservation::Batch => usize::MAX,
        };
        let previous = self.gate.state.fetch_sub(reservation, Ordering::Release);
        debug_assert!(previous >= reservation);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Builder;

    #[test]
    fn one_cleanup_can_run_with_existing_statements() {
        let gate = Arc::new(ConnectionOperationGate::new());
        let reader = gate.acquire(Operation::Statement).unwrap();
        let cleanup = gate.acquire_cleanup().unwrap();
        assert!(gate.acquire_cleanup().is_err());
        assert!(gate.acquire(Operation::Statement).is_err());
        drop(reader);
        assert!(gate.acquire(Operation::Batch).is_err());
        drop(cleanup);
        assert!(gate.acquire(Operation::Batch).is_ok());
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
