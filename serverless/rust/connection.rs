use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicU8, Ordering},
        Arc,
    },
};

use tokio::sync::Mutex;

use crate::{
    batch::{build_batch, decode_batch_result, BatchResult, IntoBatchStatement},
    params::{IntoParams, Params},
    protocol::{encode_value, NamedArg, Stmt, StreamRequest, StreamResponse, StreamResult},
    rows::{Row, Rows},
    session::{Session, SharedState},
    statement::Statement,
    transaction::{DropBehavior, Transaction, TransactionBehavior},
    AuthTokenFn, Column, Error, Result,
};

/// A connection to a remote database.
///
/// Each connection maps to one server-side stream and holds its own
/// transaction state. Connections are cheaply cloneable; clones share the
/// same stream. Statements on one connection execute one at a time, in
/// order (section 4.4 of the protocol specification).
#[derive(Clone)]
pub struct Connection {
    session: Arc<Mutex<Session>>,
    shared: Arc<SharedState>,
    transaction_behavior: TransactionBehavior,
    /// If a [`Transaction`] was dropped without being finished, this holds
    /// the [`DropBehavior`] to apply, and the corresponding action runs
    /// before the connection's next statement. The work is deferred
    /// because `Drop` cannot perform an HTTP request. [`DropBehavior::Ignore`]
    /// means there is nothing to do. Shared across clones because clones
    /// share the stream that carries the transaction.
    dangling_tx: Arc<AtomicU8>,
    /// Column metadata cached by [`prepare_cached`](Connection::prepare_cached),
    /// keyed by SQL text.
    cached_statements: Arc<std::sync::Mutex<HashMap<String, Vec<Column>>>>,
}

impl std::fmt::Debug for Connection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Connection").finish()
    }
}

impl Connection {
    pub fn new(
        url: &str,
        auth_token: Option<AuthTokenFn>,
        remote_encryption_key: Option<String>,
    ) -> Self {
        let (session, shared) = Session::new(url, auth_token, remote_encryption_key);
        Self {
            session: Arc::new(Mutex::new(session)),
            shared,
            transaction_behavior: TransactionBehavior::Deferred,
            dangling_tx: Arc::new(AtomicU8::new(DropBehavior::Ignore.into())),
            cached_statements: Arc::new(std::sync::Mutex::new(HashMap::new())),
        }
    }

    /// Query the database and return the result rows.
    pub async fn query(&self, sql: impl AsRef<str>, params: impl IntoParams) -> Result<Rows> {
        let stmt = Self::build_stmt(sql.as_ref(), params.into_params()?, true)?;
        let mut session = self.session.lock().await;
        self.maybe_handle_dangling_tx(&mut session).await?;
        let output = session.execute_cursor_stmt(stmt).await?;
        Ok(Rows::new(output.columns, output.rows))
    }

    /// Execute a SQL statement and return the number of rows affected.
    pub async fn execute(&self, sql: impl AsRef<str>, params: impl IntoParams) -> Result<u64> {
        let stmt = Self::build_stmt(sql.as_ref(), params.into_params()?, false)?;
        let mut session = self.session.lock().await;
        self.maybe_handle_dangling_tx(&mut session).await?;
        let results = session
            .pipeline(vec![StreamRequest::Execute { stmt }], true)
            .await?;
        match results.into_iter().next() {
            Some(StreamResult::Ok {
                response: StreamResponse::Execute { result },
            }) => {
                if let Some(rowid) = result.last_insert_rowid {
                    let rowid = rowid.parse::<i64>().map_err(|e| {
                        Error::Error(format!("invalid rowid in server response: {e}"))
                    })?;
                    session
                        .shared
                        .last_insert_rowid
                        .store(rowid, Ordering::Relaxed);
                }
                Ok(result.affected_row_count)
            }
            Some(StreamResult::Error { error }) => Err(error.into()),
            _ => Err(Error::Http(
                "missing execute result in pipeline response".to_string(),
            )),
        }
    }

    /// Execute a sequence of SQL statements separated by semicolons.
    /// Execution stops at the first statement that fails.
    pub async fn execute_batch(&self, sql: impl AsRef<str>) -> Result<()> {
        let mut session = self.session.lock().await;
        self.maybe_handle_dangling_tx(&mut session).await?;
        let results = session
            .pipeline(
                vec![StreamRequest::Sequence {
                    sql: sql.as_ref().to_string(),
                }],
                true,
            )
            .await?;
        match results.into_iter().next() {
            Some(StreamResult::Ok { .. }) => Ok(()),
            Some(StreamResult::Error { error }) => Err(error.into()),
            None => Err(Error::Http(
                "missing sequence result in pipeline response".to_string(),
            )),
        }
    }

    /// Execute multiple parameterized statements in a single HTTP request.
    ///
    /// The statements are sent as one batch (section 6.2 of the protocol
    /// specification) and execute in order. Execution stops at the first
    /// statement that fails: the remaining statements are skipped and the
    /// returned [`Error::BatchStatementFailed`] carries the zero-based
    /// index of the failing statement together with the underlying error.
    ///
    /// The batch is not transactional: each statement commits as it
    /// executes, so statements that ran before a failure stay committed.
    /// For all-or-nothing execution use
    /// [`transactional_batch`](Connection::transactional_batch). If a
    /// transaction is open on this connection — including when calling
    /// through a [`Transaction`] — the statements join it instead of
    /// committing individually.
    ///
    /// Accepts plain SQL strings, `(sql, params)` pairs, and
    /// [`crate::BatchStatement`]s (see [`IntoBatchStatement`]). Returns one
    /// [`BatchResult`] per statement, in order.
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// # async fn run(conn: turso_serverless::Connection) -> turso_serverless::Result<()> {
    /// // Statements whose parameters have the same type can be passed
    /// // as (sql, params) pairs.
    /// conn.batch([
    ///     ("INSERT INTO users (name) VALUES (?1)", ("Alice",)),
    ///     ("INSERT INTO users (name) VALUES (?1)", ("Bob",)),
    /// ])
    /// .await?;
    ///
    /// // Batches mixing parameter shapes use `BatchStatement`.
    /// use turso_serverless::BatchStatement;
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

    /// Execute multiple parameterized statements atomically, in a single
    /// HTTP request.
    ///
    /// Like [`batch`](Connection::batch), but the statements are wrapped
    /// in `BEGIN <behavior>` / `COMMIT`, with a `ROLLBACK` on failure, all
    /// carried by the same request: either every statement commits or none
    /// does. On failure the returned [`Error::BatchStatementFailed`]
    /// carries the zero-based index of the failing statement.
    ///
    /// This method owns the surrounding transaction, so the statements
    /// must not contain their own transaction-control SQL (`BEGIN`,
    /// `COMMIT`, `END`, `ROLLBACK`, `SAVEPOINT`, `RELEASE`); a user-supplied
    /// `COMMIT` would close the wrapper transaction mid-batch and leave
    /// earlier statements committed, defeating the all-or-nothing contract.
    /// If a transaction is already open on this connection, the wrapping is
    /// skipped and the statements join it, exactly as with
    /// [`batch`](Connection::batch).
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// # async fn run(conn: turso_serverless::Connection) -> turso_serverless::Result<()> {
    /// use turso_serverless::{BatchStatement, TransactionBehavior};
    /// // A schema migration as one atomic round trip: DDL plus a
    /// // parameterized bookkeeping INSERT.
    /// conn.transactional_batch(
    ///     vec![
    ///         BatchStatement::new("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)", ())?,
    ///         BatchStatement::new(
    ///             "INSERT INTO migrations (version, applied_at) VALUES (?1, ?2)",
    ///             (3, "2026-08-27"),
    ///         )?,
    ///     ],
    ///     TransactionBehavior::Immediate,
    /// )
    /// .await?;
    /// # Ok(())
    /// # }
    /// ```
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
        let stmts = Self::build_batch_stmts(stmts)?;
        if stmts.is_empty() {
            return Ok(Vec::new());
        }
        let mut session = self.session.lock().await;
        self.maybe_handle_dangling_tx(&mut session).await?;
        // With a transaction already open on the connection, another BEGIN
        // would fail; the statements join the open transaction instead
        // (matching the JavaScript driver).
        let wrap = if self.shared.autocommit.load(Ordering::Relaxed) {
            wrap
        } else {
            None
        };
        if wrap.is_some() {
            Self::validate_managed_batch(&stmts)?;
        }
        let (batch, layout) = build_batch(stmts, wrap);
        let results = session
            .pipeline(vec![StreamRequest::Batch { batch }], true)
            .await?;
        match results.into_iter().next() {
            Some(StreamResult::Ok {
                response: StreamResponse::Batch { result },
            }) => {
                let decoded = decode_batch_result(result, &layout);
                if let Some(rowid) = decoded.last_insert_rowid {
                    session
                        .shared
                        .last_insert_rowid
                        .store(rowid, Ordering::Relaxed);
                }
                decoded.outcome
            }
            Some(StreamResult::Error { error }) => Err(error.into()),
            _ => Err(Error::Http(
                "missing batch result in pipeline response".to_string(),
            )),
        }
    }

    fn build_batch_stmts<I>(stmts: I) -> Result<Vec<Stmt>>
    where
        I: IntoIterator,
        I::Item: IntoBatchStatement,
    {
        stmts
            .into_iter()
            .enumerate()
            .map(|(index, stmt)| {
                stmt.into_batch_statement()
                    .and_then(|stmt| Self::build_stmt(&stmt.sql, stmt.params, true))
                    .map_err(|error| Error::BatchStatementFailed {
                        index,
                        error: Box::new(error),
                        results: Vec::new(),
                    })
            })
            .collect()
    }

    fn validate_managed_batch(stmts: &[Stmt]) -> Result<()> {
        for (index, stmt) in stmts.iter().enumerate() {
            if stmt
                .sql
                .as_deref()
                .is_some_and(is_transaction_control_statement)
            {
                return Err(Error::BatchStatementFailed {
                    index,
                    error: Box::new(Error::Misuse(
                        "transaction-control SQL is not allowed in a managed transactional batch"
                            .to_string(),
                    )),
                    results: Vec::new(),
                });
            }
        }
        Ok(())
    }

    /// Prepare a SQL statement.
    ///
    /// The statement is described on the server (section 6.4) to validate
    /// it and fetch its column metadata.
    pub async fn prepare(&self, sql: impl AsRef<str>) -> Result<Statement> {
        let sql = sql.as_ref();
        let mut session = self.session.lock().await;
        self.maybe_handle_dangling_tx(&mut session).await?;
        let results = session
            .pipeline(
                vec![StreamRequest::Describe {
                    sql: sql.to_string(),
                }],
                true,
            )
            .await?;
        drop(session);
        match results.into_iter().next() {
            Some(StreamResult::Ok {
                response: StreamResponse::Describe { result },
            }) => {
                let columns = result
                    .cols
                    .into_iter()
                    .map(|c| Column {
                        name: c.name.unwrap_or_default(),
                        decl_type: c.decltype,
                    })
                    .collect();
                Ok(Statement::new(self.clone(), sql.to_string(), columns))
            }
            Some(StreamResult::Error { error }) => Err(error.into()),
            _ => Err(Error::Http(
                "missing describe result in pipeline response".to_string(),
            )),
        }
    }

    /// Prepare a SQL statement, reusing column metadata cached on the
    /// connection.
    ///
    /// The remote protocol cannot retain a server-side prepared statement,
    /// so this caches the client-side description (the column metadata
    /// fetched by [`prepare`](Connection::prepare)) keyed by SQL text and
    /// skips the describe round trip on a cache hit. Execution always
    /// sends the SQL text, exactly as with a freshly prepared statement.
    pub async fn prepare_cached(&self, sql: impl AsRef<str>) -> Result<Statement> {
        let sql = sql.as_ref();
        let cached = self.cached_statements.lock().unwrap().get(sql).cloned();
        if let Some(columns) = cached {
            return Ok(Statement::new(self.clone(), sql.to_string(), columns));
        }
        let stmt = self.prepare(sql).await?;
        self.cached_statements
            .lock()
            .unwrap()
            .insert(sql.to_string(), stmt.columns());
        Ok(stmt)
    }

    /// Begin a new transaction with the connection's default behavior
    /// (DEFERRED unless changed with
    /// [`set_transaction_behavior`](Connection::set_transaction_behavior)).
    pub async fn transaction(&mut self) -> Result<Transaction<'_>> {
        self.transaction_with_behavior(self.transaction_behavior)
            .await
    }

    /// Begin a new transaction with the specified behavior.
    pub async fn transaction_with_behavior(
        &mut self,
        behavior: TransactionBehavior,
    ) -> Result<Transaction<'_>> {
        Transaction::new(self, behavior).await
    }

    /// Begin a new transaction with the connection's default behavior.
    ///
    /// An attempt to open a nested transaction will result in an error.
    /// [`Connection::transaction`] prevents this at compile time by taking
    /// `&mut self`, but `Connection::unchecked_transaction()` may be used
    /// to defer the checking until runtime.
    ///
    /// See [`Connection::transaction`] and [`Transaction::new_unchecked`]
    /// (which can be used if the default transaction behavior is
    /// undesirable).
    pub async fn unchecked_transaction(&self) -> Result<Transaction<'_>> {
        Transaction::new_unchecked(self, self.transaction_behavior).await
    }

    /// Set the default transaction behavior for the connection.
    ///
    /// This will only apply to transactions initiated by
    /// [`transaction`](Connection::transaction) or
    /// [`unchecked_transaction`](Connection::unchecked_transaction).
    pub fn set_transaction_behavior(&mut self, behavior: TransactionBehavior) {
        self.transaction_behavior = behavior;
    }

    /// Execute a PRAGMA query and call a closure for each result row.
    ///
    /// An error returned by the closure stops the iteration and propagates
    /// to the caller.
    pub async fn pragma_query<F>(&self, pragma_name: &str, mut f: F) -> Result<()>
    where
        F: FnMut(&Row) -> Result<()>,
    {
        let mut rows = self.query(format!("PRAGMA {pragma_name}"), ()).await?;
        while let Some(row) = rows.next().await? {
            f(&row)?;
        }
        Ok(())
    }

    /// Set a PRAGMA value and return the result rows.
    pub async fn pragma_update<V: std::fmt::Display>(
        &self,
        pragma_name: &str,
        pragma_value: V,
    ) -> Result<Vec<Row>> {
        let mut rows = self
            .query(format!("PRAGMA {pragma_name} = {pragma_value}"), ())
            .await?;
        let mut result = Vec::new();
        while let Some(row) = rows.next().await? {
            result.push(row);
        }
        Ok(result)
    }

    /// Returns the rowid of the most recent successful INSERT on this
    /// connection.
    pub fn last_insert_rowid(&self) -> i64 {
        self.shared.last_insert_rowid.load(Ordering::Relaxed)
    }

    /// Returns whether the connection is in autocommit mode, that is,
    /// whether no explicit transaction is open.
    ///
    /// The value reflects the server's answer as of the most recently
    /// completed statement; it does not perform a server round trip.
    pub fn is_autocommit(&self) -> Result<bool> {
        Ok(self.shared.autocommit.load(Ordering::Relaxed))
    }

    /// Close the connection, releasing the server-side stream.
    ///
    /// Any open transaction is rolled back. Closing is optional but
    /// recommended: an unclosed stream holds server-side resources until
    /// it expires.
    pub async fn close(&self) -> Result<()> {
        let mut session = self.session.lock().await;
        session.close().await;
        Ok(())
    }

    pub fn set_dangling_tx(&self, behavior: DropBehavior) {
        self.dangling_tx.store(behavior.into(), Ordering::SeqCst);
    }

    /// Complete a transaction left open by a dropped [`Transaction`],
    /// applying its [`DropBehavior`]. Runs before the next statement so
    /// the statement does not silently join (or commit as part of) an
    /// abandoned transaction. Rollback errors are ignored: if the stream
    /// is already gone, the server rolled back. Commit errors propagate,
    /// because silently losing a commit would be a durability violation.
    async fn maybe_handle_dangling_tx(&self, session: &mut Session) -> Result<()> {
        let behavior: DropBehavior = self.dangling_tx.load(Ordering::SeqCst).into();

        if behavior == DropBehavior::Ignore {
            return Ok(());
        }

        self.set_dangling_tx(DropBehavior::Ignore);
        if self.shared.autocommit.load(Ordering::Relaxed) {
            return Ok(());
        }

        let sql = match behavior {
            DropBehavior::Ignore => unreachable!(),
            DropBehavior::Panic => panic!("Transaction dropped unexpectedly."),
            DropBehavior::Rollback => "ROLLBACK",
            DropBehavior::Commit => "COMMIT",
        };

        let stmt = Stmt::new(sql, false);
        let results = session
            .pipeline(vec![StreamRequest::Execute { stmt }], true)
            .await;
        if behavior == DropBehavior::Commit {
            match results?.into_iter().next() {
                Some(StreamResult::Ok { .. }) => {}
                Some(StreamResult::Error { error }) => {
                    if !self.shared.autocommit.load(Ordering::Relaxed) {
                        let rollback = Stmt::new("ROLLBACK", false);

                        if session
                            .pipeline(vec![StreamRequest::Execute { stmt: rollback }], true)
                            .await
                            .is_err()
                            || !self.shared.autocommit.load(Ordering::Relaxed)
                        {
                            self.set_dangling_tx(DropBehavior::Rollback);
                        }
                    }

                    return Err(error.into());
                }
                None => {
                    return Err(Error::Http(
                        "missing execute result in pipeline response".to_string(),
                    ));
                }
            }
        }
        Ok(())
    }

    fn build_stmt(sql: &str, params: Params, want_rows: bool) -> Result<Stmt> {
        let mut stmt = Stmt::new(sql, want_rows);
        match params {
            Params::None => {}
            Params::Positional(values) => {
                stmt.args = values
                    .iter()
                    .map(encode_value)
                    .collect::<Result<Vec<_>>>()?;
            }
            Params::Named(values) => {
                stmt.named_args = values
                    .iter()
                    .map(|(name, value)| {
                        Ok(NamedArg {
                            name: name.to_string(),
                            value: encode_value(value)?,
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
            }
        }
        Ok(stmt)
    }
}

fn is_transaction_control_statement(sql: &str) -> bool {
    let mut sql = sql;
    loop {
        sql = sql.trim_start_matches(|c: char| c.is_whitespace() || c == '\u{feff}' || c == ';');
        if let Some(comment) = sql.strip_prefix("--") {
            sql = comment.split_once('\n').map_or("", |(_, rest)| rest);
        } else if let Some(comment) = sql.strip_prefix("/*") {
            let Some((_, rest)) = comment.split_once("*/") else {
                return false;
            };
            sql = rest;
        } else {
            break;
        }
    }
    let keyword_end = sql
        .find(|c: char| !c.is_ascii_alphabetic())
        .unwrap_or(sql.len());
    matches!(
        &sql[..keyword_end].to_ascii_uppercase()[..],
        "BEGIN" | "COMMIT" | "END" | "ROLLBACK" | "SAVEPOINT" | "RELEASE"
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{named_params, BatchStatement};

    #[test]
    fn batch_preflight_reports_late_infinite_positional_param() {
        let statements = vec![
            BatchStatement::new("SELECT ?1", (1.0,)).unwrap(),
            BatchStatement::new("SELECT ?1", (f64::INFINITY,)).unwrap(),
        ];
        let error = Connection::build_batch_stmts(statements).unwrap_err();

        assert!(matches!(
            error,
            Error::BatchStatementFailed {
                index: 1,
                error,
                results,
            } if matches!(*error, Error::ToSqlConversionFailure(_)) && results.is_empty()
        ));
    }

    #[test]
    fn batch_preflight_reports_infinite_named_param() {
        let stmt =
            BatchStatement::new("SELECT :x", named_params![":x": f64::NEG_INFINITY]).unwrap();
        let error = Connection::build_batch_stmts([stmt]).unwrap_err();
        assert!(matches!(
            error,
            Error::BatchStatementFailed {
                index: 0,
                error,
                results,
            } if matches!(*error, Error::ToSqlConversionFailure(_)) && results.is_empty()
        ));
    }

    #[test]
    fn transaction_control_detection_skips_space_and_comments() {
        for sql in [
            "BEGIN",
            "  -- why\ncommit transaction",
            "/* first */ SAVEPOINT s",
            "; /* empty statement */ COMMIT",
            "\u{feff}release s",
            "END",
        ] {
            assert!(is_transaction_control_statement(sql), "{sql:?}");
        }
        for sql in [
            "SELECT 'COMMIT'",
            "CREATE TABLE rollback_log (x)",
            "BEGINNING",
            "/* unterminated",
        ] {
            assert!(!is_transaction_control_statement(sql), "{sql:?}");
        }
    }

    #[test]
    fn managed_batch_rejects_transaction_control_with_its_user_index() {
        let stmts = Connection::build_batch_stmts([
            "SELECT 1",
            "; /* empty statement */ COMMIT",
            "SELECT 2",
        ])
        .unwrap();
        let error = Connection::validate_managed_batch(&stmts).unwrap_err();
        assert!(matches!(
            error,
            Error::BatchStatementFailed {
                index: 1,
                error,
                results,
            } if matches!(*error, Error::Misuse(_)) && results.is_empty()
        ));
    }

    #[tokio::test]
    async fn transactional_batch_skips_rollback_when_conflict_ends_transaction() {
        let server = PipelineTestServer::start().await;
        let conn = crate::Builder::new_remote(server.url())
            .build()
            .await
            .unwrap()
            .connect()
            .unwrap();

        let stmt_conflict = conn
            .transactional_batch(
                ["INSERT_CONFLICT", "SELECT 1"],
                TransactionBehavior::Concurrent,
            )
            .await
            .unwrap_err();
        assert!(
            matches!(stmt_conflict, Error::BatchStatementFailed { index: 0, .. }),
            "expected statement conflict, got {stmt_conflict:?}"
        );

        let commit_conflict = conn
            .transactional_batch(
                ["FAIL_COMMIT_WITH_CONFLICT"],
                TransactionBehavior::Concurrent,
            )
            .await
            .unwrap_err();
        assert!(
            !matches!(commit_conflict, Error::BatchRollbackFailed { .. }),
            "expected commit conflict without rollback failure, got {commit_conflict:?}"
        );
        assert!(conn.is_autocommit().unwrap());
        assert!(
            !server.executed_sql().iter().any(|sql| sql == "ROLLBACK"),
            "no ROLLBACK should run after conflict already ended the transaction"
        );
    }

    #[tokio::test]
    async fn conflicted_transaction_drop_does_not_panic_or_end_next_transaction() {
        let server = PipelineTestServer::start().await;
        let mut conn = crate::Builder::new_remote(server.url())
            .build()
            .await
            .unwrap()
            .connect()
            .unwrap();

        {
            let mut tx = conn
                .transaction_with_behavior(TransactionBehavior::Concurrent)
                .await
                .unwrap();
            tx.set_drop_behavior(DropBehavior::Panic);
            tx.execute("INSERT_CONFLICT", ()).await.unwrap_err();
            assert!(tx.is_autocommit().unwrap());
        }
        conn.execute("SELECT 1", ()).await.unwrap();

        // Even if `dangling_tx` was already armed before the server reported
        // autocommit, `maybe_handle_dangling_tx` must not panic.
        conn.set_dangling_tx(DropBehavior::Panic);
        conn.execute("SELECT 1", ()).await.unwrap();

        {
            let mut tx = conn
                .transaction_with_behavior(TransactionBehavior::Concurrent)
                .await
                .unwrap();
            tx.set_drop_behavior(DropBehavior::Rollback);
            tx.execute("INSERT_CONFLICT", ()).await.unwrap_err();
        }
        conn.execute("BEGIN CONCURRENT", ()).await.unwrap();
        assert!(!conn.is_autocommit().unwrap());
        conn.execute("SELECT 1", ()).await.unwrap();
        assert!(!conn.is_autocommit().unwrap());
        conn.execute("ROLLBACK", ()).await.unwrap();
    }

    #[tokio::test]
    async fn commit_rolls_back_when_commit_leaves_transaction_open() {
        let server = PipelineTestServer::start().await;
        let mut conn = crate::Builder::new_remote(server.url())
            .build()
            .await
            .unwrap()
            .connect()
            .unwrap();

        for drop_behavior in [
            DropBehavior::Rollback,
            DropBehavior::Commit,
            DropBehavior::Panic,
        ] {
            let mut tx = conn.transaction().await.unwrap();
            tx.set_drop_behavior(drop_behavior);
            tx.execute("FAIL_COMMIT_DEFERRED_FK", ()).await.unwrap();
            let result = tx.commit().await;

            assert!(
                matches!(result, Err(Error::Constraint(_))),
                "{drop_behavior:?}: {result:?}"
            );
            assert!(conn.is_autocommit().unwrap(), "{drop_behavior:?}");
            conn.execute("SELECT 1", ()).await.unwrap();
        }

        {
            let mut tx = conn.transaction().await.unwrap();
            tx.set_drop_behavior(DropBehavior::Commit);
            tx.execute("FAIL_COMMIT_DEFERRED_FK", ()).await.unwrap();
        }
        let deferred_err = conn.execute("SELECT 1", ()).await;
        assert!(
            matches!(deferred_err, Err(Error::Constraint(_))),
            "{deferred_err:?}"
        );
        assert!(conn.is_autocommit().unwrap());
        conn.execute("SELECT 1", ()).await.unwrap();
    }

    #[derive(Default)]
    struct PipelineStreamState {
        autocommit: bool,
        fail_commit_with_conflict: bool,
        fail_commit_keeping_tx_open: bool,
        executed_sql: Vec<String>,
    }

    struct PipelineTestServer {
        addr: std::net::SocketAddr,
        state: Arc<std::sync::Mutex<PipelineStreamState>>,
    }

    impl PipelineTestServer {
        async fn start() -> Self {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let state = Arc::new(std::sync::Mutex::new(PipelineStreamState {
                autocommit: true,
                ..Default::default()
            }));

            let server_state = state.clone();
            tokio::spawn(async move {
                while let Ok((stream, _)) = listener.accept().await {
                    let conn_state = server_state.clone();
                    tokio::spawn(async move {
                        let _ = serve_pipeline_http(stream, conn_state).await;
                    });
                }
            });

            Self { addr, state }
        }

        fn url(&self) -> String {
            format!("http://{}", self.addr)
        }

        fn executed_sql(&self) -> Vec<String> {
            self.state.lock().unwrap().executed_sql.clone()
        }
    }

    async fn serve_pipeline_http(
        mut stream: tokio::net::TcpStream,
        state: Arc<std::sync::Mutex<PipelineStreamState>>,
    ) -> std::io::Result<()> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let mut buf = Vec::new();

        loop {
            let head_end = loop {
                if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                    break pos;
                }

                let mut chunk = [0u8; 4096];
                let n = stream.read(&mut chunk).await?;

                if n == 0 {
                    return Ok(());
                }

                buf.extend_from_slice(&chunk[..n]);
            };

            let head = String::from_utf8_lossy(&buf[..head_end]);
            let content_length = head
                .lines()
                .skip(1)
                .filter_map(|line| line.split_once(':'))
                .find(|(name, _)| name.trim().eq_ignore_ascii_case("content-length"))
                .and_then(|(_, val)| val.trim().parse::<usize>().ok())
                .unwrap_or(0);
            let body_start = head_end + 4;

            while buf.len() < body_start + content_length {
                let mut chunk = [0u8; 4096];
                let n = stream.read(&mut chunk).await?;

                if n == 0 {
                    return Ok(());
                }

                buf.extend_from_slice(&chunk[..n]);
            }

            let body: serde_json::Value =
                serde_json::from_slice(&buf[body_start..body_start + content_length]).unwrap();
            buf.drain(..body_start + content_length);

            let response = handle_pipeline_body(&mut state.lock().unwrap(), &body);
            let payload = serde_json::to_vec(&response).unwrap();
            let header = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
                payload.len()
            );
            stream.write_all(header.as_bytes()).await?;
            stream.write_all(&payload).await?;
        }
    }

    fn handle_pipeline_body(
        state: &mut PipelineStreamState,
        body: &serde_json::Value,
    ) -> serde_json::Value {
        let requests = body["requests"].as_array().unwrap();
        let mut results = Vec::with_capacity(requests.len());

        for req in requests {
            match req["type"].as_str().unwrap() {
                "execute" => {
                    let sql = req["stmt"]["sql"].as_str().unwrap();

                    match eval_sql(state, sql) {
                        Ok(res) => results.push(serde_json::json!({
                            "type": "ok",
                            "response": { "type": "execute", "result": res },
                        })),
                        Err(err) => results.push(serde_json::json!({
                            "type": "error",
                            "error": err,
                        })),
                    }
                }
                "batch" => {
                    let steps = req["batch"]["steps"].as_array().unwrap();
                    let mut step_results = Vec::with_capacity(steps.len());
                    let mut step_errors = Vec::with_capacity(steps.len());

                    for step in steps {
                        let should_run = step
                            .get("condition")
                            .is_none_or(|cond| eval_cond(cond, &step_results, &step_errors, state));

                        if !should_run {
                            step_results.push(serde_json::Value::Null);
                            step_errors.push(serde_json::Value::Null);
                            continue;
                        }

                        let sql = step["stmt"]["sql"].as_str().unwrap();

                        match eval_sql(state, sql) {
                            Ok(res) => {
                                step_results.push(res);
                                step_errors.push(serde_json::Value::Null);
                            }
                            Err(err) => {
                                step_results.push(serde_json::Value::Null);
                                step_errors.push(err);
                            }
                        }
                    }

                    results.push(serde_json::json!({
                        "type": "ok",
                        "response": {
                            "type": "batch",
                            "result": {
                                "step_results": step_results,
                                "step_errors": step_errors,
                            },
                        },
                    }));
                }
                "get_autocommit" => {
                    results.push(serde_json::json!({
                        "type": "ok",
                        "response": {
                            "type": "get_autocommit",
                            "is_autocommit": state.autocommit,
                        },
                    }));
                }
                "close" => {
                    state.autocommit = true;
                    results.push(serde_json::json!({
                        "type": "ok",
                        "response": { "type": "close" },
                    }));
                }
                other => panic!("unexpected request type: {other}"),
            }
        }

        serde_json::json!({
            "baton": "test-baton",
            "base_url": serde_json::Value::Null,
            "results": results,
        })
    }

    fn eval_cond(
        cond: &serde_json::Value,
        step_results: &[serde_json::Value],
        step_errors: &[serde_json::Value],
        state: &PipelineStreamState,
    ) -> bool {
        match cond["type"].as_str().unwrap() {
            "ok" => {
                let idx = cond["step"].as_u64().unwrap() as usize;
                !step_results[idx].is_null()
            }
            "error" => {
                let idx = cond["step"].as_u64().unwrap() as usize;
                !step_errors[idx].is_null()
            }
            "not" => !eval_cond(&cond["cond"], step_results, step_errors, state),
            "and" => cond["conds"]
                .as_array()
                .unwrap()
                .iter()
                .all(|c| eval_cond(c, step_results, step_errors, state)),
            "or" => cond["conds"]
                .as_array()
                .unwrap()
                .iter()
                .any(|c| eval_cond(c, step_results, step_errors, state)),
            "is_autocommit" => state.autocommit,
            other => panic!("unexpected batch condition: {other}"),
        }
    }

    fn eval_sql(
        state: &mut PipelineStreamState,
        sql: &str,
    ) -> std::result::Result<serde_json::Value, serde_json::Value> {
        state.executed_sql.push(sql.to_string());
        let upper = sql.trim().to_ascii_uppercase();

        if upper.starts_with("BEGIN") {
            if !state.autocommit {
                return Err(sql_err(
                    "cannot start a transaction within a transaction",
                    None,
                ));
            }

            state.autocommit = false;
            return Ok(empty_stmt_result());
        }

        if upper == "ROLLBACK" {
            if state.autocommit {
                return Err(sql_err("cannot rollback - no transaction is active", None));
            }

            state.autocommit = true;
            state.fail_commit_with_conflict = false;
            state.fail_commit_keeping_tx_open = false;
            return Ok(empty_stmt_result());
        }

        if upper == "COMMIT" {
            if state.autocommit {
                return Err(sql_err("cannot commit - no transaction is active", None));
            }

            if state.fail_commit_with_conflict {
                state.fail_commit_with_conflict = false;
                state.autocommit = true;
                return Err(sql_err("database is locked", Some("SQLITE_BUSY_SNAPSHOT")));
            }

            if state.fail_commit_keeping_tx_open {
                state.fail_commit_keeping_tx_open = false;
                return Err(sql_err(
                    "FOREIGN KEY constraint failed",
                    Some("SQLITE_CONSTRAINT_FOREIGNKEY"),
                ));
            }

            state.autocommit = true;
            return Ok(empty_stmt_result());
        }

        match upper.as_str() {
            "INSERT_CONFLICT" => {
                state.autocommit = true;
                Err(sql_err("Write-write conflict", None))
            }
            "FAIL_COMMIT_WITH_CONFLICT" => {
                state.fail_commit_with_conflict = true;
                Ok(empty_stmt_result())
            }
            "FAIL_COMMIT_DEFERRED_FK" => {
                state.fail_commit_keeping_tx_open = true;
                Ok(empty_stmt_result())
            }
            _ => Ok(empty_stmt_result()),
        }
    }

    fn empty_stmt_result() -> serde_json::Value {
        serde_json::json!({
            "cols": [],
            "rows": [],
            "affected_row_count": 0,
            "last_insert_rowid": serde_json::Value::Null,
        })
    }

    fn sql_err(message: &str, extended_code: Option<&str>) -> serde_json::Value {
        serde_json::json!({
            "message": message,
            "code": extended_code.unwrap_or("SQLITE_ERROR"),
            "extended_code": extended_code,
        })
    }
}
