use std::num::NonZero;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::task::Waker;
use std::time::Duration;

use turso_core::{
    Connection, IOResult, LimboError, Row, StatementStatusCounter, StepResult, Value,
};

use crate::error::in_failed_sql_transaction_error;
use crate::session::DeferredExecution;
use crate::Result;
use turso_pg_parser::cmdtag::CommandTag;

/// How a statement interacts with PostgreSQL's aborted-transaction state.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum TxRole {
    /// Rejected with 25P02 while the transaction block is aborted; an
    /// execution error inside a transaction block aborts the block.
    Other,
    /// A nested BEGIN is replaced by success in its post_run, like
    /// PostgreSQL's warning; an error that survives, like a rejected
    /// access-mode change, aborts the block like any other error.
    Begin,
    /// Ends an aborted block by rolling back; reports the ROLLBACK tag.
    Commit,
    /// Ends an aborted block by rolling back.
    Rollback,
    /// Allowed while aborted; success returns the block to normal.
    RollbackToSavepoint,
}

/// Per-session transaction state that PostgreSQL keeps and Turso's core
/// does not: the aborted-block flag, whether the current transaction has
/// run its first query, and the access mode saved by each savepoint.
#[derive(Default)]
pub struct PgTxState {
    aborted: AtomicBool,
    query_started: AtomicBool,
    /// Access mode in force when each live savepoint was created, oldest
    /// first. PostgreSQL restores the saved mode when the subtransaction
    /// ends, through RELEASE or ROLLBACK TO.
    savepoint_modes: std::sync::Mutex<Vec<(String, bool)>>,
}

impl PgTxState {
    pub(crate) fn abort(&self) {
        self.aborted.store(true, Ordering::Relaxed);
    }

    pub(crate) fn is_aborted(&self) -> bool {
        self.aborted.load(Ordering::Relaxed)
    }

    pub(crate) fn query_started(&self) -> bool {
        self.query_started.load(Ordering::Relaxed)
    }

    pub(crate) fn mark_query_started(&self) {
        self.query_started.store(true, Ordering::Relaxed);
    }

    pub(crate) fn inside_savepoint(&self) -> bool {
        !self.savepoint_modes.lock().unwrap().is_empty()
    }

    pub(crate) fn transaction_began(&self) {
        self.query_started.store(false, Ordering::Relaxed);
        self.savepoint_modes.lock().unwrap().clear();
    }

    pub(crate) fn transaction_ended(&self) {
        self.aborted.store(false, Ordering::Relaxed);
        self.transaction_began();
    }

    pub(crate) fn savepoint_created(&self, conn: &Connection, name: &str) {
        if conn.get_auto_commit() {
            return;
        }
        self.savepoint_modes
            .lock()
            .unwrap()
            .push((name.to_string(), conn.is_tx_read_only()));
    }

    /// ROLLBACK TO keeps the savepoint alive, so entries up to and
    /// including it stay.
    pub(crate) fn savepoint_rolled_back(&self, conn: &Connection, name: &str) {
        let mut modes = self.savepoint_modes.lock().unwrap();
        if let Some(i) = modes.iter().rposition(|(n, _)| n == name) {
            conn.set_tx_read_only(modes[i].1);
            modes.truncate(i + 1);
        }
    }

    pub(crate) fn savepoint_released(&self, conn: &Connection, name: &str) {
        let mut modes = self.savepoint_modes.lock().unwrap();
        if let Some(i) = modes.iter().rposition(|(n, _)| n == name) {
            conn.set_tx_read_only(modes[i].1);
            modes.truncate(i);
        }
    }
}

struct TxTracking {
    conn: Arc<Connection>,
    tx: Arc<PgTxState>,
    role: TxRole,
}

struct RollbackExecution {
    stmt: turso_core::Statement,
    outcome: Result<StepResult>,
    io_completions: Option<turso_core::types::IOCompletions>,
}

/// Called after every execution of a statement to apply connection state
/// changes that must happen at execute time, not at prepare time, and to
/// replace errors whose PostgreSQL outcome depends on execute-time
/// transaction state.
pub(crate) type PostRunFn = Arc<dyn Fn(Result<()>) -> Result<()> + Send + Sync>;

/// The client-visible result of a PostgreSQL statement.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StatementResultKind {
    /// Command completion only; internal rows must still be drained.
    Command,
    /// An ordinary result set, including an empty result set.
    Rows,
    /// Typed rows for COPY TO STDOUT, encoded by the transport.
    CopyOut,
}

pub struct Statement {
    types: turso_core::dialect::StatementTypes,
    result_kind: StatementResultKind,
    pub(crate) inner: turso_core::Statement,
    deferred: Option<Box<DeferredExecution>>,
    rollback: Option<Box<RollbackExecution>>,
    tx_tracking: Option<TxTracking>,
    commit_became_rollback: bool,
    executed_tag: Option<CommandTag>,
    /// Applied by all run/step methods after the core statement completes. Used
    /// for BEGIN/COMMIT/ROLLBACK, SAVEPOINT, and SET TRANSACTION so that
    /// connection state changes (access mode, savepoint modes) and benign
    /// error suppression ("no transaction is active", "cannot start a
    /// transaction within a transaction") happen at execute time rather
    /// than when the statement is compiled.
    post_run: Option<PostRunFn>,
    /// Whether running this statement counts as the transaction's first
    /// query, which blocks a later switch to READ WRITE. PostgreSQL takes
    /// the snapshot when the query starts, so a partially consumed or
    /// abandoned statement counts too.
    marks_query_start: bool,
}

impl Statement {
    pub(crate) fn new(inner: turso_core::Statement) -> Self {
        Self {
            types: Default::default(),
            result_kind: StatementResultKind::Command,
            inner,
            deferred: None,
            rollback: None,
            tx_tracking: None,
            commit_became_rollback: false,
            executed_tag: None,
            post_run: None,
            marks_query_start: false,
        }
    }

    pub(crate) fn with_types(mut self, types: turso_core::dialect::StatementTypes) -> Self {
        self.types = self.inner.get_program().statement_types.clone();
        if !types.results.is_empty() {
            self.types.results = types.results;
        }
        self
    }

    /// Check the signature before either the embedded client or the server
    /// can read a row. A command can have private columns in its program.
    pub(crate) fn complete_types(&mut self, declared: &[u32]) -> turso_core::Result<()> {
        if self.result_kind == StatementResultKind::Rows
            && (self.types.results.len() != self.num_columns()
                || self.types.results.iter().any(|ty| ty.id.0 == 0))
        {
            return Err(crate::error::not_supported(
                "a result without a PostgreSQL type",
            ));
        }
        // The binder sees only referenced parameters. Parse can declare more.
        let types = &mut self.types.parameters;
        if let Some(extra) = declared.get(types.len()..) {
            types.extend_from_slice(extra);
        }
        if let Some(i) = types.iter().position(|&oid| oid == 0) {
            return Err(crate::error::sqlstate_error(
                turso_pg_parser::sqlstate::SQLSTATE_INDETERMINATE_DATATYPE,
                format!("could not determine data type of parameter ${}", i + 1),
                None,
            ));
        }
        Ok(())
    }

    /// SHOW outputs one text field for each setting.
    pub(crate) fn with_text_results(mut self) -> Self {
        self.types.results = vec![
            turso_core::ast::DialectType {
                id: turso_core::ast::TypeId(25),
                modifier: turso_core::ast::TypeMod::NONE
            };
            self.num_columns()
        ];
        self
    }

    /// The analyzed type of a result column.
    pub fn result_type(&self, index: usize) -> Option<turso_core::ast::DialectType> {
        self.types.results.get(index).copied()
    }

    /// PostgreSQL parameter OIDs, in $1, $2, ... order.
    pub fn parameter_types(&self) -> &[u32] {
        &self.types.parameters
    }

    /// The result of parse analysis, with the storage information from the planner.
    pub fn get_column_type_info(
        &self,
        index: usize,
    ) -> turso_core::Result<Option<turso_core::ColumnTypeInfo>> {
        let info = self.inner.get_column_type_info(index)?;
        let Some(&ty) = self.types.results.get(index) else {
            assert!(self.result_kind != StatementResultKind::Rows || index >= self.num_columns());
            return Ok(info);
        };
        let info = match info {
            Some(mut info) => {
                info.dialect_type = Some(ty);
                info
            }
            None => {
                let oid = i64::from(ty.id.0);
                let element = crate::pg_type::built_in_array_element(oid);
                let name = match turso_pg_catalog::PgType::by_oid(ty.id.0) {
                    Some(row) => element.map_or(row.typname, |t| t.name).to_string(),
                    None => crate::catalog::custom_type_name(self.inner.get_connection(), oid)
                        .ok_or_else(|| crate::error::not_supported(format!("result type {oid}")))?,
                };
                turso_core::ColumnTypeInfo::from_dialect(name, u32::from(element.is_some()), ty)
            }
        };
        Ok(Some(info))
    }

    /// Result semantics independent of core columns and read/write policy.
    pub fn result_kind(&self) -> StatementResultKind {
        self.result_kind
    }

    pub(crate) fn with_result_kind(mut self, result_kind: StatementResultKind) -> Self {
        self.result_kind = result_kind;
        self
    }

    pub(crate) fn new_with_post_run(inner: turso_core::Statement, post_run: PostRunFn) -> Self {
        Self::new(inner).with_post_run(post_run)
    }

    pub(crate) fn with_post_run(mut self, post_run: PostRunFn) -> Self {
        self.post_run = Some(post_run);
        self
    }

    pub(crate) fn with_query_start_marking(mut self, marks: bool) -> Self {
        self.marks_query_start = marks;
        self
    }

    fn mark_query_start(&self) {
        if !self.marks_query_start {
            return;
        }
        let Some(t) = &self.tx_tracking else {
            return;
        };
        if !t.conn.get_auto_commit() {
            t.tx.query_started.store(true, Ordering::Relaxed);
        }
    }

    fn apply_post_run(&self, result: Result<()>) -> Result<()> {
        match &self.post_run {
            Some(f) => f(result),
            None => result,
        }
    }

    pub(crate) fn with_deferred(inner: turso_core::Statement, exec: DeferredExecution) -> Self {
        let mut stmt = Self::new(inner);
        stmt.deferred = Some(Box::new(exec));
        stmt
    }

    pub(crate) fn without_tx_tracking(mut self) -> Self {
        self.tx_tracking = None;
        self
    }

    pub(crate) fn with_tx_tracking(
        mut self,
        conn: Arc<Connection>,
        tx: Arc<PgTxState>,
        role: TxRole,
    ) -> Self {
        self.tx_tracking = Some(TxTracking { conn, tx, role });
        self
    }

    /// The command tag the wire server should report instead of deriving it
    /// from the SQL text: a COMMIT that ended an aborted transaction block
    /// performed a rollback, and PostgreSQL reports it as ROLLBACK.
    pub fn command_tag_override(&self) -> Option<&'static str> {
        self.commit_became_rollback.then_some("ROLLBACK")
    }

    pub(crate) fn with_executed_tag(mut self, tag: CommandTag) -> Self {
        self.executed_tag = Some(tag);
        self
    }

    /// The tag of the statement that this one runs for an `EXECUTE`.
    pub fn executed_command_tag(&self) -> Option<CommandTag> {
        self.executed_tag
    }

    /// Enforce PostgreSQL's aborted-transaction rules before running the
    /// statement. While the block is aborted, only COMMIT, ROLLBACK, and
    /// ROLLBACK TO SAVEPOINT may run; COMMIT and ROLLBACK end the block
    /// through a resumable rollback. For statements that do run, capture
    /// whether the session is inside a transaction block now — an error
    /// may make the core roll the transaction back before we see it.
    /// Returns None when COMMIT or ROLLBACK must roll back the aborted block
    /// instead of executing the inner statement.
    fn tx_gate(&mut self) -> Result<Option<bool>> {
        let Some(t) = &self.tx_tracking else {
            return Ok(Some(false));
        };
        if t.tx.is_aborted() {
            match t.role {
                TxRole::Other | TxRole::Begin => {
                    return Err(in_failed_sql_transaction_error().into());
                }
                TxRole::Commit | TxRole::Rollback => {
                    return Ok(None);
                }
                TxRole::RollbackToSavepoint => {}
            }
        }
        Ok(Some(!t.conn.get_auto_commit()))
    }

    fn note_execution_error(&self, was_in_tx: bool) {
        let Some(t) = &self.tx_tracking else {
            return;
        };
        match t.role {
            // PostgreSQL never enters the aborted state from a failed COMMIT
            // or ROLLBACK: the transaction is rolled back and the session
            // returns to idle. When the rollback itself fails, the
            // transaction is still open, and aborted is the only honest
            // state to report.
            TxRole::Commit | TxRole::Rollback => {
                if !t.conn.get_auto_commit() {
                    t.tx.abort();
                }
            }
            // A nested BEGIN is a warning in PostgreSQL and post_run already
            // replaced it with success before this runs; a BEGIN error that
            // survives post_run, like a rejected access-mode change, aborts
            // the block like any other error.
            TxRole::Begin | TxRole::Other | TxRole::RollbackToSavepoint => {
                if was_in_tx {
                    t.tx.abort();
                }
            }
        }
    }

    fn note_execution_done(&self) {
        let Some(t) = &self.tx_tracking else {
            return;
        };
        match t.role {
            TxRole::RollbackToSavepoint => t.tx.aborted.store(false, Ordering::Relaxed),
            TxRole::Commit | TxRole::Rollback => t.tx.transaction_ended(),
            TxRole::Begin | TxRole::Other => {}
        }
    }

    pub fn step(&mut self) -> Result<StepResult> {
        self.step_inner(None)
    }

    pub fn step_with_waker(&mut self, waker: &Waker) -> Result<StepResult> {
        self.step_inner(Some(waker))
    }

    fn step_inner(&mut self, waker: Option<&Waker>) -> Result<StepResult> {
        if self.rollback.is_some() {
            return self.step_rollback(waker);
        }
        let saved_tx = self.deferred.as_ref().and_then(|exec| exec.was_in_tx);
        let tx = match saved_tx {
            Some(was_in_tx) => Some(was_in_tx),
            None => self.tx_gate()?,
        };
        let Some(was_in_tx) = tx else {
            return self.start_rollback(Ok(StepResult::Done), waker);
        };
        if saved_tx.is_none() {
            self.mark_query_start();
        }
        let result = match &mut self.deferred {
            Some(exec) => exec.step(&mut self.inner, waker),
            None => match waker {
                Some(waker) => self.inner.step_with_waker(waker),
                None => self.inner.step(),
            },
        }
        .map_err(Into::into);
        self.finish_step(result, was_in_tx, waker)
    }

    fn finish_step(
        &mut self,
        result: Result<StepResult>,
        was_in_tx: bool,
        waker: Option<&Waker>,
    ) -> Result<StepResult> {
        let result = match result {
            Ok(StepResult::Done) => self.apply_post_run(Ok(())).map(|()| StepResult::Done),
            Err(e) => self.apply_post_run(Err(e)).map(|()| StepResult::Done),
            other => other,
        };
        match &result {
            Ok(StepResult::Done) => self.note_execution_done(),
            // The core reports interruption and lock contention as results
            // rather than errors, but PostgreSQL treats query cancellation
            // and lock timeouts as ordinary errors that abort the block.
            Err(_) | Ok(StepResult::Interrupt | StepResult::Busy) => {
                if self.tx_tracking.as_ref().is_some_and(|t| {
                    matches!(t.role, TxRole::Commit | TxRole::Rollback) && !t.conn.get_auto_commit()
                }) {
                    return self.start_rollback(result, waker);
                }
                self.note_execution_error(was_in_tx);
            }
            _ => {}
        }
        result
    }

    fn start_rollback(
        &mut self,
        outcome: Result<StepResult>,
        waker: Option<&Waker>,
    ) -> Result<StepResult> {
        let t = self.tx_tracking.as_ref().unwrap();
        t.tx.abort();
        let mut stmt = match t.conn.prepare_sqlite("ROLLBACK") {
            Ok(stmt) => stmt,
            Err(error) => {
                return outcome.and(Err(error.into()));
            }
        };
        stmt.set_query_timeout_override(Some(None));
        self.rollback = Some(Box::new(RollbackExecution {
            stmt,
            outcome,
            io_completions: None,
        }));
        self.step_rollback(waker)
    }

    fn step_rollback(&mut self, waker: Option<&Waker>) -> Result<StepResult> {
        let rollback = self.rollback.as_mut().unwrap();
        let result = rollback.stmt.run_ignore_rows_nonblock();
        if let Ok(IOResult::IO(io)) = result {
            io.set_waker(waker);
            let result = if io.is_explicit_yield() {
                StepResult::Yield
            } else {
                StepResult::IO
            };
            rollback.io_completions = Some(io);
            return Ok(result);
        }
        let rollback = self.rollback.take().unwrap();
        let t = self.tx_tracking.as_ref().unwrap();
        match result {
            Ok(IOResult::Done(())) => {}
            Err(error) if matches!(*error, LimboError::NoActiveTransaction { .. }) => {}
            Err(error) => {
                t.tx.abort();
                return rollback.outcome.and(Err((*error).into()));
            }
            Ok(IOResult::IO(_)) => unreachable!(),
        }
        t.tx.transaction_ended();
        if matches!(rollback.outcome, Ok(StepResult::Done)) && t.role == TxRole::Commit {
            self.commit_became_rollback = true;
        }
        rollback.outcome
    }

    pub fn reset(&mut self) -> Result<()> {
        loop {
            match self.cleanup_nonblock()? {
                IOResult::Done(()) => break,
                IOResult::IO(io) => {
                    io.wait(self._io())?;
                }
            }
        }
        self.commit_became_rollback = false;
        self.inner.reset().map_err(Into::into)
    }

    /// Finish PostgreSQL deferred cleanup before resetting or dropping this
    /// statement. Resume after each returned completion until Done. This does
    /// not replace core statement reset, which remains synchronous.
    pub fn cleanup_nonblock(&mut self) -> Result<IOResult<()>> {
        if self.rollback.is_some() {
            match self.step_rollback(None) {
                Ok(StepResult::IO | StepResult::Yield | StepResult::Sleep { .. }) => {
                    return Ok(IOResult::IO(self.io_completions().unwrap()));
                }
                Ok(StepResult::Done) => {}
                outcome => {
                    if !self.tx_tracking.as_ref().unwrap().conn.get_auto_commit() {
                        return match outcome {
                            Err(error) => Err(error),
                            Ok(StepResult::Busy) => Err(LimboError::Busy.into()),
                            Ok(StepResult::Interrupt) => Err(LimboError::Interrupt.into()),
                            _ => unreachable!(),
                        };
                    }
                }
            }
        }
        match &mut self.deferred {
            Some(exec) => exec.cleanup_nonblock().map_err(Into::into),
            None => Ok(IOResult::Done(())),
        }
    }

    pub fn connection(&self) -> &Arc<Connection> {
        self.inner.get_connection()
    }

    pub fn bind_at(&mut self, index: NonZero<usize>, value: Value) -> Result<()> {
        self.inner.bind_at(index, value).map_err(Into::into)
    }

    pub fn run_ignore_rows(&mut self) -> Result<()> {
        turso_macros::funnel_bypass!(
            id = "pg-nonblocking-step",
            reason = "a blocking API for callers outside the nonblocking path",
            self.run_with_row_callback(|_| Ok(()))
        )
    }

    pub fn run_collect_rows(&mut self) -> Result<Vec<Vec<Value>>> {
        let mut rows = Vec::new();
        turso_macros::funnel_bypass!(
            id = "pg-nonblocking-step",
            reason = "a blocking API for callers outside the nonblocking path",
            self.run_with_row_callback(|row| {
                rows.push(row.get_values().cloned().collect());
                Ok(())
            })
        )?;
        Ok(rows)
    }

    pub fn run_with_row_callback(
        &mut self,
        mut callback: impl FnMut(&Row) -> Result<()>,
    ) -> Result<()> {
        loop {
            match self.step()? {
                StepResult::Done => return Ok(()),
                StepResult::Row => callback(self.row().expect("row should be present"))?,
                StepResult::IO | StepResult::Yield | StepResult::Sleep { .. } => {
                    self._io().step()?
                }
                StepResult::Interrupt => return Err(LimboError::Interrupt.into()),
                StepResult::Busy => return Err(LimboError::Busy.into()),
            }
        }
    }

    // The frontend runs on a path that must yield on I/O, so it runs
    // statements only through the *_nonblock methods. A blocking run helper
    // spins the I/O loop inside that path (PR 11194).
    #[turso_macros::funnel(
        id = "pg-nonblocking-step",
        bans = [
            "$S.run_ignore_rows()",
            "$S.run_collect_rows()",
            "$S.run_with_row_callback($$$)",
            "$S.run_one_step_blocking($$$)",
        ],
        scope = ["postgres/frontend/**/*.rs", "postgres/server/**/*.rs"],
        ignores = ["postgres/**/tests/**"],
    )]
    pub fn run_ignore_rows_nonblock(&mut self) -> Result<IOResult<()>> {
        self.run_with_row_callback_nonblock(|_| Ok(()))
    }

    #[turso_macros::funnel(id = "pg-nonblocking-step")]
    pub fn run_with_row_callback_nonblock(
        &mut self,
        mut callback: impl FnMut(&Row) -> Result<()>,
    ) -> Result<IOResult<()>> {
        loop {
            match self.step()? {
                StepResult::Done => return Ok(IOResult::Done(())),
                StepResult::Row => callback(self.row().expect("row should be present"))?,
                StepResult::IO | StepResult::Yield | StepResult::Sleep { .. } => {
                    let completions = self.io_completions().unwrap_or_else(|| {
                        turso_core::types::IOCompletions(turso_core::io::Completion::new_yield())
                    });
                    return Ok(IOResult::IO(completions));
                }
                StepResult::Interrupt => return Err(LimboError::Interrupt.into()),
                StepResult::Busy => return Err(LimboError::Busy.into()),
            }
        }
    }

    pub fn run_one_step_blocking(
        &mut self,
        mut pre_io: impl FnMut() -> Result<()>,
        mut post_io: impl FnMut() -> Result<()>,
    ) -> Result<Option<&Row>> {
        loop {
            match self.step()? {
                StepResult::Done => return Ok(None),
                StepResult::Row => return Ok(Some(self.row().expect("row should be present"))),
                StepResult::IO | StepResult::Yield | StepResult::Sleep { .. } => {
                    pre_io()?;
                    self._io().step()?;
                    post_io()?;
                }
                StepResult::Interrupt => return Err(LimboError::Interrupt.into()),
                StepResult::Busy => return Err(LimboError::Busy.into()),
            }
        }
    }

    /// Clone the completion handle while retaining it for statement cleanup.
    pub fn io_completions(&self) -> Option<turso_core::types::IOCompletions> {
        let io = if let Some(rollback) = &self.rollback {
            &rollback.io_completions
        } else if let Some(exec) = &self.deferred {
            &exec.io_completions
        } else {
            return self.inner.io_completions();
        };
        io.as_ref()
            .map(|io| turso_core::types::IOCompletions(io.0.clone()))
    }

    pub fn clear_bindings(&mut self) {
        self.inner.clear_bindings();
    }

    pub fn interrupt(&mut self) {
        if let Some(exec) = &mut self.deferred {
            exec.interrupted = true;
            return;
        }
        self.inner.interrupt();
    }

    pub fn set_query_timeout_override(&mut self, timeout: Option<Option<Duration>>) {
        self.inner.set_query_timeout_override(timeout);
    }

    pub fn reset_metrics(&mut self) {
        self.inner.reset_metrics();
    }

    pub fn reset_stmt_status(&mut self, counter: StatementStatusCounter) {
        self.inner.reset_stmt_status(counter);
    }

    pub fn reset_best_effort(&mut self) {
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.reset())) {
            Ok(Ok(())) => {}
            Ok(Err(error)) => tracing::error!("Failed to reset PostgreSQL statement: {error}"),
            Err(_) => tracing::error!("PostgreSQL statement reset panicked"),
        }
    }
}

impl std::ops::Deref for Statement {
    type Target = turso_core::Statement;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}
