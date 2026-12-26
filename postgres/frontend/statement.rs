use std::num::NonZero;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::task::Waker;
use std::time::Duration;

use turso_core::{
    ast, Connection, IOResult, LimboError, Row, StatementStatusCounter, StepResult, Value,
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
    /// A nested BEGIN is replaced by success and a warning in its
    /// post_run, as in PostgreSQL; an error that survives, like a rejected
    /// access-mode change, aborts the block like any other error.
    Begin,
    /// Ends an aborted block by rolling back; reports the ROLLBACK tag.
    Commit,
    /// Ends an aborted block by rolling back.
    Rollback,
    /// Allowed while aborted; success returns the block to normal.
    RollbackToSavepoint,
}

/// A WARNING that did not stop its statement. The server sends it as a NoticeResponse.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Warning {
    pub sqlstate: &'static str,
    pub message: &'static str,
}

/// Per-session transaction state that PostgreSQL keeps and Turso's core
/// does not: the aborted-block flag, whether the current transaction has
/// run its first query, the access mode saved by each savepoint, and the
/// warnings that the client did not take yet.
#[derive(Default)]
pub(crate) struct PgTxState {
    aborted: AtomicBool,
    query_started: AtomicBool,
    /// Access mode in force when each live savepoint was created, oldest
    /// first. PostgreSQL restores the saved mode when the subtransaction
    /// ends, through RELEASE or ROLLBACK TO.
    savepoint_modes: std::sync::Mutex<Vec<(String, bool)>>,
    warnings: std::sync::Mutex<Vec<Warning>>,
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

    pub(crate) fn warn(&self, warning: Warning) {
        self.warnings.lock().unwrap().push(warning);
    }

    pub(crate) fn take_warnings(&self) -> Vec<Warning> {
        std::mem::take(&mut *self.warnings.lock().unwrap())
    }

    pub(crate) fn transaction_began(&self) {
        self.query_started.store(false, Ordering::Relaxed);
        self.savepoint_modes.lock().unwrap().clear();
    }

    fn transaction_ended(&self) {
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

/// The arguments of an `EXECUTE`: a query that gives one row with the value of each
/// parameter, converted to the parameter's type. Port of `EvaluateParams` (prepare.c):
/// the query runs at the start of each run of the statement, and its values go to the
/// parameters of the prepared query.
struct ExecuteArguments {
    query: Box<Statement>,
    /// The parameter of the prepared query that each column of the row gives.
    parameters: Vec<NonZero<usize>>,
    row: Option<Vec<Value>>,
    /// Whether the values of this run are in the parameters.
    bound: bool,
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

/// The family a type OID belongs to, for [Statement::bind_binary_as_at]:
/// the representative OID of the family, or the OID itself for types in a
/// family of one (every array type but `text[]`'s kin, user types).
/// A declared type converts to the parameter's type only within a family.
fn oid_family(oid: u32) -> u32 {
    use crate::functions::lsyscache::*;
    match oid {
        // "char", name, text, bpchar, varchar
        18 | NAMEOID => TEXTOID,
        1042 | 1043 => TEXTOID,
        INT2OID | INT4OID | INT8OID | OIDOID => INT8OID,
        700 => FLOAT8OID,
        TIMESTAMPOID => TIMESTAMPTZOID,
        3802 => 114,
        other => other,
    }
}

pub struct Statement {
    result_kind: StatementResultKind,
    pub(crate) inner: turso_core::Statement,
    deferred: Option<Box<DeferredExecution>>,
    arguments: Option<ExecuteArguments>,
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
    /// Whether [`Statement::interrupt`] stopped the statement. A timeout also stops it, and
    /// PostgreSQL gives each cause its own message.
    canceled: bool,
    /// [turso_core::Statement::statement_times_at_compile], until the first run starts. None for
    /// a statement that was prepared in a transaction block.
    first_run_times: Option<turso_core::dialect::StatementTimes>,
}

impl Statement {
    pub(crate) fn new(inner: turso_core::Statement) -> Self {
        let first_run_times = inner
            .statement_times_at_compile()
            .filter(|_| inner.get_connection().get_auto_commit());
        Self {
            result_kind: StatementResultKind::Command,
            inner,
            deferred: None,
            arguments: None,
            rollback: None,
            tx_tracking: None,
            commit_became_rollback: false,
            executed_tag: None,
            post_run: None,
            marks_query_start: false,
            canceled: false,
            first_run_times,
        }
    }

    /// The error after `StepResult::Interrupt`: a cancel or a timeout.
    fn interrupt_error(&self) -> crate::Error {
        if self.canceled {
            LimboError::Interrupt.into()
        } else {
            crate::Error::statement_timeout()
        }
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

    /// Runs `query` at the start of each run, and gives the value in each column of its
    /// row to the parameter at the same position of `parameters`.
    pub(crate) fn with_execute_arguments(
        mut self,
        query: Statement,
        parameters: Vec<NonZero<usize>>,
    ) -> Self {
        self.arguments = Some(ExecuteArguments {
            query: Box::new(query),
            parameters,
            row: None,
            bound: false,
        });
        self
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

    /// Fails with 0A000 when the statement has a constant such as `'now'::timestamptz` whose
    /// value is not the one it gets in the transaction that starts at `transaction`. The client
    /// prepared the statement in that transaction, with `PREPARE` or a Parse message.
    // FIXME(pg-plancache): PostgreSQL analyzes the query at PREPARE or Parse, and keeps the
    // constant of that transaction until a change of the schema makes it analyze the query
    // again. tursopg keeps the text and prepares it again at EXECUTE, so it refuses the constant
    // in a later transaction. Keeping the prepared statement replaces this.
    pub fn check_constants_read_in(&self, transaction: turso_core::WallClockInstant) -> Result<()> {
        match self.inner.statement_times_at_compile() {
            Some(times) if times.transaction != transaction => {
                Err(crate::environment::unsupported(
                    "a prepared statement whose constant depends on the time of the transaction, such as 'now', is not supported in a later transaction",
                )
                .into())
            }
            _ => Ok(()),
        }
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
        match self.step_arguments(waker) {
            Ok(None) => {}
            Ok(Some(result)) => return self.finish_step(Ok(result), was_in_tx, waker),
            Err(error) => return self.finish_step(Err(error), was_in_tx, waker),
        }
        self.start_first_run();
        let result = match &mut self.deferred {
            Some(exec) => exec.step(&mut self.inner, waker),
            None => match waker {
                Some(waker) => self.inner.step_with_waker(waker),
                None => self.inner.step(),
            },
        }
        .map_err(|error| {
            crate::catalog::describe_violated_key(self.inner.get_connection(), error).into()
        });
        self.finish_step(result, was_in_tx, waker)
    }

    /// Gives the first run the time that `'now'` became, if the statement was prepared and runs
    /// in autocommit. The prepare and the first run are then one transaction, as Parse and
    /// Execute before Sync are in PostgreSQL: `SELECT 'now'::timestamptz = now()` is true.
    /// A later run is a new transaction. The constant keeps its value, and now() changes.
    fn start_first_run(&mut self) {
        if let Some(times) = self.first_run_times.take() {
            if self.inner.get_connection().get_auto_commit() {
                self.inner.set_statement_times(times);
            }
        }
    }

    /// Runs the query of the EXECUTE arguments, if the statement has one and this run has
    /// not bound its values. Returns None when the values are bound, or the result to give
    /// to the caller: I/O to wait for, or a stop.
    fn step_arguments(&mut self, waker: Option<&Waker>) -> Result<Option<StepResult>> {
        let Some(arguments) = self.arguments.as_mut().filter(|arguments| !arguments.bound) else {
            return Ok(None);
        };
        loop {
            let result = match waker {
                Some(waker) => arguments.query.step_with_waker(waker)?,
                None => arguments.query.step()?,
            };
            match result {
                StepResult::Row => {
                    let row = arguments.query.row().expect("a row after StepResult::Row");
                    assert!(
                        arguments.row.is_none(),
                        "a query without FROM gives one row"
                    );
                    arguments.row = Some(row.get_values().cloned().collect());
                }
                StepResult::Done => break,
                result @ (StepResult::IO
                | StepResult::Yield
                | StepResult::Sleep { .. }
                | StepResult::Interrupt
                | StepResult::Busy) => return Ok(Some(result)),
            }
        }
        let row = arguments
            .row
            .take()
            .expect("a query without FROM gives one row");
        for (&index, value) in arguments.parameters.iter().zip(row) {
            self.inner.bind_at(index, value)?;
        }
        arguments.bound = true;
        Ok(None)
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
        let rollback = turso_core::ast::Stmt::Rollback {
            tx_name: None,
            savepoint_name: None,
        };
        let mut stmt = match t.conn.prepare_ast_stmt(rollback) {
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
        self.canceled = false;
        if let Some(arguments) = &mut self.arguments {
            arguments.query.reset()?;
            arguments.row = None;
            arguments.bound = false;
        }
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
                            Ok(StepResult::Interrupt) => Err(self.interrupt_error()),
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

    /// Binds `value` to parameter `index`. In a typed statement, the value is first converted to
    /// the parameter's stored type ([crate::values::bound_value]). Untyped statements take it as
    /// is.
    pub fn bind_at(&mut self, index: NonZero<usize>, value: Value) -> Result<()> {
        let value = match self.parameter_type(index)? {
            Some(ty) => crate::values::bound_value(value, ty, self.connection())?,
            None => value,
        };
        self.inner.bind_at(index, value).map_err(Into::into)
    }

    /// Binds wire text `text` to parameter `index`, declared as
    /// `declared_oid`, converted to the type the statement gives the
    /// parameter. The declared type must not choose the parameter's type:
    /// another family's declared type is refused (see
    /// [Self::bind_binary_as_at]).
    pub fn bind_text_as_at(
        &mut self,
        index: NonZero<usize>,
        text: String,
        declared_oid: u32,
    ) -> Result<()> {
        self.check_declared_family(index, declared_oid)?;
        self.bind_at(index, Value::build_text(text))
    }

    /// Refuses a declared type of another family than the parameter's type.
    /// The declared type types the value's bytes, but it must not choose
    /// the parameter's type: where the statement gives the parameter a type
    /// of another family (an integer declared for a text parameter), refuse,
    /// as tursopg did before declared-type decoding existed. Within a
    /// family (varchar declared, text inferred) the bind converts.
    fn check_declared_family(&self, index: NonZero<usize>, declared_oid: u32) -> Result<()> {
        if let Some(ty) = self.parameter_type(index)? {
            if oid_family(declared_oid) != oid_family(ty.id.0) {
                return Err(crate::environment::unsupported(format!(
                    "parameter ${index} is declared with a type that is not the type that the statement gives it; this is not supported"
                ))
                .into());
            }
        }
        Ok(())
    }

    /// Binds wire binary `bytes` to parameter `index`, read by the receive function of the
    /// type the client declared for the parameter in Parse, then converted to the type the
    /// statement gives the parameter. This is what PostgreSQL does: the declared type types
    /// the parameter, so a client that declares the type of the value it sends (sqlx declares
    /// `varchar` for a `&str`, where the typer infers `text`) binds correctly even when the
    /// declared and inferred types differ.
    pub fn bind_binary_as_at(
        &mut self,
        index: NonZero<usize>,
        bytes: &[u8],
        declared_oid: u32,
    ) -> Result<()> {
        self.check_declared_family(index, declared_oid)?;
        let ty = ast::DialectType {
            id: ast::TypeId(declared_oid),
            modifier: ast::TypeMod(-1),
        };
        let value = crate::values::binary_value(bytes, ty, self.connection())?;
        self.bind_at(index, value)
    }

    /// Binds wire binary `bytes` to parameter `index`, read by the type's receive function.
    /// Fails for an untyped statement, because only a type names a receive function.
    pub fn bind_binary_at(&mut self, index: NonZero<usize>, bytes: &[u8]) -> Result<()> {
        let Some(ty) = self.parameter_type(index)? else {
            return Err(crate::environment::unsupported(format!(
                "parameter ${index} of a statement that gives it no type is not supported"
            ))
            .into());
        };
        let value = crate::values::binary_value(bytes, ty, self.connection())?;
        self.inner.bind_at(index, value).map_err(Into::into)
    }

    /// The type of parameter `index`, or None for an untyped statement. Fails with PostgreSQL's
    /// SQLSTATE for an index that the statement does not have.
    fn parameter_type(&self, index: NonZero<usize>) -> Result<Option<ast::DialectType>> {
        let Some(types) = self.inner.parameters().dialect_types() else {
            return Ok(None);
        };
        match types.get(index.get() - 1) {
            Some(ty) => Ok(Some(*ty)),
            None => Err(crate::error::sqlstate_error(
                turso_pg_catalog::errcodes::ERRCODE_PROTOCOL_VIOLATION,
                format!(
                    "bind supplies parameter ${index}, but the statement has {} parameters",
                    types.len()
                ),
                None,
            )
            .into()),
        }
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
                StepResult::Interrupt => return Err(self.interrupt_error()),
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
                StepResult::Interrupt => return Err(self.interrupt_error()),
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
                StepResult::Interrupt => return Err(self.interrupt_error()),
                StepResult::Busy => return Err(LimboError::Busy.into()),
            }
        }
    }

    /// Clone the completion handle while retaining it for statement cleanup.
    pub fn io_completions(&self) -> Option<turso_core::types::IOCompletions> {
        let io = if let Some(rollback) = &self.rollback {
            &rollback.io_completions
        } else if let Some(arguments) = self.arguments.as_ref().filter(|a| !a.bound) {
            return arguments.query.io_completions();
        } else if let Some(exec) = &self.deferred {
            &exec.io_completions
        } else {
            return self.inner.io_completions();
        };
        io.as_ref()
            .map(|io| turso_core::types::IOCompletions(io.0.clone()))
    }

    pub(crate) fn clear_bindings(&mut self) {
        self.inner.clear_bindings();
    }

    pub fn interrupt(&mut self) {
        self.canceled = true;
        if let Some(arguments) = &mut self.arguments {
            arguments.query.interrupt();
        }
        if let Some(exec) = &mut self.deferred {
            exec.interrupted = true;
            return;
        }
        self.inner.interrupt();
    }

    pub fn set_query_timeout_override(&mut self, timeout: Option<Option<Duration>>) {
        if let Some(arguments) = &mut self.arguments {
            arguments.query.set_query_timeout_override(timeout);
        }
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
