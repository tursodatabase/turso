use std::cell::Cell;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use turso_core::alloc::TryClone;
use turso_core::dialect::{Dialect, ScalarFuncContext};
use turso_core::function::ExternalFunc;
use turso_core::namespace::NamespaceId;
use turso_core::native_ext::*;
use turso_core::security::roles::SessionRole;
use turso_core::sync::{Arc, Mutex};
use turso_core::types::{AggContext, ExternalAggState, IOCompletions, IOResultOr};
use turso_core::{
    CollationSeq, Completion, ConnectOpts, Connection, Database, IOResult, LimboError, MemoryIO,
    Numeric, OpenOptions, Register, Result, Statement, StepResult, Value,
};
use turso_ext::{ConstraintOp, ResultCode, VTabCursor, VTabModule, VTable};
use turso_sqlite::SqliteDialect;

#[test]
fn native_nan_results_are_null_before_sql_consumes_them() {
    let conn = connection(
        OpenOptions::new(Arc::new(SqliteDialect))
            .extension_function(
                ExternalFunc::new_native_scalar(
                    "raw_nan".into(),
                    FunctionArity::Exact(0),
                    false,
                    RawNan,
                )
                .unwrap(),
            )
            .extension_function(
                ExternalFunc::new_native_scalar(
                    "typed_nan".into(),
                    FunctionArity::Exact(0),
                    false,
                    TypedNan,
                )
                .unwrap(),
            ),
    );
    assert_eq!(
        conn.prepare("SELECT raw_nan() IS NULL, typed_nan() IS NULL, coalesce(abs(raw_nan()), 7)")
            .unwrap()
            .run_collect_rows()
            .unwrap(),
        vec![vec![
            Value::from_i64(1),
            Value::from_i64(1),
            Value::from_i64(7)
        ]]
    );
    conn.execute("CREATE TABLE t(x)").unwrap();
    conn.execute("CREATE INDEX t_x ON t(x)").unwrap();
    conn.execute("INSERT INTO t VALUES (raw_nan()), (typed_nan())")
        .unwrap();
    assert_eq!(
        conn.prepare("SELECT count(*) FROM t INDEXED BY t_x WHERE x IS NULL")
            .unwrap()
            .run_collect_rows()
            .unwrap(),
        vec![vec![Value::from_i64(2)]]
    );
    conn.execute("DELETE FROM t WHERE x IS NULL").unwrap();
    assert_eq!(
        conn.prepare("PRAGMA integrity_check")
            .unwrap()
            .run_collect_rows()
            .unwrap(),
        vec![vec![Value::build_text("ok")]]
    );
}

#[derive(Debug, Clone, Copy)]
struct RawNan;
impl ScalarFunction for RawNan {
    type Call = Self;
    fn create_call(&self) -> Result<Self> {
        Ok(*self)
    }
}
impl ScalarCall for RawNan {
    type Output = Value;
    fn step(&mut self, _context: &ScalarFuncContext<'_>, _args: &[Register]) -> IOResultOr<Value> {
        Ok(IOResult::Done(Value::Numeric(Numeric::Float(
            turso_core::Double::new(f64::NAN),
        ))))
    }
}

#[derive(Debug, Clone, Copy)]
struct TypedNan;
impl ScalarFunction for TypedNan {
    type Call = Self;
    fn create_call(&self) -> Result<Self> {
        Ok(*self)
    }
}
impl ScalarCall for TypedNan {
    type Output = f64;
    fn step(&mut self, _context: &ScalarFuncContext<'_>, _args: &[Register]) -> IOResultOr<f64> {
        Ok(IOResult::Done(f64::NAN))
    }
}

#[test]
fn native_scalar_accepts_only_declared_argument_counts() {
    for arity in [
        FunctionArity::OneOf(&[]),
        FunctionArity::Exact(usize::MAX),
        FunctionArity::OneOf(&[1, usize::MAX]),
    ] {
        assert!(matches!(
            ExternalFunc::new_native_scalar("invalid".into(), arity, false, NullToNine),
            Err(LimboError::InvalidArgument(_))
        ));
    }
    let conn = connection(
        OpenOptions::new(Arc::new(SqliteDialect)).extension_function(
            ExternalFunc::new_native_scalar(
                "null_to_nine".into(),
                FunctionArity::OneOf(&[1, 3]),
                false,
                NullToNine,
            )
            .unwrap(),
        ),
    );
    for sql in [
        "SELECT null_to_nine(NULL)",
        "SELECT null_to_nine(NULL, 2, 3)",
    ] {
        assert_eq!(
            conn.prepare(sql).unwrap().run_collect_rows().unwrap(),
            vec![vec![Value::from_i64(9)]]
        );
    }
    for sql in [
        "SELECT null_to_nine()",
        "SELECT null_to_nine(NULL, 2)",
        "SELECT null_to_nine(NULL, 2, 3, 4)",
    ] {
        assert!(conn.prepare(sql).is_err(), "{sql}");
    }
    let mut signatures = conn
        .get_syms_functions()
        .into_iter()
        .filter(|(name, _, _, _)| name == "null_to_nine")
        .collect::<Vec<_>>();
    signatures.sort();
    assert_eq!(
        signatures,
        vec![
            ("null_to_nine".into(), false, 1, false),
            ("null_to_nine".into(), false, 3, false)
        ]
    );
}

#[test]
fn native_scalar_returning_i64_can_be_called_in_a_strict_check_constraint() {
    let conn = connection(
        OpenOptions::new(Arc::new(SqliteDialect))
            .extension_function(
                ExternalFunc::new_native_scalar(
                    "typed_nine".into(),
                    FunctionArity::Exact(1),
                    true,
                    Nine,
                )
                .unwrap(),
            )
            .extension_function(
                ExternalFunc::new_native_scalar(
                    "untyped_nine".into(),
                    FunctionArity::Exact(1),
                    true,
                    NullToNine,
                )
                .unwrap(),
            ),
    );

    conn.execute("CREATE TABLE typed (x INTEGER CHECK (x = typed_nine(NULL))) STRICT")
        .unwrap();
    conn.execute("INSERT INTO typed VALUES (9)").unwrap();
    assert!(conn.execute("INSERT INTO typed VALUES (8)").is_err());
    assert!(conn
        .execute("CREATE TABLE untyped (x INTEGER CHECK (x = untyped_nine(NULL))) STRICT")
        .is_err());
}

#[test]
fn native_scalar_borrows_the_same_registers_across_io() {
    let conn = connection(OpenOptions::new(Arc::new(SqliteDialect)));
    let args = [
        Register::Value(Value::from_i64(7)),
        Register::Value(Value::from_i64(3)),
    ];
    let queue = Arc::new(Mutex::new(Vec::new()));
    let function = ExternalFunc::new_native_scalar(
        "register_probe".into(),
        FunctionArity::Exact(2),
        false,
        RegisterProbe {
            args_address: args.as_ptr() as usize,
            queue: queue.clone(),
        },
    )
    .unwrap();
    let mut state = turso_core::native_ext::ExtensionState::None;
    let io = MemoryIO::new();
    let statement_times = Cell::new(None);
    let context = ScalarFuncContext {
        connection: &conn,
        io: &io,
        clock: &io,
        statement_times: &statement_times,
        collation: &CollationSeq::BINARY,
        pure_call: None,
    };
    let value = finish(&queue, || {
        function.func.call_scalar(&mut state, &context, &args)
    });
    assert_eq!(value, Value::from_i64(73));
    assert!(matches!(
        state,
        turso_core::native_ext::ExtensionState::None
    ));
}

#[test]
fn trigger_sees_the_start_time_of_the_statement_that_fires_it() {
    let conn = statement_micros_connection();
    conn.execute("CREATE TABLE src(x INTEGER)").unwrap();
    conn.execute("CREATE TABLE log(t INTEGER)").unwrap();
    conn.execute(
        "CREATE TRIGGER src_insert AFTER INSERT ON src BEGIN \
         INSERT INTO log VALUES (statement_micros()); END",
    )
    .unwrap();
    conn.execute("INSERT INTO src SELECT statement_micros() FROM generate_series(1, 1000)")
        .unwrap();
    assert_eq!(
        conn.prepare(
            "SELECT count(DISTINCT t) FROM (SELECT x AS t FROM src UNION ALL SELECT t FROM log)"
        )
        .unwrap()
        .run_collect_rows()
        .unwrap(),
        vec![vec![Value::from_i64(1)]]
    );
}

#[test]
fn transaction_started_without_begin_has_a_start_time() {
    let starts: [fn(&Arc<Connection>); 2] = [
        |conn| conn.execute("SAVEPOINT s").unwrap(),
        |conn| conn.wal_insert_begin().unwrap(),
    ];
    for start in starts {
        let conn = statement_micros_connection();
        start(&conn);
        assert_eq!(
            conn.prepare("SELECT statement_micros() > 0")
                .unwrap()
                .run_collect_rows()
                .unwrap(),
            vec![vec![Value::from_i64(1)]]
        );
    }
}

fn statement_micros_connection() -> Arc<Connection> {
    connection(
        OpenOptions::new(Arc::new(SqliteDialect)).extension_function(
            ExternalFunc::new_native_scalar(
                "statement_micros".into(),
                FunctionArity::Exact(0),
                false,
                StatementMicros,
            )
            .unwrap(),
        ),
    )
}

#[test]
fn native_scalar_receives_each_executing_connection() {
    let conn = connection(
        OpenOptions::new(Arc::new(SqliteDialect)).extension_function(
            ExternalFunc::new_native_scalar(
                "connection_changes".into(),
                FunctionArity::Exact(1),
                false,
                ConnectionChanges,
            )
            .unwrap(),
        ),
    );
    let other = conn
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    conn.execute("CREATE TABLE t(x)").unwrap();
    conn.execute("INSERT INTO t VALUES (1), (2), (3)").unwrap();
    other.execute("INSERT INTO t VALUES (4)").unwrap();
    for (connection, expected) in [(&conn, 37), (&other, 17)] {
        assert_eq!(
            connection
                .prepare("SELECT connection_changes(7)")
                .unwrap()
                .run_collect_rows()
                .unwrap(),
            vec![vec![Value::from_i64(expected)]]
        );
    }
}

#[test]
fn native_scalar_connection_context_survives_io_and_helper_queries() {
    let queue = Arc::new(Mutex::new(Vec::new()));
    let plain = connection(
        OpenOptions::new(Arc::new(SqliteDialect)).extension_function(
            ExternalFunc::new_native_scalar(
                "connection_context_read".into(),
                FunctionArity::Exact(1),
                false,
                ConnectionContextRead {
                    queue: queue.clone(),
                },
            )
            .unwrap(),
        ),
    );
    let context = Arc::new(AtomicI64::new(7));
    let first = plain
        .db
        .connect_with_context(
            turso_core::ConnectOpts::new(SessionRole::Superuser),
            context.clone(),
        )
        .unwrap();
    let second = plain
        .db
        .connect_with_context(
            turso_core::ConnectOpts::new(SessionRole::Superuser),
            Arc::new(AtomicI64::new(19)),
        )
        .unwrap();
    let mut statement = first.prepare("SELECT connection_context_read(1)").unwrap();
    assert!(matches!(statement.step().unwrap(), StepResult::IO));
    context.store(13, Ordering::SeqCst);
    assert_eq!(
        collect(&mut statement, &queue),
        vec![vec![Value::from_i64(16)]]
    );
    statement.reset().unwrap();
    context.store(17, Ordering::SeqCst);
    assert_eq!(
        collect(&mut statement, &queue),
        vec![vec![Value::from_i64(20)]]
    );
    assert_eq!(
        collect(
            &mut second.prepare("SELECT connection_context_read(1)").unwrap(),
            &queue
        ),
        vec![vec![Value::from_i64(22)]]
    );
    assert!(!first.is_nested_stmt());
    assert!(!second.is_nested_stmt());
    let error = plain
        .prepare("SELECT connection_context_read(0)")
        .unwrap()
        .run_collect_rows()
        .unwrap_err();
    assert!(matches!(error, LimboError::ExtensionError(_)));
}

#[derive(Debug)]
struct ConnectionContextRead {
    queue: Arc<Mutex<Vec<Completion>>>,
}

impl ScalarFunction for ConnectionContextRead {
    type Call = ConnectionContextCall;

    fn create_call(&self) -> Result<Self::Call> {
        Ok(ConnectionContextCall {
            statement: None,
            total: 0,
            gate: Gate::new(self.queue.clone()),
        })
    }
}

struct ConnectionContextCall {
    statement: Option<Statement>,
    total: i64,
    gate: Gate,
}

impl ScalarCall for ConnectionContextCall {
    type Output = Value;

    fn step(&mut self, context: &ScalarFuncContext<'_>, args: &[Register]) -> IOResultOr<Value> {
        if integer(args[0].get_value()) == 0 {
            let counter = context.connection.context::<AtomicI64>().ok_or_else(|| {
                LimboError::ExtensionError("connection context is required".into())
            })?;
            return Ok(IOResult::Done(Value::from_i64(
                counter.load(Ordering::SeqCst),
            )));
        }
        if self.statement.is_none() {
            self.statement = Some(
                context
                    .connection
                    .prepare_internal("SELECT connection_context_read(0) + 3")?,
            );
        }
        if let Some(io) = self.gate.wait() {
            return Ok(IOResult::IO(io));
        }
        turso_core::return_if_io!(self
            .statement
            .as_mut()
            .unwrap()
            .run_with_row_callback_nonblock(|row| {
                self.total += integer(row.get_value(0));
                Ok(())
            }));
        Ok(IOResult::Done(Value::from_i64(self.total)))
    }
}

#[test]
fn native_scalar_preserves_unmatched_outer_join_rows() {
    let conn = connection(
        OpenOptions::new(Arc::new(SqliteDialect)).extension_function(
            ExternalFunc::new_native_scalar(
                "null_to_nine".into(),
                FunctionArity::Exact(1),
                false,
                NullToNine,
            )
            .unwrap(),
        ),
    );
    conn.execute("CREATE TABLE lhs (id INTEGER)").unwrap();
    conn.execute("CREATE TABLE rhs (id INTEGER, value INTEGER)")
        .unwrap();
    conn.execute("INSERT INTO lhs VALUES (1), (2)").unwrap();
    conn.execute("INSERT INTO rhs VALUES (1, 0)").unwrap();
    let rows = conn
        .prepare(
            "SELECT lhs.id FROM lhs LEFT JOIN rhs ON rhs.id = lhs.id \
         WHERE null_to_nine(rhs.value) = 9 ORDER BY lhs.id",
        )
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(rows, vec![vec![Value::from_i64(2)]]);
}

#[test]
fn native_scalar_helper_queries_resume_with_independent_call_state() {
    let queue = Arc::new(Mutex::new(Vec::new()));
    let conn = connection(
        OpenOptions::new(Arc::new(SqliteDialect)).extension_function(
            ExternalFunc::new_native_scalar(
                "nested_sum".into(),
                FunctionArity::Exact(1),
                false,
                NestedSum {
                    queue: queue.clone(),
                },
            )
            .unwrap(),
        ),
    );
    conn.execute("CREATE TABLE input_values(x)").unwrap();
    conn.execute("INSERT INTO input_values VALUES (2), (13), (19)")
        .unwrap();
    let mut statement = conn
        .prepare("SELECT nested_sum(5), nested_sum(11)")
        .unwrap();
    for _ in 0..2 {
        assert_eq!(
            collect(&mut statement, &queue),
            vec![vec![Value::from_i64(39), Value::from_i64(45)]]
        );
        assert!(!conn.is_nested_stmt());
        statement.reset().unwrap();
    }
}

#[test]
fn native_scalar_helper_queries_release_nested_trigger_state_on_cancellation() {
    for mode in ["wal", "mvcc"] {
        for explicit in [false, true] {
            for cancellation in ["reset", "drop", "error", "io_error", "interrupt"] {
                let queue = Arc::new(Mutex::new(Vec::new()));
                let conn = connection(
                    OpenOptions::new(Arc::new(SqliteDialect)).extension_function(
                        ExternalFunc::new_native_scalar(
                            "nested_sum".into(),
                            FunctionArity::Exact(1),
                            false,
                            NestedSum {
                                queue: queue.clone(),
                            },
                        )
                        .unwrap(),
                    ),
                );
                conn.execute(format!("PRAGMA journal_mode = {mode}"))
                    .unwrap();
                conn.execute("CREATE TABLE input_values(x)").unwrap();
                conn.execute("INSERT INTO input_values VALUES (2), (13), (19)")
                    .unwrap();
                conn.execute("CREATE TABLE parent(id INTEGER PRIMARY KEY)")
                    .unwrap();
                conn.execute("CREATE TABLE child(id INTEGER PRIMARY KEY)")
                    .unwrap();
                conn.execute("CREATE TABLE audit(id INTEGER PRIMARY KEY)")
                    .unwrap();
                conn.execute("INSERT INTO audit VALUES (501), (502)")
                    .unwrap();
                let offset = if cancellation == "error" { -7 } else { 5 };
                conn.execute(format!(
                    "CREATE TRIGGER child_insert AFTER INSERT ON child BEGIN \
                     INSERT INTO audit VALUES (97); SELECT nested_sum({offset}); END"
                ))
                .unwrap();
                conn.execute(
                    "CREATE TRIGGER parent_insert AFTER INSERT ON parent BEGIN \
                     INSERT INTO child VALUES (NEW.id + 20); END",
                )
                .unwrap();
                if explicit {
                    conn.execute("BEGIN").unwrap();
                    conn.execute("INSERT INTO audit VALUES (503)").unwrap();
                }
                let mut statement = conn.prepare("INSERT INTO parent VALUES (7)").unwrap();
                assert!(matches!(statement.step().unwrap(), StepResult::IO));
                assert!(conn.is_nested_stmt());
                match cancellation {
                    "reset" => statement.reset().unwrap(),
                    "drop" => drop(statement),
                    "error" => {
                        let mut result = statement.step();
                        for _ in 0..20 {
                            if !matches!(result, Ok(StepResult::IO)) {
                                break;
                            }
                            for completion in queue.lock().drain(..) {
                                completion.complete(0);
                            }
                            result = statement.step();
                        }
                        assert!(result.unwrap_err().to_string().contains("negative offset"));
                    }
                    "io_error" => {
                        queue
                            .lock()
                            .pop()
                            .unwrap()
                            .error(turso_core::CompletionError::Aborted);
                        assert!(matches!(
                            statement.step().unwrap_err(),
                            LimboError::CompletionError(turso_core::CompletionError::Aborted)
                        ));
                    }
                    "interrupt" => {
                        conn.interrupt();
                        let mut result = statement.step();
                        for _ in 0..20 {
                            if !matches!(result, Ok(StepResult::IO)) {
                                break;
                            }
                            for completion in queue.lock().drain(..) {
                                completion.complete(0);
                            }
                            result = statement.step();
                        }
                        assert!(
                            matches!(
                                result,
                                Ok(StepResult::Interrupt) | Err(LimboError::Interrupt)
                            ),
                            "{result:?}"
                        );
                        statement.reset().unwrap();
                    }
                    _ => unreachable!(),
                }
                assert!(!conn.is_nested_stmt(), "{mode}: {explicit}: {cancellation}");
                assert!(conn.executing_triggers.is_empty());
                // An I/O error rolls back the whole transaction, like SQLite
                // on SQLITE_IOERR, so the explicit transaction (and its 503
                // row) is already gone and COMMIT has nothing to commit.
                let tx_survived = explicit && cancellation != "io_error";
                if explicit {
                    let commit = conn.execute("COMMIT");
                    assert_eq!(
                        commit.is_ok(),
                        tx_survived,
                        "{mode}: {explicit}: {cancellation}: {commit:?}"
                    );
                }
                conn.execute("INSERT INTO audit VALUES (504)").unwrap();
                let other = conn
                    .db
                    .connect(ConnectOpts::new(SessionRole::Superuser))
                    .unwrap();
                for table in ["parent", "child"] {
                    assert!(other
                        .prepare(format!("SELECT id FROM {table}"))
                        .unwrap()
                        .run_collect_rows()
                        .unwrap()
                        .is_empty());
                }
                let mut expected = vec![vec![Value::from_i64(501)], vec![Value::from_i64(502)]];
                if tx_survived {
                    expected.push(vec![Value::from_i64(503)]);
                }
                expected.push(vec![Value::from_i64(504)]);
                assert_eq!(
                    other
                        .prepare("SELECT id FROM audit ORDER BY id")
                        .unwrap()
                        .run_collect_rows()
                        .unwrap(),
                    expected
                );
            }
        }
    }
}

#[test]
fn io_error_in_a_read_statement_rolls_back_the_transaction() {
    // An I/O error may come from a cache spill of pages dirtied by earlier
    // statements in the transaction, so even a failing read-only statement
    // cannot vouch for the transaction's state: the whole transaction rolls
    // back, like SQLite on SQLITE_IOERR.
    for mode in ["wal", "mvcc"] {
        let queue = Arc::new(Mutex::new(Vec::new()));
        let conn = connection(
            OpenOptions::new(Arc::new(SqliteDialect)).extension_function(
                ExternalFunc::new_native_scalar(
                    "gated_seven".into(),
                    FunctionArity::Exact(1),
                    false,
                    GatedSeven {
                        queue: queue.clone(),
                    },
                )
                .unwrap(),
            ),
        );
        conn.execute(format!("PRAGMA journal_mode = {mode}"))
            .unwrap();
        conn.execute("CREATE TABLE t (x)").unwrap();
        conn.execute("BEGIN").unwrap();
        conn.execute("INSERT INTO t VALUES (1)").unwrap();
        let mut stmt = conn.prepare("SELECT gated_seven(x) FROM t").unwrap();
        assert!(matches!(stmt.step().unwrap(), StepResult::IO), "{mode}");
        queue
            .lock()
            .pop()
            .unwrap()
            .error(turso_core::CompletionError::Aborted);
        assert!(
            matches!(
                stmt.step().unwrap_err(),
                LimboError::CompletionError(turso_core::CompletionError::Aborted)
            ),
            "{mode}"
        );
        assert!(
            conn.get_auto_commit(),
            "{mode}: an I/O error must roll back the whole transaction"
        );
        drop(stmt);
        assert!(conn.execute("COMMIT").is_err(), "{mode}");
        let mut count = conn.prepare("SELECT count(*) FROM t").unwrap();
        assert_eq!(
            collect(&mut count, &queue),
            vec![vec![Value::from_i64(0)]],
            "{mode}: nothing from the rolled-back transaction may survive"
        );
    }
}

#[derive(Debug)]
struct GatedSeven {
    queue: Arc<Mutex<Vec<Completion>>>,
}

impl ScalarFunction for GatedSeven {
    type Call = GatedSevenCall;

    fn create_call(&self) -> Result<Self::Call> {
        Ok(GatedSevenCall {
            gate: Gate::new(self.queue.clone()),
        })
    }
}

struct GatedSevenCall {
    gate: Gate,
}

impl ScalarCall for GatedSevenCall {
    type Output = Value;

    fn step(&mut self, _context: &ScalarFuncContext<'_>, _args: &[Register]) -> IOResultOr<Value> {
        if let Some(io) = self.gate.wait() {
            return Ok(IOResult::IO(io));
        }
        Ok(IOResult::Done(Value::from_i64(7)))
    }
}

#[derive(Debug)]
struct RegisterProbe {
    args_address: usize,
    queue: Arc<Mutex<Vec<Completion>>>,
}

impl ScalarFunction for RegisterProbe {
    type Call = RegisterProbeCall;

    fn create_call(&self) -> Result<Self::Call> {
        Ok(RegisterProbeCall {
            args_address: self.args_address,
            gate: Gate::new(self.queue.clone()),
        })
    }
}

struct RegisterProbeCall {
    args_address: usize,
    gate: Gate,
}

impl ScalarCall for RegisterProbeCall {
    type Output = Value;

    fn step(&mut self, _context: &ScalarFuncContext<'_>, args: &[Register]) -> IOResultOr<Value> {
        assert_eq!(args.as_ptr() as usize, self.args_address);
        if let Some(io) = self.gate.wait() {
            return Ok(IOResult::IO(io));
        }
        Ok(IOResult::Done(Value::from_i64(
            integer(args[0].get_value()) * 10 + integer(args[1].get_value()),
        )))
    }
}

#[derive(Debug)]
struct ConnectionChanges;

impl ScalarFunction for ConnectionChanges {
    type Call = Self;

    fn create_call(&self) -> Result<Self::Call> {
        Ok(Self)
    }
}

impl ScalarCall for ConnectionChanges {
    type Output = Value;

    fn step(&mut self, context: &ScalarFuncContext<'_>, args: &[Register]) -> IOResultOr<Value> {
        Ok(IOResult::Done(Value::from_i64(
            context.connection.changes() * 10 + integer(args[0].get_value()),
        )))
    }
}

/// When the calling statement started, in microseconds since 1970.
#[derive(Debug, Clone, Copy)]
struct StatementMicros;

impl ScalarFunction for StatementMicros {
    type Call = Self;

    fn create_call(&self) -> Result<Self::Call> {
        Ok(*self)
    }
}

impl ScalarCall for StatementMicros {
    type Output = i64;

    fn step(&mut self, context: &ScalarFuncContext<'_>, _args: &[Register]) -> IOResultOr<i64> {
        let start = context.statement_times().statement;
        Ok(IOResult::Done(
            start.secs * 1_000_000 + i64::from(start.micros),
        ))
    }
}

#[derive(Debug, Clone, Copy)]
struct Nine;

impl ScalarFunction for Nine {
    type Call = Self;

    fn create_call(&self) -> Result<Self::Call> {
        Ok(*self)
    }
}

impl ScalarCall for Nine {
    type Output = i64;

    fn step(&mut self, _context: &ScalarFuncContext<'_>, _args: &[Register]) -> IOResultOr<i64> {
        Ok(IOResult::Done(9))
    }
}

#[derive(Debug)]
struct NullToNine;

impl ScalarFunction for NullToNine {
    type Call = NullToNineCall;

    fn create_call(&self) -> Result<Self::Call> {
        Ok(NullToNineCall)
    }
}

struct NullToNineCall;

impl ScalarCall for NullToNineCall {
    type Output = Value;

    fn step(&mut self, _context: &ScalarFuncContext<'_>, args: &[Register]) -> IOResultOr<Value> {
        Ok(IOResult::Done(match args[0].get_value() {
            Value::Null => Value::from_i64(9),
            value => value.clone(),
        }))
    }
}

#[test]
fn extension_constructors_validate_argument_counts() {
    for (argc, valid) in [(-2, false), (-1, true), (0, true), (2, true)] {
        let queue = Arc::new(Mutex::new(Vec::new()));
        let functions = [
            ExternalFunc::new_scalar("c_double".into(), argc, true, 0, c_double, None, None, None),
            ExternalFunc::new_aggregate(
                "c_aggregate".into(),
                argc,
                0,
                (
                    unused_aggregate_init,
                    unused_aggregate_step,
                    unused_aggregate_finalize,
                ),
                None,
                None,
                None,
            ),
            ExternalFunc::new_native_scalar(
                "delayed".into(),
                match argc {
                    -1 => FunctionArity::Variadic,
                    count => FunctionArity::Exact(count as usize),
                },
                false,
                DelayedScalar {
                    queue: queue.clone(),
                    created: Arc::new(AtomicUsize::new(0)),
                    dropped: Arc::new(AtomicUsize::new(0)),
                },
            ),
            ExternalFunc::new_native_aggregate(
                "weighted".into(),
                argc,
                WeightedSum {
                    queue,
                    created: Arc::new(AtomicUsize::new(0)),
                },
            ),
        ];
        for result in functions {
            if valid {
                let function = result.unwrap();
                assert_eq!(function.func.arg_counts(), vec![argc]);
                let options =
                    OpenOptions::new(Arc::new(SqliteDialect)).extension_function(function);
                assert_eq!(options.native_extensions.functions.len(), 1);
                assert_eq!(
                    options.native_extensions.functions[0].func.arg_counts(),
                    vec![argc]
                );
            } else {
                assert!(matches!(result, Err(LimboError::InvalidArgument(_))));
            }
        }
    }
}

#[test]
fn rejected_c_functions_leave_context_ownership_with_the_caller() {
    let conn = connection(OpenOptions::new(Arc::new(SqliteDialect)));
    let api = unsafe { conn._build_turso_ext() };
    let name = std::ffi::CString::new("rejected").unwrap();
    let function_count = conn.syms.read().functions.len();
    for aggregate in [false, true] {
        for register in [false, true] {
            let drops = Arc::new(AtomicUsize::new(0));
            let context = Box::into_raw(Box::new(drops.clone())) as usize;
            if register {
                let code = unsafe {
                    if aggregate {
                        (api.register_aggregate_function)(
                            api.ctx,
                            name.as_ptr(),
                            -2,
                            context,
                            unused_aggregate_init,
                            unused_aggregate_step,
                            unused_aggregate_finalize,
                            Some(drop_context),
                            None,
                            None,
                        )
                    } else {
                        (api.register_scalar_function)(
                            api.ctx,
                            name.as_ptr(),
                            -2,
                            false,
                            context,
                            c_double,
                            Some(drop_context),
                            None,
                        )
                    }
                };
                assert_eq!(code, ResultCode::InvalidArgs);
                assert_eq!(conn.syms.read().functions.len(), function_count);
            } else {
                let result = if aggregate {
                    ExternalFunc::new_aggregate(
                        "rejected".into(),
                        -2,
                        context,
                        (
                            unused_aggregate_init,
                            unused_aggregate_step,
                            unused_aggregate_finalize,
                        ),
                        Some(drop_context),
                        None,
                        None,
                    )
                } else {
                    ExternalFunc::new_scalar(
                        "rejected".into(),
                        -2,
                        false,
                        context,
                        c_double,
                        Some(drop_context),
                        None,
                        None,
                    )
                };
                assert!(matches!(result, Err(LimboError::InvalidArgument(_))));
            }
            assert_eq!(drops.load(Ordering::SeqCst), 0);
            unsafe { drop_context(context) };
            assert_eq!(drops.load(Ordering::SeqCst), 1);
        }
    }
    unsafe { conn._free_extension_ctx(api) };

    unsafe extern "C" fn drop_context(context: usize) {
        let drops = unsafe { Box::from_raw(context as *mut Arc<AtomicUsize>) };
        drops.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn scalar_calls_resume_independently_and_create_once() {
    let queue = Arc::new(Mutex::new(Vec::new()));
    let created = Arc::new(AtomicUsize::new(0));
    let dropped = Arc::new(AtomicUsize::new(0));
    let conn = connection(
        OpenOptions::new(Arc::new(SqliteDialect)).extension_function(
            ExternalFunc::new_native_scalar(
                "DeLaYeD".into(),
                FunctionArity::Exact(2),
                false,
                DelayedScalar {
                    queue: queue.clone(),
                    created: created.clone(),
                    dropped: dropped.clone(),
                },
            )
            .unwrap(),
        ),
    );
    let mut first = conn.prepare("SELECT delayed(7, 3)").unwrap();
    let other = conn
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let mut second = other.prepare("SELECT delayed(2, 9)").unwrap();
    assert!(matches!(first.step().unwrap(), StepResult::IO));
    assert!(matches!(second.step().unwrap(), StepResult::IO));
    assert!(matches!(first.step().unwrap(), StepResult::IO));
    assert_eq!(created.load(Ordering::SeqCst), 2);
    assert_eq!(queue.lock().len(), 2);
    assert_eq!(
        collect(&mut second, &queue),
        vec![vec![Value::from_i64(29)]]
    );
    assert_eq!(collect(&mut first, &queue), vec![vec![Value::from_i64(73)]]);
    assert_eq!(created.load(Ordering::SeqCst), 2);
    assert_eq!(dropped.load(Ordering::SeqCst), 2);
}

#[test]
fn resetting_a_pending_scalar_drops_it_and_starts_a_new_call() {
    let queue = Arc::new(Mutex::new(Vec::new()));
    let created = Arc::new(AtomicUsize::new(0));
    let dropped = Arc::new(AtomicUsize::new(0));
    let conn = connection(
        OpenOptions::new(Arc::new(SqliteDialect)).extension_function(
            ExternalFunc::new_native_scalar(
                "delayed".into(),
                FunctionArity::Exact(2),
                false,
                DelayedScalar {
                    queue: queue.clone(),
                    created: created.clone(),
                    dropped: dropped.clone(),
                },
            )
            .unwrap(),
        ),
    );
    let mut stmt = conn.prepare("SELECT delayed(4, 1)").unwrap();
    assert!(matches!(stmt.step().unwrap(), StepResult::IO));
    stmt.reset().unwrap();
    assert_eq!(dropped.load(Ordering::SeqCst), 1);
    assert_eq!(collect(&mut stmt, &queue), vec![vec![Value::from_i64(41)]]);
    assert_eq!(created.load(Ordering::SeqCst), 2);
    assert_eq!(dropped.load(Ordering::SeqCst), 2);
}

#[test]
fn scalar_error_after_io_drops_the_call_and_preserves_the_error() {
    let queue = Arc::new(Mutex::new(Vec::new()));
    let dropped = Arc::new(AtomicUsize::new(0));
    let conn = connection(
        OpenOptions::new(Arc::new(SqliteDialect)).extension_function(
            ExternalFunc::new_native_scalar(
                "delayed".into(),
                FunctionArity::Exact(2),
                false,
                DelayedScalar {
                    queue: queue.clone(),
                    created: Arc::new(AtomicUsize::new(0)),
                    dropped: dropped.clone(),
                },
            )
            .unwrap(),
        ),
    );
    let mut stmt = conn.prepare("SELECT delayed(-1, 8)").unwrap();
    assert!(matches!(stmt.step().unwrap(), StepResult::IO));
    queue.lock().pop().unwrap().complete(0);
    assert!(matches!(stmt.step().unwrap(), StepResult::IO));
    queue.lock().pop().unwrap().complete(0);
    let error = stmt.step().unwrap_err();
    assert!(error.to_string().contains("negative first argument"));
    assert_eq!(dropped.load(Ordering::SeqCst), 1);
}

#[test]
fn failed_completion_releases_the_pending_scalar() {
    let queue = Arc::new(Mutex::new(Vec::new()));
    let dropped = Arc::new(AtomicUsize::new(0));
    let conn = connection(
        OpenOptions::new(Arc::new(SqliteDialect)).extension_function(
            ExternalFunc::new_native_scalar(
                "delayed".into(),
                FunctionArity::Exact(2),
                false,
                DelayedScalar {
                    queue: queue.clone(),
                    created: Arc::new(AtomicUsize::new(0)),
                    dropped: dropped.clone(),
                },
            )
            .unwrap(),
        ),
    );
    let mut stmt = conn.prepare("SELECT delayed(7, 2)").unwrap();
    assert!(matches!(stmt.step().unwrap(), StepResult::IO));
    queue
        .lock()
        .pop()
        .unwrap()
        .error(turso_core::CompletionError::Aborted);
    assert!(matches!(
        stmt.step().unwrap_err(),
        LimboError::CompletionError(turso_core::CompletionError::Aborted)
    ));
    assert_eq!(dropped.load(Ordering::SeqCst), 1);
}

#[test]
fn abort_releases_nested_trigger_calls_and_restores_trigger_state() {
    for fail_completion in [true, false] {
        let queue = Arc::new(Mutex::new(Vec::new()));
        let dropped = Arc::new(AtomicUsize::new(0));
        let conn = connection(
            OpenOptions::new(Arc::new(SqliteDialect)).extension_function(
                ExternalFunc::new_native_scalar(
                    "delayed".into(),
                    FunctionArity::Exact(2),
                    false,
                    DelayedScalar {
                        queue: queue.clone(),
                        created: Arc::new(AtomicUsize::new(0)),
                        dropped: dropped.clone(),
                    },
                )
                .unwrap(),
            ),
        );
        conn.execute("CREATE TABLE parent(id INTEGER PRIMARY KEY)")
            .unwrap();
        conn.execute("CREATE TABLE child(id INTEGER PRIMARY KEY)")
            .unwrap();
        conn.execute("CREATE TABLE audit(id INTEGER PRIMARY KEY)")
            .unwrap();
        conn.execute("INSERT INTO audit VALUES (501), (502)")
            .unwrap();
        conn.execute(
            "CREATE TRIGGER child_insert AFTER INSERT ON child BEGIN \
             INSERT INTO audit VALUES (97); SELECT delayed(NEW.id, 8); END",
        )
        .unwrap();
        conn.execute(
            "CREATE TRIGGER parent_insert AFTER INSERT ON parent BEGIN \
             INSERT INTO child VALUES (NEW.id + 20); END",
        )
        .unwrap();
        let mut stmt = conn.prepare("INSERT INTO parent VALUES (7)").unwrap();
        assert!(matches!(stmt.step().unwrap(), StepResult::IO));
        assert_eq!(conn.executing_triggers.len(), 2);
        assert_eq!(conn.last_insert_rowid(), 97);
        if fail_completion {
            queue
                .lock()
                .pop()
                .unwrap()
                .error(turso_core::CompletionError::Aborted);
            assert!(matches!(
                stmt.step().unwrap_err(),
                LimboError::CompletionError(turso_core::CompletionError::Aborted)
            ));
        } else {
            stmt.reset().unwrap();
        }
        assert_eq!(dropped.load(Ordering::SeqCst), 1);
        assert!(conn.executing_triggers.is_empty());
        assert_eq!(conn.last_insert_rowid(), 7);
        assert!(conn
            .prepare("SELECT id FROM parent")
            .unwrap()
            .run_collect_rows()
            .unwrap()
            .is_empty());
        assert!(conn
            .prepare("SELECT id FROM child")
            .unwrap()
            .run_collect_rows()
            .unwrap()
            .is_empty());
        assert_eq!(
            conn.prepare("SELECT id FROM audit ORDER BY id")
                .unwrap()
                .run_collect_rows()
                .unwrap(),
            vec![vec![Value::from_i64(501)], vec![Value::from_i64(502)]]
        );
    }
}

#[test]
fn aggregates_resume_steps_and_finalization_for_each_group() {
    let queue = Arc::new(Mutex::new(Vec::new()));
    let created = Arc::new(AtomicUsize::new(0));
    let conn = connection(
        OpenOptions::new(Arc::new(SqliteDialect)).extension_function(
            ExternalFunc::new_native_aggregate(
                "weighted".into(),
                2,
                WeightedSum {
                    queue: queue.clone(),
                    created: created.clone(),
                },
            )
            .unwrap(),
        ),
    );
    conn.set_vdbe_trace(true);
    let mut stmt = conn
        .prepare(
            "WITH t(g, x, y) AS (VALUES (1, 2, 3), (1, 5, 7), (2, -4, 11)) \
         SELECT g, weighted(x, y), weighted(y, x + 1) FROM t GROUP BY g ORDER BY g",
        )
        .unwrap();
    assert_eq!(
        collect(&mut stmt, &queue),
        vec![
            vec![Value::from_i64(1), Value::from_i64(41), Value::from_i64(51)],
            vec![
                Value::from_i64(2),
                Value::from_i64(-44),
                Value::from_i64(-33)
            ],
        ]
    );
    assert_eq!(created.load(Ordering::SeqCst), 4);
    let other = conn
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    other.set_vdbe_trace(true);
    let mut empty = other.prepare("SELECT weighted(3, 7) WHERE 0").unwrap();
    assert_eq!(
        collect(&mut empty, &queue),
        vec![vec![Value::from_i64(-99)]]
    );
    assert_eq!(created.load(Ordering::SeqCst), 5);
    assert!(conn
        .prepare("SELECT weighted(3, 7) OVER ()")
        .unwrap_err()
        .to_string()
        .contains("cannot be used as a window function"));
}

#[test]
fn native_variadic_aggregates_use_callsite_argument_count() {
    let queue = Arc::new(Mutex::new(Vec::new()));
    let conn = connection(
        OpenOptions::new(Arc::new(SqliteDialect)).extension_function(
            ExternalFunc::new_native_aggregate(
                "weighted".into(),
                -1,
                WeightedSum {
                    queue: queue.clone(),
                    created: Arc::new(AtomicUsize::new(0)),
                },
            )
            .unwrap(),
        ),
    );
    let mut stmt = conn
        .prepare("SELECT weighted(3, 11), weighted(5, 2)")
        .unwrap();
    assert_eq!(
        collect(&mut stmt, &queue),
        vec![vec![Value::from_i64(33), Value::from_i64(10)]]
    );
}

#[test]
fn live_aggregate_accumulators_cannot_be_copied() {
    let factory = WeightedSum {
        queue: Arc::new(Mutex::new(Vec::new())),
        created: Arc::new(AtomicUsize::new(0)),
    };
    let mut original = Register::Value(Value::Null);
    let args = [Value::from_i64(2), Value::from_i64(3)];
    assert!(matches!(
        step_aggregate(&mut original, &factory, &args).unwrap(),
        IOResult::IO(_)
    ));
    let builtin = Register::Aggregate(AggContext::Builtin(turso_core::alloc::vec![
        Value::from_i64(17),
        Value::build_text("aggregate payload"),
    ]));
    let external = Register::Aggregate(AggContext::External(Box::new(ExternalAggState {
        context: 0,
        state: std::ptr::null_mut(),
        argc: 2,
        step_fn: unused_aggregate_step,
        finalize_fn: unused_aggregate_finalize,
        aggregate_destructor: None,
        value_destructor: None,
    })));
    for source in [&builtin, &external, &original] {
        assert!(catch_unwind(AssertUnwindSafe(|| source.try_clone())).is_err());
        let mut destination = Register::Value(Value::from_i64(97));
        assert!(catch_unwind(AssertUnwindSafe(|| { destination.try_clone_from(source) })).is_err());
        assert_eq!(destination.get_value(), &Value::from_i64(97));
    }
    finish(&factory.queue, || {
        step_aggregate(&mut original, &factory, &args)
    });
    finish(&factory.queue, || {
        step_aggregate(
            &mut original,
            &factory,
            &[Value::from_i64(5), Value::from_i64(7)],
        )
    });
    assert_eq!(
        finish(&factory.queue, || finalize_aggregate(
            &mut original,
            &factory
        )),
        Value::from_i64(41)
    );
}

#[test]
fn pending_aggregates_release_state_on_reset_and_failed_completion() {
    let queue = Arc::new(Mutex::new(Vec::new()));
    let created = Arc::new(AtomicUsize::new(0));
    let conn = connection(
        OpenOptions::new(Arc::new(SqliteDialect)).extension_function(
            ExternalFunc::new_native_aggregate(
                "weighted".into(),
                2,
                WeightedSum {
                    queue: queue.clone(),
                    created: created.clone(),
                },
            )
            .unwrap(),
        ),
    );
    conn.set_vdbe_trace(true);
    let mut stmt = conn.prepare("SELECT weighted(4, 7)").unwrap();
    assert!(matches!(stmt.step().unwrap(), StepResult::IO));
    stmt.reset().unwrap();
    assert_eq!(Arc::strong_count(&queue), 2);
    assert_eq!(collect(&mut stmt, &queue), vec![vec![Value::from_i64(28)]]);
    assert_eq!(created.load(Ordering::SeqCst), 2);
    stmt.reset().unwrap();
    assert!(matches!(stmt.step().unwrap(), StepResult::IO));
    queue
        .lock()
        .pop()
        .unwrap()
        .error(turso_core::CompletionError::Aborted);
    assert!(matches!(
        stmt.step().unwrap_err(),
        LimboError::CompletionError(turso_core::CompletionError::Aborted)
    ));
    assert_eq!(Arc::strong_count(&queue), 2);
}

#[test]
fn native_module_creation_borrows_original_argument_buffers() {
    for schema_only in [true, false] {
        let args = vec![
            Value::Null,
            Value::from_i64(-7),
            Value::from_f64(2.5),
            Value::from_text("λ, native\0argument".to_string()),
            Value::from_slice(&[0, 17, 255]).unwrap(),
        ];
        let calls = Arc::new(AtomicUsize::new(0));
        let conn = connection(OpenOptions::new(Arc::new(SqliteDialect)).native_module(
            "argument_module",
            VTabKind::VirtualTable,
            ArgumentsModule {
                expected: args.clone(),
                addresses: Some((
                    args[3].to_text().unwrap().as_ptr() as usize,
                    args[4].as_blob().as_ptr() as usize,
                )),
                calls: calls.clone(),
            },
        ));
        if schema_only {
            let module = conn.syms.read().vtab_modules["argument_module"].clone();
            assert_eq!(
                module.implementation.create_schema(args).unwrap(),
                "CREATE TABLE x(value INTEGER)"
            );
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        } else {
            let table = turso_core::vtab::VirtualTable::table(
                &SqliteDialect,
                Some("arguments"),
                "argument_module",
                args,
                &conn.syms.read(),
            )
            .unwrap();
            assert_eq!(table.columns.len(), 1);
            assert_eq!(calls.load(Ordering::SeqCst), 2);
            table.destroy().unwrap();
        }
    }
}

#[test]
fn native_module_creation_and_reload_receive_sql_arguments_as_core_values() {
    let calls = Arc::new(AtomicUsize::new(0));
    let conn = connection(OpenOptions::new(Arc::new(SqliteDialect)).native_module(
        "argument_module",
        VTabKind::VirtualTable,
        ArgumentsModule {
            expected: vec![
                Value::from_text("alpha"),
                Value::from_text("73"),
                Value::from_text("-4.25"),
                Value::from_text("'a''b'"),
                Value::from_text(r#""a,b'c""#),
                Value::from_text(r#"tokenize="unicode61 tokenchars '_'""#),
            ],
            addresses: None,
            calls: calls.clone(),
        },
    ));
    let args =
        r#"(, alpha ,, 73 /* c */, -4.25, 'a''b',, "a,b'c", tokenize="unicode61 tokenchars '_'")"#;
    conn.execute(format!(
        "CREATE VIRTUAL TABLE arguments USING argument_module{args}"
    ))
    .unwrap();
    // The declared schema calls the module once. The table of the schema and
    // the table object of the connection each call it twice.
    assert_eq!(calls.load(Ordering::SeqCst), 5);
    let mut schema = <dyn Dialect>::new_schema(&SqliteDialect).unwrap();
    turso_core::Catalog::add_stored_row(
        &turso_core::SqliteCatalog,
        &mut schema,
        &turso_core::StoredSchemaRow {
            kind: "table",
            name: "reloaded",
            table_name: "reloaded",
            root_page: 0,
            definition: Some(&format!(
                "create virtual table reloaded using argument_module{args}"
            )),
        },
        &conn.syms.read(),
        &mut turso_core::schema::UnbuiltViewsAndIndexes::default(),
        &|_| None,
        &SqliteDialect,
    )
    .unwrap();
    assert!(matches!(
        schema
            .get_table(NamespaceId::ROOT, "reloaded")
            .unwrap()
            .as_ref(),
        turso_core::schema::Table::Virtual(_)
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 7);
}

#[test]
fn c_module_creation_converts_core_arguments_at_the_callback() {
    let conn = connection(OpenOptions::new(Arc::new(SqliteDialect)));
    let api = unsafe { conn._build_turso_ext() };
    let code = unsafe { CArgumentsModule::register_CArgumentsModule(&api) };
    unsafe { conn._free_extension_ctx(api) };
    assert_eq!(code, ResultCode::OK);
    for schema_only in [true, false] {
        for valid in [true, false] {
            let args = vec![
                Value::Null,
                Value::from_i64(-7),
                Value::from_f64(if valid { 2.5 } else { -2.5 }),
                Value::from_text("λ, native\0argument".to_string()),
                Value::from_slice(&[0, 17, 255]).unwrap(),
            ];
            if schema_only {
                let module = conn.syms.read().vtab_modules["c_arguments_module"].clone();
                let result = module.implementation.create_schema(args);
                if valid {
                    assert_eq!(result.unwrap(), "CREATE TABLE x(value INTEGER)");
                } else {
                    assert!(matches!(result, Err(LimboError::ExtensionError(_))));
                }
            } else {
                let result = turso_core::vtab::VirtualTable::table(
                    &SqliteDialect,
                    Some("arguments"),
                    "c_arguments_module",
                    args,
                    &conn.syms.read(),
                );
                if valid {
                    let table = result.unwrap();
                    let mut cursor = table
                        .open(conn.clone(), || -> turso_core::dialect::StatementTimes {
                            unreachable!("a module of an extension does not read the times")
                        })
                        .unwrap();
                    assert!(matches!(
                        cursor.filter(0, None, &mut []).unwrap(),
                        IOResult::Done(true)
                    ));
                    let IOResult::Done(value) = cursor.column(0).unwrap() else {
                        panic!("C column callback yielded");
                    };
                    assert_eq!(value, Value::from_i64(-7));
                    drop(cursor);
                    table.destroy().unwrap();
                } else {
                    assert!(matches!(result, Err(LimboError::ExtensionError(_))));
                }
            }
        }
    }
}

#[test]
fn virtual_table_filter_next_and_column_resume_without_skipping_rows() {
    let queue = Arc::new(Mutex::new(Vec::new()));
    let rows = Arc::new(Mutex::new(vec![(1, 4), (2, 9), (3, 17)]));
    let conn = connection(OpenOptions::new(Arc::new(SqliteDialect)).native_module(
        "native_rows",
        VTabKind::TableValuedFunction,
        RowsModule {
            queue: queue.clone(),
            rows,
            events: Arc::new(Mutex::new(Vec::new())),
            writable: false,
        },
    ));
    let mut stmt = conn
        .prepare("SELECT rowid, value FROM native_rows(8)")
        .unwrap();
    assert_eq!(
        collect(&mut stmt, &queue),
        vec![
            vec![Value::from_i64(2), Value::from_i64(9)],
            vec![Value::from_i64(3), Value::from_i64(17)],
        ]
    );
    let mut empty = conn.prepare("SELECT value FROM native_rows(18)").unwrap();
    assert!(collect(&mut empty, &queue).is_empty());
    let mut outer = conn
        .prepare("SELECT value FROM (SELECT 1 AS n) LEFT JOIN native_rows(18) ON 1")
        .unwrap();
    assert_eq!(collect(&mut outer, &queue), vec![vec![Value::Null]]);
}

#[test]
fn table_function_argument_reads_a_table_listed_after_the_function() {
    let queue = Arc::new(Mutex::new(Vec::new()));
    let conn = connection(OpenOptions::new(Arc::new(SqliteDialect)).native_module(
        "native_rows",
        VTabKind::TableValuedFunction,
        RowsModule {
            queue: queue.clone(),
            rows: Arc::new(Mutex::new(vec![(1, 4), (2, 9), (3, 17)])),
            events: Arc::new(Mutex::new(Vec::new())),
            writable: false,
        },
    ));
    conn.execute("CREATE TABLE bounds(lower)").unwrap();
    conn.execute("INSERT INTO bounds VALUES (8), (16)").unwrap();
    let mut stmt = conn
        .prepare(
            "SELECT bounds.lower, r.value FROM native_rows(bounds.lower) AS r, bounds \
             ORDER BY bounds.lower, r.value",
        )
        .unwrap();
    assert_eq!(
        collect(&mut stmt, &queue),
        vec![
            vec![Value::from_i64(8), Value::from_i64(9)],
            vec![Value::from_i64(8), Value::from_i64(17)],
            vec![Value::from_i64(16), Value::from_i64(17)],
        ]
    );
}

#[test]
fn native_table_functions_survive_mvcc_schema_refresh_and_other_connection_ddl() {
    for mvcc in [false, true] {
        let queue = Arc::new(Mutex::new(Vec::new()));
        let conn = connection(OpenOptions::new(Arc::new(SqliteDialect)).native_module(
            "native_rows",
            VTabKind::TableValuedFunction,
            RowsModule {
                queue: queue.clone(),
                rows: Arc::new(Mutex::new(vec![(1, 4), (2, 9), (3, 17)])),
                events: Arc::new(Mutex::new(Vec::new())),
                writable: false,
            },
        ));
        if mvcc {
            conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
        }
        let mut stmt = conn.prepare("SELECT value FROM native_rows(8)").unwrap();
        assert_eq!(
            collect(&mut stmt, &queue),
            vec![vec![Value::from_i64(9)], vec![Value::from_i64(17)]]
        );
        let other = conn
            .db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        other.execute("CREATE TABLE unrelated(value)").unwrap();
        stmt.reset().unwrap();
        assert_eq!(
            collect(&mut stmt, &queue),
            vec![vec![Value::from_i64(9)], vec![Value::from_i64(17)]]
        );
        let mut shared = other.prepare("SELECT value FROM native_rows(16)").unwrap();
        assert_eq!(
            collect(&mut shared, &queue),
            vec![vec![Value::from_i64(17)]]
        );
    }
}

#[test]
fn native_table_function_views_survive_checkpoint_and_reopen() {
    for mvcc in [false, true] {
        let io = Arc::new(MemoryIO::new());
        let path = format!("native-view-{mvcc}.db");
        let queue = Arc::new(Mutex::new(Vec::new()));
        let module = RowsModule {
            queue: queue.clone(),
            rows: Arc::new(Mutex::new(vec![(1, 4), (2, 9), (3, 17)])),
            events: Arc::new(Mutex::new(Vec::new())),
            writable: false,
        };
        let open = || {
            Database::open(
                io.clone(),
                &path,
                OpenOptions::new(Arc::new(SqliteDialect))
                    .db_opts(
                        turso_core::DatabaseOpts::new()
                            .with_views(true)
                            .with_experimental_mvcc_passive_checkpoint(true),
                    )
                    .native_module("native_rows", VTabKind::TableValuedFunction, module.clone()),
            )
            .unwrap()
        };
        let columns = |conn: &Arc<Connection>| {
            conn.prepare("SELECT name FROM pragma_table_info('native_view') ORDER BY cid")
                .unwrap()
                .run_collect_rows()
                .unwrap()
        };
        let expected_columns = vec![vec![Value::build_text("value")]];
        let expected_rows = vec![vec![Value::from_i64(9)], vec![Value::from_i64(17)]];
        {
            let db = open();
            let conn = db
                .connect(ConnectOpts::new(SessionRole::Superuser))
                .unwrap();
            if mvcc {
                conn.execute("PRAGMA journal_mode = 'mvcc'").unwrap();
            }
            let mut direct = conn
                .prepare("SELECT * FROM native_rows(8) ORDER BY value")
                .unwrap();
            assert_eq!(collect(&mut direct, &queue), expected_rows);
            conn.execute("CREATE VIEW native_view AS SELECT * FROM native_rows(8)")
                .unwrap();
            assert_eq!(columns(&conn), expected_columns);
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
            assert_eq!(columns(&conn), expected_columns);
        }
        let db = open();
        let conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        assert_eq!(columns(&conn), expected_columns);
        let mut stmt = conn
            .prepare("SELECT * FROM native_view ORDER BY value")
            .unwrap();
        assert_eq!(collect(&mut stmt, &queue), expected_rows);
    }
}

#[test]
fn native_table_functions_survive_temp_table_rollback() {
    let queue = Arc::new(Mutex::new(Vec::new()));
    let conn = connection(OpenOptions::new(Arc::new(SqliteDialect)).native_module(
        "native_rows",
        VTabKind::TableValuedFunction,
        RowsModule {
            queue: queue.clone(),
            rows: Arc::new(Mutex::new(vec![(1, 4), (2, 9), (3, 17)])),
            events: Arc::new(Mutex::new(Vec::new())),
            writable: false,
        },
    ));
    let sql = "SELECT value FROM temp.native_rows(8)";
    let expected = vec![vec![Value::from_i64(9)], vec![Value::from_i64(17)]];
    let mut stmt = conn.prepare(sql).unwrap();
    assert_eq!(collect(&mut stmt, &queue), expected);
    conn.execute("BEGIN").unwrap();
    conn.execute("CREATE TEMP TABLE temp_values(value)")
        .unwrap();
    conn.execute("ROLLBACK").unwrap();
    let mut stmt = conn.prepare(sql).unwrap();
    assert_eq!(collect(&mut stmt, &queue), expected);
}

#[test]
fn native_modules_require_trigger_permission_for_both_table_kinds() {
    for kind in [VTabKind::VirtualTable, VTabKind::TableValuedFunction] {
        let module = RowsModule {
            queue: Arc::new(Mutex::new(Vec::new())),
            rows: Arc::new(Mutex::new(Vec::new())),
            events: Arc::new(Mutex::new(Vec::new())),
            writable: false,
        };
        let conn = connection(
            OpenOptions::new(Arc::new(SqliteDialect))
                .native_module("restricted_rows", kind, module.clone())
                .native_module("allowed_rows", kind, InnocuousModule(module)),
        );
        if kind == VTabKind::VirtualTable {
            conn.execute("CREATE VIRTUAL TABLE restricted USING restricted_rows")
                .unwrap();
            conn.execute("CREATE VIRTUAL TABLE allowed USING allowed_rows")
                .unwrap();
        }
        for (name, expected) in if kind == VTabKind::VirtualTable {
            [("restricted", false), ("allowed", true)]
        } else {
            [("restricted_rows", false), ("allowed_rows", true)]
        } {
            let table = conn
                .current_schema()
                .get_table(NamespaceId::ROOT, name)
                .unwrap();
            let turso_core::schema::Table::Virtual(table) = table.as_ref() else {
                panic!("expected virtual table {name}");
            };
            assert_eq!(table.innocuous, expected, "{name}");
        }
    }
}

/// A view or trigger of an attached database resolves a name without a
/// database in its own database, as SQLite's fixer binds it there, so it does
/// not see a virtual table of main.
#[test]
fn view_and_trigger_of_attached_database_do_not_see_a_virtual_table_of_main() {
    let module = RowsModule {
        queue: Arc::new(Mutex::new(Vec::new())),
        rows: Arc::new(Mutex::new(Vec::new())),
        events: Arc::new(Mutex::new(Vec::new())),
        writable: false,
    };
    let conn = connection(
        OpenOptions::new(Arc::new(SqliteDialect))
            .db_opts(turso_core::DatabaseOpts::new().with_attach(true))
            .native_module("rows", VTabKind::VirtualTable, InnocuousModule(module)),
    );
    conn.execute("CREATE VIRTUAL TABLE vt USING rows").unwrap();
    conn.execute("ATTACH ':memory:' AS aux").unwrap();

    // The name is resolved when the statement is prepared, so the module is
    // never run.
    conn.execute("CREATE VIEW aux.v AS SELECT * FROM vt")
        .unwrap();
    let err = conn.prepare("SELECT count(*) FROM aux.v").unwrap_err();
    assert!(err.to_string().contains("no such table"), "{err}");

    conn.execute("CREATE TABLE aux.t(x)").unwrap();
    conn.execute("CREATE TABLE aux.log(x)").unwrap();
    conn.execute("CREATE TRIGGER aux.tr AFTER INSERT ON t BEGIN INSERT INTO log SELECT count(*) FROM vt; END")
        .unwrap();
    let err = conn.prepare("INSERT INTO aux.t VALUES (1)").unwrap_err();
    assert!(err.to_string().contains("no such table"), "{err}");
}

#[test]
fn native_cursors_close_at_done_in_explicit_transactions_and_triggers() {
    let queue = Arc::new(Mutex::new(Vec::new()));
    let conn = connection(OpenOptions::new(Arc::new(SqliteDialect)).native_module(
        "native_rows",
        VTabKind::TableValuedFunction,
        InnocuousModule(RowsModule {
            queue: queue.clone(),
            rows: Arc::new(Mutex::new(vec![(1, 4), (2, 9)])),
            events: Arc::new(Mutex::new(Vec::new())),
            writable: false,
        }),
    ));
    conn.execute("CREATE TABLE parent(id INTEGER PRIMARY KEY)")
        .unwrap();
    conn.execute("CREATE TRIGGER parent_insert AFTER INSERT ON parent BEGIN SELECT value FROM native_rows(8) LIMIT 1; END").unwrap();
    conn.execute("BEGIN").unwrap();
    let references = Arc::strong_count(&queue);
    let mut stmt = conn
        .prepare("SELECT value FROM native_rows(8) LIMIT 1")
        .unwrap();
    assert_eq!(collect(&mut stmt, &queue), vec![vec![Value::from_i64(9)]]);
    assert_eq!(Arc::strong_count(&queue), references);
    stmt.reset().unwrap();
    assert_eq!(collect(&mut stmt, &queue), vec![vec![Value::from_i64(9)]]);
    assert_eq!(Arc::strong_count(&queue), references);
    let mut insert = conn.prepare("INSERT INTO parent VALUES (7), (12)").unwrap();
    assert!(collect(&mut insert, &queue).is_empty());
    assert_eq!(Arc::strong_count(&queue), references);
    conn.execute("COMMIT").unwrap();
    assert_eq!(Arc::strong_count(&queue), references);
}

#[test]
fn native_writes_yield_and_keep_existing_transaction_callbacks() {
    let queue = Arc::new(Mutex::new(Vec::new()));
    let rows = Arc::new(Mutex::new(Vec::new()));
    let events = Arc::new(Mutex::new(Vec::new()));
    let conn = connection(OpenOptions::new(Arc::new(SqliteDialect)).native_module(
        "native_store",
        VTabKind::VirtualTable,
        RowsModule {
            queue: queue.clone(),
            rows: rows.clone(),
            events: events.clone(),
            writable: true,
        },
    ));
    conn.execute("CREATE VIRTUAL TABLE store USING native_store")
        .unwrap();
    conn.execute("BEGIN").unwrap();
    for sql in [
        "INSERT INTO store(value) VALUES (13)",
        "INSERT INTO store(value) VALUES (27)",
    ] {
        let mut insert = conn.prepare(sql).unwrap();
        assert!(collect(&mut insert, &queue).is_empty());
    }
    conn.execute("COMMIT").unwrap();
    assert_eq!(*rows.lock(), vec![(1, 13), (2, 27)]);
    assert_eq!(*events.lock(), vec!["begin", "write", "write", "commit"]);
    events.lock().clear();
    conn.execute("BEGIN").unwrap();
    let mut insert = conn
        .prepare("INSERT INTO store(value) VALUES (49)")
        .unwrap();
    collect(&mut insert, &queue);
    assert_eq!(*events.lock(), vec!["begin", "write"]);
    conn.execute("ROLLBACK").unwrap();
    assert_eq!(*events.lock(), vec!["begin", "write", "rollback"]);
    assert_eq!(*rows.lock(), vec![(1, 13), (2, 27)]);
    for sql in [
        "UPDATE store SET value = value + 1 WHERE rowid = 1",
        "DELETE FROM store WHERE rowid = 2",
    ] {
        let mut stmt = conn.prepare(sql).unwrap();
        assert!(collect(&mut stmt, &queue).is_empty());
    }
    assert_eq!(*rows.lock(), vec![(1, 14)]);
    conn.execute("DROP TABLE store").unwrap();
    assert_eq!(events.lock().last(), Some(&"destroy"));
}

/// A write to a virtual table needs a statement journal, also for one row,
/// because the module can fail on each row. SQLite calls sqlite3MayAbort()
/// for each write to a virtual table.
#[test]
fn native_writes_need_statement_journal() {
    let conn = connection(OpenOptions::new(Arc::new(SqliteDialect)).native_module(
        "native_store",
        VTabKind::VirtualTable,
        RowsModule {
            queue: Arc::new(Mutex::new(Vec::new())),
            rows: Arc::new(Mutex::new(Vec::new())),
            events: Arc::new(Mutex::new(Vec::new())),
            writable: true,
        },
    ));
    conn.execute("CREATE VIRTUAL TABLE store USING native_store")
        .unwrap();
    for sql in [
        "INSERT INTO store(value) VALUES (13)",
        "INSERT INTO store(value) VALUES (13), (27)",
        "UPDATE store SET value = value + 1 WHERE rowid = 1",
        "DELETE FROM store WHERE rowid = 2",
    ] {
        assert!(crate::stmt_journal::needs_stmt_journal(&conn, sql), "{sql}");
    }
}

#[test]
fn native_insert_returning_writes_and_returns_every_row() {
    let queue = Arc::new(Mutex::new(Vec::new()));
    let rows = Arc::new(Mutex::new(Vec::new()));
    let events = Arc::new(Mutex::new(Vec::new()));
    let conn = connection(OpenOptions::new(Arc::new(SqliteDialect)).native_module(
        "native_store",
        VTabKind::VirtualTable,
        RowsModule {
            queue: queue.clone(),
            rows: rows.clone(),
            events: events.clone(),
            writable: true,
        },
    ));
    conn.execute("CREATE VIRTUAL TABLE store USING native_store")
        .unwrap();
    let mut insert = conn
        .prepare("INSERT INTO store(value) VALUES (13), (27) RETURNING value, rowid")
        .unwrap();
    assert_eq!(
        collect(&mut insert, &queue),
        vec![
            vec![Value::from_i64(13), Value::from_i64(-1)],
            vec![Value::from_i64(27), Value::from_i64(-1)],
        ]
    );
    assert_eq!(*rows.lock(), vec![(1, 13), (2, 27)]);
}

#[test]
fn native_insert_select_from_same_table_passes_values_without_affinity() {
    let rows = Arc::new(Mutex::new(Vec::new()));
    let conn = connection(OpenOptions::new(Arc::new(SqliteDialect)).native_module(
        "text_store",
        VTabKind::VirtualTable,
        TextStoreModule { rows: rows.clone() },
    ));
    conn.execute("CREATE VIRTUAL TABLE store USING text_store")
        .unwrap();
    conn.execute("INSERT INTO store VALUES ('a')").unwrap();
    // The SELECT reads the table the INSERT writes to, so the rows go through
    // a temporary table, which must not apply the TEXT affinity of `value`.
    conn.execute("INSERT INTO store SELECT 5 FROM store")
        .unwrap();
    assert_eq!(
        *rows.lock(),
        vec![Value::build_text("a"), Value::from_i64(5)]
    );
}

#[test]
fn abandoned_native_write_does_not_apply_the_pending_update() {
    let queue = Arc::new(Mutex::new(Vec::new()));
    let rows = Arc::new(Mutex::new(Vec::new()));
    let events = Arc::new(Mutex::new(Vec::new()));
    let conn = connection(OpenOptions::new(Arc::new(SqliteDialect)).native_module(
        "native_store",
        VTabKind::VirtualTable,
        RowsModule {
            queue: queue.clone(),
            rows: rows.clone(),
            events: events.clone(),
            writable: true,
        },
    ));
    conn.execute("CREATE VIRTUAL TABLE store USING native_store")
        .unwrap();
    let mut stmt = conn
        .prepare("INSERT INTO store(value) VALUES (55)")
        .unwrap();
    assert!(matches!(stmt.step().unwrap(), StepResult::IO));
    stmt.reset().unwrap();
    assert!(rows.lock().is_empty());
    for completion in queue.lock().drain(..) {
        completion.complete(0);
    }
    assert!(rows.lock().is_empty());
    assert_eq!(*events.lock(), vec!["begin", "rollback"]);
    collect(&mut stmt, &queue);
    assert_eq!(*rows.lock(), vec![(1, 55)]);
    assert_eq!(
        *events.lock(),
        vec!["begin", "rollback", "begin", "write", "commit"]
    );
    events.lock().clear();
    stmt.reset().unwrap();
    conn.execute("BEGIN").unwrap();
    assert!(matches!(stmt.step().unwrap(), StepResult::IO));
    stmt.reset().unwrap();
    conn.execute("COMMIT").unwrap();
    assert_eq!(*events.lock(), vec!["begin", "commit"]);
    assert_eq!(*rows.lock(), vec![(1, 55)]);
}

#[test]
fn failed_native_write_rolls_back_earlier_rows() {
    let queue = Arc::new(Mutex::new(Vec::new()));
    let rows = Arc::new(Mutex::new(vec![(1, 13), (2, 27)]));
    let events = Arc::new(Mutex::new(Vec::new()));
    let conn = connection(OpenOptions::new(Arc::new(SqliteDialect)).native_module(
        "native_store",
        VTabKind::VirtualTable,
        RowsModule {
            queue: queue.clone(),
            rows: rows.clone(),
            events: events.clone(),
            writable: true,
        },
    ));
    conn.execute("CREATE VIRTUAL TABLE store USING native_store")
        .unwrap();
    let mut stmt = conn
        .prepare("UPDATE store SET value = CASE WHEN rowid = 1 THEN 31 ELSE -1 END")
        .unwrap();
    let error = loop {
        match stmt.step() {
            Err(error) => break error,
            Ok(StepResult::IO) => {
                for completion in queue.lock().drain(..) {
                    completion.complete(0);
                }
            }
            other => panic!("unexpected step result {other:?}"),
        }
    };
    assert!(error.to_string().contains("negative value"));
    assert_eq!(*rows.lock(), vec![(1, 13), (2, 27)]);
    assert_eq!(*events.lock(), vec!["begin", "write", "rollback"]);
}

#[test]
fn pending_native_write_blocks_another_writer_and_commit() {
    let queue = Arc::new(Mutex::new(Vec::new()));
    let rows = Arc::new(Mutex::new(Vec::new()));
    let events = Arc::new(Mutex::new(Vec::new()));
    let conn = connection(OpenOptions::new(Arc::new(SqliteDialect)).native_module(
        "native_store",
        VTabKind::VirtualTable,
        RowsModule {
            queue: queue.clone(),
            rows: rows.clone(),
            events: events.clone(),
            writable: true,
        },
    ));
    conn.execute("CREATE VIRTUAL TABLE store USING native_store")
        .unwrap();
    conn.execute("BEGIN").unwrap();
    let mut first = conn
        .prepare("INSERT INTO store(value) VALUES (13)")
        .unwrap();
    let mut second = conn
        .prepare("INSERT INTO store(value) VALUES (27)")
        .unwrap();
    assert!(matches!(first.step().unwrap(), StepResult::IO));
    assert!(matches!(
        second.step().unwrap_err(),
        LimboError::StatementsInProgress(_)
    ));
    assert!(matches!(
        conn.execute("COMMIT").unwrap_err(),
        LimboError::StatementsInProgress(_)
    ));
    assert!(matches!(first.step().unwrap(), StepResult::IO));
    assert!(rows.lock().is_empty());
    collect(&mut first, &queue);
    second.reset().unwrap();
    collect(&mut second, &queue);
    conn.execute("COMMIT").unwrap();
    assert_eq!(*rows.lock(), vec![(1, 13), (2, 27)]);
    assert_eq!(*events.lock(), vec!["begin", "write", "write", "commit"]);
}

#[test]
fn scalar_calls_and_table_updates_share_one_statement_state() {
    let queue = Arc::new(Mutex::new(Vec::new()));
    let created = Arc::new(AtomicUsize::new(0));
    let dropped = Arc::new(AtomicUsize::new(0));
    let rows = Arc::new(Mutex::new(vec![(1, 4), (2, 9)]));
    let events = Arc::new(Mutex::new(Vec::new()));
    let options = OpenOptions::new(Arc::new(SqliteDialect)).extension_function(
        ExternalFunc::new_native_scalar(
            "delayed".into(),
            FunctionArity::Exact(2),
            false,
            DelayedScalar {
                queue: queue.clone(),
                created: created.clone(),
                dropped: dropped.clone(),
            },
        )
        .unwrap(),
    );
    let conn = connection(options.native_module(
        "native_store",
        VTabKind::VirtualTable,
        RowsModule {
            queue: queue.clone(),
            rows: rows.clone(),
            events: events.clone(),
            writable: true,
        },
    ));
    conn.execute("CREATE VIRTUAL TABLE store USING native_store")
        .unwrap();
    let mut stmt = conn
        .prepare("UPDATE store SET value = delayed(value, 3)")
        .unwrap();
    assert!(collect(&mut stmt, &queue).is_empty());
    assert_eq!(*rows.lock(), vec![(1, 43), (2, 93)]);
    assert_eq!(created.load(Ordering::SeqCst), 2);
    assert_eq!(dropped.load(Ordering::SeqCst), 2);
    assert_eq!(*events.lock(), vec!["begin", "write", "write", "commit"]);
}

#[test]
fn c_table_inserts_with_native_arguments_block_other_writes_and_transaction_end() {
    let queue = Arc::new(Mutex::new(Vec::new()));
    let conn = connection(
        OpenOptions::new(Arc::new(SqliteDialect)).extension_function(
            ExternalFunc::new_native_scalar(
                "delayed".into(),
                FunctionArity::Exact(2),
                false,
                DelayedScalar {
                    queue: queue.clone(),
                    created: Arc::new(AtomicUsize::new(0)),
                    dropped: Arc::new(AtomicUsize::new(0)),
                },
            )
            .unwrap(),
        ),
    );
    let api = unsafe { conn._build_turso_ext() };
    let code = unsafe { CStoreModule::register_CStoreModule(&api) };
    unsafe {
        conn._free_extension_ctx(api);
    }
    assert_eq!(code, ResultCode::OK);
    conn.execute("CREATE VIRTUAL TABLE c_store USING c_store_module")
        .unwrap();
    conn.execute("BEGIN").unwrap();
    let mut first = conn
        .prepare("INSERT INTO c_store VALUES(delayed(4, 3))")
        .unwrap();
    let mut second = conn.prepare("INSERT INTO c_store VALUES(92)").unwrap();
    assert!(matches!(first.step().unwrap(), StepResult::IO));
    for sql in ["COMMIT", "ROLLBACK"] {
        assert!(matches!(
            conn.execute(sql).unwrap_err(),
            LimboError::StatementsInProgress(_)
        ));
    }
    assert!(matches!(
        second.step().unwrap_err(),
        LimboError::StatementsInProgress(_)
    ));
    assert!(collect(&mut first, &queue).is_empty());
    second.reset().unwrap();
    assert!(collect(&mut second, &queue).is_empty());
    conn.execute("COMMIT").unwrap();
    assert_eq!(
        conn.prepare("SELECT value FROM c_store")
            .unwrap()
            .run_collect_rows()
            .unwrap(),
        vec![vec![Value::from_i64(43)], vec![Value::from_i64(92)]]
    );
    conn.execute("BEGIN").unwrap();
    first.reset().unwrap();
    assert!(collect(&mut first, &queue).is_empty());
    conn.execute("ROLLBACK").unwrap();
    assert_eq!(
        conn.prepare("SELECT value FROM c_store")
            .unwrap()
            .run_collect_rows()
            .unwrap(),
        vec![vec![Value::from_i64(43)], vec![Value::from_i64(92)]]
    );
}

#[test]
fn c_extensions_still_execute_with_native_registration() {
    let queue = Arc::new(Mutex::new(Vec::new()));
    let conn = connection(
        OpenOptions::new(Arc::new(SqliteDialect))
            .extension_function(
                ExternalFunc::new_native_aggregate(
                    "WeIgHtEd".into(),
                    2,
                    WeightedSum {
                        queue: queue.clone(),
                        created: Arc::new(AtomicUsize::new(0)),
                    },
                )
                .unwrap(),
            )
            .extension_function(
                ExternalFunc::new_scalar(
                    "C_OpEn_DoUbLe".into(),
                    1,
                    true,
                    0,
                    c_double,
                    None,
                    None,
                    None,
                )
                .unwrap(),
            ),
    );
    let other = conn
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    assert_eq!(
        other
            .prepare("SELECT c_open_double(7)")
            .unwrap()
            .run_collect_rows()
            .unwrap(),
        vec![vec![Value::from_i64(14)]]
    );
    let api = unsafe { conn._build_turso_ext() };
    let name = std::ffi::CString::new("c_double").unwrap();
    let code = unsafe {
        (api.register_scalar_function)(api.ctx, name.as_ptr(), 1, true, 0, c_double, None, None)
    };
    unsafe {
        conn._free_extension_ctx(api);
    }
    assert_eq!(code, ResultCode::OK);
    assert_eq!(
        conn.prepare("SELECT c_double(6)")
            .unwrap()
            .run_collect_rows()
            .unwrap(),
        vec![vec![Value::from_i64(12)]]
    );
    let mut mixed = conn
        .prepare(
            "SELECT c_open_double(weighted(value, 3)), weighted(value, 5), \
             c_double(weighted(value, 1) FILTER (WHERE 0)) \
             FROM (SELECT 4 AS value UNION ALL SELECT 9)",
        )
        .unwrap();
    assert_eq!(
        collect(&mut mixed, &queue),
        vec![vec![
            Value::from_i64(78),
            Value::from_i64(65),
            Value::from_i64(-198),
        ]]
    );
    let functions = conn.get_syms_functions();
    assert!(functions.contains(&("c_double".into(), false, 1, true)));
    assert!(functions.contains(&("c_open_double".into(), false, 1, true)));
    assert!(functions.contains(&("weighted".into(), true, 2, false)));
    #[cfg(feature = "series")]
    assert_eq!(
        conn.prepare("SELECT value FROM generate_series(2, 8, 3)")
            .unwrap()
            .run_collect_rows()
            .unwrap(),
        vec![
            vec![Value::from_i64(2)],
            vec![Value::from_i64(5)],
            vec![Value::from_i64(8)]
        ]
    );
}

#[test]
fn c_and_native_tables_share_cursor_dispatch() {
    let queue = Arc::new(Mutex::new(Vec::new()));
    let conn = connection(OpenOptions::new(Arc::new(SqliteDialect)).native_module(
        "native_rows",
        VTabKind::TableValuedFunction,
        RowsModule {
            queue: queue.clone(),
            rows: Arc::new(Mutex::new(vec![(1, 4), (2, 9), (3, 17)])),
            events: Arc::new(Mutex::new(Vec::new())),
            writable: false,
        },
    ));
    let api = unsafe { conn._build_turso_ext() };
    let code = unsafe { CStoreModule::register_CStoreModule(&api) };
    unsafe { conn._free_extension_ctx(api) };
    assert_eq!(code, ResultCode::OK);
    conn.execute("CREATE VIRTUAL TABLE c_store USING c_store_module")
        .unwrap();
    conn.execute("INSERT INTO c_store VALUES (4)").unwrap();
    conn.execute("INSERT INTO c_store VALUES (17)").unwrap();
    let mut stmt = conn
        .prepare(
            "SELECT c.rowid, c.value, n.rowid, n.value \
             FROM c_store c JOIN native_rows(8) n ON c.value = n.value \
             ORDER BY c.rowid",
        )
        .unwrap();
    assert_eq!(
        collect(&mut stmt, &queue),
        vec![vec![
            Value::from_i64(2),
            Value::from_i64(17),
            Value::from_i64(3),
            Value::from_i64(17),
        ]]
    );
    let mut outer = conn
        .prepare(
            "SELECT c.rowid, c.value, n.value \
             FROM c_store c LEFT JOIN native_rows(8) n ON c.value = n.value \
             ORDER BY c.rowid",
        )
        .unwrap();
    assert_eq!(
        collect(&mut outer, &queue),
        vec![
            vec![Value::from_i64(1), Value::from_i64(4), Value::Null],
            vec![Value::from_i64(2), Value::from_i64(17), Value::from_i64(17),],
        ]
    );
}

/// As in SQLite, RENAME TO of a virtual table changes the TEMP views that
/// read it, in the rows of temp and in the schema in memory. The view then
/// reads the renamed table, and a later DROP COLUMN of another table still
/// works.
#[test]
fn virtual_table_rename_changes_temp_views() {
    let conn = connection(OpenOptions::new(Arc::new(SqliteDialect)));
    let api = unsafe { conn._build_turso_ext() };
    let code = unsafe { CStoreModule::register_CStoreModule(&api) };
    unsafe { conn._free_extension_ctx(api) };
    assert_eq!(code, ResultCode::OK);
    let values = |sql: &str| conn.prepare(sql).unwrap().run_collect_rows().unwrap();

    conn.execute("CREATE TABLE t(a, b)").unwrap();
    conn.execute("CREATE VIRTUAL TABLE kv USING c_store_module")
        .unwrap();
    conn.execute("CREATE TEMP VIEW v AS SELECT value FROM kv")
        .unwrap();
    conn.execute("ALTER TABLE kv RENAME TO r").unwrap();
    assert_eq!(
        values("SELECT sql FROM sqlite_temp_schema WHERE name = 'v'"),
        vec![vec![Value::build_text(
            "CREATE VIEW v AS SELECT value FROM r"
        )]]
    );
    conn.execute("INSERT INTO r VALUES (1)").unwrap();
    assert_eq!(
        values("SELECT value FROM v"),
        vec![vec![Value::from_i64(1)]]
    );

    conn.execute("ALTER TABLE t DROP COLUMN b").unwrap();
    assert_eq!(
        values("SELECT name FROM pragma_table_info('t')"),
        vec![vec![Value::build_text("a")]]
    );
}

/// As in SQLite, RENAME TO of a virtual table changes the TEMP triggers that
/// name it in the rows of temp, as it does in the schema in memory, so such
/// a trigger still reads the table.
#[test]
fn virtual_table_rename_changes_temp_triggers() {
    let queue = Arc::new(Mutex::new(Vec::new()));
    let conn = connection(OpenOptions::new(Arc::new(SqliteDialect)).native_module(
        "rows",
        VTabKind::VirtualTable,
        InnocuousModule(RowsModule {
            queue: queue.clone(),
            rows: Arc::new(Mutex::new(vec![(1, 4), (2, 9)])),
            events: Arc::new(Mutex::new(Vec::new())),
            writable: false,
        }),
    ));
    let values = |sql: &str| conn.prepare(sql).unwrap().run_collect_rows().unwrap();

    conn.execute("CREATE VIRTUAL TABLE kv USING rows").unwrap();
    conn.execute("CREATE TABLE l(x)").unwrap();
    conn.execute("CREATE TABLE log(n)").unwrap();
    conn.execute(
        "CREATE TEMP TRIGGER g AFTER INSERT ON l BEGIN INSERT INTO log SELECT count(*) FROM kv; END",
    )
    .unwrap();
    conn.execute("ALTER TABLE kv RENAME TO r").unwrap();
    assert_eq!(
        values("SELECT instr(sql, 'FROM r') > 0 FROM sqlite_temp_schema WHERE name = 'g'"),
        vec![vec![Value::from_i64(1)]]
    );
    let mut insert = conn.prepare("INSERT INTO l VALUES (5)").unwrap();
    assert!(collect(&mut insert, &queue).is_empty());
    assert_eq!(values("SELECT n FROM log"), vec![vec![Value::from_i64(2)]]);
}

/// As for a table, RENAME TO of a virtual table refuses the rename when a
/// trigger names a table that does not exist, as SQLite does.
#[test]
fn virtual_table_rename_refuses_a_trigger_that_names_a_missing_table() {
    let queue = Arc::new(Mutex::new(Vec::new()));
    let conn = connection(OpenOptions::new(Arc::new(SqliteDialect)).native_module(
        "rows",
        VTabKind::VirtualTable,
        InnocuousModule(RowsModule {
            queue,
            rows: Arc::new(Mutex::new(vec![(1, 4)])),
            events: Arc::new(Mutex::new(Vec::new())),
            writable: false,
        }),
    ));
    conn.execute("CREATE VIRTUAL TABLE kv USING rows").unwrap();
    conn.execute("CREATE TABLE gone(x)").unwrap();
    conn.execute("CREATE TABLE l(x)").unwrap();
    conn.execute("CREATE TRIGGER g AFTER INSERT ON l BEGIN SELECT * FROM gone; END")
        .unwrap();
    conn.execute("DROP TABLE gone").unwrap();
    let error = conn.execute("ALTER TABLE kv RENAME TO r").unwrap_err();
    assert!(
        error
            .to_string()
            .contains("error in trigger g: no such table: main.gone"),
        "{error}"
    );
}

/// Like SQLite, each schema load connects every virtual table again, so the
/// module makes a new table object. ALTER TABLE loads the schema, so a module
/// that keeps its rows in the table object loses them at each ALTER TABLE:
/// RENAME TO of the virtual table, and ADD or DROP COLUMN of another table.
#[test]
fn virtual_table_connects_again_after_alter_table() {
    let conn = c_store_connection();
    let values = |sql: &str| conn.prepare(sql).unwrap().run_collect_rows().unwrap();

    conn.execute("CREATE TABLE t(a)").unwrap();
    conn.execute("CREATE VIRTUAL TABLE kv USING c_store_module")
        .unwrap();
    conn.execute("INSERT INTO kv VALUES (1)").unwrap();
    assert_eq!(
        values("SELECT value FROM kv"),
        vec![vec![Value::from_i64(1)]]
    );

    conn.execute("ALTER TABLE kv RENAME TO renamed").unwrap();
    assert!(values("SELECT value FROM renamed").is_empty());
    conn.execute("INSERT INTO renamed VALUES (2)").unwrap();
    assert_eq!(
        values("SELECT value FROM renamed"),
        vec![vec![Value::from_i64(2)]]
    );

    conn.execute("ALTER TABLE t ADD COLUMN b").unwrap();
    assert!(values("SELECT value FROM renamed").is_empty());
    conn.execute("INSERT INTO renamed VALUES (3)").unwrap();
    conn.execute("ALTER TABLE t DROP COLUMN b").unwrap();
    conn.execute("INSERT INTO renamed VALUES (4)").unwrap();
    assert_eq!(
        values("SELECT value FROM renamed"),
        vec![vec![Value::from_i64(4)]]
    );

    conn.execute("DROP TABLE renamed").unwrap();
    assert!(values("SELECT name FROM sqlite_schema WHERE name = 'renamed'").is_empty());
}

/// A RENAME TO that a transaction rolls back leaves the old name. A later
/// ALTER TABLE of another table loads the schema again, and the table is
/// usable and can be dropped under the old name.
#[test]
fn virtual_table_rename_rolled_back() {
    let conn = c_store_connection();
    let values = |sql: &str| conn.prepare(sql).unwrap().run_collect_rows().unwrap();

    conn.execute("CREATE TABLE t(a)").unwrap();
    conn.execute("CREATE VIRTUAL TABLE kv USING c_store_module")
        .unwrap();
    conn.execute("BEGIN").unwrap();
    conn.execute("ALTER TABLE kv RENAME TO r").unwrap();
    conn.execute("INSERT INTO r VALUES (1)").unwrap();
    conn.execute("ROLLBACK").unwrap();
    assert!(conn.prepare("SELECT value FROM r").is_err());

    conn.execute("ALTER TABLE t ADD COLUMN b").unwrap();
    conn.execute("INSERT INTO kv VALUES (2)").unwrap();
    assert_eq!(
        values("SELECT value FROM kv"),
        vec![vec![Value::from_i64(2)]]
    );

    conn.execute("DROP TABLE kv").unwrap();
    assert_eq!(
        values("SELECT name FROM sqlite_schema"),
        vec![vec![Value::build_text("t")]]
    );
}

/// COMMIT and ROLLBACK reach each table object that the transaction wrote,
/// also an object that an ALTER TABLE in the same transaction replaced.
#[test]
fn virtual_table_transaction_commit_and_rollback() {
    let conn = c_store_connection();
    let values = |sql: &str| conn.prepare(sql).unwrap().run_collect_rows().unwrap();

    conn.execute("CREATE TABLE t(a)").unwrap();
    conn.execute("CREATE VIRTUAL TABLE kv USING c_store_module")
        .unwrap();
    conn.execute("INSERT INTO kv VALUES (1)").unwrap();
    conn.execute("BEGIN").unwrap();
    conn.execute("INSERT INTO kv VALUES (2)").unwrap();
    conn.execute("COMMIT").unwrap();
    conn.execute("BEGIN").unwrap();
    conn.execute("INSERT INTO kv VALUES (3)").unwrap();
    conn.execute("ROLLBACK").unwrap();
    assert_eq!(
        values("SELECT value FROM kv"),
        vec![vec![Value::from_i64(1)], vec![Value::from_i64(2)]]
    );

    // The module asserts that each table object gets one xBegin and one
    // xCommit, and the INSERT fails without xBegin.
    conn.execute("BEGIN").unwrap();
    conn.execute("INSERT INTO kv VALUES (4)").unwrap();
    conn.execute("ALTER TABLE t ADD COLUMN b").unwrap();
    conn.execute("INSERT INTO kv VALUES (5)").unwrap();
    conn.execute("COMMIT").unwrap();
    assert_eq!(
        values("SELECT value FROM kv"),
        vec![vec![Value::from_i64(5)]]
    );

    conn.execute("BEGIN").unwrap();
    conn.execute("INSERT INTO kv VALUES (6)").unwrap();
    conn.execute("ROLLBACK").unwrap();
    assert_eq!(
        values("SELECT value FROM kv"),
        vec![vec![Value::from_i64(5)]]
    );
}

/// The schema load after CREATE VIRTUAL TABLE calls the module. When the
/// module fails, the statement fails and leaves no table, as in SQLite.
#[test]
fn virtual_table_create_error_leaves_no_table() {
    let conn = connection(OpenOptions::new(Arc::new(SqliteDialect)));
    let api = unsafe { conn._build_turso_ext() };
    let code = unsafe { CArgumentsModule::register_CArgumentsModule(&api) };
    unsafe { conn._free_extension_ctx(api) };
    assert_eq!(code, ResultCode::OK);

    assert!(conn
        .execute("CREATE VIRTUAL TABLE bad USING c_arguments_module(1)")
        .is_err());
    assert!(conn.prepare("SELECT * FROM bad").is_err());
    let rows = conn
        .prepare("SELECT name FROM sqlite_schema")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert!(rows.is_empty());
    conn.execute("CREATE TABLE t(a)").unwrap();
}

/// A connection that has not loaded the module of a virtual table uses the
/// table with the module that made it. A load of the schema rows again, as
/// after ALTER TABLE, takes the module from the table of the schema too, so
/// ALTER TABLE works on such a connection, as before the reload.
#[test]
fn virtual_table_alter_works_without_the_module() {
    let conn = c_store_connection();
    conn.execute("CREATE TABLE t(a)").unwrap();
    conn.execute("CREATE VIRTUAL TABLE kv USING c_store_module")
        .unwrap();
    let other = conn
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    other.execute("ALTER TABLE t ADD COLUMN b").unwrap();
    other.execute("ALTER TABLE t RENAME TO u").unwrap();
    other.execute("INSERT INTO kv VALUES (7)").unwrap();
    assert_eq!(
        other
            .prepare("SELECT value FROM kv")
            .unwrap()
            .run_collect_rows()
            .unwrap(),
        vec![vec![Value::from_i64(7)]]
    );
    other.execute("DROP TABLE kv").unwrap();
}

/// SQLite connects a virtual table only when a statement uses it. So a
/// module that cannot connect a table any more, as a CSV table whose file
/// is gone, only makes the statements on that table fail. The same is true
/// for a module that declares a schema that does not parse. A schema load
/// connects each table, so the load after ALTER TABLE keeps such a table
/// from the schema that it replaces. ALTER TABLE of another table then
/// works, also in a transaction, a statement on the table fails, and the
/// table works again when its module can connect it.
#[test]
fn alter_table_works_while_a_virtual_table_cannot_connect() {
    let remove_file = |file: &std::path::Path| std::fs::remove_file(file).unwrap();
    let declare_bad_schema =
        |file: &std::path::Path| std::fs::write(file, "CREATE TABLE x(").unwrap();
    for break_module in [
        &remove_file as &dyn Fn(&std::path::Path),
        &declare_bad_schema,
    ] {
        let dir = tempfile::tempdir().unwrap();
        let schema_file = dir.path().join("schema.sql");
        std::fs::write(&schema_file, "CREATE TABLE x(value INTEGER)").unwrap();
        let conn = file_schema_connection();
        let values = |sql: &str| conn.prepare(sql).unwrap().run_collect_rows().unwrap();
        conn.execute("CREATE TABLE t(a)").unwrap();
        conn.execute("INSERT INTO t VALUES (1)").unwrap();
        conn.execute(format!(
            "CREATE VIRTUAL TABLE fv USING file_schema('{}')",
            schema_file.display()
        ))
        .unwrap();
        break_module(&schema_file);

        conn.execute("ALTER TABLE t ADD COLUMN b").unwrap();
        conn.execute("BEGIN").unwrap();
        conn.execute("INSERT INTO t VALUES (2, 2)").unwrap();
        conn.execute("ALTER TABLE t RENAME TO u").unwrap();
        conn.execute("COMMIT").unwrap();
        assert_eq!(
            values("SELECT a, b FROM u"),
            vec![
                vec![Value::from_i64(1), Value::Null],
                vec![Value::from_i64(2), Value::from_i64(2)]
            ]
        );
        assert!(conn.execute("SELECT value FROM fv").is_err());

        std::fs::write(&schema_file, "CREATE TABLE x(value INTEGER)").unwrap();
        conn.execute("INSERT INTO fv VALUES (7)").unwrap();
        assert_eq!(
            values("SELECT value FROM fv"),
            vec![vec![Value::from_i64(7)]]
        );
    }
}

/// As SQLite's OP_VCreate keeps the object that xCreate makes, the
/// connection that creates a virtual table keeps its table object. So DROP
/// TABLE works also when the module can no longer connect the table, as a
/// CSV table whose file is gone.
#[test]
fn drop_table_works_when_the_module_of_a_new_virtual_table_cannot_connect() {
    let dir = tempfile::tempdir().unwrap();
    let schema_file = dir.path().join("schema.sql");
    std::fs::write(&schema_file, "CREATE TABLE x(value INTEGER)").unwrap();
    let conn = file_schema_connection();
    conn.execute(format!(
        "CREATE VIRTUAL TABLE fv USING file_schema('{}')",
        schema_file.display()
    ))
    .unwrap();
    std::fs::remove_file(&schema_file).unwrap();

    conn.execute("DROP TABLE fv").unwrap();
    assert_eq!(
        conn.prepare("SELECT count(*) FROM sqlite_schema")
            .unwrap()
            .run_collect_rows()
            .unwrap(),
        vec![vec![Value::from_i64(0)]]
    );
}

/// Makes a table only while the file that its argument names exists, and
/// declares the schema that the file holds, as a module that reads a file
/// does. A test deletes the file to make the module refuse to connect, or
/// writes a schema that does not parse.
#[derive(turso_ext::VTabModuleDerive)]
struct FileSchemaModule;

impl VTabModule for FileSchemaModule {
    type Table = CStoreTable;
    const VTAB_KIND: VTabKind = VTabKind::VirtualTable;
    const NAME: &'static str = "file_schema";
    const READONLY: bool = false;

    fn create(args: &[turso_ext::Value]) -> std::result::Result<(String, Self::Table), ResultCode> {
        let path = args
            .first()
            .and_then(|arg| arg.to_text())
            .ok_or(ResultCode::InvalidArgs)?;
        let schema =
            std::fs::read_to_string(path.trim_matches('\'')).map_err(|_| ResultCode::Error)?;
        Ok((
            schema,
            CStoreTable {
                rows: Vec::new(),
                before: None,
            },
        ))
    }
}

static LIVE_COUNTED_TABLES: AtomicI64 = AtomicI64::new(0);

/// Counts its live table objects, so a test sees when they are freed.
#[derive(turso_ext::VTabModuleDerive)]
struct CountedModule;

impl VTabModule for CountedModule {
    type Table = CountedTable;
    const VTAB_KIND: VTabKind = VTabKind::VirtualTable;
    const NAME: &'static str = "counted_module";

    fn create(
        _args: &[turso_ext::Value],
    ) -> std::result::Result<(String, Self::Table), ResultCode> {
        LIVE_COUNTED_TABLES.fetch_add(1, Ordering::SeqCst);
        Ok(("CREATE TABLE x(value INTEGER)".into(), CountedTable))
    }
}

struct CountedTable;

impl Drop for CountedTable {
    fn drop(&mut self) {
        LIVE_COUNTED_TABLES.fetch_sub(1, Ordering::SeqCst);
    }
}

impl VTable for CountedTable {
    type Cursor = CStoreCursor;
    type Error = String;

    fn open(
        &self,
        _conn: Option<std::sync::Arc<turso_ext::Connection>>,
    ) -> std::result::Result<Self::Cursor, String> {
        Ok(CStoreCursor {
            rows: Vec::new(),
            index: 0,
        })
    }
}

/// Each schema load makes new table objects. The objects of the old schema
/// are freed with it, so the count does not grow with each ALTER TABLE. A
/// connection frees its objects when it closes, and DROP TABLE frees all
/// of them. One test does all of this, because the count is shared.
#[test]
fn virtual_table_objects_are_freed() {
    let register = |conn: &Arc<Connection>| {
        let api = unsafe { conn._build_turso_ext() };
        let code = unsafe { CountedModule::register_CountedModule(&api) };
        unsafe { conn._free_extension_ctx(api) };
        assert_eq!(code, ResultCode::OK);
    };
    let conn = connection(
        OpenOptions::new(Arc::new(SqliteDialect))
            .db_opts(turso_core::DatabaseOpts::new().with_attach(true)),
    );
    register(&conn);

    conn.execute("CREATE TABLE t(a)").unwrap();
    conn.execute("CREATE VIRTUAL TABLE kv USING counted_module")
        .unwrap();
    conn.execute("SELECT * FROM kv").unwrap();
    let before = LIVE_COUNTED_TABLES.load(Ordering::SeqCst);
    for i in 0..10 {
        conn.execute(format!("ALTER TABLE t ADD COLUMN c{i}"))
            .unwrap();
        conn.execute("SELECT * FROM kv").unwrap();
    }
    assert_eq!(LIVE_COUNTED_TABLES.load(Ordering::SeqCst), before);

    for i in 0..10 {
        let other = conn
            .db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        register(&other);
        other.execute("SELECT * FROM kv").unwrap();
        // Half of the connections close, and half are only dropped.
        if i % 2 == 0 {
            other.close().unwrap();
        }
    }
    assert_eq!(LIVE_COUNTED_TABLES.load(Ordering::SeqCst), before);

    conn.execute("DROP TABLE kv").unwrap();
    assert_eq!(LIVE_COUNTED_TABLES.load(Ordering::SeqCst), 0);

    // The table of an attached database keeps the objects of each connection
    // that uses it. A connection that closes frees its object there too.
    let dir = tempfile::tempdir().unwrap();
    let aux_path = dir.path().join("aux.db");
    let aux_path = aux_path.to_str().unwrap();
    // ATTACH takes this database from the registry of open databases, with
    // the schema that this connection loaded with the module.
    let aux_db = Database::open_file(
        Arc::new(turso_core::PlatformIO::new().unwrap()),
        aux_path,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let aux = aux_db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    register(&aux);
    aux.execute("CREATE VIRTUAL TABLE kv USING counted_module")
        .unwrap();
    conn.execute(format!("ATTACH '{aux_path}' AS aux")).unwrap();
    let other = conn
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    register(&other);
    other
        .execute(format!("ATTACH '{aux_path}' AS aux"))
        .unwrap();
    let before = LIVE_COUNTED_TABLES.load(Ordering::SeqCst);
    other.execute("SELECT * FROM aux.kv").unwrap();
    assert_eq!(LIVE_COUNTED_TABLES.load(Ordering::SeqCst), before + 1);
    other.close().unwrap();
    assert_eq!(LIVE_COUNTED_TABLES.load(Ordering::SeqCst), before);
}

static FAIL_DESTROY: AtomicBool = AtomicBool::new(false);

/// Keeps rows like CStoreModule. Its xDestroy fails while FAIL_DESTROY is
/// set.
#[derive(turso_ext::VTabModuleDerive)]
struct FailingDestroyModule;

impl VTabModule for FailingDestroyModule {
    type Table = FailingDestroyTable;
    const VTAB_KIND: VTabKind = VTabKind::VirtualTable;
    const NAME: &'static str = "failing_destroy_module";
    const READONLY: bool = false;

    fn create(
        _args: &[turso_ext::Value],
    ) -> std::result::Result<(String, Self::Table), ResultCode> {
        Ok((
            "CREATE TABLE x(value INTEGER)".into(),
            FailingDestroyTable(Vec::new()),
        ))
    }
}

struct FailingDestroyTable(Vec<i64>);

impl VTable for FailingDestroyTable {
    type Cursor = CStoreCursor;
    type Error = String;

    fn open(
        &self,
        _conn: Option<std::sync::Arc<turso_ext::Connection>>,
    ) -> std::result::Result<Self::Cursor, String> {
        Ok(CStoreCursor {
            rows: self.0.clone(),
            index: 0,
        })
    }

    fn insert(&mut self, args: &[turso_ext::Value]) -> std::result::Result<i64, String> {
        self.0.push(args[0].to_integer().unwrap());
        Ok(self.0.len() as i64)
    }

    fn destroy(&mut self) -> std::result::Result<(), String> {
        if FAIL_DESTROY.load(Ordering::SeqCst) {
            return Err("xDestroy fails".into());
        }
        Ok(())
    }
}

/// The module frees the table object in xDestroy also when xDestroy fails.
/// The failed DROP TABLE leaves the table, and the next use connects it
/// again.
#[test]
fn virtual_table_failed_destroy() {
    let conn = connection(OpenOptions::new(Arc::new(SqliteDialect)));
    let api = unsafe { conn._build_turso_ext() };
    let code = unsafe { FailingDestroyModule::register_FailingDestroyModule(&api) };
    unsafe { conn._free_extension_ctx(api) };
    assert_eq!(code, ResultCode::OK);
    let values = |sql: &str| conn.prepare(sql).unwrap().run_collect_rows().unwrap();

    conn.execute("CREATE VIRTUAL TABLE kv USING failing_destroy_module")
        .unwrap();
    conn.execute("INSERT INTO kv VALUES (1)").unwrap();
    FAIL_DESTROY.store(true, Ordering::SeqCst);
    assert!(conn.execute("DROP TABLE kv").is_err());
    assert!(values("SELECT value FROM kv").is_empty());
    conn.execute("INSERT INTO kv VALUES (2)").unwrap();
    assert_eq!(
        values("SELECT value FROM kv"),
        vec![vec![Value::from_i64(2)]]
    );
    assert!(conn.execute("DROP TABLE kv").is_err());
    FAIL_DESTROY.store(false, Ordering::SeqCst);
    conn.execute("DROP TABLE kv").unwrap();
    assert!(values("SELECT name FROM sqlite_schema").is_empty());
}

/// DROP TABLE destroys the table object. When ROLLBACK or ROLLBACK TO
/// brings the table back, the next use connects it again, as in SQLite.
#[test]
fn virtual_table_drop_rolled_back() {
    let conn = c_store_connection();
    let values = |sql: &str| conn.prepare(sql).unwrap().run_collect_rows().unwrap();

    conn.execute("CREATE VIRTUAL TABLE kv USING c_store_module")
        .unwrap();
    conn.execute("INSERT INTO kv VALUES (1)").unwrap();
    conn.execute("BEGIN").unwrap();
    conn.execute("DROP TABLE kv").unwrap();
    conn.execute("ROLLBACK").unwrap();
    assert!(values("SELECT value FROM kv").is_empty());
    conn.execute("INSERT INTO kv VALUES (2)").unwrap();
    assert_eq!(
        values("SELECT value FROM kv"),
        vec![vec![Value::from_i64(2)]]
    );

    conn.execute("SAVEPOINT s").unwrap();
    conn.execute("DROP TABLE kv").unwrap();
    conn.execute("ROLLBACK TO s").unwrap();
    conn.execute("RELEASE s").unwrap();
    assert!(values("SELECT value FROM kv").is_empty());
    conn.execute("INSERT INTO kv VALUES (3)").unwrap();
    assert_eq!(
        values("SELECT value FROM kv"),
        vec![vec![Value::from_i64(3)]]
    );
}

/// After the ROLLBACK or ROLLBACK TO of a change of the schema of an
/// attached database, the next use connects each virtual table of that
/// schema again, as for main and as in SQLite. So the rows that the module
/// keeps in its table object are gone.
#[test]
fn rollback_of_an_attached_schema_change_connects_its_virtual_tables_again() {
    let dir = tempfile::tempdir().unwrap();
    let (_aux_db, conn) = c_store_connection_with_attached_kv(&dir.path().join("aux.db"));
    let values = |sql: &str| conn.prepare(sql).unwrap().run_collect_rows().unwrap();

    conn.execute("INSERT INTO aux.kv VALUES (1)").unwrap();
    conn.execute("BEGIN").unwrap();
    conn.execute("ALTER TABLE aux.t ADD COLUMN b").unwrap();
    conn.execute("ROLLBACK").unwrap();
    assert!(values("SELECT value FROM aux.kv").is_empty());

    conn.execute("INSERT INTO aux.kv VALUES (2)").unwrap();
    conn.execute("SAVEPOINT s").unwrap();
    conn.execute("ALTER TABLE aux.t ADD COLUMN b").unwrap();
    conn.execute("ROLLBACK TO s").unwrap();
    conn.execute("RELEASE s").unwrap();
    assert!(values("SELECT value FROM aux.kv").is_empty());
}

/// A ROLLBACK TO that rolls back no schema change keeps the table object of
/// the connection, with the rows that the module keeps in it.
#[test]
fn rollback_to_without_a_schema_change_keeps_the_table_object() {
    let conn = c_store_connection();
    let values = |sql: &str| conn.prepare(sql).unwrap().run_collect_rows().unwrap();

    conn.execute("CREATE VIRTUAL TABLE kv USING c_store_module")
        .unwrap();
    conn.execute("INSERT INTO kv VALUES (1)").unwrap();
    conn.execute("SAVEPOINT s").unwrap();
    conn.execute("ROLLBACK TO s").unwrap();
    conn.execute("RELEASE s").unwrap();
    assert_eq!(
        values("SELECT value FROM kv"),
        vec![vec![Value::from_i64(1)]]
    );
}

static TXN_LOG: Mutex<Vec<&'static str>> = Mutex::new(Vec::new());

/// Logs the calls that a transaction makes on its table objects.
#[derive(turso_ext::VTabModuleDerive)]
struct TxnLogModule;

impl VTabModule for TxnLogModule {
    type Table = TxnLogTable;
    const VTAB_KIND: VTabKind = VTabKind::VirtualTable;
    const NAME: &'static str = "txn_log_module";
    const READONLY: bool = false;

    fn create(
        _args: &[turso_ext::Value],
    ) -> std::result::Result<(String, Self::Table), ResultCode> {
        Ok(("CREATE TABLE x(value INTEGER)".into(), TxnLogTable))
    }
}

struct TxnLogTable;

impl VTable for TxnLogTable {
    type Cursor = CStoreCursor;
    type Error = String;

    fn open(
        &self,
        _conn: Option<std::sync::Arc<turso_ext::Connection>>,
    ) -> std::result::Result<Self::Cursor, String> {
        Ok(CStoreCursor {
            rows: Vec::new(),
            index: 0,
        })
    }

    fn begin(&mut self) -> std::result::Result<(), String> {
        TXN_LOG.lock().push("begin");
        Ok(())
    }

    fn insert(&mut self, _args: &[turso_ext::Value]) -> std::result::Result<i64, String> {
        TXN_LOG.lock().push("insert");
        Ok(1)
    }

    fn destroy(&mut self) -> std::result::Result<(), String> {
        TXN_LOG.lock().push("destroy");
        Ok(())
    }

    fn commit(&mut self) -> std::result::Result<(), String> {
        TXN_LOG.lock().push("commit");
        Ok(())
    }
}

/// COMMIT does not call xCommit on the object that DROP TABLE destroyed in
/// the same transaction, as the module frees the object in xDestroy.
#[test]
fn virtual_table_written_then_dropped_in_one_transaction() {
    let conn = connection(OpenOptions::new(Arc::new(SqliteDialect)));
    let api = unsafe { conn._build_turso_ext() };
    let code = unsafe { TxnLogModule::register_TxnLogModule(&api) };
    unsafe { conn._free_extension_ctx(api) };
    assert_eq!(code, ResultCode::OK);

    conn.execute("CREATE VIRTUAL TABLE kv USING txn_log_module")
        .unwrap();
    conn.execute("BEGIN").unwrap();
    conn.execute("INSERT INTO kv VALUES (1)").unwrap();
    conn.execute("DROP TABLE kv").unwrap();
    conn.execute("COMMIT").unwrap();
    assert_eq!(*TXN_LOG.lock(), ["begin", "insert", "destroy"]);
    assert!(conn.prepare("SELECT value FROM kv").is_err());
}

/// After ROLLBACK of a transaction that changed the schema, the next use
/// connects each virtual table again, as in SQLite.
#[test]
fn virtual_table_connects_again_after_schema_rollback() {
    let conn = c_store_connection();
    let values = |sql: &str| conn.prepare(sql).unwrap().run_collect_rows().unwrap();

    conn.execute("CREATE TABLE t(a)").unwrap();
    conn.execute("CREATE VIRTUAL TABLE kv USING c_store_module")
        .unwrap();
    conn.execute("INSERT INTO kv VALUES (1)").unwrap();
    conn.execute("BEGIN").unwrap();
    conn.execute("ALTER TABLE t ADD COLUMN b").unwrap();
    conn.execute("ROLLBACK").unwrap();
    assert!(values("SELECT value FROM kv").is_empty());
}

/// Each connection has its own table object. A DROP TABLE that one
/// connection rolls back does not change the object of another connection.
#[test]
fn virtual_table_objects_are_per_connection() {
    let conn = c_store_connection();
    let values =
        |c: &Arc<Connection>, sql: &str| c.prepare(sql).unwrap().run_collect_rows().unwrap();
    conn.execute("CREATE VIRTUAL TABLE kv USING c_store_module")
        .unwrap();
    conn.execute("INSERT INTO kv VALUES (1)").unwrap();

    let other = conn
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    let api = unsafe { other._build_turso_ext() };
    let code = unsafe { CStoreModule::register_CStoreModule(&api) };
    unsafe { other._free_extension_ctx(api) };
    assert_eq!(code, ResultCode::OK);
    assert!(values(&other, "SELECT value FROM kv").is_empty());
    other.execute("BEGIN").unwrap();
    other.execute("DROP TABLE kv").unwrap();
    other.execute("ROLLBACK").unwrap();
    other.execute("INSERT INTO kv VALUES (2)").unwrap();

    assert_eq!(
        values(&conn, "SELECT value FROM kv"),
        vec![vec![Value::from_i64(1)]]
    );
    assert_eq!(
        values(&other, "SELECT value FROM kv"),
        vec![vec![Value::from_i64(2)]]
    );
}

/// DETACH drops the table objects of the connection, as SQLite drops them
/// with the schema of the database. Here another connection keeps the
/// database open, so ATTACH again finds the same schema. The virtual table
/// then gets a new table object, without the rows that the module kept in
/// the old one.
#[test]
fn detach_drops_the_virtual_table_objects_of_the_connection() {
    let dir = tempfile::tempdir().unwrap();
    let aux_path = dir.path().join("aux.db");
    let (_aux_db, conn) = c_store_connection_with_attached_kv(&aux_path);
    let values = |sql: &str| conn.prepare(sql).unwrap().run_collect_rows().unwrap();
    conn.execute("INSERT INTO aux.kv VALUES (1)").unwrap();
    assert_eq!(
        values("SELECT value FROM aux.kv"),
        vec![vec![Value::from_i64(1)]]
    );
    conn.execute("DETACH aux").unwrap();
    conn.execute(format!("ATTACH '{}' AS aux", aux_path.display()))
        .unwrap();
    assert!(values("SELECT value FROM aux.kv").is_empty());
}

/// CREATE VIRTUAL TABLE writes the schema row and the schema cookie before
/// the schema load calls the module. When the module refuses the arguments,
/// only the statement rolls back, and the connection goes back to the schema
/// from before it. The transaction goes on, and COMMIT keeps the INSERT from
/// before the failed statement, as in SQLite.
#[test]
fn failed_create_virtual_table_in_transaction() {
    for end in ["COMMIT", "ROLLBACK"] {
        let conn = connection(OpenOptions::new(Arc::new(SqliteDialect)));
        let api = unsafe { conn._build_turso_ext() };
        let code = unsafe { CArgumentsModule::register_CArgumentsModule(&api) };
        unsafe { conn._free_extension_ctx(api) };
        assert_eq!(code, ResultCode::OK);
        let values =
            |c: &Arc<Connection>, sql: &str| c.prepare(sql).unwrap().run_collect_rows().unwrap();

        conn.execute("CREATE TABLE t(a)").unwrap();
        conn.execute("BEGIN").unwrap();
        conn.execute("INSERT INTO t VALUES (1)").unwrap();
        assert!(conn
            .execute("CREATE VIRTUAL TABLE bad USING c_arguments_module(1)")
            .is_err());
        assert_eq!(
            values(&conn, "SELECT a FROM t"),
            vec![vec![Value::from_i64(1)]]
        );
        conn.execute(end).unwrap();
        conn.execute("CREATE TABLE u(x)").unwrap();
        let kept = if end == "COMMIT" {
            vec![vec![Value::from_i64(1)]]
        } else {
            vec![]
        };
        let other = conn
            .db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        assert_eq!(values(&other, "SELECT a FROM t"), kept);
        assert_eq!(
            values(&other, "SELECT name FROM sqlite_schema ORDER BY name"),
            vec![vec![Value::build_text("t")], vec![Value::build_text("u")]]
        );
    }
}

/// The load of the schemas after a failed statement in a transaction also
/// finds the module of a virtual table that the connection did not load.
/// Only the statement rolls back, and the transaction goes on.
#[test]
fn failed_drop_column_in_transaction_without_the_module() {
    let conn = c_store_connection();
    conn.execute("CREATE TABLE t(x, y)").unwrap();
    conn.execute("CREATE VIEW v AS SELECT y FROM t").unwrap();
    conn.execute("CREATE VIRTUAL TABLE kv USING c_store_module")
        .unwrap();
    let other = conn
        .db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();

    other.execute("BEGIN").unwrap();
    other.execute("INSERT INTO t VALUES (1, 2)").unwrap();
    let err = other.execute("ALTER TABLE t DROP COLUMN y").unwrap_err();
    assert!(err.to_string().contains("cannot drop column"), "{err}");
    other.execute("INSERT INTO t VALUES (3, 4)").unwrap();
    other.execute("COMMIT").unwrap();
    assert_eq!(
        other
            .prepare("SELECT x, y FROM t ORDER BY x")
            .unwrap()
            .run_collect_rows()
            .unwrap(),
        vec![
            vec![Value::from_i64(1), Value::from_i64(2)],
            vec![Value::from_i64(3), Value::from_i64(4)],
        ]
    );
}

/// The schema load after a failed statement in a transaction keeps a
/// virtual table whose module declares a schema that does not parse any
/// more, as the load after ALTER TABLE does. So only the statement rolls
/// back, as in SQLite, the transaction goes on, and a statement on the
/// table fails.
#[test]
fn failed_statement_in_transaction_keeps_a_virtual_table_whose_schema_does_not_parse() {
    let dir = tempfile::tempdir().unwrap();
    let schema_file = dir.path().join("schema.sql");
    std::fs::write(&schema_file, "CREATE TABLE x(value INTEGER)").unwrap();
    let conn = file_schema_connection();
    conn.execute("CREATE TABLE t(a)").unwrap();
    conn.execute("INSERT INTO t VALUES (1), (1)").unwrap();
    conn.execute(format!(
        "CREATE VIRTUAL TABLE fv USING file_schema('{}')",
        schema_file.display()
    ))
    .unwrap();
    let values = |sql: &str| conn.prepare(sql).unwrap().run_collect_rows().unwrap();

    conn.execute("BEGIN").unwrap();
    conn.execute("INSERT INTO t VALUES (2)").unwrap();
    std::fs::write(&schema_file, "not a schema").unwrap();
    // The statement sets the schema cookie, and then the load of its row
    // fails. The load after the rollback keeps the table fv.
    let err = conn
        .execute(format!(
            "CREATE VIRTUAL TABLE fv2 USING file_schema('{}')",
            schema_file.display()
        ))
        .unwrap_err();
    assert!(err.to_string().contains("syntax error"), "{err}");
    assert!(!conn.get_auto_commit());
    assert!(conn.execute("SELECT value FROM fv").is_err());
    conn.execute("COMMIT").unwrap();
    assert_eq!(
        values("SELECT a FROM t"),
        vec![
            vec![Value::from_i64(1)],
            vec![Value::from_i64(1)],
            vec![Value::from_i64(2)]
        ]
    );
}

/// The schema load after a failed statement in a transaction keeps a
/// virtual table that its module cannot connect any more, as the load after
/// ALTER TABLE does. So only the statement rolls back, as in SQLite, and the
/// transaction goes on.
#[test]
fn failed_statement_in_transaction_keeps_a_virtual_table_that_cannot_connect() {
    let dir = tempfile::tempdir().unwrap();
    let schema_file = dir.path().join("schema.sql");
    std::fs::write(&schema_file, "CREATE TABLE x(value INTEGER)").unwrap();
    let conn = file_schema_connection();
    conn.execute("CREATE TABLE t(a, b)").unwrap();
    conn.execute("CREATE VIEW v AS SELECT b FROM t").unwrap();
    conn.execute("INSERT INTO t VALUES (1, 1)").unwrap();
    conn.execute(format!(
        "CREATE VIRTUAL TABLE fv USING file_schema('{}')",
        schema_file.display()
    ))
    .unwrap();
    let values = |sql: &str| conn.prepare(sql).unwrap().run_collect_rows().unwrap();

    conn.execute("BEGIN").unwrap();
    conn.execute("INSERT INTO t VALUES (2, 2)").unwrap();
    std::fs::remove_file(&schema_file).unwrap();
    // DROP COLUMN fails after it loaded the main schema again.
    let err = conn.execute("ALTER TABLE t DROP COLUMN b").unwrap_err();
    assert!(err.to_string().contains("cannot drop column"), "{err}");
    assert!(!conn.get_auto_commit());
    conn.execute("COMMIT").unwrap();
    assert_eq!(
        values("SELECT b FROM v"),
        vec![vec![Value::from_i64(1)], vec![Value::from_i64(2)]]
    );
}

/// A statement that fails in a transaction loads again only the schemas
/// that it changed in memory. CREATE UNIQUE INDEX fails on duplicate rows
/// before it changes a schema, and DROP COLUMN of a temp table changes only
/// the schema of temp. So both keep the table object that the connection
/// has for a virtual table of the main schema, with the rows that the
/// module keeps in it, as in SQLite.
#[test]
fn failed_statement_in_transaction_keeps_the_objects_of_an_unchanged_schema() {
    let conn = c_store_connection();
    let values = |sql: &str| conn.prepare(sql).unwrap().run_collect_rows().unwrap();
    conn.execute("CREATE VIRTUAL TABLE kv USING c_store_module")
        .unwrap();
    conn.execute("INSERT INTO kv VALUES (1)").unwrap();
    conn.execute("CREATE TABLE t(a)").unwrap();
    conn.execute("INSERT INTO t VALUES (1), (1)").unwrap();
    conn.execute("CREATE TEMP TABLE tt(a, b)").unwrap();
    conn.execute("CREATE TEMP VIEW tv AS SELECT b FROM tt")
        .unwrap();

    conn.execute("BEGIN").unwrap();
    let err = conn.execute("CREATE UNIQUE INDEX u ON t(a)").unwrap_err();
    assert!(
        err.to_string().contains("UNIQUE constraint failed"),
        "{err}"
    );
    let err = conn.execute("ALTER TABLE tt DROP COLUMN b").unwrap_err();
    assert!(err.to_string().contains("cannot drop column"), "{err}");
    conn.execute("COMMIT").unwrap();
    assert_eq!(
        values("SELECT value FROM kv"),
        vec![vec![Value::from_i64(1)]]
    );
    assert!(values("SELECT b FROM tv").is_empty());
}

/// A failed statement loads again only the temp and attached schemas that it
/// changed. Here DROP COLUMN of a temp table fails after ALTER TABLE changed
/// the schema of an attached database in the same transaction. The virtual
/// table of the attached database keeps its table object, with the rows that
/// the module keeps in it.
#[test]
fn failed_statement_in_transaction_keeps_the_objects_of_an_unchanged_attached_schema() {
    let dir = tempfile::tempdir().unwrap();
    let (_aux_db, conn) = c_store_connection_with_attached_kv(&dir.path().join("aux.db"));
    let values = |sql: &str| conn.prepare(sql).unwrap().run_collect_rows().unwrap();
    conn.execute("CREATE TEMP TABLE tt(a, b)").unwrap();
    conn.execute("CREATE TEMP VIEW tv AS SELECT b FROM tt")
        .unwrap();

    conn.execute("BEGIN").unwrap();
    conn.execute("ALTER TABLE aux.t ADD COLUMN b").unwrap();
    conn.execute("INSERT INTO aux.kv VALUES (1)").unwrap();
    let err = conn.execute("ALTER TABLE tt DROP COLUMN b").unwrap_err();
    assert!(err.to_string().contains("cannot drop column"), "{err}");
    assert_eq!(
        values("SELECT value FROM aux.kv"),
        vec![vec![Value::from_i64(1)]]
    );
    conn.execute("COMMIT").unwrap();
    assert!(values("SELECT b FROM tv").is_empty());
}

fn c_store_connection() -> Arc<Connection> {
    let conn = connection(OpenOptions::new(Arc::new(SqliteDialect)));
    register_c_store_module(&conn);
    conn
}

/// A connection with `c_store_module` that attaches, as `aux`, the database
/// at `aux_path` with the virtual table `kv` of the module and the table
/// `t(a)`. ATTACH takes that database from the registry of open databases,
/// with the schema that its own connection loaded with the module, so the
/// returned database must stay open.
fn c_store_connection_with_attached_kv(
    aux_path: &std::path::Path,
) -> (Arc<Database>, Arc<Connection>) {
    let aux_path = aux_path.to_str().unwrap();
    let aux_db = Database::open_file(
        Arc::new(turso_core::PlatformIO::new().unwrap()),
        aux_path,
        Arc::new(SqliteDialect),
    )
    .unwrap();
    let aux = aux_db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap();
    register_c_store_module(&aux);
    aux.execute("CREATE VIRTUAL TABLE kv USING c_store_module")
        .unwrap();
    aux.execute("CREATE TABLE t(a)").unwrap();
    let conn = connection(
        OpenOptions::new(Arc::new(SqliteDialect))
            .db_opts(turso_core::DatabaseOpts::new().with_attach(true)),
    );
    register_c_store_module(&conn);
    conn.execute(format!("ATTACH '{aux_path}' AS aux")).unwrap();
    (aux_db, conn)
}

fn register_c_store_module(conn: &Arc<Connection>) {
    let api = unsafe { conn._build_turso_ext() };
    let code = unsafe { CStoreModule::register_CStoreModule(&api) };
    unsafe { conn._free_extension_ctx(api) };
    assert_eq!(code, ResultCode::OK);
}

fn file_schema_connection() -> Arc<Connection> {
    let conn = connection(OpenOptions::new(Arc::new(SqliteDialect)));
    let api = unsafe { conn._build_turso_ext() };
    let code = unsafe { FileSchemaModule::register_FileSchemaModule(&api) };
    unsafe { conn._free_extension_ctx(api) };
    assert_eq!(code, ResultCode::OK);
    conn
}

fn connection(options: OpenOptions) -> Arc<Connection> {
    Database::open(Arc::new(MemoryIO::new()), ":memory:", options)
        .unwrap()
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap()
}

fn collect(stmt: &mut Statement, queue: &Arc<Mutex<Vec<Completion>>>) -> Vec<Vec<Value>> {
    let mut rows = Vec::new();
    for _ in 0..500 {
        match stmt.step().unwrap() {
            StepResult::Row => rows.push(stmt.row().unwrap().get_values().cloned().collect()),
            StepResult::Done => return rows,
            StepResult::IO => {
                for completion in queue.lock().drain(..) {
                    completion.complete(0);
                }
            }
            other => panic!("unexpected step result {other:?}"),
        }
    }
    panic!("statement did not finish");
}

fn finish<T>(
    queue: &Arc<Mutex<Vec<Completion>>>,
    mut operation: impl FnMut() -> IOResultOr<T>,
) -> T {
    for _ in 0..20 {
        match operation().unwrap() {
            IOResult::Done(value) => return value,
            IOResult::IO(_) => {
                for completion in queue.lock().drain(..) {
                    completion.complete(0);
                }
            }
        }
    }
    panic!("operation did not finish");
}

#[derive(Debug)]
struct Gate {
    queue: Arc<Mutex<Vec<Completion>>>,
    pending: Option<Completion>,
    remaining: u8,
}

impl Gate {
    fn new(queue: Arc<Mutex<Vec<Completion>>>) -> Self {
        Self {
            queue,
            pending: None,
            remaining: 2,
        }
    }

    fn wait(&mut self) -> Option<IOCompletions> {
        if let Some(pending) = &self.pending {
            if !pending.finished() {
                return Some(IOCompletions(pending.clone()));
            }
            self.pending = None;
            self.remaining -= 1;
        }
        if self.remaining == 0 {
            return None;
        }
        let completion = Completion::new_wait();
        self.queue.lock().push(completion.clone());
        self.pending = Some(completion.clone());
        Some(IOCompletions(completion))
    }

    fn reset(&mut self) {
        assert!(self.pending.is_none());
        self.remaining = 2;
    }
}

#[derive(Debug)]
struct DelayedScalar {
    queue: Arc<Mutex<Vec<Completion>>>,
    created: Arc<AtomicUsize>,
    dropped: Arc<AtomicUsize>,
}

impl ScalarFunction for DelayedScalar {
    type Call = DelayedCall;

    fn create_call(&self) -> Result<Self::Call> {
        self.created.fetch_add(1, Ordering::SeqCst);
        Ok(DelayedCall {
            gate: Gate::new(self.queue.clone()),
            dropped: self.dropped.clone(),
        })
    }
}

struct DelayedCall {
    gate: Gate,
    dropped: Arc<AtomicUsize>,
}

impl ScalarCall for DelayedCall {
    type Output = Value;

    fn step(&mut self, _context: &ScalarFuncContext<'_>, args: &[Register]) -> IOResultOr<Value> {
        if let Some(io) = self.gate.wait() {
            return Ok(IOResult::IO(io));
        }
        let left = integer(args[0].get_value());
        if left < 0 {
            return Err(LimboError::ExtensionError("negative first argument".into()).into());
        }
        Ok(IOResult::Done(Value::from_i64(
            left * 10 + integer(args[1].get_value()),
        )))
    }
}

impl Drop for DelayedCall {
    fn drop(&mut self) {
        self.dropped.fetch_add(1, Ordering::SeqCst);
    }
}

#[derive(Debug)]
struct NestedSum {
    queue: Arc<Mutex<Vec<Completion>>>,
}

impl ScalarFunction for NestedSum {
    type Call = NestedSumCall;

    fn create_call(&self) -> Result<Self::Call> {
        Ok(NestedSumCall {
            statement: None,
            total: 0,
            gate: Gate::new(self.queue.clone()),
        })
    }
}

struct NestedSumCall {
    statement: Option<Statement>,
    total: i64,
    gate: Gate,
}

impl ScalarCall for NestedSumCall {
    type Output = Value;

    fn step(&mut self, context: &ScalarFuncContext<'_>, args: &[Register]) -> IOResultOr<Value> {
        if self.statement.is_none() {
            self.statement = Some(
                context
                    .connection
                    .prepare_internal("SELECT x FROM input_values")?,
            );
        }
        if let Some(io) = self.gate.wait() {
            return Ok(IOResult::IO(io));
        }
        turso_core::return_if_io!(self
            .statement
            .as_mut()
            .unwrap()
            .run_with_row_callback_nonblock(|row| {
                self.total += integer(row.get_value(0));
                Ok(())
            }));
        let offset = integer(args[0].get_value());
        if offset < 0 {
            return Err(LimboError::InvalidArgument("negative offset".into()).into());
        }
        Ok(IOResult::Done(Value::from_i64(self.total + offset)))
    }
}

#[derive(Debug)]
struct WeightedSum {
    queue: Arc<Mutex<Vec<Completion>>>,
    created: Arc<AtomicUsize>,
}

impl AggregateFunction for WeightedSum {
    type Accumulator = WeightedAccumulator;

    fn create_accumulator(&self) -> Result<Self::Accumulator> {
        self.created.fetch_add(1, Ordering::SeqCst);
        Ok(WeightedAccumulator {
            total: 0,
            count: 0,
            gate: Gate::new(self.queue.clone()),
        })
    }
}

#[derive(Debug)]
struct WeightedAccumulator {
    total: i64,
    count: usize,
    gate: Gate,
}

impl Aggregate for WeightedAccumulator {
    fn step(&mut self, args: &[Value]) -> IOResultOr<()> {
        if let Some(io) = self.gate.wait() {
            return Ok(IOResult::IO(io));
        }
        self.total += integer(&args[0]) * integer(&args[1]);
        self.count += 1;
        self.gate.reset();
        Ok(IOResult::Done(()))
    }

    fn finalize(&mut self) -> IOResultOr<Value> {
        if let Some(io) = self.gate.wait() {
            return Ok(IOResult::IO(io));
        }
        Ok(IOResult::Done(Value::from_i64(if self.count == 0 {
            -99
        } else {
            self.total
        })))
    }
}

#[derive(Debug)]
struct ArgumentsModule {
    expected: Vec<Value>,
    addresses: Option<(usize, usize)>,
    calls: Arc<AtomicUsize>,
}

impl VirtualTableModule for ArgumentsModule {
    type Table = RowsTable;

    fn schema(&self, args: &[Value]) -> Result<String> {
        self.check_args(args);
        Ok("CREATE TABLE x(value INTEGER)".into())
    }

    fn create(&self, args: &[Value]) -> Result<Self::Table> {
        self.check_args(args);
        Ok(RowsTable {
            queue: Arc::new(Mutex::new(Vec::new())),
            rows: Arc::new(Mutex::new(Vec::new())),
            events: Arc::new(Mutex::new(Vec::new())),
            writable: false,
            before: None,
        })
    }
}

impl ArgumentsModule {
    fn check_args(&self, args: &[Value]) {
        assert_eq!(args, self.expected);
        if let Some((text, blob)) = self.addresses {
            assert_eq!(args[3].to_text().unwrap().as_ptr() as usize, text);
            assert_eq!(args[4].as_blob().as_ptr() as usize, blob);
        }
        self.calls.fetch_add(1, Ordering::SeqCst);
    }
}

#[derive(Debug)]
struct InnocuousModule<M>(M);

impl<M: VirtualTableModule> VirtualTableModule for InnocuousModule<M> {
    type Table = M::Table;

    fn schema(&self, args: &[Value]) -> Result<String> {
        self.0.schema(args)
    }

    fn create(&self, args: &[Value]) -> Result<Self::Table> {
        self.0.create(args)
    }

    fn innocuous(&self) -> bool {
        true
    }
}

#[derive(Clone, Debug)]
struct RowsModule {
    queue: Arc<Mutex<Vec<Completion>>>,
    rows: Arc<Mutex<Vec<(i64, i64)>>>,
    events: Arc<Mutex<Vec<&'static str>>>,
    writable: bool,
}

impl VirtualTableModule for RowsModule {
    type Table = RowsTable;

    fn schema(&self, _args: &[Value]) -> Result<String> {
        Ok("CREATE TABLE x(value INTEGER, lower_bound INTEGER HIDDEN)".into())
    }

    fn create(&self, _args: &[Value]) -> Result<Self::Table> {
        Ok(RowsTable {
            queue: self.queue.clone(),
            rows: self.rows.clone(),
            events: self.events.clone(),
            writable: self.writable,
            before: None,
        })
    }
}

#[derive(Debug)]
struct RowsTable {
    queue: Arc<Mutex<Vec<Completion>>>,
    rows: Arc<Mutex<Vec<(i64, i64)>>>,
    events: Arc<Mutex<Vec<&'static str>>>,
    writable: bool,
    before: Option<Vec<(i64, i64)>>,
}

impl VirtualTable for RowsTable {
    type Cursor = RowsCursor;

    fn open(&self, _connection: Arc<Connection>) -> Result<Self::Cursor> {
        Ok(RowsCursor {
            rows: self.rows.clone(),
            selected: Vec::new(),
            index: 0,
            gate: Gate::new(self.queue.clone()),
        })
    }

    fn best_index(
        &self,
        constraints: &[ConstraintInfo],
        _order_by: &[OrderByInfo],
    ) -> Result<IndexInfo, ResultCode> {
        Ok(IndexInfo {
            idx_num: 7,
            idx_str: Some("lower".into()),
            constraint_usages: constraints
                .iter()
                .map(|c| ConstraintUsage {
                    argv_index: (c.column_index == 1 && c.op == ConstraintOp::Eq && c.usable)
                        .then_some(1),
                    omit: c.column_index == 1 && c.op == ConstraintOp::Eq && c.usable,
                })
                .collect(),
            ..Default::default()
        })
    }

    fn readonly(&self) -> bool {
        !self.writable
    }

    fn create_update(&mut self, args: Vec<Value>) -> Result<Box<dyn TableUpdate>> {
        Ok(Box::new(RowsUpdate {
            args,
            rows: self.rows.clone(),
            events: self.events.clone(),
            gate: Gate::new(self.queue.clone()),
        }))
    }

    fn begin(&mut self) -> Result<()> {
        assert!(self.before.is_none());
        self.before = Some(self.rows.lock().clone());
        self.events.lock().push("begin");
        Ok(())
    }

    fn commit(&mut self) -> Result<()> {
        assert!(self.before.take().is_some());
        self.events.lock().push("commit");
        Ok(())
    }

    fn rollback(&mut self) -> Result<()> {
        *self.rows.lock() = self.before.take().unwrap();
        self.events.lock().push("rollback");
        Ok(())
    }

    fn destroy(&mut self) -> Result<()> {
        self.events.lock().push("destroy");
        Ok(())
    }
}

struct RowsCursor {
    rows: Arc<Mutex<Vec<(i64, i64)>>>,
    selected: Vec<(i64, i64)>,
    index: usize,
    gate: Gate,
}

impl VirtualTableCursor for RowsCursor {
    fn filter(&mut self, args: &[Value], idx_str: Option<&str>, idx_num: i32) -> IOResultOr<bool> {
        assert_eq!(idx_str, Some("lower"));
        assert_eq!(idx_num, 7);
        if let Some(io) = self.gate.wait() {
            return Ok(IOResult::IO(io));
        }
        let lower = args.first().map(integer).unwrap_or(i64::MIN);
        self.selected = self
            .rows
            .lock()
            .iter()
            .copied()
            .filter(|(_, value)| *value >= lower)
            .collect();
        self.index = 0;
        self.gate.reset();
        Ok(IOResult::Done(!self.selected.is_empty()))
    }

    fn next(&mut self) -> IOResultOr<bool> {
        if let Some(io) = self.gate.wait() {
            return Ok(IOResult::IO(io));
        }
        self.index += 1;
        self.gate.reset();
        Ok(IOResult::Done(self.index < self.selected.len()))
    }

    fn column(&mut self, column: usize) -> IOResultOr<Value> {
        if let Some(io) = self.gate.wait() {
            return Ok(IOResult::IO(io));
        }
        self.gate.reset();
        Ok(IOResult::Done(match column {
            0 => Value::from_i64(self.selected[self.index].1),
            1 => Value::Null,
            _ => unreachable!("unknown column"),
        }))
    }

    fn rowid(&self) -> i64 {
        self.selected[self.index].0
    }
}

struct RowsUpdate {
    args: Vec<Value>,
    rows: Arc<Mutex<Vec<(i64, i64)>>>,
    events: Arc<Mutex<Vec<&'static str>>>,
    gate: Gate,
}

impl TableUpdate for RowsUpdate {
    fn step(&mut self) -> IOResultOr<Option<i64>> {
        if let Some(io) = self.gate.wait() {
            return Ok(IOResult::IO(io));
        }
        if self.args[0] != Value::Null && self.args[1] == Value::Null {
            let mut rows = self.rows.lock();
            let index = rows
                .iter()
                .position(|(id, _)| *id == integer(&self.args[0]))
                .unwrap();
            rows.remove(index);
            self.events.lock().push("write");
            return Ok(IOResult::Done(None));
        }
        let value = integer(&self.args[2]);
        if value < 0 {
            return Err(LimboError::ExtensionError("negative value".into()).into());
        }
        let mut rows = self.rows.lock();
        if self.args[0] != Value::Null {
            let row = rows
                .iter_mut()
                .find(|(id, _)| *id == integer(&self.args[0]))
                .unwrap();
            *row = (integer(&self.args[1]), value);
            self.events.lock().push("write");
            return Ok(IOResult::Done(None));
        }
        let rowid = rows.len() as i64 + 1;
        rows.push((rowid, value));
        self.events.lock().push("write");
        Ok(IOResult::Done(Some(rowid)))
    }
}

/// A writable module with one TEXT column that stores the values it receives
/// unchanged.
#[derive(Clone, Debug)]
struct TextStoreModule {
    rows: Arc<Mutex<Vec<Value>>>,
}

impl VirtualTableModule for TextStoreModule {
    type Table = TextStoreTable;

    fn schema(&self, _args: &[Value]) -> Result<String> {
        Ok("CREATE TABLE x(value TEXT)".into())
    }

    fn create(&self, _args: &[Value]) -> Result<Self::Table> {
        Ok(TextStoreTable {
            rows: self.rows.clone(),
        })
    }
}

#[derive(Debug)]
struct TextStoreTable {
    rows: Arc<Mutex<Vec<Value>>>,
}

impl VirtualTable for TextStoreTable {
    type Cursor = TextStoreCursor;

    fn open(&self, _connection: Arc<Connection>) -> Result<Self::Cursor> {
        Ok(TextStoreCursor {
            rows: self.rows.lock().clone(),
            index: 0,
        })
    }

    fn best_index(
        &self,
        _constraints: &[ConstraintInfo],
        _order_by: &[OrderByInfo],
    ) -> Result<IndexInfo, ResultCode> {
        Ok(IndexInfo::default())
    }

    fn readonly(&self) -> bool {
        false
    }

    fn create_update(&mut self, args: Vec<Value>) -> Result<Box<dyn TableUpdate>> {
        Ok(Box::new(TextStoreUpdate {
            args,
            rows: self.rows.clone(),
        }))
    }
}

struct TextStoreCursor {
    rows: Vec<Value>,
    index: usize,
}

impl VirtualTableCursor for TextStoreCursor {
    fn filter(
        &mut self,
        _args: &[Value],
        _idx_str: Option<&str>,
        _idx_num: i32,
    ) -> IOResultOr<bool> {
        self.index = 0;
        Ok(IOResult::Done(!self.rows.is_empty()))
    }

    fn next(&mut self) -> IOResultOr<bool> {
        self.index += 1;
        Ok(IOResult::Done(self.index < self.rows.len()))
    }

    fn column(&mut self, column: usize) -> IOResultOr<Value> {
        assert_eq!(column, 0);
        Ok(IOResult::Done(self.rows[self.index].clone()))
    }

    fn rowid(&self) -> i64 {
        self.index as i64 + 1
    }
}

struct TextStoreUpdate {
    args: Vec<Value>,
    rows: Arc<Mutex<Vec<Value>>>,
}

impl TableUpdate for TextStoreUpdate {
    fn step(&mut self) -> IOResultOr<Option<i64>> {
        assert_eq!(self.args[0], Value::Null, "only INSERT is supported");
        let mut rows = self.rows.lock();
        rows.push(self.args[2].clone());
        Ok(IOResult::Done(Some(rows.len() as i64)))
    }
}

fn integer(value: &Value) -> i64 {
    let Value::Numeric(Numeric::Integer(value)) = value else {
        panic!("expected integer, got {value:?}");
    };
    *value
}

#[derive(turso_ext::VTabModuleDerive)]
struct CArgumentsModule;

impl VTabModule for CArgumentsModule {
    type Table = CStoreTable;
    const VTAB_KIND: VTabKind = VTabKind::VirtualTable;
    const NAME: &'static str = "c_arguments_module";

    fn create(args: &[turso_ext::Value]) -> std::result::Result<(String, Self::Table), ResultCode> {
        if args.len() != 5
            || args[0].value_type() != turso_ext::ValueType::Null
            || args[1].to_integer() != Some(-7)
            || args[2].to_float() != Some(2.5)
            || args[3].to_text() != Some("λ, native\0argument")
            || args[4].to_blob().as_deref() != Some(&[0, 17, 255])
        {
            return Err(ResultCode::InvalidArgs);
        }
        Ok((
            "CREATE TABLE x(value INTEGER)".into(),
            CStoreTable {
                rows: vec![args[1].to_integer().unwrap()],
                before: None,
            },
        ))
    }
}

#[derive(turso_ext::VTabModuleDerive)]
struct CStoreModule;

impl VTabModule for CStoreModule {
    type Table = CStoreTable;
    const VTAB_KIND: VTabKind = VTabKind::VirtualTable;
    const NAME: &'static str = "c_store_module";
    const READONLY: bool = false;

    fn create(
        _args: &[turso_ext::Value],
    ) -> std::result::Result<(String, Self::Table), ResultCode> {
        Ok((
            "CREATE TABLE x(value INTEGER)".into(),
            CStoreTable {
                rows: Vec::new(),
                before: None,
            },
        ))
    }
}

struct CStoreTable {
    rows: Vec<i64>,
    before: Option<Vec<i64>>,
}

impl VTable for CStoreTable {
    type Cursor = CStoreCursor;
    type Error = String;

    fn open(
        &self,
        _conn: Option<std::sync::Arc<turso_ext::Connection>>,
    ) -> std::result::Result<Self::Cursor, String> {
        Ok(CStoreCursor {
            rows: self.rows.clone(),
            index: 0,
        })
    }

    fn begin(&mut self) -> std::result::Result<(), String> {
        assert!(self.before.is_none());
        self.before = Some(self.rows.clone());
        Ok(())
    }

    fn commit(&mut self) -> std::result::Result<(), String> {
        assert!(self.before.take().is_some());
        Ok(())
    }

    fn rollback(&mut self) -> std::result::Result<(), String> {
        self.rows = self.before.take().unwrap();
        Ok(())
    }

    fn insert(&mut self, args: &[turso_ext::Value]) -> std::result::Result<i64, String> {
        if self.before.is_none() {
            return Err("insert without an active transaction".into());
        }
        self.rows.push(args[0].to_integer().unwrap());
        Ok(self.rows.len() as i64)
    }
}

struct CStoreCursor {
    rows: Vec<i64>,
    index: usize,
}

impl VTabCursor for CStoreCursor {
    type Error = String;

    fn filter(&mut self, _args: &[turso_ext::Value], _idx: Option<(&str, i32)>) -> ResultCode {
        self.index = 0;
        if self.eof() {
            ResultCode::EOF
        } else {
            ResultCode::OK
        }
    }

    fn rowid(&self) -> i64 {
        self.index as i64 + 1
    }

    fn column(&self, idx: u32) -> std::result::Result<turso_ext::Value, String> {
        assert_eq!(idx, 0);
        Ok(turso_ext::Value::from_integer(self.rows[self.index]))
    }

    fn eof(&self) -> bool {
        self.index >= self.rows.len()
    }

    fn next(&mut self) -> ResultCode {
        self.index += 1;
        if self.eof() {
            ResultCode::EOF
        } else {
            ResultCode::OK
        }
    }
}

unsafe extern "C" fn unused_aggregate_init(_context: usize) -> *mut turso_ext::AggCtx {
    unreachable!("the test never creates an aggregate accumulator")
}

unsafe extern "C" fn unused_aggregate_step(
    _context: usize,
    _ctx: *mut turso_ext::AggCtx,
    _argc: i32,
    _argv: *const turso_ext::Value,
) -> turso_ext::Value {
    unreachable!("the test never steps an aggregate")
}

unsafe extern "C" fn unused_aggregate_finalize(
    _context: usize,
    _ctx: *mut turso_ext::AggCtx,
) -> turso_ext::Value {
    unreachable!("the test never finalizes an aggregate")
}

unsafe extern "C" fn c_double(
    _context: usize,
    argc: i32,
    argv: *const turso_ext::Value,
    _context_destructor: Option<turso_ext::ContextDestructor>,
    _value_destructor: Option<turso_ext::ValueDestructor>,
) -> turso_ext::Value {
    assert_eq!(argc, 1);
    let value = unsafe { &*argv }.to_integer().unwrap();
    turso_ext::Value::from_integer(value * 2)
}

/// Every built-in extension scalar function that declares a return type, with
/// arguments for which it returns a value that is not NULL.
const DECLARED_FUNCTION_CALLS: &[(&str, &str)] = &[
    ("time_now", ""),
    ("time_date", "2011, 11, 18"),
    ("make_date", "2011, 11, 18"),
    ("make_timestamp", "2011, 11, 18, 15, 56, 35"),
    ("time_get_year", "time_date(2011, 11, 18)"),
    ("time_get_month", "time_date(2011, 11, 18)"),
    ("time_get_day", "time_date(2011, 11, 18)"),
    ("time_get_hour", "time_date(2011, 11, 18)"),
    ("time_get_minute", "time_date(2011, 11, 18)"),
    ("time_get_second", "time_date(2011, 11, 18)"),
    ("time_get_nano", "time_date(2011, 11, 18)"),
    ("time_get_weekday", "time_date(2011, 11, 18)"),
    ("time_get_yearday", "time_date(2011, 11, 18)"),
    ("time_get_isoyear", "time_date(2011, 11, 18)"),
    ("time_get_isoweek", "time_date(2011, 11, 18)"),
    ("time_unix", "1321631795"),
    ("to_timestamp", "1321631795"),
    ("time_milli", "1321631795666"),
    ("time_micro", "1321631795666777"),
    ("time_nano", "1321631795666777888"),
    ("time_to_unix", "time_unix(1321631795)"),
    ("time_to_milli", "time_unix(1321631795)"),
    ("time_to_micro", "time_unix(1321631795)"),
    ("time_to_nano", "time_unix(1321631795)"),
    (
        "time_after",
        "time_date(2011, 11, 19), time_date(2011, 11, 18)",
    ),
    (
        "time_before",
        "time_date(2011, 11, 18), time_date(2011, 11, 19)",
    ),
    (
        "time_compare",
        "time_date(2011, 11, 18), time_date(2011, 11, 19)",
    ),
    (
        "time_equal",
        "time_date(2011, 11, 18), time_date(2011, 11, 18)",
    ),
    ("dur_ns", ""),
    ("dur_us", ""),
    ("dur_ms", ""),
    ("dur_s", ""),
    ("dur_m", ""),
    ("dur_h", ""),
    ("time_add", "time_date(2025, 1, 1), 3600000000000"),
    ("time_add_date", "time_date(2011, 11, 18), 5"),
    (
        "time_sub",
        "time_date(2011, 11, 19), time_date(2011, 11, 18)",
    ),
    ("time_since", "time_date(2011, 11, 18)"),
    ("time_until", "time_date(2011, 11, 18)"),
    (
        "time_trunc",
        "time_date(2011, 11, 18, 15, 56, 35), 3600000000000",
    ),
    (
        "time_round",
        "time_date(2011, 11, 18, 15, 56, 35), 3600000000000",
    ),
    ("time_fmt_iso", "time_date(2011, 11, 18)"),
    ("time_fmt_datetime", "time_date(2011, 11, 18)"),
    ("time_fmt_date", "time_date(2011, 11, 18)"),
    ("time_fmt_time", "time_date(2011, 11, 18)"),
    ("time_parse", "'2011-11-18T15:56:35Z'"),
    ("uuid4_str", ""),
    ("gen_random_uuid", ""),
    ("uuid4", ""),
    ("uuid7_str", ""),
    ("uuid7", ""),
    ("uuid7_timestamp_ms", "uuid7()"),
    ("uuid_str", "uuid4()"),
    ("uuid_blob", "uuid4_str()"),
    ("regexp", "'a+', 'caat'"),
];

#[test]
fn declared_return_type_of_extension_functions_matches_what_they_return() {
    let conn = connection(OpenOptions::new(Arc::new(SqliteDialect)));
    let declared: Vec<(String, ReturnType)> = conn
        .syms
        .read()
        .functions
        .iter()
        .filter_map(|(name, func)| func.func.return_type().map(|t| (name.clone(), t)))
        .collect();
    assert!(!declared.is_empty());

    for (name, return_type) in &declared {
        let args = DECLARED_FUNCTION_CALLS
            .iter()
            .find(|(n, _)| n == name)
            .unwrap_or_else(|| {
                panic!(
                    "{name} declares {return_type:?}: add a call for it to DECLARED_FUNCTION_CALLS"
                )
            })
            .1;
        let expected = match return_type {
            // A function that answers a condition returns the integer 1 or 0.
            ReturnType::Integer | ReturnType::Boolean => "integer",
            ReturnType::Real => "real",
            ReturnType::Text => "text",
            ReturnType::Blob => "blob",
        };
        let sql = format!("SELECT typeof({name}({args}))");
        let mut stmt = conn.prepare(&sql).unwrap();
        let mut rows = Vec::new();
        loop {
            match stmt.step().unwrap() {
                StepResult::Row => rows.push(stmt.row().unwrap().get_values().cloned().collect()),
                StepResult::Done => break,
                StepResult::IO => stmt._io().step().unwrap(),
                other => panic!("unexpected step result {other:?}"),
            }
        }
        let rows: Vec<Vec<Value>> = rows;
        assert_eq!(
            rows,
            vec![vec![Value::from_text(expected)]],
            "{sql}: declared {return_type:?}"
        );
    }

    for (name, _) in DECLARED_FUNCTION_CALLS {
        assert!(
            declared.iter().any(|(n, _)| n == name),
            "{name} is in DECLARED_FUNCTION_CALLS but declares no return type"
        );
    }
}
