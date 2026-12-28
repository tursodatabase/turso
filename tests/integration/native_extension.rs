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
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    let mut schema = <dyn Dialect>::new_schema(&SqliteDialect).unwrap();
    schema
        .handle_schema_row(
            "table",
            "reloaded",
            "reloaded",
            0,
            Some(&format!(
                "create virtual table reloaded using argument_module{args}"
            )),
            turso_core::MAIN_DB_ID,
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
    assert_eq!(calls.load(Ordering::SeqCst), 5);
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
fn create_virtual_table_writes_to_the_database_that_its_name_names() {
    let queue = Arc::new(Mutex::new(Vec::new()));
    let conn = connection(
        OpenOptions::new(Arc::new(SqliteDialect))
            .db_opts(turso_core::DatabaseOpts::new().with_attach(true))
            .native_module(
                "rows",
                VTabKind::VirtualTable,
                RowsModule {
                    queue: queue.clone(),
                    rows: Arc::new(Mutex::new(vec![(1, 4)])),
                    events: Arc::new(Mutex::new(Vec::new())),
                    writable: false,
                },
            ),
    );
    let query = |sql: &str| collect(&mut conn.prepare(sql).unwrap(), &queue);

    // Like SQLite, the database is checked before the module.
    for sql in [
        "CREATE VIRTUAL TABLE nosuch.w USING rows",
        "CREATE VIRTUAL TABLE nosuch.w USING nosuchmodule",
    ] {
        let err = conn.execute(sql).unwrap_err();
        assert!(
            err.to_string().contains("no such database: nosuch"),
            "{err}"
        );
    }
    conn.execute("CREATE VIRTUAL TABLE temp.w2 USING rows")
        .unwrap();
    assert!(query("SELECT name FROM main.sqlite_schema").is_empty());
    assert_eq!(
        query("SELECT name FROM temp.sqlite_schema"),
        vec![vec![Value::build_text("w2")]]
    );
    assert_eq!(
        query("SELECT value FROM temp.w2"),
        vec![vec![Value::from_i64(4)]]
    );
    conn.execute("CREATE VIRTUAL TABLE IF NOT EXISTS temp.w2 USING nosuchmodule")
        .unwrap();
    let err = conn
        .execute("CREATE VIRTUAL TABLE temp.w2 USING rows")
        .unwrap_err();
    assert!(err.to_string().contains("table w2 already exists"), "{err}");

    conn.execute("ATTACH ':memory:' AS aux").unwrap();
    conn.execute("CREATE VIRTUAL TABLE aux.v USING rows")
        .unwrap();
    assert!(query("SELECT name FROM main.sqlite_schema").is_empty());
    assert_eq!(
        query("SELECT name FROM aux.sqlite_schema"),
        vec![vec![Value::build_text("v")]]
    );
    assert_eq!(
        query("SELECT value FROM aux.v"),
        vec![vec![Value::from_i64(4)]]
    );
    conn.execute("DROP TABLE aux.v").unwrap();
    assert!(query("SELECT name FROM aux.sqlite_schema").is_empty());
}

#[test]
fn create_virtual_table_if_not_exists_creates_a_new_table() {
    let queue = Arc::new(Mutex::new(Vec::new()));
    let conn = connection(OpenOptions::new(Arc::new(SqliteDialect)).native_module(
        "row_store",
        VTabKind::VirtualTable,
        RowsModule {
            queue: queue.clone(),
            rows: Arc::new(Mutex::new(vec![(1, 4)])),
            events: Arc::new(Mutex::new(Vec::new())),
            writable: false,
        },
    ));
    let query = |sql: &str| collect(&mut conn.prepare(sql).unwrap(), &queue);
    for db in ["main", "temp"] {
        // The second statement finds the table of the first one.
        for _ in 0..2 {
            conn.execute(format!(
                "CREATE VIRTUAL TABLE IF NOT EXISTS {db}.fresh USING row_store(a, b)"
            ))
            .unwrap();
        }
        assert_eq!(
            query(&format!("SELECT value FROM {db}.fresh")),
            vec![vec![Value::from_i64(4)]]
        );
        // Like SQLite, the stored text has no IF NOT EXISTS and no schema name.
        assert_eq!(
            query(&format!("SELECT sql FROM {db}.sqlite_schema")),
            vec![vec![Value::build_text(
                "CREATE VIRTUAL TABLE fresh USING row_store(a, b)\n \
                 /*fresh(value INTEGER, lower_bound INTEGER HIDDEN)*/"
            )]]
        );
    }
}

#[test]
fn create_virtual_table_checks_its_name_as_create_table_does() {
    let queue = Arc::new(Mutex::new(Vec::new()));
    let conn = connection(OpenOptions::new(Arc::new(SqliteDialect)).native_module(
        "rows",
        VTabKind::VirtualTable,
        RowsModule {
            queue: queue.clone(),
            rows: Arc::new(Mutex::new(Vec::new())),
            events: Arc::new(Mutex::new(Vec::new())),
            writable: false,
        },
    ));
    let query = |sql: &str| collect(&mut conn.prepare(sql).unwrap(), &queue);
    conn.execute("CREATE TABLE t(x)").unwrap();
    conn.execute("CREATE INDEX i ON t(x)").unwrap();
    conn.execute("CREATE TEMP VIEW tv AS SELECT 1").unwrap();

    // IF NOT EXISTS is satisfied by a view, as it is for CREATE TABLE.
    conn.execute("CREATE VIRTUAL TABLE IF NOT EXISTS temp.tv USING rows")
        .unwrap();
    for (sql, message) in [
        (
            "CREATE VIRTUAL TABLE temp.tv USING rows",
            "view tv already exists",
        ),
        (
            "CREATE VIRTUAL TABLE IF NOT EXISTS i USING rows",
            "there is already an index named i",
        ),
        (
            "CREATE VIRTUAL TABLE sqlite_v USING rows",
            "reserved for internal use: sqlite_v",
        ),
        (
            "CREATE VIRTUAL TABLE temp.sqlite_v USING rows",
            "reserved for internal use: sqlite_v",
        ),
    ] {
        let err = conn.execute(sql).unwrap_err();
        assert!(err.to_string().contains(message), "{sql}: {err}");
    }
    assert_eq!(
        query("SELECT name FROM main.sqlite_schema ORDER BY name"),
        vec![vec![Value::build_text("i")], vec![Value::build_text("t")]]
    );
    assert_eq!(
        query("SELECT name FROM temp.sqlite_schema"),
        vec![vec![Value::build_text("tv")]]
    );
}

#[test]
fn virtual_tables_of_the_same_name_in_main_and_temp_are_different_tables() {
    let queue = Arc::new(Mutex::new(Vec::new()));
    let module = |rows: Vec<(i64, i64)>, events: &Arc<Mutex<Vec<&'static str>>>| RowsModule {
        queue: queue.clone(),
        rows: Arc::new(Mutex::new(rows)),
        events: events.clone(),
        writable: true,
    };
    let main_events = Arc::new(Mutex::new(Vec::new()));
    let temp_events = Arc::new(Mutex::new(Vec::new()));
    let conn = connection(
        OpenOptions::new(Arc::new(SqliteDialect))
            .native_module(
                "main_rows",
                VTabKind::VirtualTable,
                module(vec![(1, 10)], &main_events),
            )
            .native_module(
                "temp_rows",
                VTabKind::VirtualTable,
                module(vec![(1, 20)], &temp_events),
            ),
    );
    let query = |sql: &str| collect(&mut conn.prepare(sql).unwrap(), &queue);
    conn.execute("CREATE VIRTUAL TABLE w USING main_rows")
        .unwrap();
    conn.execute("CREATE VIRTUAL TABLE temp.w USING temp_rows")
        .unwrap();
    assert_eq!(
        query("SELECT value FROM main.w"),
        vec![vec![Value::from_i64(10)]]
    );
    assert_eq!(
        query("SELECT value FROM temp.w"),
        vec![vec![Value::from_i64(20)]]
    );

    // The transaction callbacks of the table in main find that table.
    query("INSERT INTO main.w(value) VALUES (11)");
    assert_eq!(*main_events.lock(), vec!["begin", "write", "commit"]);

    // A reload of the schema of main keeps the table of main.
    conn.db
        .connect(ConnectOpts::new(SessionRole::Superuser))
        .unwrap()
        .execute("CREATE TABLE unrelated(x)")
        .unwrap();
    assert_eq!(
        query("SELECT value FROM main.w"),
        vec![vec![Value::from_i64(10)], vec![Value::from_i64(11)]]
    );

    conn.execute("DROP TABLE temp.w").unwrap();
    assert_eq!(temp_events.lock().last(), Some(&"destroy"));
    assert_eq!(main_events.lock().last(), Some(&"commit"));
    conn.execute("DROP TABLE main.w").unwrap();
    assert_eq!(main_events.lock().last(), Some(&"destroy"));
}

#[test]
fn schema_reload_connects_the_virtual_table_that_the_stored_row_describes() {
    // A transaction replaces `v` of the module `first` with a table of `second`.
    // `other_connection` is whether another connection than the reloading one does it.
    let value_after_reload = |other_connection: bool, end: &str| {
        let queue = Arc::new(Mutex::new(Vec::new()));
        let module = |value| RowsModule {
            queue: queue.clone(),
            rows: Arc::new(Mutex::new(vec![(1, value)])),
            events: Arc::new(Mutex::new(Vec::new())),
            writable: false,
        };
        let conn = connection(
            OpenOptions::new(Arc::new(SqliteDialect))
                .native_module("first", VTabKind::VirtualTable, module(10))
                .native_module("second", VTabKind::VirtualTable, module(20)),
        );
        conn.execute("CREATE VIRTUAL TABLE v USING first").unwrap();
        let writer = if other_connection {
            conn.db
                .connect(ConnectOpts::new(SessionRole::Superuser))
                .unwrap()
        } else {
            conn.clone()
        };
        for sql in [
            "BEGIN",
            "DROP TABLE v",
            "CREATE VIRTUAL TABLE v USING second",
            end,
        ] {
            writer.execute(sql).unwrap();
        }
        conn.force_reparse_schema().unwrap();
        collect(&mut conn.prepare("SELECT value FROM v").unwrap(), &queue)
    };
    assert_eq!(
        [
            value_after_reload(true, "COMMIT"),
            value_after_reload(false, "ROLLBACK"),
        ],
        [
            vec![vec![Value::from_i64(20)]],
            vec![vec![Value::from_i64(10)]],
        ]
    );
}

/// A reload uses the module table that the connection has, because a new one can
/// lose data that the module keeps in memory.
#[test]
fn schema_reload_keeps_the_module_table_of_an_unchanged_virtual_table() {
    let calls = Arc::new(AtomicUsize::new(0));
    let conn = connection(OpenOptions::new(Arc::new(SqliteDialect)).native_module(
        "argument_module",
        VTabKind::VirtualTable,
        ArgumentsModule {
            expected: vec![Value::from_text("a /* c */ b"), Value::from_text("'x,y'")],
            addresses: None,
            calls: calls.clone(),
        },
    ));
    conn.execute("CREATE VIRTUAL TABLE v USING argument_module(  a /* c */ b ,, 'x,y' /* d */)")
        .unwrap();
    let created = calls.load(Ordering::SeqCst);
    conn.force_reparse_schema().unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), created);
}

#[test]
fn drop_table_finds_a_virtual_table_whose_rename_was_rolled_back() {
    let queue = Arc::new(Mutex::new(Vec::new()));
    let events = Arc::new(Mutex::new(Vec::new()));
    let conn = connection(OpenOptions::new(Arc::new(SqliteDialect)).native_module(
        "rows",
        VTabKind::VirtualTable,
        RowsModule {
            queue: queue.clone(),
            rows: Arc::new(Mutex::new(Vec::new())),
            events: events.clone(),
            writable: false,
        },
    ));
    let query = |sql: &str| collect(&mut conn.prepare(sql).unwrap(), &queue);

    for db in ["main", "temp"] {
        conn.execute(format!("CREATE VIRTUAL TABLE {db}.v USING rows"))
            .unwrap();
        conn.execute("BEGIN").unwrap();
        conn.execute(format!("ALTER TABLE {db}.v RENAME TO v9"))
            .unwrap();
        conn.execute("ROLLBACK").unwrap();
        // The rollback restores the old name, so DROP TABLE finds the table by it.
        conn.execute(format!("DROP TABLE {db}.v")).unwrap();
        assert_eq!(events.lock().last(), Some(&"destroy"));
        assert!(query(&format!("SELECT name FROM {db}.sqlite_schema")).is_empty());
    }
}

#[test]
fn renamed_virtual_table_can_be_written_and_dropped() {
    let queue = Arc::new(Mutex::new(Vec::new()));
    let events = Arc::new(Mutex::new(Vec::new()));
    let conn = connection(OpenOptions::new(Arc::new(SqliteDialect)).native_module(
        "rows",
        VTabKind::VirtualTable,
        RowsModule {
            queue: queue.clone(),
            rows: Arc::new(Mutex::new(Vec::new())),
            events: events.clone(),
            writable: true,
        },
    ));
    let query = |sql: &str| collect(&mut conn.prepare(sql).unwrap(), &queue);

    for db in ["main", "temp"] {
        conn.execute(format!("CREATE VIRTUAL TABLE {db}.v USING rows"))
            .unwrap();
        conn.execute(format!("ALTER TABLE {db}.v RENAME TO v9"))
            .unwrap();
        events.lock().clear();
        query(&format!("INSERT INTO {db}.v9(value) VALUES (1)"));
        conn.execute("BEGIN").unwrap();
        query(&format!("INSERT INTO {db}.v9(value) VALUES (2)"));
        conn.execute("ROLLBACK").unwrap();
        assert_eq!(
            *events.lock(),
            vec!["begin", "write", "commit", "begin", "write", "rollback"]
        );
        // DROP TABLE finds the table by its new name.
        conn.execute(format!("DROP TABLE {db}.v9")).unwrap();
        assert_eq!(events.lock().last(), Some(&"destroy"));
        assert!(query(&format!("SELECT name FROM {db}.sqlite_schema")).is_empty());
    }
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

/// DROP TABLE destroys the table of the module at once. When a rollback brings
/// the table back, its next use connects it to the module again, as in SQLite.
#[test]
fn virtual_table_connects_again_after_its_drop_is_rolled_back() {
    let queue = Arc::new(Mutex::new(Vec::new()));
    let events = Arc::new(Mutex::new(Vec::new()));
    let conn = connection(OpenOptions::new(Arc::new(SqliteDialect)).native_module(
        "native_store",
        VTabKind::VirtualTable,
        RowsModule {
            queue: queue.clone(),
            rows: Arc::new(Mutex::new(Vec::new())),
            events: events.clone(),
            writable: true,
        },
    ));
    assert_connects_again_after_rolled_back_drop(&conn, &queue, "native_store");
    assert_eq!(*events.lock(), vec!["destroy", "begin", "write", "commit"]);
}

#[test]
fn drop_table_after_a_rolled_back_drop_destroys_each_module_table_once() {
    let queue = Arc::new(Mutex::new(Vec::new()));
    let events = Arc::new(Mutex::new(Vec::new()));
    let conn = connection(OpenOptions::new(Arc::new(SqliteDialect)).native_module(
        "native_store",
        VTabKind::VirtualTable,
        RowsModule {
            queue: queue.clone(),
            rows: Arc::new(Mutex::new(Vec::new())),
            events: events.clone(),
            writable: true,
        },
    ));
    assert_drop_after_rolled_back_drop_destroys_once(&conn, &queue, "native_store", || {
        events
            .lock()
            .iter()
            .filter(|event| **event == "destroy")
            .count()
    });
}

/// The restored schema entry has the columns of the first declaration, so it
/// cannot use a table with other columns.
#[test]
fn virtual_table_does_not_connect_again_with_different_columns() {
    let queue = Arc::new(Mutex::new(Vec::new()));
    let changed = Arc::new(AtomicBool::new(false));
    let conn = connection(OpenOptions::new(Arc::new(SqliteDialect)).native_module(
        "changing",
        VTabKind::VirtualTable,
        ChangingModule {
            rows: RowsModule {
                queue: queue.clone(),
                rows: Arc::new(Mutex::new(Vec::new())),
                events: Arc::new(Mutex::new(Vec::new())),
                writable: true,
            },
            changed: changed.clone(),
        },
    ));
    conn.execute("CREATE VIRTUAL TABLE v USING changing")
        .unwrap();
    conn.execute("BEGIN").unwrap();
    conn.execute("DROP TABLE v").unwrap();
    conn.execute("ROLLBACK").unwrap();
    changed.store(true, Ordering::SeqCst);
    for _ in 0..2 {
        let err = conn
            .prepare("INSERT INTO v(value) VALUES (1)")
            .unwrap()
            .step()
            .unwrap_err();
        assert!(err.to_string().contains("different columns"), "{err}");
    }
    changed.store(false, Ordering::SeqCst);
    let mut select = conn.prepare("SELECT value FROM v").unwrap();
    assert!(collect(&mut select, &queue).is_empty());
}

/// SQLite does not call commit or rollback on a virtual table after it
/// calls destroy on it in the same transaction.
#[test]
fn transaction_end_does_not_call_a_dropped_virtual_table() {
    for end in ["COMMIT", "ROLLBACK"] {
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
        let mut insert = conn.prepare("INSERT INTO store(value) VALUES (1)").unwrap();
        collect(&mut insert, &queue);
        conn.execute("DROP TABLE store").unwrap();
        conn.execute(end).unwrap();
        assert_eq!(*events.lock(), vec!["begin", "write", "destroy"], "{end}");
    }
}

/// SQLite refuses to destroy a virtual table that has an open cursor, but an
/// open statement on another table does not stop the DROP.
#[test]
fn drop_table_of_a_virtual_table_fails_while_a_statement_reads_it() {
    for db in ["main", "temp"] {
        for in_transaction in [false, true] {
            let case = format!("{db} {in_transaction}");
            let queue = Arc::new(Mutex::new(Vec::new()));
            let events = Arc::new(Mutex::new(Vec::new()));
            let conn = connection(OpenOptions::new(Arc::new(SqliteDialect)).native_module(
                "native_store",
                VTabKind::VirtualTable,
                RowsModule {
                    queue: queue.clone(),
                    rows: Arc::new(Mutex::new(vec![(1, 13), (2, 27)])),
                    events: events.clone(),
                    writable: true,
                },
            ));
            conn.execute(format!("CREATE VIRTUAL TABLE {db}.v0 USING native_store"))
                .unwrap();
            conn.execute(format!("ALTER TABLE {db}.v0 RENAME TO v"))
                .unwrap();
            conn.execute("CREATE TABLE t(x)").unwrap();
            conn.execute("INSERT INTO t VALUES (1), (2)").unwrap();
            events.lock().clear();
            let drop_v = format!("DROP TABLE {db}.v");
            if in_transaction {
                conn.execute("BEGIN").unwrap();
            }

            let mut reader = conn.prepare(format!("SELECT value FROM {db}.v")).unwrap();
            let first = finish(&queue, || {
                Ok(match reader.step()? {
                    StepResult::Row => IOResult::Done(reader.row().unwrap().get_value(0).clone()),
                    StepResult::IO => IOResult::IO(reader.take_io_completions().unwrap()),
                    other => panic!("unexpected step result {other:?}"),
                })
            });
            assert_eq!(first, Value::from_i64(13), "{case}");
            let err = conn.execute(&drop_v).unwrap_err();
            assert!(matches!(err, LimboError::TableLocked), "{case}: {err}");
            assert!(events.lock().is_empty(), "{case}");
            assert_eq!(
                collect(&mut reader, &queue),
                vec![vec![Value::from_i64(27)]],
                "{case}"
            );

            // The first reader is done but not reset, and the second reads another table.
            let mut other = conn.prepare("SELECT x FROM t").unwrap();
            assert!(matches!(other.step().unwrap(), StepResult::Row));
            conn.execute(&drop_v).unwrap();
            assert_eq!(*events.lock(), vec!["destroy"], "{case}");
            assert_eq!(
                collect(&mut other, &queue),
                vec![vec![Value::from_i64(2)]],
                "{case}"
            );
            if in_transaction {
                conn.execute("COMMIT").unwrap();
            }
            let names = conn
                .prepare(format!(
                    "SELECT name FROM {db}.sqlite_schema WHERE name = 'v'"
                ))
                .unwrap()
                .run_collect_rows()
                .unwrap();
            assert!(names.is_empty(), "{case}");
        }
    }
}

/// SQLite counts only the cursors of the connection that runs the DROP. A
/// reader of another connection keeps its snapshot and reads its other rows.
#[test]
fn drop_table_of_a_virtual_table_ignores_the_readers_of_other_connections() {
    for end in [None, Some("COMMIT"), Some("ROLLBACK")] {
        let queue = Arc::new(Mutex::new(Vec::new()));
        let events = Arc::new(Mutex::new(Vec::new()));
        let writer = connection(OpenOptions::new(Arc::new(SqliteDialect)).native_module(
            "native_store",
            VTabKind::VirtualTable,
            RowsModule {
                queue: queue.clone(),
                rows: Arc::new(Mutex::new(vec![(1, 13), (2, 27)])),
                events: events.clone(),
                writable: true,
            },
        ));
        writer
            .execute("CREATE VIRTUAL TABLE v USING native_store")
            .unwrap();
        let other = writer
            .db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        let start_reader = |conn: &Arc<Connection>| {
            let mut reader = conn.prepare("SELECT value FROM v").unwrap();
            let first = finish(&queue, || {
                Ok(match reader.step()? {
                    StepResult::Row => IOResult::Done(reader.row().unwrap().get_value(0).clone()),
                    StepResult::IO => IOResult::IO(reader.take_io_completions().unwrap()),
                    other => panic!("unexpected step result {other:?}"),
                })
            });
            assert_eq!(first, Value::from_i64(13), "{end:?}");
            reader
        };
        let mut other_reader = start_reader(&other);

        // The connection still refuses the DROP for a reader of its own.
        let own_reader = start_reader(&writer);
        let err = writer.execute("DROP TABLE v").unwrap_err();
        assert!(matches!(err, LimboError::TableLocked), "{end:?}: {err}");
        drop(own_reader);

        if end.is_some() {
            writer.execute("BEGIN").unwrap();
        }
        writer.execute("DROP TABLE v").unwrap();
        assert_eq!(*events.lock(), vec!["destroy"], "{end:?}");
        assert_eq!(
            collect(&mut other_reader, &queue),
            vec![vec![Value::from_i64(27)]],
            "{end:?}"
        );
        if let Some(end) = end {
            writer.execute(end).unwrap();
        }
        let names = writer
            .prepare("SELECT name FROM sqlite_schema")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(names.is_empty(), end != Some("ROLLBACK"), "{end:?}");
    }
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
    assert_connects_again_after_rolled_back_drop(&conn, &queue, "c_store_module");
    assert_drop_after_rolled_back_drop_destroys_once(&conn, &queue, "c_store_module", || {
        C_STORE_DESTROYS.with(|count| count.get())
    });
    assert_drop_fails_while_a_statement_reads(&conn);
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

fn assert_drop_fails_while_a_statement_reads(conn: &Arc<Connection>) {
    conn.execute("CREATE VIRTUAL TABLE read_by_statement USING c_store_module")
        .unwrap();
    conn.execute("INSERT INTO read_by_statement VALUES (4), (17)")
        .unwrap();
    let destroyed = C_STORE_DESTROYS.get();
    let mut reader = conn.prepare("SELECT value FROM read_by_statement").unwrap();
    assert!(matches!(reader.step().unwrap(), StepResult::Row));
    let err = conn.execute("DROP TABLE read_by_statement").unwrap_err();
    assert!(matches!(err, LimboError::TableLocked), "{err}");
    assert_eq!(C_STORE_DESTROYS.get(), destroyed);
    assert!(matches!(reader.step().unwrap(), StepResult::Row));
    assert!(matches!(reader.step().unwrap(), StepResult::Done));
    // The reader is done but not reset, so it does not stop the DROP.
    conn.execute("DROP TABLE read_by_statement").unwrap();
    assert_eq!(C_STORE_DESTROYS.get(), destroyed + 1);
}

fn assert_connects_again_after_rolled_back_drop(
    conn: &Arc<Connection>,
    queue: &Arc<Mutex<Vec<Completion>>>,
    module: &str,
) {
    let query = |sql: &str| collect(&mut conn.prepare(sql).unwrap(), queue);
    conn.execute(format!("CREATE VIRTUAL TABLE again USING {module}"))
        .unwrap();
    conn.execute("BEGIN").unwrap();
    conn.execute("DROP TABLE again").unwrap();
    conn.execute("ROLLBACK").unwrap();
    assert!(query("SELECT value FROM again").is_empty());
    query("INSERT INTO again(value) VALUES (7)");
    assert_eq!(
        query("SELECT value FROM again"),
        vec![vec![Value::from_i64(7)]]
    );
}

/// `destroyed` returns how many tables of `module` were destroyed until now.
fn assert_drop_after_rolled_back_drop_destroys_once(
    conn: &Arc<Connection>,
    queue: &Arc<Mutex<Vec<Completion>>>,
    module: &str,
    destroyed: impl Fn() -> usize,
) {
    let query = |sql: &str| collect(&mut conn.prepare(sql).unwrap(), queue);
    for db in ["main", "temp"] {
        for (begin, rollback, end) in [
            ("BEGIN", "ROLLBACK", None),
            ("SAVEPOINT s", "ROLLBACK TO s", Some("RELEASE s")),
        ] {
            // A use after the rollback creates a second table of the module.
            for use_again in [false, true] {
                let case = format!("{db} {module} {rollback} {use_again}");
                conn.execute(format!("CREATE VIRTUAL TABLE {db}.v USING {module}"))
                    .unwrap();
                // CREATE destroys a C table that it makes to read the columns.
                let before = destroyed();
                conn.execute(begin).unwrap();
                conn.execute(format!("DROP TABLE {db}.v")).unwrap();
                conn.execute(rollback).unwrap();
                assert_eq!(destroyed() - before, 1, "{case}");
                if use_again {
                    query(&format!("SELECT value FROM {db}.v"));
                }
                conn.execute(format!("DROP TABLE {db}.v")).unwrap();
                if let Some(end) = end {
                    conn.execute(end).unwrap();
                }
                assert_eq!(destroyed() - before, 1 + usize::from(use_again), "{case}");
                let sql = format!("SELECT name FROM {db}.sqlite_schema WHERE name = 'v'");
                assert!(query(&sql).is_empty(), "{case}");
            }
        }
    }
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

/// [`RowsModule`] that declares one more column when `changed` is true.
#[derive(Debug)]
struct ChangingModule {
    rows: RowsModule,
    changed: Arc<AtomicBool>,
}

impl VirtualTableModule for ChangingModule {
    type Table = RowsTable;

    fn schema(&self, args: &[Value]) -> Result<String> {
        if self.changed.load(Ordering::SeqCst) {
            return Ok("CREATE TABLE x(value INTEGER, lower_bound INTEGER HIDDEN, more)".into());
        }
        self.rows.schema(args)
    }

    fn create(&self, args: &[Value]) -> Result<Self::Table> {
        self.rows.create(args)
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

thread_local! {
    /// How many times this thread destroyed a [`CStoreTable`].
    static C_STORE_DESTROYS: Cell<usize> = const { Cell::new(0) };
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

    fn destroy(&mut self) -> std::result::Result<(), String> {
        C_STORE_DESTROYS.with(|count| count.set(count.get() + 1));
        Ok(())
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
