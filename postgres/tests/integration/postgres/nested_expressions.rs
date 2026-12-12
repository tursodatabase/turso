use std::sync::Arc;
use turso_core::{Database, MemoryIO, OpenOptions};

/// tursopg runs each statement on a thread with a 2 MiB stack.
const WORKER_STACK: usize = 2 << 20;

/// The deepest `1+(1+(...))` that the expression depth limit of 100 allows:
/// each level adds two levels of expression.
const DEEPEST_ARITHMETIC: usize = 49;

/// The deepest `1+(1+(...))` that pg_query's protobuf decoder reads. Deeper gives 0A000.
const DEEPEST_DECODED_ARITHMETIC: usize = 46;

/// The translator of the PostgreSQL parse tree recurses one time for each
/// level of a nested expression. In a debug build, 44 levels of nested
/// arithmetic overflowed a 2 MiB stack and stopped the process. Each
/// depth up to the limit must give a result.
#[test]
fn nested_arithmetic_up_to_the_depth_limit_runs_on_a_2_mib_stack() {
    std::thread::Builder::new()
        .stack_size(WORKER_STACK)
        .spawn(|| {
            let db = Database::open(
                Arc::new(MemoryIO::new()),
                ":memory:",
                OpenOptions::new(Arc::new(turso_pg::PostgresDialect)),
            )
            .unwrap();
            let conn = turso_pg::Connection::connect(&db).unwrap();
            for depth in 1..=DEEPEST_ARITHMETIC {
                let sql = format!("SELECT {}1{}", "1+(".repeat(depth), ")".repeat(depth));
                match conn.execute(&sql) {
                    Ok(_) => assert!(depth <= DEEPEST_DECODED_ARITHMETIC, "depth {depth}"),
                    Err(err) if depth > DEEPEST_DECODED_ARITHMETIC => {
                        assert_eq!(err.sqlstate, "0A000", "depth {depth}: {err}")
                    }
                    Err(err) => panic!("depth {depth}: {err}"),
                }
            }
        }
    });
}

/// pg_query gives the parse tree to the translator as a Protobuf message, and
/// prost refused a message that nests more than 100 messages. A nested scalar
/// subquery is about six messages, so 16 nested subqueries failed with
/// "recursion limit reached". PostgreSQL accepts more than 1000.
///
/// Some PostgreSQL errors cause a retry with the SQLite parser.
/// The innermost value is `1::bigint`, which only the
/// PostgreSQL parser accepts, so the statement runs only if pg_query parses it.
#[test]
fn nested_scalar_subqueries_64_deep_run_through_the_postgresql_parser() {
    on_worker_stack(|conn| {
        for depth in [16, 64] {
            let sql = format!(
                "SELECT {}1::bigint{}",
                "(SELECT ".repeat(depth),
                ")".repeat(depth)
            );
            if let Err(err) = conn.execute(&sql) {
                panic!("depth {depth}: {err}");
            }
        }
    });
}

/// A depth error from either parsing or translation must stop the statement.
/// Retrying it with the SQLite parser can overflow the worker stack.
#[test]
fn depth_errors_stop_before_sqlite_fallback() {
    on_worker_stack(|conn| {
        for depth in [100, 1000, 10_000] {
            let sql = format!("SELECT {}1{}", "(SELECT ".repeat(depth), ")".repeat(depth));
            let error = conn.execute(&sql).unwrap_err();
            let report = turso_pg::ErrorReport::from(&error);
            assert_eq!(report.sqlstate, "54001", "depth {depth}: {error}");
            assert_eq!(report.message, "stack depth limit exceeded");
            conn.execute("SELECT 1::bigint").unwrap();
        }
    });
}

fn on_worker_stack(test: impl FnOnce(&Arc<turso_core::Connection>) + Send + 'static) {
    std::thread::Builder::new()
        .stack_size(WORKER_STACK)
        .spawn(move || {
            let db = Database::open(
                Arc::new(MemoryIO::new()),
                ":memory:",
                OpenOptions::new(Arc::new(turso_pg::PostgresDialect::default())),
            )
            .unwrap();
            let conn = db
                .connect(ConnectOpts::new(SessionRole::Superuser))
                .unwrap();
            test(&conn);
        })
        .expect("failed to spawn worker thread")
        .join()
        .expect("worker thread panicked");
}

/// Usual statements on threads whose whole stack is smaller than the reserve
/// of the stack checks. A host program can make such a thread, for example
/// with the default stack of musl (128 KiB). The checks must not refuse these
/// statements, because they do not go near the end of the stack.
#[test]
fn usual_statements_run_on_a_stack_smaller_than_the_reserve() {
    for kib in [192, 240] {
        std::thread::Builder::new()
            .stack_size(kib << 10)
            .spawn(move || {
                let db = Database::open(
                    Arc::new(MemoryIO::new()),
                    ":memory:",
                    OpenOptions::new(Arc::new(turso_pg::PostgresDialect::default())),
                )
                .unwrap();
                let conn = db
                    .connect(ConnectOpts::new(SessionRole::Superuser))
                    .unwrap();
                for sql in [
                    "SELECT 1::bigint + 1",
                    "CREATE TABLE t (a bigint PRIMARY KEY, b text)",
                    "CREATE INDEX t_b ON t (b)",
                    "INSERT INTO t VALUES (1, 'x'), (2, 'y')",
                    "SELECT b FROM t WHERE a IN (SELECT a FROM t WHERE b > 'a') ORDER BY b",
                    "WITH c AS (SELECT a FROM t) SELECT count(*) FROM c",
                    "UPDATE t SET b = upper(b) WHERE a = 1",
                    "DELETE FROM t WHERE a = 2",
                ] {
                    if let Err(err) = conn.execute(sql) {
                        panic!("{kib} KiB: {sql}: {err}");
                    }
                }
            })
            .expect("failed to spawn worker thread")
            .join()
            .expect("worker thread panicked");
    }
}

/// Statements whose translation copies a part of the parse tree, or walks a
/// chain of joins, before the translator checks the depth. In a debug build,
/// a copy of 48 nested subqueries overflowed a 2 MiB stack and stopped the
/// process, and in a release build a copy of 500 did. Each statement must give
/// a result or an error. An error is not a crash, so it is accepted.
#[test]
fn deep_statements_that_copy_the_parse_tree_run_on_a_2_mib_stack() {
    // The name of a statement, and the statement at a depth.
    type Statement = (&'static str, fn(usize) -> String);
    let statements: [Statement; 16] = [
        ("recursive CTE", |d| {
            format!("WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < (WITH r AS (SELECT 1 AS n) SELECT {}n{} FROM r)) SELECT * FROM r", "(SELECT ".repeat(d), ")".repeat(d))
        }),
        ("CHECK", |d| {
            format!(
                "CREATE TABLE c (a int CHECK ({} > 0))",
                "(".repeat(d) + "a" + &"+1)".repeat(d)
            )
        }),
        ("DEFAULT", |d| {
            format!(
                "CREATE TABLE c (a int DEFAULT {})",
                "(".repeat(d) + "1" + &"+1)".repeat(d)
            )
        }),
        ("GENERATED", |d| {
            format!(
                "CREATE TABLE c (a int, g int GENERATED ALWAYS AS ({}) STORED)",
                "(".repeat(d) + "a" + &"+1)".repeat(d)
            )
        }),
        ("ADD COLUMN", |d| {
            format!(
                "ALTER TABLE t ADD COLUMN c int DEFAULT {}",
                "(".repeat(d) + "1" + &"+1)".repeat(d)
            )
        }),
        ("CREATE SCHEMA", |d| {
            format!(
                "CREATE SCHEMA s CREATE TABLE c (a int CHECK ({} > 0))",
                "(".repeat(d) + "a" + &"+1)".repeat(d)
            )
        }),
        ("function body", |d| {
            format!(
                "CREATE FUNCTION f(x int) RETURNS int LANGUAGE sql AS 'SELECT {}x{}'",
                "CASE WHEN x > 0 THEN ".repeat(d),
                " ELSE 0 END".repeat(d)
            )
        }),
        ("function body subquery", |d| {
            format!(
                "CREATE FUNCTION f() RETURNS int LANGUAGE sql AS 'SELECT {}1{}'",
                "(SELECT ".repeat(d),
                ")".repeat(d)
            )
        }),
        ("policy", |d| {
            format!(
                "CREATE POLICY p ON t USING (a = {}1{})",
                "(SELECT ".repeat(d),
                ")".repeat(d)
            )
        }),
        ("PREPARE", |d| {
            format!(
                "PREPARE p AS SELECT {}1{}",
                "(SELECT ".repeat(d),
                ")".repeat(d)
            )
        }),
        ("SELECT INTO", |d| {
            format!(
                "SELECT {}1{} AS x INTO c",
                "(SELECT ".repeat(d),
                ")".repeat(d)
            )
        }),
        ("EXISTS without columns", |d| {
            format!(
                "SELECT 1 WHERE {}true{}",
                "EXISTS (SELECT FROM t WHERE ".repeat(d),
                ")".repeat(d)
            )
        }),
        ("JOIN", |d| {
            format!(
                "SELECT 1 FROM t t0{}",
                (1..=d)
                    .map(|i| format!(" JOIN t t{i} ON true"))
                    .collect::<String>()
            )
        }),
        ("CROSS JOIN", |d| {
            format!(
                "SELECT 1 FROM t t0{}",
                (1..=d)
                    .map(|i| format!(" CROSS JOIN t t{i}"))
                    .collect::<String>()
            )
        }),
        ("LEFT JOIN", |d| {
            format!(
                "SELECT 1 FROM t t0{}",
                (1..=d)
                    .map(|i| format!(" LEFT JOIN t t{i} ON true"))
                    .collect::<String>()
            )
        }),
        ("parenthesized JOIN", |d| {
            format!(
                "SELECT 1 FROM {}t y JOIN t z ON true{}",
                "t x JOIN (".repeat(d),
                ") ON true".repeat(d)
            )
        }),
    ];
    for (name, statement) in statements {
        for depth in [48, 64, 200, 500, 1000, 2000] {
            std::thread::Builder::new()
                .stack_size(WORKER_STACK)
                .spawn(move || {
                    let db = turso_pg::open_database_with_io(
                        Arc::new(MemoryIO::new()),
                        "nested.db",
                        turso_core::OpenFlags::default(),
                        turso_core::DatabaseOpts::new(),
                    )
                    .unwrap();
                    let conn = turso_pg::PgConnection::connect(&db).unwrap();
                    conn.execute("CREATE TABLE t (a int, b text)").unwrap();
                    if let Err(error) = conn.execute(statement(depth)) {
                        assert_ne!(error.sqlstate, "XX000", "{name} at depth {depth}: {error}");
                    }
                })
                .expect("failed to spawn worker thread")
                .join()
                .unwrap_or_else(|_| panic!("{name} at depth {depth}: the worker thread panicked"));
        }
    }
}
