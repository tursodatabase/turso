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
        })
        .expect("failed to spawn worker thread")
        .join()
        .expect("worker thread panicked");
}

/// pg_query gives the parse tree to the translator as a Protobuf message, and
/// prost refused a message that nests more than 100 messages. A nested scalar
/// subquery is about six messages, so 16 nested subqueries failed with
/// "recursion limit reached". PostgreSQL accepts more than 1000.
///
/// When pg_query fails, the PostgreSQL dialect parses the statement again
/// with the SQLite parser. The innermost value is `1::bigint`, which only the
/// PostgreSQL parser accepts, so the statement runs only if pg_query parses it.
#[test]
fn nested_scalar_subqueries_64_deep_run_through_the_postgresql_parser() {
    std::thread::Builder::new()
        .stack_size(WORKER_STACK)
        .spawn(|| {
            let db = Database::open(
                Arc::new(MemoryIO::new()),
                ":memory:",
                OpenOptions::new(Arc::new(turso_pg::PostgresDialect::default())),
            )
            .unwrap();
            let conn = db
                .connect(ConnectOpts::new(SessionRole::Superuser))
                .unwrap();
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
