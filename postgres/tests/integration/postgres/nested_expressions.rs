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

/// The query of a table in pg_catalog is prepared to find its errors before the table is refused.
/// That prepare must fit in the stack too.
#[test]
fn nested_arithmetic_in_a_refused_create_table_as_runs_on_a_2_mib_stack() {
    std::thread::Builder::new()
        .stack_size(WORKER_STACK)
        .spawn(|| {
            let db = Database::open(
                Arc::new(MemoryIO::new()),
                ":memory:",
                OpenOptions::new(Arc::<turso_pg::PostgresDialect>::default()),
            )
            .unwrap();
            let conn = turso_pg::Connection::connect(&db).unwrap();
            // The decoder counts CREATE TABLE AS as one more level.
            for depth in 1..DEEPEST_DECODED_ARITHMETIC {
                let sql = format!(
                    "CREATE TABLE pg_catalog.x AS SELECT {}1{}",
                    "1+(".repeat(depth),
                    ")".repeat(depth)
                );
                let err = conn.execute(&sql).unwrap_err();
                assert_eq!(err.sqlstate, "42501", "depth {depth}: {err}");
            }
        })
        .expect("failed to spawn worker thread")
        .join()
        .expect("worker thread panicked");
}
