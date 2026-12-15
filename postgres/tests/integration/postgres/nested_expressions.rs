use std::sync::Arc;
use turso_core::{ConnectOpts, Database, MemoryIO, OpenOptions, SessionRole};

/// tursopg runs each statement on a thread with a 2 MiB stack.
const WORKER_STACK: usize = 2 << 20;

/// The deepest `1+(1+(...))` that the PostgreSQL parser of tursopg reads.
/// The expression depth limit of 100 allows 49 levels, because each level
/// adds two levels of expression. But pg_query gives its parse tree as a
/// protobuf message, and the protobuf decoder refuses a message that is more
/// than 100 messages deep, which 47 levels are. PostgreSQL reads 49 levels.
const DEEPEST_ARITHMETIC: usize = 46;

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
                OpenOptions::new(Arc::new(turso_pg::PostgresDialect::default())),
            )
            .unwrap();
            let conn = db
                .connect(ConnectOpts::new(SessionRole::Superuser))
                .unwrap();
            for depth in 1..=DEEPEST_ARITHMETIC {
                let sql = format!("SELECT {}1{}", "1+(".repeat(depth), ")".repeat(depth));
                if let Err(err) = conn.execute(&sql) {
                    panic!("depth {depth}: {err}");
                }
            }
        })
        .expect("failed to spawn worker thread")
        .join()
        .expect("worker thread panicked");
}
