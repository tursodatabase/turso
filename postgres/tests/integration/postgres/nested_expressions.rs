use std::sync::Arc;
use turso_core::{ConnectOpts, Database, MemoryIO, OpenOptions, SessionRole};

/// tursopg runs each statement on a thread with a 2 MiB stack.
const WORKER_STACK: usize = 2 << 20;

/// The deepest `1+(1+(...))` that the expression depth limit of 100 allows:
/// each level adds two levels of expression.
const DEEPEST_ARITHMETIC: usize = 49;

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

/// libpg_query freed a compiled PL/pgSQL function with a walk of its
/// statement tree, two C frames for each level of nesting. In a debug build,
/// 3000 nested blocks overflowed a 2 MiB stack and stopped the process. The
/// EXCEPTION block makes the compiler walk the tree too. 1000 nested blocks
/// pass the depth limit of the Protobuf output of libpg_query. PostgreSQL
/// compiles these functions, and tursopg refuses them with 0A000.
#[test]
fn deeply_nested_plpgsql_blocks_on_a_2_mib_stack_are_not_supported() {
    std::thread::Builder::new()
        .stack_size(WORKER_STACK)
        .spawn(|| {
            let db = Database::open(
                Arc::new(MemoryIO::new()),
                ":memory:",
                OpenOptions::new(Arc::new(turso_pg::PostgresDialect::default())),
            )
            .unwrap();
            let conn = turso_pg::Connection::connect(&db).unwrap();
            for (depth, handler) in [
                (1000, ""),
                (3000, ""),
                (3000, "EXCEPTION WHEN others THEN RETURN 2; "),
            ] {
                let body = format!(
                    "{}RETURN 1; {}{handler}END",
                    "BEGIN ".repeat(depth),
                    "END; ".repeat(depth - 1)
                );
                let sql =
                    format!("CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $$ {body} $$");
                let error = conn.execute(&sql).unwrap_err().to_string();
                assert!(
                    error.contains(
                        "a PL/pgSQL function whose statements are nested this deeply is not supported"
                    ),
                    "{depth} {handler:?}: {error}"
                );
            }
        })
        .expect("failed to spawn worker thread")
        .join()
        .expect("worker thread panicked");
}
