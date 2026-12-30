/// tursopg runs each statement on a thread with a 2 MiB stack.
const WORKER_STACK: usize = 2 << 20;

#[test]
fn nested_arithmetic_up_to_the_depth_limit_runs_on_a_2_mib_stack() {
    on_stack(WORKER_STACK, |conn| {
        // The first addition has height two. Every other addition also
        // needs parentheses around its right operand.
        for depth in 1..=50 {
            let sql = format!("SELECT {}1{}", "1+(".repeat(depth), ")".repeat(depth));
            conn.execute(sql)
                .unwrap_or_else(|err| panic!("depth {depth}: {err}"));
        }
        let sql = format!("SELECT {}1{}", "1+(".repeat(51), ")".repeat(51));
        assert_eq!(conn.execute(sql).unwrap_err().sqlstate, "54001");
    });
}

#[test]
fn scalar_subqueries_run_on_a_worker_stack() {
    on_stack(WORKER_STACK, |conn| {
        for depth in [16, 64] {
            // The cast requires the PostgreSQL parser in the embedded path.
            let sql = format!("SELECT {}", scalar(depth));
            conn.execute(&sql).unwrap();
            conn.inner().execute(&sql).unwrap();
        }
        conn.execute(format!("PREPARE p AS SELECT {}", scalar(64)))
            .unwrap();
        conn.execute("EXECUTE p").unwrap();
        conn.execute(format!("SELECT {} AS x INTO c", scalar(64)))
            .unwrap();
    });
}

#[test]
fn long_union_chain_runs_on_a_worker_stack() {
    on_stack(WORKER_STACK, |conn| {
        for terms in [120, 512] {
            let sql = format!(
                "SELECT count(*) FROM ({}) AS terms",
                vec!["SELECT 1"; terms].join(" UNION ALL ")
            );
            conn.execute(sql).unwrap();
        }
        let too_long = format!(
            "SELECT count(*) FROM ({}) AS terms",
            vec!["SELECT 1"; 1000].join(" UNION ALL ")
        );
        assert_eq!(conn.execute(too_long).unwrap_err().sqlstate, "54001");
        conn.execute("SELECT 42::bigint").unwrap();
    });
}

#[test]
fn nested_exists_can_select_no_columns() {
    on_stack(WORKER_STACK, |conn| {
        conn.execute("CREATE TABLE t (x int)").unwrap();
        let sql = format!(
            "SELECT {}true{}",
            "EXISTS (SELECT FROM t WHERE ".repeat(32),
            ")".repeat(32)
        );
        conn.execute(sql).unwrap();
    });
}

#[test]
fn excess_depth_does_not_stop_the_worker() {
    on_stack(WORKER_STACK, |conn| {
        conn.execute("CREATE TABLE t (x int)").unwrap();
        let subquery = scalar(400);
        let sum = format!("{}1{}", "1+(".repeat(1000), ")".repeat(1000));
        for sql in [
            format!("SELECT {}", scalar(100)),
            format!("PREPARE p AS SELECT {subquery}"),
            format!("CREATE POLICY p ON t USING (x = {subquery})"),
            format!("CREATE FUNCTION f() RETURNS bigint LANGUAGE sql AS 'SELECT {subquery}'"),
            format!("CREATE TABLE c (x int DEFAULT {sum})"),
            format!("SELECT {}", scalar(2800)),
            format!("SELECT {}", scalar(10_000)),
        ] {
            let err = conn.execute(&sql).unwrap_err();
            assert_eq!(err.sqlstate, "54001", "{}: {err}", &sql[..24]);
            assert_eq!(err.message, "stack depth limit exceeded");
            conn.execute("SELECT 42::bigint").unwrap();
        }
    });
}

#[test]
fn a_small_stack_can_prepare_a_policy_or_return_a_depth_error() {
    // A policy is copied and parsed a second time to check its stored text.
    // In release the copy can need more stack than the decoder.
    for kib in [192, 240] {
        on_stack(kib << 10, |conn| {
            conn.execute("CREATE TABLE t (x int)").unwrap();
            for depth in [4, 12, 16, 40, 80] {
                let sql = format!("CREATE POLICY p ON t USING (x = {})", scalar(depth));
                if let Err(err) = conn.prepare(sql) {
                    assert_eq!(err.sqlstate, "54001", "depth {depth}: {err}");
                }
            }
            conn.execute("SELECT 42::bigint").unwrap();
        });
    }
}

fn scalar(depth: usize) -> String {
    format!("{}1::bigint{}", "(SELECT ".repeat(depth), ")".repeat(depth))
}

fn on_stack(bytes: usize, test: impl FnOnce(&turso_pg::Connection) + Send + 'static) {
    // Open the catalogs before entering the worker, as the server does.
    let (_, db) =
        turso_pg::open_database(":memory:", None, Default::default(), Default::default()).unwrap();
    let conn = turso_pg::Connection::connect(&db).unwrap();
    std::thread::Builder::new()
        .stack_size(bytes)
        .spawn(move || test(&conn))
        .expect("failed to spawn worker thread")
        .join()
        .expect("worker thread panicked");
}
