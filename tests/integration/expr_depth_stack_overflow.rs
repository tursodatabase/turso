use std::sync::Arc;
use turso_sqlite::SqliteDialect;

use turso_core::ast::MAX_QUERY_DEPTH;
use turso_core::{ConnectOpts, Database, MemoryIO, SessionRole, IO, STACK_DEPTH_LIMIT_EXCEEDED};
use turso_parser::{MAX_COMPOUND_SELECT, MAX_EXPR_DEPTH, TOO_MANY_COMPOUND_TERMS_MESSAGE};

struct GenExpr {
    name: &'static str,
    build: fn(depth: usize) -> String,
}

fn nest(prefix: &str, leaf: &str, suffix: &str, depth: usize) -> String {
    format!(
        "SELECT {}{leaf}{}",
        prefix.repeat(depth),
        suffix.repeat(depth)
    )
}

fn chain(op: &str, depth: usize) -> String {
    format!("SELECT 1{}", format!(" {op} 1").repeat(depth))
}

const GEN_EXPRS: &[GenExpr] = &[
    GenExpr {
        name: "or-chain",
        build: |depth| chain("OR", depth),
    },
    GenExpr {
        name: "and-chain",
        build: |depth| chain("AND", depth),
    },
    GenExpr {
        name: "arithmetic-chain",
        build: |depth| chain("+", depth),
    },
    GenExpr {
        name: "parentheses",
        build: |depth| nest("(", "1", ")", depth),
    },
    GenExpr {
        name: "case",
        build: |depth| nest("CASE WHEN 1 THEN ", "1", " ELSE 0 END", depth),
    },
    GenExpr {
        name: "scalar-subquery",
        build: |depth| nest("(SELECT ", "1", ")", depth),
    },
    GenExpr {
        name: "function-call",
        build: |depth| nest("abs(", "1", ")", depth),
    },
    // https://github.com/tursodatabase/turso/issues/4197
    GenExpr {
        name: "unary-plus",
        build: |depth| nest("+", "1", "", depth),
    },
    GenExpr {
        name: "unary-minus",
        build: |depth| nest("- ", "1", "", depth),
    },
    // A wide chain wrapped in a single node whose parse recursion is shallow: the
    // parser consumes the `OR` chain iteratively (so the recursion guard never
    // fires) and the resulting operand is not followed by another operator, so it
    // is only rejected if the operand's own height is checked up front.
    GenExpr {
        name: "parenthesized-or-chain",
        build: |depth| format!("SELECT (1{})", " OR 1".repeat(depth - 1)),
    },
    // Deep expressions that live inside FILTER / OVER (ORDER BY | PARTITION BY)
    // clauses: later passes walk these, so they must count toward the enclosing
    // function call's height even though they are not plain arguments.
    GenExpr {
        name: "filter-clause-star",
        build: |depth| {
            format!(
                "SELECT count(*) FILTER (WHERE 1{})",
                " OR 1".repeat(depth - 1)
            )
        },
    },
    GenExpr {
        name: "filter-clause-args",
        build: |depth| {
            format!(
                "SELECT count(1) FILTER (WHERE 1{})",
                " OR 1".repeat(depth - 1)
            )
        },
    },
    GenExpr {
        name: "window-order-by",
        build: |depth| {
            format!(
                "SELECT sum(1) OVER (ORDER BY 1{})",
                " OR 1".repeat(depth - 1)
            )
        },
    },
    GenExpr {
        name: "window-partition-by",
        build: |depth| {
            format!(
                "SELECT count(*) OVER (PARTITION BY 1{})",
                " OR 1".repeat(depth - 1)
            )
        },
    },
];

const WORKER_STACK: usize = 64 << 20;

fn run_on_big_stack(sql: String) -> turso_core::Result<()> {
    run_with_stack(WORKER_STACK, vec![sql])
}

fn run_with_stack(stack_size: usize, statements: Vec<String>) -> turso_core::Result<()> {
    std::thread::Builder::new()
        .stack_size(stack_size)
        .spawn(move || -> turso_core::Result<()> {
            let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
            let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect))?;
            let conn = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
            for sql in &statements {
                conn.execute(sql)?;
            }
            Ok(())
        })
        .expect("failed to spawn worker thread")
        .join()
        .expect("worker thread panicked while executing expression depth test")
}

#[test]
fn over_limit_is_a_graceful_depth_error() {
    let expected = format!("Expression tree is too large (maximum depth {MAX_EXPR_DEPTH})");

    for gen_expr in GEN_EXPRS {
        let err = run_on_big_stack((gen_expr.build)(MAX_EXPR_DEPTH)).expect_err(gen_expr.name);
        assert_eq!(err.to_string(), expected, "{}: {err:?}", gen_expr.name);

        run_on_big_stack((gen_expr.build)(MAX_EXPR_DEPTH - 1))
            .unwrap_or_else(|err| panic!("{}: under-limit query failed: {err:?}", gen_expr.name));
    }
}

/// Rust gives spawned threads a 2 MiB stack unless told otherwise.
const DEFAULT_THREAD_STACK: usize = 2 << 20;

#[test]
fn longest_allowed_operator_chains_run_on_a_default_thread_stack() {
    for gen_expr in GEN_EXPRS
        .iter()
        .filter(|g| ["or-chain", "and-chain", "arithmetic-chain"].contains(&g.name))
    {
        run_with_stack(
            DEFAULT_THREAD_STACK,
            vec![(gen_expr.build)(MAX_EXPR_DEPTH - 1)],
        )
        .unwrap_or_else(|err| panic!("{}: {err:?}", gen_expr.name));
    }
}

/// ORMs generate this "update only if something changed" upsert: for every
/// column, `typeof(x) IS NOT typeof(excluded.x) OR x IS NOT excluded.x`.
/// See https://github.com/tursodatabase/turso/issues/9499.
#[test]
fn upsert_with_a_change_check_per_column_runs_on_a_1_mib_stack() {
    let columns: Vec<String> = (0..14).map(|i| format!("c{i}")).collect();
    let create = format!(
        "CREATE TABLE t ({} PRIMARY KEY, {})",
        columns[0],
        columns[1..].join(", ")
    );
    let set = columns
        .iter()
        .map(|c| format!("{c} = excluded.{c}"))
        .collect::<Vec<_>>()
        .join(", ");
    let changed = columns
        .iter()
        .map(|c| {
            format!(
                "typeof({c}) IS NOT typeof(excluded.{c}) OR {c} IS NOT excluded.{c} COLLATE BINARY"
            )
        })
        .collect::<Vec<_>>()
        .join(" OR ");
    let values = (0..14)
        .map(|i| i.to_string())
        .collect::<Vec<_>>()
        .join(", ");
    let upsert = format!(
        "INSERT INTO t VALUES ({values}) ON CONFLICT ({}) DO UPDATE SET {set} WHERE {changed}",
        columns[0]
    );

    run_with_stack(1 << 20, vec![create, upsert.clone(), upsert]).unwrap();
}

/// A statement with `depth` levels of one kind of nested query. Each statement
/// reads the table that [`CREATE_T`] makes.
struct NestedQuery {
    name: &'static str,
    build: fn(depth: usize) -> String,
}

const CREATE_T: &str = "CREATE TABLE t(x)";

const NESTED_QUERIES: &[NestedQuery] = &[
    // https://github.com/tursodatabase/turso/issues/4900
    NestedQuery {
        name: "from-subquery",
        build: |depth| {
            format!(
                "SELECT * FROM {}t{}",
                "(SELECT * FROM ".repeat(depth),
                ")".repeat(depth)
            )
        },
    },
    NestedQuery {
        name: "from-parentheses",
        build: |depth| format!("SELECT * FROM {}t{}", "(".repeat(depth), ")".repeat(depth)),
    },
    // https://github.com/tursodatabase/turso/issues/8105
    NestedQuery {
        name: "cte",
        build: |depth| {
            let mut sql = String::new();
            for i in (1..depth).rev() {
                sql.push_str(&format!("WITH n{i} AS ("));
            }
            sql.push_str("WITH n0 AS (SELECT x FROM t) SELECT * FROM n0");
            for i in 1..depth {
                sql.push_str(&format!(") SELECT * FROM n{i}"));
            }
            sql
        },
    },
];

fn query_nested_too_deeply() -> String {
    format!("Query is nested too deeply (maximum depth {MAX_QUERY_DEPTH})")
}

#[test]
fn query_nesting_over_the_limit_is_an_error() {
    for nested in NESTED_QUERIES {
        for depth in [MAX_QUERY_DEPTH + 1, 100_000] {
            let err = run_with_stack(
                WORKER_STACK,
                vec![CREATE_T.to_string(), (nested.build)(depth)],
            )
            .expect_err(nested.name);
            assert_eq!(
                err.to_string(),
                query_nested_too_deeply(),
                "{} at depth {depth}: {err:?}",
                nested.name
            );
        }
    }
}

#[test]
fn query_nesting_at_the_limit_completes() {
    for nested in NESTED_QUERIES {
        run_with_stack(
            WORKER_STACK,
            vec![CREATE_T.to_string(), (nested.build)(MAX_QUERY_DEPTH)],
        )
        .unwrap_or_else(|err| panic!("{}: {err:?}", nested.name));
    }
}

/// The planner uses little stack for each level of nested query. Thus 64
/// nested scalar subqueries run on the 2 MiB stack of a server worker, also
/// in a debug build.
#[test]
fn nested_scalar_subqueries_64_deep_run_on_a_2_mib_stack() {
    let sql = nest("(SELECT ", "1", ")", 64);
    run_with_stack(DEFAULT_THREAD_STACK, vec![sql]).unwrap();
}

/// A server worker has a 2 MiB stack. On such a stack, a statement within the
/// depth limits gives a result or the stack depth error. It does not overflow
/// the stack and stop the process. The statements nest queries and function
/// calls, which the planner plans with recursion. The SQLite parser can
/// overflow a 2 MiB stack before the planner runs, so the statements nest only
/// shapes that the parser parses with little stack.
/// See https://github.com/tursodatabase/turso/issues/13510.
#[test]
fn deep_statements_on_a_2_mib_stack_give_a_result_or_an_error() {
    let mut statements: Vec<(&str, String)> = NESTED_QUERIES
        .iter()
        .filter(|nested| nested.name != "cte")
        .map(|nested| (nested.name, (nested.build)(MAX_QUERY_DEPTH)))
        .collect();
    statements.push(("function-call", nest("abs(", "1", ")", 64)));
    for (name, sql) in statements {
        if let Err(err) = run_with_stack(DEFAULT_THREAD_STACK, vec![CREATE_T.to_string(), sql]) {
            assert!(
                err.to_string().contains(STACK_DEPTH_LIMIT_EXCEEDED),
                "{name}: {err:?}"
            );
        }
    }
}

/// Usual statements on threads whose whole stack is smaller than the reserve
/// of the stack check. A host program can make such a thread, for example
/// with the default stack of musl (128 KiB). The check must not refuse these
/// statements, because they do not go near the end of the stack. A debug
/// build overflows 128 KiB without the check, so the test starts at 160 KiB.
#[test]
fn usual_statements_run_on_a_stack_smaller_than_the_reserve() {
    let statements = [
        "SELECT 1+1",
        "CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT)",
        "CREATE INDEX t_b ON t(b)",
        "CREATE TABLE log(a INTEGER)",
        "CREATE TRIGGER t_log AFTER INSERT ON t BEGIN INSERT INTO log VALUES (new.a); END",
        "INSERT INTO t VALUES (1, 'x'), (2, 'y')",
        "SELECT b FROM t WHERE a IN (SELECT a FROM t WHERE b > 'a') ORDER BY b",
        "WITH c AS (SELECT a FROM t) SELECT count(*) FROM c",
        "UPDATE t SET b = upper(b) WHERE a = 1",
        "DELETE FROM t WHERE a = 2",
    ]
    .map(String::from)
    .to_vec();
    for kib in [160, 192, 240] {
        if let Err(err) = run_with_stack(kib << 10, statements.clone()) {
            panic!("{kib} KiB: {err:?}");
        }
    }
}

#[test]
fn view_and_trigger_over_the_query_nesting_limit_are_errors() {
    let select = (NESTED_QUERIES[0].build)(MAX_QUERY_DEPTH + 1);
    for sql in [
        format!("CREATE VIEW v AS {select}"),
        format!("CREATE TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO t {select}; END"),
    ] {
        let err = run_with_stack(WORKER_STACK, vec![CREATE_T.to_string(), sql])
            .expect_err("statement over the limit");
        assert_eq!(err.to_string(), query_nested_too_deeply(), "{err:?}");
    }
}

#[test]
fn sibling_subqueries_do_not_count_toward_the_query_nesting_limit() {
    let columns = vec!["(SELECT 1)"; MAX_QUERY_DEPTH + 100].join(", ");
    run_with_stack(WORKER_STACK, vec![format!("SELECT {columns}")]).unwrap();
}

/// Statements whose SQL text is flat, but whose plan nests one query in another
/// `depth` times. Only the planner can count this depth.
struct PlannedNesting {
    name: &'static str,
    build: fn(depth: usize) -> Vec<String>,
}

const PLANNED_NESTINGS: &[PlannedNesting] = &[
    PlannedNesting {
        name: "cte-chain",
        build: |depth| {
            let ctes = std::iter::once("n0 AS (SELECT x FROM t)".to_string())
                .chain((1..depth).map(|i| format!("n{i} AS (SELECT * FROM n{})", i - 1)))
                .collect::<Vec<_>>()
                .join(", ");
            vec![
                CREATE_T.to_string(),
                format!("WITH {ctes} SELECT * FROM n{}", depth - 1),
            ]
        },
    },
    PlannedNesting {
        name: "view-chain",
        build: |depth| {
            let mut statements = vec![
                CREATE_T.to_string(),
                "CREATE VIEW v0 AS SELECT x FROM t".to_string(),
            ];
            statements.extend(
                (1..depth).map(|i| format!("CREATE VIEW v{i} AS SELECT * FROM v{}", i - 1)),
            );
            statements.push(format!("SELECT * FROM v{}", depth - 1));
            statements
        },
    },
    // Each different window adds one level of subquery to the plan.
    PlannedNesting {
        name: "windows",
        build: |depth| {
            let columns = (0..depth)
                .map(|i| format!("sum(x) OVER (ORDER BY x ROWS {i} PRECEDING)"))
                .collect::<Vec<_>>()
                .join(", ");
            vec![CREATE_T.to_string(), format!("SELECT {columns} FROM t")]
        },
    },
];

#[test]
fn planned_nesting_over_the_limit_is_an_error() {
    for nesting in PLANNED_NESTINGS {
        let err = run_with_stack(WORKER_STACK, (nesting.build)(MAX_QUERY_DEPTH + 1))
            .expect_err(nesting.name);
        assert_eq!(
            err.to_string(),
            query_nested_too_deeply(),
            "{}: {err:?}",
            nesting.name
        );
    }
}

#[test]
fn planned_nesting_at_the_limit_completes() {
    for nesting in PLANNED_NESTINGS.iter().filter(|n| n.name != "windows") {
        run_with_stack(WORKER_STACK, (nesting.build)(MAX_QUERY_DEPTH))
            .unwrap_or_else(|err| panic!("{}: {err:?}", nesting.name));
    }
}

/// A separate test, because 500 windows take long to plan in a debug build,
/// and separate tests run in parallel.
#[test]
fn windows_at_the_query_nesting_limit_complete() {
    let windows = PLANNED_NESTINGS
        .iter()
        .find(|n| n.name == "windows")
        .unwrap();
    run_with_stack(WORKER_STACK, (windows.build)(MAX_QUERY_DEPTH)).unwrap();
}

/// SQLite's `SQLITE_MAX_TRIGGER_DEPTH`, which Turso also uses.
const MAX_TRIGGER_DEPTH: usize = 1000;

const TRIGGER_DEPTH_ERROR: &str = "too many levels of trigger recursion";

/// Statements that make a chain of `triggers` triggers: an insert into `t0`
/// fires the first one, and each one inserts into the table of the next one.
fn trigger_chain(triggers: usize) -> Vec<String> {
    let tables = (0..=triggers).map(|i| format!("CREATE TABLE t{i}(x)"));
    let chain = (0..triggers).map(|i| {
        format!(
            "CREATE TRIGGER tr{i} AFTER INSERT ON t{i} BEGIN INSERT INTO t{} VALUES (NEW.x); END",
            i + 1
        )
    });
    tables.chain(chain).collect()
}

/// Statements that make a table of `rows` rows, where each row is the parent of
/// the next one, with ON DELETE CASCADE.
fn cascade_chain(rows: usize) -> Vec<String> {
    vec![
        "PRAGMA foreign_keys = ON".to_string(),
        "CREATE TABLE p(id INTEGER PRIMARY KEY, parent INTEGER REFERENCES p(id) ON DELETE CASCADE)"
            .to_string(),
        format!(
            "WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < {rows}) \
             INSERT INTO p SELECT i, CASE WHEN i = 1 THEN NULL ELSE i - 1 END FROM c"
        ),
    ]
}

// https://github.com/tursodatabase/turso/issues/9431
#[test]
fn trigger_chain_at_the_trigger_depth_limit_completes() {
    let (result, rows) = run_then_count(
        WORKER_STACK,
        trigger_chain(MAX_TRIGGER_DEPTH),
        "INSERT INTO t0 VALUES (1)",
        format!("SELECT count(*) FROM t{MAX_TRIGGER_DEPTH}"),
    );
    result.unwrap();
    assert_eq!(rows, 1);
}

#[test]
fn trigger_chain_over_the_trigger_depth_limit_is_an_error_and_rolls_back() {
    let (result, rows) = run_then_count(
        WORKER_STACK,
        trigger_chain(MAX_TRIGGER_DEPTH + 1),
        "INSERT INTO t0 VALUES (1)",
        "SELECT count(*) FROM t0".to_string(),
    );
    assert_eq!(result.unwrap_err().to_string(), TRIGGER_DEPTH_ERROR);
    assert_eq!(rows, 0);
}

#[test]
fn cascade_at_the_trigger_depth_limit_completes() {
    let (result, rows) = run_then_count(
        WORKER_STACK,
        cascade_chain(MAX_TRIGGER_DEPTH),
        "DELETE FROM p WHERE id = 1",
        "SELECT count(*) FROM p".to_string(),
    );
    result.unwrap();
    assert_eq!(rows, 0);
}

#[test]
fn cascade_over_the_trigger_depth_limit_is_an_error_and_rolls_back() {
    let (result, rows) = run_then_count(
        WORKER_STACK,
        cascade_chain(MAX_TRIGGER_DEPTH + 1),
        "DELETE FROM p WHERE id = 1",
        "SELECT count(*) FROM p".to_string(),
    );
    assert_eq!(result.unwrap_err().to_string(), TRIGGER_DEPTH_ERROR);
    assert_eq!(rows, (MAX_TRIGGER_DEPTH + 1) as i64);
}

/// A statement fails when core compiles a chain of triggers past the trigger
/// depth limit, also if no row gets to that level. SQLite fails only when a
/// row gets there. Here the INSERT inserts no row.
#[test]
fn trigger_chain_over_the_trigger_depth_limit_is_an_error_also_when_no_row_gets_there() {
    let (result, rows) = run_then_count(
        WORKER_STACK,
        trigger_chain(MAX_TRIGGER_DEPTH + 1),
        "INSERT INTO t0 SELECT 1 WHERE 0",
        "SELECT count(*) FROM t0".to_string(),
    );
    assert_eq!(result.unwrap_err().to_string(), TRIGGER_DEPTH_ERROR);
    assert_eq!(rows, 0);
}

/// The same for a chain of foreign key actions through different tables.
/// Here `t0` has no row, so the DELETE deletes no row.
#[test]
fn fk_action_chain_over_the_trigger_depth_limit_is_an_error_also_when_no_row_gets_there() {
    let (result, rows) = run_then_count(
        WORKER_STACK,
        fk_action_chain(MAX_TRIGGER_DEPTH + 1),
        "DELETE FROM t0",
        "SELECT count(*) FROM t0".to_string(),
    );
    assert_eq!(result.unwrap_err().to_string(), TRIGGER_DEPTH_ERROR);
    assert_eq!(rows, 0);
}

/// Core checks the trigger depth when it compiles the body of a trigger. As
/// for the other errors of a body, the statement gives this error where it
/// calls the body, so an error that the statement finds before this place
/// comes first. Here the values of the row come before the call of the
/// BEFORE INSERT trigger tr0, which starts a chain past the limit. SQLite
/// gives the same error: it fails at the limit only when a row gets there.
#[test]
fn row_error_comes_before_the_error_of_a_trigger_chain_past_the_depth_limit() {
    let mut setup = trigger_chain(MAX_TRIGGER_DEPTH + 1);
    setup[MAX_TRIGGER_DEPTH + 2] =
        "CREATE TRIGGER tr0 BEFORE INSERT ON t0 BEGIN INSERT INTO t1 VALUES (NEW.x); END"
            .to_string();
    let (result, rows) = run_then_count(
        WORKER_STACK,
        setup,
        "INSERT INTO t0 VALUES ((1, 2))",
        "SELECT count(*) FROM t0".to_string(),
    );
    assert_eq!(result.unwrap_err().to_string(), "row value misused");
    assert_eq!(rows, 0);
}

/// A statement fails where it calls the first trigger body that does not
/// compile, so core does not compile the bodies of the triggers that fire
/// after this one. In a tree of triggers, these bodies would compile again at
/// each level: a tree 40 levels deep would compile 2^40 bodies.
#[test]
fn trigger_tree_with_a_body_that_does_not_compile_fails_at_once() {
    let (done, finished) = std::sync::mpsc::channel();
    let handle = std::thread::spawn(move || {
        let outcome = run_then_count(
            WORKER_STACK,
            trigger_tree_with_a_bad_leaf(40),
            "INSERT INTO t0 VALUES (1)",
            "SELECT count(*) FROM t0".to_string(),
        );
        let _ = done.send(());
        outcome
    });
    // The channel also disconnects when the thread panics. join() then
    // passes the panic on.
    if let Err(std::sync::mpsc::RecvTimeoutError::Timeout) =
        finished.recv_timeout(std::time::Duration::from_secs(60))
    {
        panic!("the INSERT did not fail within 60 seconds");
    }
    let (result, rows) = handle.join().unwrap();
    assert_eq!(result.unwrap_err().to_string(), "no such table: nosuch");
    assert_eq!(rows, 0);
}

/// Statements that make a tree of triggers `levels` levels deep: an insert
/// into `t<i>` fires the triggers `a<i>` and `b<i>`, which both insert into
/// `t<i + 1>`. An insert into the last table fires `z`, whose body does not
/// compile, because the table that it names does not exist.
fn trigger_tree_with_a_bad_leaf(levels: usize) -> Vec<String> {
    let tables = (0..=levels).map(|i| format!("CREATE TABLE t{i}(x)"));
    let tree = (0..levels).flat_map(|i| {
        ["a", "b"].map(|name| {
            format!(
                "CREATE TRIGGER {name}{i} AFTER INSERT ON t{i} BEGIN INSERT INTO t{} VALUES (NEW.x); END",
                i + 1
            )
        })
    });
    let leaf = format!(
        "CREATE TRIGGER z AFTER INSERT ON t{levels} BEGIN INSERT INTO nosuch VALUES (NEW.x); END"
    );
    tables.chain(tree).chain(std::iter::once(leaf)).collect()
}

/// A body that fires itself holds a call of itself that does not run. The
/// statement does not keep the bodies that call such a body before its
/// compilation ends, and keeps the other bodies. Here each trigger updates
/// its own table, so each body fires itself. If the statement did not keep
/// the other bodies either, it would compile the bodies of each level again
/// for each level above it, about 2^levels times.
#[test]
fn triggers_that_fire_themselves_compile_at_once() {
    let (done, finished) = std::sync::mpsc::channel();
    let handle = std::thread::spawn(move || {
        let outcome = run_then_count(
            WORKER_STACK,
            trigger_tree_that_updates_its_tables(30),
            "UPDATE t0 SET x = 1",
            "SELECT count(*) FROM t0 WHERE x = 1".to_string(),
        );
        let _ = done.send(());
        outcome
    });
    // The channel also disconnects when the thread panics. join() then
    // passes the panic on.
    if let Err(std::sync::mpsc::RecvTimeoutError::Timeout) =
        finished.recv_timeout(std::time::Duration::from_secs(60))
    {
        panic!("the UPDATE did not run within 60 seconds");
    }
    let (result, rows) = handle.join().unwrap();
    result.unwrap();
    assert_eq!(rows, 1);
}

/// Statements that make a tree of triggers `levels` levels deep: an update
/// of `t<i>` fires the triggers `a<i>` and `b<i>`, which both update `t<i>`
/// and `t<i + 1>`. Only `t0` has a row.
fn trigger_tree_that_updates_its_tables(levels: usize) -> Vec<String> {
    let tables = (0..=levels).map(|i| format!("CREATE TABLE t{i}(x)"));
    let tree = (0..levels).flat_map(|i| {
        ["a", "b"].map(|name| {
            format!(
                "CREATE TRIGGER {name}{i} AFTER UPDATE ON t{i} BEGIN \
                 UPDATE t{i} SET x = NEW.x; UPDATE t{} SET x = NEW.x; END",
                i + 1
            )
        })
    });
    let row = "INSERT INTO t0 VALUES (0)".to_string();
    tables.chain(tree).chain(std::iter::once(row)).collect()
}

/// A statement compiles the body of a trigger one time, at the level of its
/// first call, and calls this body at each level where the trigger fires.
/// Here the first statement of the body of tr0 fires the chain tr1, tr2, and
/// so on, past the trigger depth limit, but no row gets there. The second
/// statement fires tr999 at the second level, where its chain is short. The
/// INSERT fails when core compiles the chain of the first statement, where
/// SQLite fails only when a row gets past the limit.
#[test]
fn trigger_past_the_depth_limit_fails_also_where_its_chain_is_short() {
    let last = MAX_TRIGGER_DEPTH;
    let mut setup = trigger_chain(last + 1);
    setup[last + 2] = "CREATE TRIGGER tr0 AFTER INSERT ON t0 BEGIN \
         INSERT INTO t1 SELECT NEW.x WHERE NEW.x < 0; \
         INSERT INTO t999 VALUES (NEW.x); END"
        .to_string();
    let (result, rows) = run_then_count(
        WORKER_STACK,
        setup,
        "INSERT INTO t0 VALUES (1)",
        "SELECT count(*) FROM t0".to_string(),
    );
    assert_eq!(result.unwrap_err().to_string(), TRIGGER_DEPTH_ERROR);
    assert_eq!(rows, 0);
}

/// The other order: the first statement of the body of tr0 fires tr999 at
/// the second level, where its chain is short. The second statement fires
/// the chain tr1, tr2, and so on, but no row gets there. At level 1000, the
/// chain calls the body of tr999 that the statement compiled at the second
/// level, so the compilation stays under the trigger depth limit. Thus the
/// INSERT runs. SQLite runs it too, because it fails only when a row gets
/// past the limit.
#[test]
fn trigger_chain_uses_a_body_compiled_at_a_lower_level() {
    let last = MAX_TRIGGER_DEPTH;
    let mut setup = trigger_chain(last + 1);
    setup[last + 2] = "CREATE TRIGGER tr0 AFTER INSERT ON t0 BEGIN \
         INSERT INTO t999 VALUES (NEW.x); \
         INSERT INTO t1 SELECT NEW.x WHERE NEW.x < 0; END"
        .to_string();
    let (result, rows) = run_then_count(
        WORKER_STACK,
        setup,
        "INSERT INTO t0 VALUES (1)",
        format!("SELECT count(*) FROM t{}", last + 1),
    );
    result.unwrap();
    assert_eq!(rows, 1);
}

/// A trigger does not fire while it runs. Thus in the body of a trigger, a
/// call of the same trigger does not run, whatever its conflict resolution
/// is, and the statement does not compile the body again for this call. Here
/// the UPDATE OR IGNORE fires tr0 with the conflict resolution IGNORE. Each
/// trigger of the chain updates the key of p, and the ON UPDATE CASCADE
/// action of the foreign key of t0 fires tr0 again without IGNORE. The
/// statement drops the bodies that an action compiles when the action ends.
/// If the statement compiled the chain again in each action, its program
/// would grow with the square of the number of triggers. EXPLAIN shows each
/// program of the statement one time.
#[test]
fn trigger_fired_again_with_another_conflict_resolution_compiles_once() {
    let explain_rows = |triggers| {
        explain_rows(
            trigger_cycle_through_fk_action(triggers),
            "EXPLAIN UPDATE OR IGNORE t0 SET x = 1",
        )
    };
    let (short, long) = (explain_rows(20), explain_rows(40));
    assert!(
        long < 3 * short,
        "EXPLAIN shows {short} rows for 20 triggers, but {long} rows for 40 triggers"
    );
}

/// Statements that make a chain of `triggers` triggers: an update of `t<i>`
/// fires `tr<i>`, which updates `t<i + 1>` and the key of `p`. The ON UPDATE
/// CASCADE action of the foreign key of `t0` then updates `t0`. Each table has
/// one row.
fn trigger_cycle_through_fk_action(triggers: usize) -> Vec<String> {
    let parent = [
        "PRAGMA foreign_keys = ON",
        "CREATE TABLE p(k INTEGER PRIMARY KEY)",
        "INSERT INTO p VALUES (1)",
        "CREATE TABLE t0(x, k REFERENCES p(k) ON UPDATE CASCADE)",
        "INSERT INTO t0 VALUES (0, 1)",
    ]
    .map(String::from);
    let tables = (1..=triggers).flat_map(|i| {
        [
            format!("CREATE TABLE t{i}(x)"),
            format!("INSERT INTO t{i} VALUES (0)"),
        ]
    });
    let chain = (0..triggers).map(|i| {
        format!(
            "CREATE TRIGGER tr{i} AFTER UPDATE ON t{i} BEGIN \
             UPDATE t{} SET x = NEW.x; UPDATE p SET k = k + 1; END",
            i + 1
        )
    });
    parent.into_iter().chain(tables).chain(chain).collect()
}

/// Runs `setup`, then `explain`, on a thread with a large stack. Returns the
/// number of rows of `explain`.
fn explain_rows(setup: Vec<String>, explain: &'static str) -> usize {
    std::thread::Builder::new()
        .stack_size(WORKER_STACK)
        .spawn(move || {
            let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
            let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
            let conn = db
                .connect(ConnectOpts::new(SessionRole::Superuser))
                .unwrap();
            for sql in &setup {
                conn.execute(sql).unwrap();
            }
            crate::common::limbo_exec_rows(&conn, explain).len()
        })
        .expect("failed to spawn worker thread")
        .join()
        .expect("worker thread panicked")
}

/// Statements that make a chain of `actions` foreign key actions: the key of
/// each table `t<i>` refers to the key of `t<i - 1>` with ON DELETE CASCADE,
/// so a delete from `t0` cascades through the chain.
fn fk_action_chain(actions: usize) -> Vec<String> {
    let parent = [
        "PRAGMA foreign_keys = ON".to_string(),
        "CREATE TABLE t0(k INTEGER PRIMARY KEY)".to_string(),
    ];
    let children = (1..=actions).map(|i| {
        format!(
            "CREATE TABLE t{i}(k INTEGER PRIMARY KEY REFERENCES t{}(k) ON DELETE CASCADE)",
            i - 1
        )
    });
    parent.into_iter().chain(children).collect()
}

/// Runs `setup`, then `statement`, then `count`, on a thread with `stack_size`
/// bytes of stack. Returns the result of `statement`, and the integer that
/// `count` returns after it.
fn run_then_count(
    stack_size: usize,
    setup: Vec<String>,
    statement: &'static str,
    count: String,
) -> (turso_core::Result<()>, i64) {
    std::thread::Builder::new()
        .stack_size(stack_size)
        .spawn(move || {
            let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
            let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
            let conn = db
                .connect(ConnectOpts::new(SessionRole::Superuser))
                .unwrap();
            for sql in &setup {
                conn.execute(sql).unwrap();
            }
            let result = conn.execute(statement);
            let rows = crate::common::limbo_exec_rows(&conn, &count);
            let rusqlite::types::Value::Integer(n) = rows[0][0] else {
                panic!("{count} did not return an integer: {rows:?}");
            };
            (result, n)
        })
        .expect("failed to spawn worker thread")
        .join()
        .expect("worker thread panicked")
}

/// SQLite has no limit on the nesting of queries, and it does not count the
/// terms of a compound whose last term is VALUES. So a database that it wrote
/// can store views past the limits of Turso. Turso reads the SQL of these views
/// with the same limits as the SQL of statements, so such a view is
/// unavailable, and `ALTER TABLE` stops with the error of the limit. The other
/// views and tables stay available, and `DROP VIEW` removes such a view.
#[test]
fn stored_views_past_the_limits_are_unavailable() {
    on_worker_thread(|| {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("deep.db");
        let nested = (NESTED_QUERIES[0].build)(MAX_QUERY_DEPTH + 100);
        let compound_at_the_limit = compound_ending_in_values(MAX_COMPOUND_SELECT);
        let compound_over_the_limit = compound_ending_in_values(MAX_COMPOUND_SELECT + 1);
        write_database_with_sqlite(
            &path,
            &format!(
                "CREATE TABLE t(x); CREATE VIEW v AS {nested}; \
                 CREATE VIEW w AS {compound_at_the_limit}; \
                 CREATE VIEW x AS {compound_over_the_limit};"
            ),
        );

        let db = crate::common::TempDatabase::new_with_existent(&path);
        let conn = db.connect_limbo();
        let rows = crate::common::limbo_exec_rows(&conn, "SELECT count(*) FROM w");
        assert_eq!(
            rows,
            vec![vec![rusqlite::types::Value::Integer(
                MAX_COMPOUND_SELECT as i64
            )]]
        );
        for view in ["v", "x"] {
            let err = conn.execute(format!("SELECT * FROM {view}")).unwrap_err();
            assert!(
                err.to_string()
                    .contains(&format!("view '{view}' could not be loaded")),
                "{view}: {err}"
            );
        }
        let err = conn.execute("ALTER TABLE t RENAME TO t2").unwrap_err();
        assert!(
            err.to_string().contains(&query_nested_too_deeply()),
            "{err}"
        );
        conn.execute("DROP VIEW v").unwrap();
        let err = conn.execute("ALTER TABLE t RENAME TO t2").unwrap_err();
        assert!(
            err.to_string().contains(TOO_MANY_COMPOUND_TERMS_MESSAGE),
            "{err}"
        );
        conn.execute("DROP VIEW x").unwrap();
        conn.execute("ALTER TABLE t RENAME TO t2").unwrap();
    });
}

/// A trigger past a limit stops the open of the database, as other trigger SQL
/// that does not parse does.
#[test]
fn stored_trigger_past_the_nesting_limit_stops_the_open() {
    on_worker_thread(|| {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("deep.db");
        let nested = (NESTED_QUERIES[0].build)(MAX_QUERY_DEPTH + 100);
        write_database_with_sqlite(
            &path,
            &format!(
                "CREATE TABLE t(x); CREATE TABLE u(x); \
                 CREATE TRIGGER tr AFTER INSERT ON u BEGIN INSERT INTO t {nested}; END;"
            ),
        );

        let io: Arc<dyn IO> = Arc::new(turso_core::PlatformIO::new().unwrap());
        let Err(err) = Database::open_file(io, path.to_str().unwrap(), Arc::new(SqliteDialect))
        else {
            panic!("the open must fail");
        };
        assert!(err.to_string().starts_with("invalid trigger sql"), "{err}");
    });
}

/// A compound SELECT of `terms` terms whose last term is VALUES.
fn compound_ending_in_values(terms: usize) -> String {
    format!(
        "{} UNION ALL VALUES (2)",
        vec!["SELECT 1"; terms - 1].join(" UNION ALL ")
    )
}

/// Writes a database in WAL mode with SQLite, and runs `sql` in it.
fn write_database_with_sqlite(path: &std::path::Path, sql: &str) {
    let sqlite = rusqlite::Connection::open(path).unwrap();
    sqlite.pragma_update(None, "journal_mode", "wal").unwrap();
    sqlite.execute_batch(sql).unwrap();
}

/// Runs `f` on a thread with [WORKER_STACK] bytes of stack.
fn on_worker_thread(f: impl FnOnce() + Send + 'static) {
    std::thread::Builder::new()
        .stack_size(WORKER_STACK)
        .spawn(f)
        .expect("failed to spawn worker thread")
        .join()
        .expect("worker thread panicked");
}

/// A server prepares each statement on a small thread stack, so the stack that
/// one level of nested FROM subqueries uses must stay small. Each level is
/// `SELECT * FROM (<inner>) UNION ALL SELECT 1`. At the nesting limit, a debug
/// build needs about 4.3 MiB of stack (4,456,359 bytes measured on macOS arm64),
/// so 6 MiB leaves room.
#[test]
fn nested_from_subqueries_prepare_on_a_small_stack() {
    let mut sql = "SELECT 1".to_string();
    for _ in 0..MAX_QUERY_DEPTH {
        sql = format!("SELECT * FROM ({sql}) UNION ALL SELECT 1");
    }

    let rows = rows_on_a_small_stack(sql);
    assert_eq!(rows.len(), MAX_QUERY_DEPTH + 1);
}

/// Like [nested_from_subqueries_prepare_on_a_small_stack], for a subquery
/// that follows a JOIN, which the planner and the parser handle on another
/// path. Each level is `SELECT * FROM (SELECT 1) JOIN (<inner>)`. At the
/// nesting limit, a debug build needs about 4.1 MiB of stack (4,267,767 bytes
/// measured on macOS arm64).
#[test]
fn nested_joined_subqueries_prepare_on_a_small_stack() {
    let mut sql = "SELECT 1".to_string();
    for _ in 0..MAX_QUERY_DEPTH {
        sql = format!("SELECT * FROM (SELECT 1) JOIN ({sql})");
    }

    let rows = rows_on_a_small_stack(sql);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].len(), MAX_QUERY_DEPTH + 1);
}

/// Runs `sql` on a new in-memory database, on a thread with a 6 MiB stack,
/// and returns its rows.
fn rows_on_a_small_stack(sql: String) -> Vec<Vec<rusqlite::types::Value>> {
    const SMALL_STACK: usize = 6 << 20;

    std::thread::Builder::new()
        .stack_size(SMALL_STACK)
        .spawn(move || {
            let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
            let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
            let conn = db
                .connect(ConnectOpts::new(SessionRole::Superuser))
                .unwrap();
            crate::common::limbo_exec_rows(&conn, &sql)
        })
        .expect("failed to spawn worker thread")
        .join()
        .expect("worker thread panicked while preparing nested FROM subqueries")
}
