//! The hash search of a table of a join: the statement builds a hash table on
//! the table, and a search of the hash table replaces a search of the B-tree
//! of the table.
//!
//! The statement decides at run time when it builds the hash table. Most
//! tests set that moment with `set_hash_search_build_after`.

use std::sync::Arc;

use crate::common::{limbo_exec_rows, TempDatabase};
use turso_core::{Connection, Value};

/// A database after `statements`.
fn database_after(statements: &[&str]) -> (TempDatabase, Arc<Connection>) {
    let database = TempDatabase::new_empty();
    let connection = database.connect_limbo();
    for statement in statements {
        limbo_exec_rows(&connection, statement);
    }
    (database, connection)
}

/// `a` has 3,001 rows, and its keys have no order. `t` has 251 rows with 180
/// different keys, and an index on the key. The key of `u` is its rowid. `s`
/// has no index. One row of `a` and one row of `t` have a NULL key.
///
/// A debug build gives a hash table 32 KB, so the tables with a hash search
/// are small.
fn small_tables() -> (TempDatabase, Arc<Connection>) {
    database_after(SMALL_TABLES)
}

/// The statements that make the tables of [small_tables].
const SMALL_TABLES: &[&str] = &[
    "CREATE TABLE a (id INTEGER PRIMARY KEY, k INTEGER, x INTEGER)",
    "CREATE TABLE t (id INTEGER PRIMARY KEY, k INTEGER, y TEXT, z INTEGER)",
    "CREATE INDEX t_k ON t(k)",
    "CREATE TABLE u (id INTEGER PRIMARY KEY, y TEXT)",
    "CREATE TABLE s (k INTEGER, w INTEGER)",
    "INSERT INTO a SELECT value, (value * 7919) % 300, value FROM generate_series(1, 3000)",
    "INSERT INTO t SELECT value, value % 180, 'y' || value, value % 7 FROM generate_series(1, 250)",
    "INSERT INTO u SELECT value, 'u' || value FROM generate_series(1, 200)",
    "INSERT INTO s SELECT value % 90, value FROM generate_series(1, 120)",
    "INSERT INTO a VALUES (3001, NULL, 3001)",
    "INSERT INTO t VALUES (251, NULL, 'y251', 6)",
    "ANALYZE",
];

/// Statements with a hash search on `t` or `u`, and no other hash table. The
/// statements without ORDER BY also test the order of the rows.
const STATEMENTS: &[&str] = &[
    // A search of an index that gives some rows for one key.
    "SELECT a.id, t.id, t.y, t.z FROM a JOIN t ON t.k = a.k",
    "SELECT a.id, t.id, t.y FROM a JOIN t ON t.k = a.k WHERE t.z < 3",
    // The index has each column that the statement reads.
    "SELECT a.id, t.k, t.id FROM a JOIN t ON t.k = a.k",
    // The row of NULLs of an outer join.
    "SELECT a.id, t.id, t.y FROM a LEFT JOIN t ON t.k = a.k AND t.z < 3",
    "SELECT a.id, t.id FROM a LEFT JOIN t ON t.k = a.k AND t.z < 3 WHERE t.id IS NULL",
    "SELECT a.id, t.rowid, t.k FROM a LEFT JOIN t ON t.k = a.k AND t.y LIKE 'y24%'",
    // No row passes the WHERE clause: the bare columns are NULL.
    "SELECT count(*), a.x, t.y, t.id FROM a JOIN t ON t.k = a.k WHERE a.x + t.z > 100000",
    // A search of the rowid.
    "SELECT a.id, u.id, u.y FROM a LEFT JOIN u ON u.id = a.k",
    // The key of the second hash table is a value of a row of the first one.
    "SELECT a.id, t.id, t2.id FROM a JOIN t ON t.k = a.k JOIN t AS t2 ON t2.k = t.z + 10 WHERE a.id < 400",
    "SELECT a.id, t.id, u.y FROM a JOIN t ON t.k = a.k JOIN u ON u.id = t.z WHERE a.id < 400",
    // A table without an index comes after the table with the hash search.
    "SELECT a.id, t.id, s.w FROM a JOIN t ON t.k = a.k JOIN s ON s.k = t.z WHERE a.id < 300 ORDER BY a.id, t.id, s.w",
    // Plans that use the order of the rows of the join.
    "SELECT a.id, t.id FROM a JOIN t ON t.k = a.k ORDER BY a.id, t.id",
    "SELECT DISTINCT a.k, t.z FROM a JOIN t ON t.k = a.k",
    "SELECT a.k, count(*), sum(t.z), min(t.y) FROM a JOIN t ON t.k = a.k GROUP BY a.k",
    "SELECT a.id, t.id FROM a JOIN t ON t.k = a.k LIMIT 700",
    // The statement runs the loop of the join many times: one time for each
    // step of a recursive query, and one time for each row of the outer
    // query of a correlated subquery.
    "WITH RECURSIVE r(id, n) AS (SELECT 1, 0 UNION ALL SELECT t.id, r.n + 1 FROM r JOIN t ON t.k = r.id WHERE r.n < 4) SELECT id, n FROM r",
    "SELECT a.id, (SELECT count(*) FROM u LEFT JOIN t ON t.k = u.id WHERE u.id < a.k) FROM a WHERE a.id < 60",
    "SELECT a.id, (SELECT sum(t.z) FROM u LEFT JOIN t ON t.k = u.id AND t.z < a.k WHERE u.id < 40) FROM a WHERE a.id < 60",
];

/// What a run of a statement gave.
struct Run {
    rows: Vec<Vec<Value>>,
    /// The number of hash searches in the program of the statement.
    hash_searches: usize,
    /// The number of searches of hash tables that ran.
    hash_table_searches: u64,
}

/// Runs `sql`. With `build_after`, each hash search of the statement builds
/// its hash table after that number of searches. With `mem_budget`, each
/// hash table has that number of bytes.
fn run(
    connection: &Arc<Connection>,
    sql: &str,
    build_after: Option<u64>,
    mem_budget: Option<usize>,
) -> Run {
    let mut statement = connection.prepare(sql).unwrap();
    let hash_searches = match build_after {
        Some(searches) => statement.set_hash_search_build_after(searches),
        None => 0,
    };
    if let Some(bytes) = mem_budget {
        statement.set_hash_search_mem_budget(bytes);
    }
    let rows = statement.run_collect_rows().unwrap();
    Run {
        rows,
        hash_searches,
        hash_table_searches: statement
            .metrics()
            .hash_join
            .map_or(0, |metrics| metrics.probe_calls),
    }
}

/// A statement gives the same rows in the same order, whatever the search
/// for which it builds its hash tables.
#[test]
fn moment_of_the_build_does_not_change_the_rows_or_their_order() {
    let (_database, connection) = small_tables();
    for sql in STATEMENTS {
        let without_build = run(&connection, sql, Some(u64::MAX), None);
        assert!(without_build.hash_searches > 0, "no hash search: {sql}");
        assert_eq!(without_build.hash_table_searches, 0, "{sql}");
        assert!(!without_build.rows.is_empty(), "no rows: {sql}");
        // 64 searches are between two looks at the cost of the searches.
        for searches in [0, 1, 2, 63, 64, 65, 200] {
            let with_build = run(&connection, sql, Some(searches), None);
            assert!(
                with_build.rows == without_build.rows,
                "different rows with a build after {searches} searches: {sql}"
            );
            // Each statement does more than 2 searches of the table.
            assert!(
                searches > 2 || with_build.hash_table_searches > 0,
                "no search of a hash table with a build after {searches} searches: {sql}"
            );
        }
    }
}

/// The rows of a statement with hash searches are the rows of the statement
/// without them.
#[test]
fn hash_search_gives_the_rows_of_the_plan_without_hash_search() {
    let (database, connection) = small_tables();
    let plain = database.connect_limbo();
    limbo_exec_rows(&plain, "PRAGMA optimizer_options = 'no_hash_search'");
    let sorted = |mut rows: Vec<Vec<Value>>| {
        rows.sort_by_key(|row| format!("{row:?}"));
        rows
    };
    for sql in STATEMENTS {
        // The statement with LIMIT and no ORDER BY gives different rows with
        // a different plan.
        if sql.contains("LIMIT") {
            continue;
        }
        let expected = run(&plain, sql, None, None);
        assert_eq!(expected.hash_table_searches, 0, "{sql}");
        for searches in [0, 3] {
            let rows = run(&connection, sql, Some(searches), None).rows;
            assert!(
                sorted(rows) == sorted(expected.rows.clone()),
                "different rows with a build after {searches} searches: {sql}"
            );
        }
    }
}

/// A build that puts no row into the hash table makes no hash table. Each
/// search then finds no row: an outer join gives its row of NULLs, and the
/// read of the next row finds none.
#[test]
fn hash_table_without_rows_gives_no_match() {
    let (_database, connection) = small_tables();
    for sql in [
        // No row of `t` passes the condition of the build.
        "SELECT a.id, t.id FROM a LEFT JOIN t ON t.k = a.k AND t.z > 100",
        "SELECT count(*), count(t.id) FROM a LEFT JOIN t ON t.k = a.k AND t.z > 100",
        "SELECT a.id, t.id FROM a JOIN t ON t.k = a.k WHERE t.z > 100",
    ] {
        let without_build = run(&connection, sql, Some(u64::MAX), None);
        assert!(without_build.hash_searches > 0, "no hash search: {sql}");
        for searches in [0, 3] {
            let with_build = run(&connection, sql, Some(searches), None);
            assert!(
                with_build.rows == without_build.rows,
                "different rows with a build after {searches} searches: {sql}"
            );
        }
    }
}

/// A hash table that gets larger than its memory stops its build, and the
/// statement continues with the other access of the table.
#[test]
fn hash_table_larger_than_its_memory_gives_the_same_rows() {
    let (_database, connection) = small_tables();
    for sql in STATEMENTS {
        let without_build = run(&connection, sql, Some(u64::MAX), None);
        // No entry fits 64 bytes. Some entries fit 2,000 bytes, but not
        // each row of a table. The build applies the LIKE of one statement,
        // and the 11 rows that pass it fit 2,000 bytes.
        for mem_budget in [64, 2_000] {
            let fits = mem_budget == 2_000 && sql.contains("LIKE");
            for searches in [0, 3] {
                let over_budget = run(&connection, sql, Some(searches), Some(mem_budget));
                assert!(
                    over_budget.rows == without_build.rows,
                    "different rows with a memory of {mem_budget} bytes and a build after {searches} searches: {sql}"
                );
                assert_eq!(over_budget.hash_table_searches > 0, fits, "{sql}");
            }
        }
    }
}

/// The build applies a LIKE with a literal pattern, so the hash table has
/// only the rows that pass. A LIKE with ESCAPE can fail, so it stays in the
/// loop of the table, and the hash table has each row of the table.
#[test]
fn like_with_a_literal_pattern_runs_in_the_build() {
    let (_database, connection) = small_tables();
    // The memory is sufficient for the 11 rows of `t` that pass the LIKE,
    // and not for its 251 rows.
    let mem_budget = 8_000;
    // With a LEFT JOIN, `t` is the second table of the plan.
    let in_the_build = "SELECT a.id, t.id FROM a LEFT JOIN t ON t.k = a.k AND t.y LIKE 'y24%'";
    let in_the_loop =
        "SELECT a.id, t.id FROM a LEFT JOIN t ON t.k = a.k AND t.y LIKE 'y24%' ESCAPE '!'";
    let expected = run(&connection, in_the_build, Some(u64::MAX), None);
    assert!(expected.hash_searches > 0);
    assert!(!expected.rows.is_empty());

    let filtered = run(&connection, in_the_build, Some(0), Some(mem_budget));
    assert!(filtered.rows == expected.rows);
    assert!(
        filtered.hash_table_searches > 0,
        "the hash table of the rows that pass the LIKE fits its memory"
    );

    let complete = run(&connection, in_the_loop, Some(0), Some(mem_budget));
    assert!(complete.hash_searches > 0);
    assert!(complete.rows == expected.rows);
    assert_eq!(
        complete.hash_table_searches, 0,
        "the hash table of each row of the table does not fit its memory"
    );
}

/// A search of a partial index has no hash search. The loop of the table
/// does not test the condition of the index, and a hash table of the
/// complete table would need that test on each of its rows. The index of the
/// second statement has each column that the rest of the statement reads,
/// so the loop cannot read the column of the condition.
#[test]
fn search_of_a_partial_index_has_no_hash_search() {
    let (database, connection) = database_after(&[
        "CREATE TABLE a (id INTEGER PRIMARY KEY, k INTEGER)",
        "CREATE TABLE p (id INTEGER PRIMARY KEY, k INTEGER, z INTEGER, y TEXT)",
        "CREATE INDEX p_k_large_z ON p(k) WHERE z > 2",
        "CREATE INDEX p_k_long_y ON p(k) WHERE length(y) > 2",
        "INSERT INTO a SELECT value, (value * 7919) % 300 FROM generate_series(1, 3000)",
        "INSERT INTO p SELECT value, value % 180, value % 7, 'y' || value FROM generate_series(1, 250)",
        "ANALYZE",
    ]);
    let plain = database.connect_limbo();
    limbo_exec_rows(&plain, "PRAGMA optimizer_options = 'no_hash_search'");
    for (sql, index) in [
        (
            "SELECT a.id, p.id FROM a LEFT JOIN p ON p.k = a.k AND p.z > 2",
            "p_k_large_z",
        ),
        (
            "SELECT a.id, p.id FROM a LEFT JOIN p ON p.k = a.k AND length(p.y) > 2",
            "p_k_long_y",
        ),
    ] {
        let plan = limbo_exec_rows(&connection, &format!("EXPLAIN QUERY PLAN {sql}"));
        assert!(format!("{plan:?}").contains(index), "{plan:?}");
        let with_option = run(&connection, sql, Some(0), None);
        assert_eq!(with_option.hash_searches, 0, "{sql}");
        assert!(!with_option.rows.is_empty(), "{sql}");
        assert!(
            with_option.rows == run(&plain, sql, None, None).rows,
            "{sql}"
        );
    }
}

/// With MVCC, the cursors of a table are of a different kind. They do not
/// count their page reads, so a statement builds no hash table by itself. A
/// build that a test asks for gives the same rows.
#[test]
fn hash_search_with_mvcc_gives_the_same_rows() {
    let database = TempDatabase::new_with_mvcc("hash_search_mvcc.db");
    let connection = database.connect_limbo();
    for statement in SMALL_TABLES {
        limbo_exec_rows(&connection, statement);
    }
    for sql in STATEMENTS {
        let without_build = run(&connection, sql, Some(u64::MAX), None);
        assert!(without_build.hash_searches > 0, "no hash search: {sql}");
        assert_eq!(
            run(&connection, sql, None, None).hash_table_searches,
            0,
            "{sql}"
        );
        for searches in [0, 3] {
            let with_build = run(&connection, sql, Some(searches), None);
            assert!(
                with_build.rows == without_build.rows,
                "different rows with a build after {searches} searches: {sql}"
            );
            assert!(with_build.hash_table_searches > 0, "{sql}");
        }
    }
}

/// The plan of `sql` in the JSON form of EXPLAIN QUERY PLAN.
fn plan_in_json(connection: &Arc<Connection>, sql: &str) -> String {
    let rows = limbo_exec_rows(connection, &format!("EXPLAIN QUERY PLAN FORMAT=JSON {sql}"));
    let [row] = rows.as_slice() else {
        panic!("the plan in JSON is one row: {rows:?}");
    };
    let [rusqlite::types::Value::Text(plan)] = row.as_slice() else {
        panic!("the plan in JSON is one text: {row:?}");
    };
    plan.clone()
}

/// The text of EXPLAIN QUERY PLAN is the text of the plan without hash
/// search. The JSON form shows the hash search, and the option
/// `no_hash_search` removes it.
#[test]
fn plan_shows_the_hash_search_in_json_only() {
    let (database, connection) = small_tables();
    let plain = database.connect_limbo();
    limbo_exec_rows(&plain, "PRAGMA optimizer_options = 'no_hash_search'");
    for sql in STATEMENTS {
        let plan = format!("EXPLAIN QUERY PLAN {sql}");
        assert!(
            limbo_exec_rows(&connection, &plan) == limbo_exec_rows(&plain, &plan),
            "different plan text: {sql}"
        );
        assert!(plan_in_json(&connection, sql).contains(r#""hash_search":{"constraints":["#));
        assert!(!plan_in_json(&plain, sql).contains("hash_search"));
    }
}

/// A search of an index with more columns than the key gives the rows of one
/// key in the order of these columns. The hash table gives them in the order
/// of the rowid. The statement must return its rows in the same order with
/// the two ways to read the table, so this table gets no hash search.
#[test]
fn search_of_an_index_with_more_columns_than_the_key_has_no_hash_search() {
    let (_database, connection) = small_tables();
    limbo_exec_rows(&connection, "CREATE INDEX t_k_z ON t(k, z)");
    let sql = "SELECT a.id, t.z FROM a LEFT JOIN t ON t.k = a.k ORDER BY a.id, t.z";
    let plan = plan_in_json(&connection, sql);
    assert!(
        plan.contains("SEARCH t USING COVERING INDEX t_k_z (k=?) LEFT-JOIN"),
        "{plan}"
    );
    assert!(!plan.contains("hash_search"), "{plan}");
}

/// The step of `big` in the JSON form of a plan that gives `big` a hash
/// search.
const BIG_WITH_HASH_SEARCH: &str =
    r#""detail":"SEARCH big USING INDEX big_k (k=?)","op":{"type":"search""#;

/// `big` has 20,000 rows on about 1,000 pages, and the page cache has 200
/// pages. Ten rows have each key, and they are next to each other.
///
/// The statistics are those of `random` and `ascending` with 100 rows, and
/// the two tables have 4,000 rows. Thus the optimizer selects the index of
/// `big` for 100 searches, and the statement does 4,000 searches.
fn table_larger_than_the_page_cache() -> (TempDatabase, Arc<Connection>) {
    database_after(&[
        "CREATE TABLE big (id INTEGER PRIMARY KEY, k INTEGER, z INTEGER, v INTEGER, pad TEXT)",
        "CREATE INDEX big_k ON big(k)",
        "INSERT INTO big SELECT value, value / 10, value % 100, value, printf('%0180d', value) FROM generate_series(1, 20000)",
        // The keys of `random` have no order. The keys of `ascending` ascend.
        "CREATE TABLE random (id INTEGER PRIMARY KEY, k INTEGER)",
        "CREATE TABLE ascending (id INTEGER PRIMARY KEY, k INTEGER)",
        "INSERT INTO random SELECT value, (value * 7919) % 2000 FROM generate_series(1, 100)",
        "INSERT INTO ascending SELECT value, value / 4 FROM generate_series(1, 100)",
        // The optimizer needs the number of different values of `z` for the
        // size of the hash table, which must fit the 32 KB of a debug build.
        "PRAGMA analyze_options = 'column_stats_full_scan'",
        "ANALYZE",
        "INSERT INTO random SELECT value, (value * 7919) % 2000 FROM generate_series(101, 4000)",
        "INSERT INTO ascending SELECT value, value / 4 FROM generate_series(101, 4000)",
        "PRAGMA cache_size = 200",
    ])
}

/// The searches for keys in no order read a page of `big` from the file most
/// times. The statement builds the hash table when these page reads have
/// cost as much as the build.
#[test]
fn searches_that_read_many_pages_build_the_hash_table() {
    let (_database, connection) = table_larger_than_the_page_cache();
    let sql =
        "SELECT count(*), sum(big.v) FROM random JOIN big ON big.k = random.k WHERE big.z = 3";
    assert!(plan_in_json(&connection, sql).contains(BIG_WITH_HASH_SEARCH));
    let with_rule = run(&connection, sql, None, None);
    assert!(with_rule.hash_table_searches > 0);
    let without_build = run(&connection, sql, Some(u64::MAX), None);
    assert_eq!(without_build.hash_table_searches, 0);
    assert!(with_rule.rows == without_build.rows);
}

/// The searches for keys in the order of the index read each page of `big`
/// one time, and many of them start on the leaf page of the search before.
/// They cost less than the build, so the statement builds no hash table.
#[test]
fn searches_for_keys_in_order_build_no_hash_table() {
    let (_database, connection) = table_larger_than_the_page_cache();
    let sql =
        "SELECT count(*), sum(big.v) FROM ascending JOIN big ON big.k = ascending.k WHERE big.z = 3";
    assert!(plan_in_json(&connection, sql).contains(BIG_WITH_HASH_SEARCH));
    let with_rule = run(&connection, sql, None, None);
    assert_eq!(with_rule.hash_table_searches, 0);
    assert_eq!(with_rule.rows.len(), 1);
}
