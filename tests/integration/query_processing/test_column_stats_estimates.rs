//! The row estimates of the optimizer with the statistics of columns, which
//! ANALYZE collects with `PRAGMA analyze_options = 'column_stats_full_scan'`.

use super::test_eqp_json::explain_query_plan;
use crate::common::{limbo_exec_rows, sqlite_exec_rows, TempDatabase};
use rusqlite::types::Value;
use std::sync::Arc;
use turso_core::Connection;

/// The table `t` has 4,000 rows:
///
/// - `grp` has the values 1, 2 and 3 in 60%, 30% and 10% of the rows.
/// - `val` has 1,000 values with 4 rows each.
/// - `name` has 500 texts with 8 rows each.
/// - `opt` is NULL in 25% of the rows, and it has 7 values in the others.
/// - `idx` has 50 values and an index.
///
/// The table `f` has 2,000 rows. Its column `k` has the values 1 to 2,000.
const SETUP: [&str; 7] = [
    "CREATE TABLE t (id INTEGER PRIMARY KEY, grp INTEGER, val INTEGER, name TEXT, opt INTEGER, idx INTEGER)",
    "CREATE INDEX t_idx ON t(idx)",
    "INSERT INTO t
     SELECT value,
            CASE WHEN value % 10 < 6 THEN 1 WHEN value % 10 < 9 THEN 2 ELSE 3 END,
            value % 1000,
            'name' || (value % 500),
            CASE WHEN value % 4 = 0 THEN NULL ELSE value % 7 END,
            value % 50
     FROM generate_series(1, 4000)",
    "CREATE TABLE f (id INTEGER PRIMARY KEY, k INTEGER)",
    "INSERT INTO f SELECT value, value FROM generate_series(1, 2000)",
    "PRAGMA analyze_options = 'column_stats_full_scan'",
    "ANALYZE",
];

fn connect_with_column_stats(tmp_db: &TempDatabase) -> Arc<Connection> {
    let conn = tmp_db.connect_limbo();
    for statement in SETUP {
        limbo_exec_rows(&conn, statement);
    }
    conn
}

/// The estimate of the rows that the plan of `query` reads from the table
/// with the name or the alias `table`, after the conditions on them.
fn estimated_rows(conn: &Arc<Connection>, query: &str, table: &str) -> f64 {
    let plan = explain_query_plan(conn, query).unwrap();
    plan["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|node| node["op"]["alias"] == table || node["op"]["table"] == table)
        .unwrap_or_else(|| panic!("no node for {table} in {plan}"))["op"]["estimate"]["output_rows"]
        .as_f64()
        .unwrap()
}

/// The estimate of the rows of `t` that pass `condition`.
fn estimated_rows_of_t(conn: &Arc<Connection>, condition: &str) -> f64 {
    estimated_rows(conn, &format!("SELECT * FROM t WHERE {condition}"), "t")
}

/// The number of rows of `t` that pass `condition`.
fn true_rows_of_t(conn: &Arc<Connection>, condition: &str) -> f64 {
    let rows = limbo_exec_rows(conn, &format!("SELECT count(*) FROM t WHERE {condition}"));
    let Value::Integer(count) = rows[0][0] else {
        panic!("count(*) must be an integer");
    };
    count as f64
}

fn ignore_column_stats(conn: &Arc<Connection>, ignore: bool) {
    let options = if ignore { "ignore_column_stats" } else { "" };
    limbo_exec_rows(conn, &format!("PRAGMA optimizer_options = '{options}'"));
}

#[turso_macros::test]
fn a_comparison_with_a_constant_has_the_rows_of_the_statistics(tmp_db: TempDatabase) {
    let conn = connect_with_column_stats(&tmp_db);
    for condition in [
        // A value of the list of the most common values.
        "grp = 1",
        "grp = 3",
        "grp <> 1",
        "grp IS 2",
        "grp IS NOT 2",
        // The affinity of the column applies to the constant.
        "grp = '1'",
        // A value that is not in the list.
        "val = 10",
        "val = 5 + 5",
        "val = -(-10)",
        "name = 'name7'",
        // The histogram.
        "val < 100",
        "val >= 900",
        // Two bounds on one column.
        "val BETWEEN 100 AND 199",
        "val > 100 AND val <= 110",
        "val > 100 AND val > 500 AND val < 600",
        "opt IS NULL",
        "opt IS NOT NULL",
        "opt IN (1, 2)",
        "opt NOT IN (1, 2)",
        "name LIKE 'name1%'",
        "name NOT LIKE 'name1%'",
        "name GLOB 'name7'",
    ] {
        let true_rows = true_rows_of_t(&conn, condition);
        let with_statistics = estimated_rows_of_t(&conn, condition);
        assert!(
            (with_statistics - true_rows).abs() <= (true_rows * 0.01).max(1.0),
            "{condition}: the estimate is {with_statistics} rows and the table has {true_rows}"
        );
        ignore_column_stats(&conn, true);
        let without_statistics = estimated_rows_of_t(&conn, condition);
        ignore_column_stats(&conn, false);
        // "grp = 3" is the one condition for which the fixed number is right.
        assert!(
            condition == "grp = 3"
                || (without_statistics - true_rows).abs() > (true_rows * 0.01).max(1.0),
            "{condition}: the estimate without statistics is {without_statistics} rows and the table has {true_rows}"
        );
    }
}

/// The tables `s` and `r` for the estimates of a column with an index and of
/// a join. `s` has 4,000 rows and `r` has 2,000 rows. Each column that is
/// not the primary key has an index.
///
/// - `s.grp` has the values 1, 2 and 3 in 60%, 30% and 10% of the rows.
/// - `s.val` has 1,000 values with 4 rows each.
/// - `s.opt` is NULL in 75% of the rows, and it has 7 values in the others.
/// - `r.k` has 500 values with 4 rows each.
/// - `r.j` is NULL in 80% of the rows, and it has 10 values in the others.
const SETUP_WITH_INDEXES: [&str; 10] = [
    "CREATE TABLE s (id INTEGER PRIMARY KEY, grp INTEGER, val INTEGER, opt INTEGER)",
    "CREATE INDEX s_grp ON s(grp)",
    "CREATE INDEX s_val ON s(val)",
    "CREATE INDEX s_opt ON s(opt)",
    "INSERT INTO s
     SELECT value,
            CASE WHEN value % 10 < 6 THEN 1 WHEN value % 10 < 9 THEN 2 ELSE 3 END,
            value % 1000,
            CASE WHEN value % 4 = 0 THEN value % 7 ELSE NULL END
     FROM generate_series(1, 4000)",
    "CREATE TABLE r (id INTEGER PRIMARY KEY, k INTEGER, j INTEGER)",
    "CREATE INDEX r_k ON r(k)",
    "CREATE INDEX r_j ON r(j)",
    "INSERT INTO r
     SELECT value, value % 500, CASE WHEN value % 5 = 0 THEN value % 50 ELSE NULL END
     FROM generate_series(1, 2000)",
    "PRAGMA analyze_options = 'column_stats_full_scan'; ANALYZE",
];

/// The number of rows that `query` returns.
fn true_rows(conn: &Arc<Connection>, query: &str) -> f64 {
    let rows = limbo_exec_rows(conn, &format!("SELECT count(*) FROM ({query})"));
    let Value::Integer(count) = rows[0][0] else {
        panic!("count(*) must be an integer");
    };
    count as f64
}

#[turso_macros::test]
fn a_condition_on_a_column_with_an_index_has_the_rows_of_the_statistics(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();
    for statement in SETUP_WITH_INDEXES {
        conn.execute(statement).unwrap();
    }
    for condition in [
        // The statistics of the index have 1,333 rows for each value.
        "grp = 1",
        "grp = 3",
        "grp <> 1",
        "grp < 2",
        "grp IN (2, 3)",
        // NULL is one value of the index.
        "opt IS NULL",
        "opt = 3",
        "val < 100",
        "val BETWEEN 100 AND 199",
        // The rowid.
        "id > 3000",
        "id BETWEEN 100 AND 199",
        "id = 100",
    ] {
        let query = format!("SELECT * FROM s WHERE {condition}");
        let true_rows = true_rows(&conn, &query);
        let estimate = estimated_rows(&conn, &query, "s");
        assert!(
            (estimate - true_rows).abs() <= (true_rows * 0.01).max(1.0),
            "{condition}: the estimate is {estimate} rows and the table has {true_rows}"
        );
    }
    // The search of the index has the rows of the value, and not the
    // average of the index.
    ignore_column_stats(&conn, true);
    let without_statistics = estimated_rows(&conn, "SELECT * FROM s WHERE grp = 1", "s");
    assert!(
        (without_statistics - 4000.0 / 3.0).abs() < 1.0,
        "{without_statistics}"
    );
}

#[turso_macros::test]
fn a_join_on_equal_columns_has_the_rows_of_the_statistics(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();
    for statement in SETUP_WITH_INDEXES {
        conn.execute(statement).unwrap();
    }
    for (condition, tolerance) in [
        // Two columns without NULL.
        ("r.k = s.val", 0.01),
        // Each of the two columns has a list of its most common values.
        ("r.k = s.grp", 0.01),
        // Most rows of the two columns have NULL, which no row matches.
        ("r.j = s.opt", 0.01),
        // The rows with NULL do not match a key. The estimate supposes that
        // each other value of `r.j` is a key of `s`, and the value 0 is not.
        ("r.j = s.id", 0.12),
    ] {
        let query = format!("SELECT * FROM s, r WHERE {condition}");
        let true_rows = true_rows(&conn, &query);
        let plan = explain_query_plan(&conn, &query).unwrap();
        let estimate = plan["nodes"].as_array().unwrap().last().unwrap()["op"]["estimate"]
            ["output_rows"]
            .as_f64()
            .unwrap();
        assert!(
            (estimate - true_rows).abs() <= true_rows * tolerance,
            "{condition}: the estimate is {estimate} rows and the join has {true_rows}"
        );
    }
}

#[turso_macros::test]
fn a_condition_that_no_row_passes_keeps_one_row(tmp_db: TempDatabase) {
    let conn = connect_with_column_stats(&tmp_db);
    // No row has the value 7, no row is equal to NULL, and no row passes
    // NOT IN of a list with NULL.
    for condition in ["grp = 7", "opt = NULL", "opt NOT IN (1, NULL)"] {
        assert_eq!(estimated_rows_of_t(&conn, condition), 1.0, "{condition}");
    }
}

#[turso_macros::test]
fn a_value_that_is_not_known_has_the_rows_of_an_average_value(tmp_db: TempDatabase) {
    let conn = connect_with_column_stats(&tmp_db);
    // 4,000 rows and 3 values.
    assert_eq!(estimated_rows_of_t(&conn, "grp = ?").round(), 1333.0);
    // A value that can be different in another statement: 4,000 rows and
    // 500 values.
    assert_eq!(
        estimated_rows_of_t(&conn, "name = CURRENT_DATE").round(),
        8.0
    );
    // 4,000 rows and 1,000 values.
    assert_eq!(estimated_rows_of_t(&conn, "val <> ?").round(), 3996.0);
    // The value 1 has 429 rows, and the other value has the average of the
    // 7 values: 3,000 / 7 rows.
    assert_eq!(estimated_rows_of_t(&conn, "opt IN (1, ?)").round(), 858.0);
    // A range with a parameter keeps the estimate without statistics.
    let with_statistics = estimated_rows_of_t(&conn, "val < ?");
    ignore_column_stats(&conn, true);
    assert_eq!(with_statistics, estimated_rows_of_t(&conn, "val < ?"));
}

#[turso_macros::test]
fn a_condition_that_the_statistics_do_not_describe_keeps_its_estimate(tmp_db: TempDatabase) {
    let conn = connect_with_column_stats(&tmp_db);
    for condition in [
        // `=` with a value of a column that has one row for each value.
        "id = 100",
        // A comparison with a collation that is not that of the column.
        "name = 'NAME7' COLLATE NOCASE",
        // An expression of the column.
        "+grp = 1",
        "abs(val) < 100",
        // A comparison with a column of the same table.
        "val = opt",
        "name LIKE 'name1!%' ESCAPE '!'",
    ] {
        let with_statistics = estimated_rows_of_t(&conn, condition);
        ignore_column_stats(&conn, true);
        let without_statistics = estimated_rows_of_t(&conn, condition);
        ignore_column_stats(&conn, false);
        assert_eq!(with_statistics, without_statistics, "{condition}");
    }
}

#[turso_macros::test]
fn a_null_test_after_an_outer_join_counts_the_rows_with_no_match(tmp_db: TempDatabase) {
    let conn = connect_with_column_stats(&tmp_db);
    let rows = |filter: &str| {
        let query = format!("SELECT f.id, t.id FROM f LEFT JOIN t ON t.val = f.k {filter}");
        estimated_rows(&conn, &query, "t")
    };
    // The rows of the join: the rows with a match and the rows that the
    // join adds for a row of `f` with no match.
    let all = rows("");
    // `t.id` is never NULL in the table, so this test keeps only the added
    // rows.
    let unmatched = rows("WHERE t.id IS NULL");
    let matched = all - unmatched;
    assert!(matched > 0.0);
    // `t.opt` is NULL in 25% of the rows of the table, and in each added
    // row.
    let expected = matched * 0.25 + unmatched;
    let is_null = rows("WHERE t.opt IS NULL");
    assert!(
        (is_null - expected).abs() <= expected * 1e-9,
        "{is_null} and {expected}"
    );
    // No added row passes IS NOT NULL.
    let expected = matched * 0.75;
    let is_not_null = rows("WHERE t.opt IS NOT NULL");
    assert!(
        (is_not_null - expected).abs() <= expected * 1e-9,
        "{is_not_null} and {expected}"
    );
}

#[turso_macros::test]
fn a_table_of_an_attached_database_does_not_get_the_statistics(tmp_db: TempDatabase) {
    let conn = connect_with_column_stats(&tmp_db);
    let other = tmp_db.path.with_file_name("other.db");
    limbo_exec_rows(&conn, &format!("ATTACH '{}' AS other", other.display()));
    limbo_exec_rows(
        &conn,
        "CREATE TABLE other.t (id INTEGER PRIMARY KEY, grp INTEGER)",
    );
    limbo_exec_rows(
        &conn,
        "INSERT INTO other.t SELECT value, value FROM generate_series(1, 100)",
    );
    let query = "SELECT * FROM other.t WHERE grp = 1";
    let with_statistics = estimated_rows(&conn, query, "t");
    ignore_column_stats(&conn, true);
    assert_eq!(with_statistics, estimated_rows(&conn, query, "t"));
}

/// The statistics are estimates: a statement returns the same rows with the
/// statistics of other data. SQLite moves the statistics of each column to
/// the next column, so each column gets statistics that are valid and wrong.
#[test]
fn a_statement_returns_the_same_rows_with_the_statistics_of_other_data() {
    const QUERIES: [&str; 10] = [
        "SELECT id FROM a WHERE x = 1",
        "SELECT id FROM a WHERE y > 550 AND z IS NULL",
        "SELECT id FROM a WHERE z BETWEEN 3 AND 9 AND x <> 2",
        "SELECT id FROM b WHERE x IN (1, 2) AND z < 20",
        "SELECT id FROM b WHERE y >= 8000 OR z = 7",
        "SELECT a.id, b.id FROM a JOIN b ON b.a_id = a.id WHERE a.x = 0 AND b.x = 3",
        "SELECT a.id, b.id FROM a JOIN b ON b.a_id = a.id WHERE a.y < 30 AND b.z > 450",
        "SELECT a.id, b.id FROM a JOIN b ON b.z = a.y WHERE a.z = 5 AND b.y < 3000",
        "SELECT a.id, b.id FROM a LEFT JOIN b ON b.a_id = a.id AND b.x = 6 WHERE b.z IS NULL AND a.x = 1",
        "SELECT a.x, count(*) FROM a JOIN b ON b.x = a.x WHERE b.z < 5 AND a.y <= 90 GROUP BY a.x",
    ];
    /// The rows as text, in a fixed order: the engines can give the rows of
    /// a query in different orders.
    fn sorted(rows: Vec<Vec<Value>>) -> Vec<String> {
        let mut rows: Vec<String> = rows.iter().map(|row| format!("{row:?}")).collect();
        rows.sort();
        rows
    }

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("column_stats_other_data.db");
    // SQLite makes the file, because SQLite changes the file later: with
    // checksums on the pages, SQLite cannot change a file that Turso made.
    let sqlite = rusqlite::Connection::open(&path).unwrap();
    sqlite
        .execute_batch(
            "PRAGMA journal_mode = WAL;
             CREATE TABLE a (id INTEGER PRIMARY KEY, x INTEGER, y INTEGER, z INTEGER);
             CREATE TABLE b (id INTEGER PRIMARY KEY, a_id INTEGER, x INTEGER, y INTEGER, z INTEGER);
             CREATE INDEX b_a ON b(a_id);
             WITH RECURSIVE seq(n) AS (VALUES(1) UNION ALL SELECT n + 1 FROM seq WHERE n < 600)
             INSERT INTO a SELECT n, n % 3, n, CASE WHEN n % 2 = 0 THEN NULL ELSE n % 40 END FROM seq;
             WITH RECURSIVE seq(n) AS (VALUES(1) UNION ALL SELECT n + 1 FROM seq WHERE n < 3000)
             INSERT INTO b SELECT n, n % 700, n % 7, n * 3, n % 500 FROM seq;",
        )
        .unwrap();
    let expected: Vec<Vec<String>> = QUERIES
        .iter()
        .map(|query| sorted(sqlite_exec_rows(&sqlite, query)))
        .collect();
    drop(sqlite);
    {
        let tmp_db = TempDatabase::new_with_existent(&path);
        let conn = tmp_db.connect_limbo();
        limbo_exec_rows(&conn, "PRAGMA analyze_options = 'column_stats_full_scan'");
        limbo_exec_rows(&conn, "ANALYZE");
    }

    let mut estimates = std::collections::HashSet::new();
    // The columns without `id` are 7, so the seventh move gives each column
    // its own statistics again.
    for moves in 0..7 {
        let tmp_db = TempDatabase::new_with_existent(&path);
        let conn = tmp_db.connect_limbo();
        for (query, expected) in QUERIES.iter().zip(&expected) {
            assert_eq!(
                &sorted(limbo_exec_rows(&conn, query)),
                expected,
                "{query} after {moves} moves of the statistics"
            );
        }
        estimates.insert(estimated_rows(&conn, QUERIES[0], "a").to_bits());
        drop(conn);
        drop(tmp_db);
        rusqlite::Connection::open(&path)
            .unwrap()
            .execute_batch(
                "CREATE TEMP TABLE saved AS
                     SELECT tbl, name, stat, row_number() OVER (ORDER BY tbl, name) AS n
                     FROM __turso_internal_stats WHERE kind = 'column' AND name <> 'id';
                 UPDATE __turso_internal_stats SET stat = (
                     SELECT next.stat FROM saved AS this JOIN saved AS next
                         ON next.n = this.n % (SELECT count(*) FROM saved) + 1
                     WHERE this.tbl = __turso_internal_stats.tbl
                       AND this.name = __turso_internal_stats.name)
                 WHERE kind = 'column' AND name <> 'id';",
            )
            .unwrap();
    }
    // The statistics of the other columns changed the estimate of `x = 1`,
    // so the plans of the loop used them.
    assert!(estimates.len() >= 4, "{estimates:?}");
}

/// The estimate of the rows of a grouped subquery is the estimate of
/// PostgreSQL for the same data (the rows of the aggregate node in EXPLAIN,
/// master at 195e8e4, with `enable_eager_aggregate = off`).
#[turso_macros::test]
fn a_group_by_has_the_groups_that_postgresql_estimates(tmp_db: TempDatabase) {
    let conn = tmp_db.connect_limbo();
    for statement in [
        "CREATE TABLE g1 (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, c INTEGER, d INTEGER)",
        "INSERT INTO g1
         SELECT value, value % 7, value % 300, (value * 37) % 5000,
                CASE WHEN value % 4 = 0 THEN NULL ELSE value % 90 END
         FROM generate_series(1, 20000)",
        "CREATE TABLE g2 (id INTEGER PRIMARY KEY, g1_a INTEGER, e INTEGER)",
        "INSERT INTO g2 SELECT value, value % 50, value % 1200 FROM generate_series(1, 6000)",
        "PRAGMA analyze_options = 'column_stats_full_scan'; ANALYZE",
    ] {
        conn.execute(statement).unwrap();
    }
    const JOIN: &str = "g1 JOIN g2 ON g2.g1_a = g1.a";
    for (from, group_by, postgresql) in [
        // One column: its number of different values.
        ("g1", "a", 7.0),
        ("g1", "c", 5000.0),
        ("g1", "id", 20000.0),
        // Two columns of one table: the product, and at most a tenth of the
        // rows or the larger number of values.
        ("g1", "a, b", 2000.0),
        ("g1", "b, c", 5000.0),
        // A filter keeps a part of the values.
        ("g1 WHERE id <= 2000", "c", 1720.0),
        ("g1 WHERE id <= 100", "b", 85.0),
        ("g1 WHERE id <= 5000", "b, c", 3418.0),
        // A column counts one time, and an expression with a truth value
        // has two groups.
        ("g1", "b, b + 1", 300.0),
        ("g1", "a > 3, b", 600.0),
        // Columns of two tables: the product. Two columns that the join
        // makes equal count as the one with fewer values.
        (JOIN, "g1.a, g2.e", 8400.0),
        (JOIN, "g1.a, g2.g1_a", 7.0),
    ] {
        let query = format!("SELECT * FROM (SELECT count(*) FROM {from} GROUP BY {group_by}) AS s");
        assert_eq!(
            estimated_rows(&conn, &query, "s"),
            postgresql,
            "{from} GROUP BY {group_by}"
        );
    }
    // Without the statistics, each column has 100 groups.
    ignore_column_stats(&conn, true);
    let query = "SELECT * FROM (SELECT count(*) FROM g1 GROUP BY a) AS s";
    assert_eq!(estimated_rows(&conn, query, "s"), 100.0);
}

/// The table `status` has 6 rows, so ANALYZE with the option
/// `row_sample_full_scan` stores each of them. The table `orders` has 20,000
/// rows. Most of them have the status 2, and no order has the status 4:
///
/// | id | name   | rank | note | orders |
/// |----|--------|------|------|--------|
/// | 1  | open   | 10   | a    | 200    |
/// | 2  | closed | 20   | b    | 19,630 |
/// | 3  | lost   | 30   | NULL | 20     |
/// | 4  | never  | 40   | d    | 0      |
/// | 5  | late   | 50   | NULL | 100    |
/// | 6  | Open   | 60   | a    | 0      |
///
/// 50 orders have NULL as their status.
const ROW_SAMPLE_SETUP: [&str; 7] = [
    "CREATE TABLE status (id INTEGER PRIMARY KEY, name TEXT, rank INTEGER, note TEXT)",
    "INSERT INTO status VALUES (1, 'open', 10, 'a'), (2, 'closed', 20, 'b'), (3, 'lost', 30, NULL),
        (4, 'never', 40, 'd'), (5, 'late', 50, NULL), (6, 'Open', 60, 'a')",
    "CREATE TABLE orders (id INTEGER PRIMARY KEY, status_id INTEGER, amount INTEGER)",
    "CREATE INDEX orders_status ON orders(status_id)",
    "INSERT INTO orders
     SELECT value,
            CASE WHEN value % 100 = 0 THEN 1
                 WHEN value % 1000 = 7 THEN 3
                 WHEN value % 200 = 13 THEN 5
                 WHEN value % 400 = 21 THEN NULL
                 ELSE 2 END,
            value % 50
     FROM generate_series(1, 20000)",
    "PRAGMA analyze_options = 'column_stats_full_scan,row_sample_full_scan'",
    "ANALYZE",
];

fn connect_with_row_sample(tmp_db: &TempDatabase) -> Arc<Connection> {
    let conn = tmp_db.connect_limbo();
    for statement in ROW_SAMPLE_SETUP {
        limbo_exec_rows(&conn, statement);
    }
    conn
}

/// The estimate of the rows of the join of `status` and `orders` with
/// `condition`: the rows after the last table of the plan.
fn estimated_rows_of_status_join(conn: &Arc<Connection>, condition: &str) -> f64 {
    let query = format!(
        "SELECT * FROM status AS s JOIN orders AS o ON o.status_id = s.id WHERE {condition}"
    );
    let plan = explain_query_plan(conn, &query).unwrap();
    plan["nodes"].as_array().unwrap().last().unwrap()["op"]["estimate"]["output_rows"]
        .as_f64()
        .unwrap()
}

fn true_rows_of_status_join(conn: &Arc<Connection>, condition: &str) -> f64 {
    true_rows(
        conn,
        &format!(
            "SELECT 1 FROM status AS s JOIN orders AS o ON o.status_id = s.id WHERE {condition}"
        ),
    )
}

#[turso_macros::test]
fn a_join_with_a_table_that_has_a_row_sample_has_the_rows_of_the_keys_that_pass(
    tmp_db: TempDatabase,
) {
    let conn = connect_with_row_sample(&tmp_db);
    // Each status has a different number of orders, so the estimate is
    // correct only if the optimizer knows which rows of `status` pass.
    for condition in [
        "s.name = 'open'",
        "s.name = 'closed'",
        "s.name = 'lost'",
        "s.name <> 'closed'",
        "s.name IN ('open', 'lost')",
        "s.name NOT IN ('closed', 'open')",
        "s.name LIKE 'l%'",
        "s.name LIKE 'open'",
        "s.name NOT LIKE 'c%'",
        "s.name GLOB 'l*'",
        "s.rank < 30",
        "s.rank <= 10",
        "s.rank > 20",
        "s.rank >= 30 AND s.rank <= 50",
        "s.rank BETWEEN 30 AND 50",
        "s.rank = 2 * 5",
        "s.note IS NULL",
        "s.note IS NOT NULL",
        "s.rank IS 10",
        "s.rank IS NOT 20",
        "s.id = 3",
        // The constant is the left operand.
        "'lost' = s.name",
        "20 < s.rank",
        "30 >= s.rank",
        // Two conditions on columns that depend on each other.
        "s.name = 'open' AND s.note = 'a'",
        "s.rank > 20 AND s.note IS NULL",
    ] {
        let estimate = estimated_rows_of_status_join(&conn, condition);
        let truth = true_rows_of_status_join(&conn, condition);
        assert!(
            (estimate - truth).abs() <= 0.5,
            "{condition}: estimate {estimate}, true rows {truth}"
        );
    }
}

#[turso_macros::test]
fn a_join_with_no_key_that_passes_keeps_one_row(tmp_db: TempDatabase) {
    let conn = connect_with_row_sample(&tmp_db);
    for condition in [
        "s.name = 'never'",
        "s.name = 'no such name'",
        "s.name = NULL",
    ] {
        assert_eq!(true_rows_of_status_join(&conn, condition), 0.0);
        let estimate = estimated_rows_of_status_join(&conn, condition);
        assert!(
            (1.0..=2.0).contains(&estimate),
            "{condition}: estimate {estimate}"
        );
    }
}

#[turso_macros::test]
fn a_condition_that_the_row_sample_cannot_test_keeps_the_average_of_the_keys(tmp_db: TempDatabase) {
    let conn = connect_with_row_sample(&tmp_db);
    // The optimizer does not know which rows pass, so each of the 6 rows of
    // `status` is as probable as each other. A row of `status` that passes
    // then has the mean of the orders of a status.
    let mean_orders_of_a_status = true_rows_of_status_join(&conn, "1") / 6.0;
    for condition in ["abs(s.rank) = 10", "s.name = ?1", "s.name = lower('OPEN')"] {
        let rows_of_status = estimated_rows(
            &conn,
            &format!("SELECT * FROM status AS s WHERE {condition}"),
            "s",
        );
        let estimate = estimated_rows_of_status_join(&conn, condition);
        let expected = rows_of_status * mean_orders_of_a_status;
        assert!(
            (estimate - expected).abs() <= 0.5,
            "{condition}: estimate {estimate}, expected {expected}"
        );
    }
}

#[turso_macros::test]
fn the_optimizer_ignores_a_row_sample_on_request_and_after_a_change_of_the_row_count(
    tmp_db: TempDatabase,
) {
    let conn = connect_with_row_sample(&tmp_db);
    let condition = "s.name = 'lost'";
    let with_sample = estimated_rows_of_status_join(&conn, condition);
    assert_eq!(with_sample.round(), 20.0);

    ignore_column_stats(&conn, true);
    let ignored = estimated_rows_of_status_join(&conn, condition);
    ignore_column_stats(&conn, false);
    assert!(ignored > 100.0, "estimate {ignored}");

    // Plain ANALYZE writes the new row count of `status`. The sample does
    // not have each row of the table any more.
    limbo_exec_rows(&conn, "PRAGMA analyze_options = ''");
    limbo_exec_rows(&conn, "INSERT INTO status VALUES (7, 'new', 70, NULL)");
    limbo_exec_rows(&conn, "ANALYZE status");
    let after_insert = estimated_rows_of_status_join(&conn, condition);
    assert!(after_insert > 100.0, "estimate {after_insert}");
}

#[turso_macros::test]
fn a_row_sample_is_for_a_join_of_exactly_two_equal_columns(tmp_db: TempDatabase) {
    let conn = connect_with_row_sample(&tmp_db);
    limbo_exec_rows(&conn, "CREATE TABLE notes (status_id INTEGER, text TEXT)");
    limbo_exec_rows(
        &conn,
        "INSERT INTO notes SELECT 1 + value % 5, 'n' FROM generate_series(1, 500)",
    );
    limbo_exec_rows(&conn, "ANALYZE");
    // The three columns are one class of equal columns. The estimate is that
    // of the rule for such a class: it is the estimate without row samples.
    let query = "SELECT * FROM status AS s, orders AS o, notes AS n
                 WHERE o.status_id = s.id AND n.status_id = s.id AND s.name = 'lost'";
    let last_rows = |conn: &Arc<Connection>| {
        let plan = explain_query_plan(conn, query).unwrap();
        plan["nodes"].as_array().unwrap().last().unwrap()["op"]["estimate"]["output_rows"]
            .as_f64()
            .unwrap()
    };
    let with_samples = last_rows(&conn);
    limbo_exec_rows(&conn, "PRAGMA analyze_options = 'column_stats_full_scan'");
    limbo_exec_rows(&conn, "ANALYZE");
    assert_eq!(with_samples, last_rows(&conn));
    assert_eq!(true_rows(&conn, query), 2000.0);
}

/// `kind` has 3 rows, so its row sample has each row. `info` has 60,000 rows
/// and `ref` has 5,000 rows, so their row samples have 1,000 rows each.
///
/// - Half of the rows of `info` have the kind 1 (`plot`), 40% have the kind 2
///   (`date`) and 10% have the kind 3 (`other`).
/// - A `note` that starts with `USA:` is only in rows of the kind 2: 6,000
///   rows. Each other `note` starts with `x`.
/// - `ref` is NULL in each row of the kind 3, and in no other row.
const LARGE_SAMPLE_SETUP: [&str; 9] = [
    "CREATE TABLE kind (id INTEGER PRIMARY KEY, name TEXT)",
    "INSERT INTO kind VALUES (1, 'plot'), (2, 'date'), (3, 'other')",
    "CREATE TABLE info (id INTEGER PRIMARY KEY, kind_id INTEGER, note TEXT, ref INTEGER)",
    "CREATE INDEX info_kind ON info(kind_id)",
    "CREATE TABLE ref (id INTEGER PRIMARY KEY, label TEXT)",
    "INSERT INTO ref SELECT value, 'r' || value FROM generate_series(1, 5000)",
    "INSERT INTO info
     SELECT value,
            CASE WHEN value % 10 < 5 THEN 1 WHEN value % 10 < 9 THEN 2 ELSE 3 END,
            CASE WHEN value % 10 >= 5 AND value % 10 < 9 AND value % 4 = 0
                 THEN 'USA:' || value ELSE 'x' || value END,
            CASE WHEN value % 10 = 9 THEN NULL ELSE 1 + value % 5000 END
     FROM generate_series(1, 60000)",
    "PRAGMA analyze_options = 'column_stats_full_scan,row_sample_full_scan'",
    "ANALYZE",
];

fn connect_with_large_sample(tmp_db: &TempDatabase) -> Arc<Connection> {
    let conn = tmp_db.connect_limbo();
    for statement in LARGE_SAMPLE_SETUP {
        limbo_exec_rows(&conn, statement);
    }
    conn
}

/// The estimate of the rows of `query`: the rows after the last table of its
/// plan.
fn estimated_rows_of_query(conn: &Arc<Connection>, query: &str) -> f64 {
    let plan = explain_query_plan(conn, query).unwrap();
    plan["nodes"].as_array().unwrap().last().unwrap()["op"]["estimate"]["output_rows"]
        .as_f64()
        .unwrap()
}

#[turso_macros::test]
fn a_join_has_the_keys_of_the_sample_rows_that_pass_the_conditions_of_a_large_table(
    tmp_db: TempDatabase,
) {
    let conn = connect_with_large_sample(&tmp_db);
    let join = "SELECT 1 FROM kind AS k JOIN info AS i ON i.kind_id = k.id WHERE";
    // The condition on `note` decides the kind of a row. The estimate is
    // from a sample of 1,000 rows, so it is not exact: about 100 sample rows
    // pass `note LIKE 'USA:%'`.
    for (condition, low, high) in [
        ("k.name = 'date' AND i.note LIKE 'USA:%'", 4_500.0, 7_500.0),
        ("k.name = 'date' AND i.note LIKE 'x%'", 16_000.0, 20_000.0),
        ("k.name = 'plot' AND i.note LIKE 'x%'", 28_000.0, 32_000.0),
        // A term with OR.
        (
            "k.name = 'date' AND (i.note LIKE 'USA:%' OR i.note LIKE 'x1%')",
            7_500.0,
            11_500.0,
        ),
        // No row of the sample that passes has the key: the estimate is the
        // value for no matching row of a sample, and not the product of the
        // two selectivities.
        ("k.name = 'plot' AND i.note LIKE 'USA:%'", 1.0, 100.0),
        ("k.name = 'other' AND i.note LIKE 'USA:%'", 1.0, 100.0),
    ] {
        let query = format!("{join} {condition}");
        let estimate = estimated_rows_of_query(&conn, &query);
        let truth = true_rows(&conn, &query);
        assert!(
            (low..=high).contains(&estimate) && (low..=high).contains(&truth.max(1.0)),
            "{condition}: estimate {estimate}, true rows {truth}"
        );
    }

    // Without the row samples, the estimate is the product: `plot` has half
    // of the rows, and the condition on `note` keeps 6,000 rows.
    let query = format!("{join} k.name = 'plot' AND i.note LIKE 'USA:%'");
    limbo_exec_rows(&conn, "PRAGMA analyze_options = 'column_stats_full_scan'");
    limbo_exec_rows(&conn, "ANALYZE");
    let without_samples = estimated_rows_of_query(&conn, &query);
    assert!(without_samples > 1_000.0, "{without_samples}");
}

#[turso_macros::test]
fn a_join_has_the_part_of_the_passing_rows_without_null_in_the_join_column(tmp_db: TempDatabase) {
    let conn = connect_with_large_sample(&tmp_db);
    let join = "SELECT 1 FROM info AS i JOIN ref AS r ON r.id = i.ref WHERE";
    for (condition, low, high) in [
        // Each row of the kind 3 has NULL in `ref`.
        ("i.kind_id = 3", 1.0, 100.0),
        // No row of the other kinds has NULL in `ref`. The statistics of the
        // column say that 10% of all rows have NULL.
        ("i.kind_id = 1", 29_000.0, 31_000.0),
        ("i.note LIKE 'USA:%'", 4_500.0, 7_500.0),
    ] {
        let query = format!("{join} {condition}");
        let estimate = estimated_rows_of_query(&conn, &query);
        let truth = true_rows(&conn, &query);
        assert!(
            (low..=high).contains(&estimate) && (low..=high).contains(&truth.max(1.0)),
            "{condition}: estimate {estimate}, true rows {truth}"
        );
    }
}

#[turso_macros::test]
fn the_cost_of_an_index_search_does_not_depend_on_the_conditions_of_its_table(
    tmp_db: TempDatabase,
) {
    let conn = connect_with_large_sample(&tmp_db);
    // The search of `info_kind` reads each row of the kind `plot`. The
    // condition on `note` removes rows after that, so it does not change
    // the cost of the search. With `USA:%` no row passes, and with `x%` each
    // row passes.
    let access_cost = |pattern: &str| {
        let query = format!(
            "SELECT 1 FROM kind AS k JOIN info AS i INDEXED BY info_kind ON i.kind_id = k.id
             WHERE k.name = 'plot' AND i.note LIKE '{pattern}'"
        );
        let plan = explain_query_plan(&conn, &query).unwrap();
        let node = plan["nodes"].as_array().unwrap().last().unwrap().clone();
        assert!(
            node["detail"].as_str().unwrap().contains("info_kind"),
            "{node}"
        );
        node["op"]["estimate"]["access_cost"].as_f64().unwrap()
    };
    let (no_row_passes, each_row_passes) = (access_cost("USA:%"), access_cost("x%"));
    assert!(
        (no_row_passes / each_row_passes - 1.0).abs() < 0.01,
        "{no_row_passes} {each_row_passes}"
    );
}

#[turso_macros::test]
fn a_statement_with_one_table_does_not_use_a_sample_of_a_part_of_the_rows(tmp_db: TempDatabase) {
    let conn = connect_with_large_sample(&tmp_db);
    // The estimate of a filter is that of the column statistics, with and
    // without the row samples.
    let query = "SELECT * FROM info AS i WHERE i.note LIKE 'USA:%' AND i.kind_id = 2";
    let with_samples = estimated_rows(&conn, query, "i");
    limbo_exec_rows(&conn, "PRAGMA analyze_options = 'column_stats_full_scan'");
    limbo_exec_rows(&conn, "ANALYZE");
    assert_eq!(with_samples, estimated_rows(&conn, query, "i"));
}
