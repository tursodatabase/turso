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
