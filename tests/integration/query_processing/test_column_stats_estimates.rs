//! The row estimates of the optimizer with the statistics of columns, which
//! ANALYZE collects with `PRAGMA analyze_options = 'column_stats_full_scan'`.

use super::test_eqp_json::explain_query_plan;
use crate::common::{limbo_exec_rows, TempDatabase};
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
fn a_parameter_has_the_rows_of_an_average_value(tmp_db: TempDatabase) {
    let conn = connect_with_column_stats(&tmp_db);
    // 4,000 rows and 3 values.
    assert_eq!(estimated_rows_of_t(&conn, "grp = ?").round(), 1333.0);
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
        // A column with an index has the numbers of the index.
        "idx = 7",
        "idx < 10",
        // The rowid.
        "id < 100",
        // A comparison with a collation that is not that of the column.
        "name = 'NAME7' COLLATE NOCASE",
        // An expression of the column.
        "+grp = 1",
        "abs(val) < 100",
        // A comparison with a column of the same table.
        "val = opt",
        "name LIKE 'name1!%' ESCAPE '!'",
        // A value that can be different in another statement.
        "name = CURRENT_DATE",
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
