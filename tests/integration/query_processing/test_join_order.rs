//! The places that a join gives its table in a join order.
//!
//! The table of a LEFT JOIN, of a semi join (EXISTS), of an anti join (NOT
//! EXISTS) or of a LATERAL join can come before a table that is before it in
//! the FROM clause, when its condition does not read that table. Each test
//! checks that the plan uses such an order, and that the rows are the rows of
//! SQLite.

use std::sync::Arc;

use crate::assertions::AssertQueryPlan;
use crate::common::{limbo_exec_rows, sqlite_exec_rows, TempDatabase};
use asserting::prelude::*;

/// Tables `a`, `b` and `c` with the same rows in Turso and in SQLite.
///
/// The statistics of Turso say that `b` has 1000 rows for each row of `a`,
/// and that `c` has one. Thus a plan that reads `c` before `b` costs less
/// than a plan that reads the tables in the order of the FROM clause.
fn joined_tables() -> (
    TempDatabase,
    Arc<turso_core::Connection>,
    rusqlite::Connection,
) {
    let database = TempDatabase::new_empty();
    let connection = database.connect_limbo();
    let sqlite = rusqlite::Connection::open_in_memory().unwrap();
    for statement in [
        "CREATE TABLE a(id INTEGER PRIMARY KEY, x INTEGER)",
        "CREATE TABLE b(id INTEGER PRIMARY KEY, a_id INTEGER, v INTEGER)",
        "CREATE TABLE c(id INTEGER PRIMARY KEY, a_id INTEGER, w INTEGER)",
        "CREATE INDEX b_a ON b(a_id)",
        "CREATE INDEX c_a ON c(a_id)",
        "INSERT INTO a VALUES (1, 10), (2, 20), (3, 30), (4, 40), (5, NULL)",
        "INSERT INTO b VALUES
            (1, 1, 7), (2, 1, 8), (3, 2, 7), (4, 2, 9), (5, 4, 7), (6, NULL, 7), (7, 5, 8)",
        "INSERT INTO c VALUES
            (1, 1, 100), (2, 1, 200), (3, 3, 300), (4, NULL, 400), (5, 4, NULL)",
    ] {
        limbo_exec_rows(&connection, statement);
        sqlite.execute(statement, []).unwrap();
    }
    for statement in [
        "ANALYZE",
        "DELETE FROM sqlite_stat1",
        "INSERT INTO sqlite_stat1(tbl, idx, stat) VALUES
            ('a', NULL, '100'),
            ('b', NULL, '100000'),
            ('b', 'b_a', '100000 1000'),
            ('c', NULL, '100'),
            ('c', 'c_a', '100 1')",
        "ANALYZE sqlite_schema",
    ] {
        limbo_exec_rows(&connection, statement);
    }
    (database, connection, sqlite)
}

/// Check that Turso reads the tables of `query` in the order `tables`, and
/// that it gives the rows that SQLite gives for `sqlite_query`.
fn assert_order_and_rows(query: &str, sqlite_query: &str, tables: [&'static str; 3]) {
    let (_database, connection, sqlite) = joined_tables();
    assert_that!(limbo_exec_rows(
        &connection,
        &format!("EXPLAIN QUERY PLAN {query}")
    ))
    .has_table_access_order(tables);
    assert_eq!(
        limbo_exec_rows(&connection, query),
        sqlite_exec_rows(&sqlite, sqlite_query)
    );
}

/// The WHERE term reads the row that the LEFT JOIN fills with NULL, so it
/// must run after the LEFT JOIN decides that row.
#[test]
fn left_join_table_comes_before_a_table_that_its_condition_does_not_read() {
    let query = "SELECT a.id, b.id, c.id FROM a
        JOIN b ON b.a_id = a.id
        LEFT JOIN c ON c.a_id = a.id
        WHERE coalesce(c.w, 0) < b.v * 20
        ORDER BY 1, 2, 3";
    assert_order_and_rows(query, query, ["a", "c", "b"]);
}

#[test]
fn semi_join_table_comes_before_a_table_that_its_conditions_do_not_read() {
    let query = "SELECT a.id, b.id FROM a
        JOIN b ON b.a_id = a.id
        WHERE EXISTS (SELECT 1 FROM c WHERE c.a_id = a.id AND c.w > a.x)
        ORDER BY 1, 2";
    assert_order_and_rows(query, query, ["a", "c", "b"]);
}

#[test]
fn anti_join_table_comes_before_a_table_that_its_conditions_do_not_read() {
    let query = "SELECT a.id, b.id FROM a
        JOIN b ON b.a_id = a.id
        WHERE NOT EXISTS (SELECT 1 FROM c WHERE c.a_id = a.id AND c.w > a.x)
        ORDER BY 1, 2";
    assert_order_and_rows(query, query, ["a", "c", "b"]);
}

/// SQLite has no LATERAL, so it runs a statement with the same rows.
#[test]
fn lateral_table_comes_before_a_table_that_it_does_not_read() {
    let (_database, connection, sqlite) = joined_tables();
    for join in ["JOIN", "LEFT JOIN"] {
        let query = format!(
            "SELECT a.id, b.id, l.w FROM a
             JOIN b ON b.a_id = a.id
             {join} LATERAL (SELECT c.w FROM c WHERE c.a_id = a.id) l ON true
             ORDER BY 1, 2, 3"
        );
        let sqlite_query = format!(
            "SELECT a.id, b.id, c.w FROM a
             JOIN b ON b.a_id = a.id
             {join} c ON c.a_id = a.id
             ORDER BY 1, 2, 3"
        );
        assert_that!(limbo_exec_rows(
            &connection,
            &format!("EXPLAIN QUERY PLAN {query}")
        ))
        .has_table_access_order(["a", "l", "c", "b"]);
        assert_eq!(
            limbo_exec_rows(&connection, &query),
            sqlite_exec_rows(&sqlite, &sqlite_query)
        );
    }
}

/// The condition of this LEFT JOIN reads no table on its left, so `c` keeps
/// its place after `a` and `b`.
#[test]
fn left_join_table_without_a_condition_on_a_left_table_keeps_its_place() {
    let query = "SELECT a.id, b.id, c.id FROM a
        JOIN b ON b.a_id = a.id
        LEFT JOIN c ON c.w = 200
        ORDER BY 1, 2, 3";
    assert_order_and_rows(query, query, ["a", "b", "c"]);
}
