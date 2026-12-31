//! The cost of the index searches of a join.
//!
//! The tables of each test have no rows. The statistics of `sqlite_stat1`
//! give their sizes.

use std::sync::Arc;

use crate::assertions::AssertQueryPlan;
use crate::common::{limbo_exec_rows, TempDatabase};
use asserting::prelude::*;

/// A database after `statements`.
fn database_after(statements: &[&str]) -> (TempDatabase, Arc<turso_core::Connection>) {
    let database = TempDatabase::new_empty();
    let connection = database.connect_limbo();
    for statement in statements {
        limbo_exec_rows(&connection, statement);
    }
    (database, connection)
}

/// A fact table of 172,800 rows with three dimension tables of 80 rows, as in
/// test 1.2 of starschema1.test of SQLite. A column of the fact table has 12
/// values, and the equal column of its dimension table has 40 values.
///
/// A plan that scans a dimension table first searches the fact table 80
/// times, and reads 345,600 table rows of the fact table through its index.
/// A plan that scans the fact table first reads the same number of table
/// rows of the dimension table. A search of a table of 172,800 rows costs
/// more than a search of a table of 80 rows, so the plan scans the fact
/// table.
#[test]
fn star_join_scans_the_fact_table() {
    let (_database, connection) = database_after(&[
        "CREATE TABLE fact(a1 INT, a2 INT, a3 INT, v INT)",
        "CREATE INDEX fact_a1 ON fact(a1)",
        "CREATE INDEX fact_a2 ON fact(a2)",
        "CREATE INDEX fact_a3 ON fact(a3)",
        "CREATE TABLE d1(b1 INT, c1 TEXT)",
        "CREATE TABLE d2(b2 INT, c2 TEXT)",
        "CREATE TABLE d3(b3 INT, c3 TEXT)",
        "CREATE INDEX d1_b1 ON d1(b1)",
        "CREATE INDEX d2_b2 ON d2(b2)",
        "CREATE INDEX d3_b3 ON d3(b3)",
        "ANALYZE",
        "DELETE FROM sqlite_stat1",
        "INSERT INTO sqlite_stat1(tbl, idx, stat) VALUES
            ('fact', 'fact_a1', '172800 14400'),
            ('fact', 'fact_a2', '172800 14400'),
            ('fact', 'fact_a3', '172800 14400'),
            ('d1', 'd1_b1', '80 2'),
            ('d2', 'd2_b2', '80 2'),
            ('d3', 'd3_b3', '80 2')",
        "ANALYZE sqlite_schema",
    ]);
    assert_that!(limbo_exec_rows(
        &connection,
        "EXPLAIN QUERY PLAN
         SELECT c1, c2, c3 FROM fact, d1, d2, d3 WHERE a1 = b1 AND a2 = b2 AND a3 = b3"
    ))
    .scans_table("fact")
    .searches_table("d1")
    .searches_table("d2")
    .searches_table("d3");
}

/// Without statistics, each table has 1,000,000 rows, and the index on
/// `keyword_id` has 1,000 values of 1,000 rows. The rowid of `keyword` has
/// 1,000,000 values, so a search of the index finds rows for one value in
/// 1,000: one row for each search. The cost of the searches counts these
/// rows, and not 1,000 rows for each search. Thus the plan reads the keywords
/// that the condition keeps, and searches the index for each of them. With
/// 1,000 rows for each search, a scan of `movie_keyword` and a search of
/// `keyword` for each of its rows costs less.
#[test]
fn search_counts_the_rows_of_the_values_that_are_in_the_index() {
    let (_database, connection) = database_after(&[
        "CREATE TABLE keyword(id INTEGER PRIMARY KEY, keyword TEXT)",
        "CREATE TABLE movie_keyword(id INTEGER PRIMARY KEY, movie_id INT, keyword_id INT)",
        "CREATE INDEX movie_keyword_keyword ON movie_keyword(keyword_id)",
    ]);
    assert_that!(limbo_exec_rows(
        &connection,
        "EXPLAIN QUERY PLAN
         SELECT count(*) FROM movie_keyword, keyword
         WHERE keyword.keyword = 'x' AND keyword.id = movie_keyword.keyword_id"
    ))
    .has_table_access_order(["keyword", "movie_keyword"])
    .searches_table("movie_keyword");
}
