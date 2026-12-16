//! Oracle implementations for validating database behavior.
//!
//! Oracles are predicates that verify properties of database execution.
//! The primary oracle is the DifferentialOracle which compares Turso
//! results against SQLite.

use std::sync::{Arc, OnceLock};
use std::{
    cell::RefCell,
    collections::{HashMap, hash_map::DefaultHasher},
    hash::{Hash, Hasher},
};

use anyhow::Result;
use query_result_oracle::{
    ChosenValue, ChosenValueCollation, diff_result_sets, diff_result_sets_with_chosen_values,
};
pub use query_result_oracle::{ResultSet, Row, Value as QueryValue};
use sql_gen::{AvoidedGaps, KnownGap, Schema};
use turso_core::SubqueryUnnestingMode;
use turso_core::ast::{
    As, Cmd, CompoundOperator, Expr, FromClause, JoinConstraint, JoinOperator, JoinType, Literal,
    Name, OneSelect, Operator, ResultColumn, Select, SelectBody, SelectDistinctness, SelectTable,
    Stmt, UnaryOperator, With,
};
use turso_core::{Numeric, Value};

use crate::generate::GeneratedStatement;
use crate::schema::{Keys, SchemaIntrospector};

/// Result of an oracle check.
#[derive(Debug, Clone)]
pub enum OracleResult {
    /// The oracle check passed.
    Pass,
    /// The oracle passed after comparing distinct forced and disabled plans.
    PassWithUnnestingInvariant,
    /// EXPLAIN failed in at least one engine, so neither engine ran the statement.
    Skipped(String),
    /// The oracle check passed but with a warning (e.g., LIMIT without ORDER BY).
    Warning(String),
    /// The oracle check failed with a reason.
    Fail(String),
}

impl OracleResult {
    pub fn is_pass(&self) -> bool {
        matches!(
            self,
            OracleResult::Pass | OracleResult::PassWithUnnestingInvariant
        )
    }

    pub fn is_skipped(&self) -> bool {
        matches!(self, OracleResult::Skipped(_))
    }

    pub fn is_warning(&self) -> bool {
        matches!(self, OracleResult::Warning(_))
    }

    pub fn is_fail(&self) -> bool {
        matches!(self, OracleResult::Fail(_))
    }
}

/// Trait for oracles that can check database properties.
pub trait Oracle {
    /// Check the oracle after executing a statement.
    ///
    /// Returns Pass if the property holds, Warning for non-fatal issues,
    /// or Fail with a reason otherwise.
    fn check(
        &self,
        stmt: &GeneratedStatement,
        turso_result: &QueryResult,
        sqlite_result: &QueryResult,
    ) -> OracleResult;
}

/// Result of executing a query on a database.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QueryResult {
    /// A statement with a result schema, including an empty SELECT.
    Rows(ResultSet),
    /// A statement with no result columns (e.g., INSERT, UPDATE, DELETE).
    Ok,
    /// Query failed with an error.
    Error(String),
}

impl QueryResult {
    pub fn is_error(&self) -> bool {
        matches!(self, QueryResult::Error(_))
    }
}

/// Differential oracle that compares Turso results with SQLite.
///
/// This oracle verifies that Turso produces the same results as SQLite
/// for all queries. It's the primary correctness check for the fuzzer.
pub struct DifferentialOracle;

/// Whether the oracle compares the hidden rowids of table rows, which the
/// table snapshots and `PRAGMA foreign_key_check` show.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HiddenRowids {
    /// Both engines must give every row the same rowid.
    Compare,
    /// Leave the rowids out and compare the rows of a table as a multiset.
    /// In MVCC mode Turso chooses other rowids than SQLite
    /// ([`KnownGap::MvccAssignsOtherRowids`]). A table with an INTEGER
    /// PRIMARY KEY still shows its rowid in that column, whose values the
    /// generator always writes while the gap is avoided.
    Ignore,
}

impl HiddenRowids {
    /// `Ignore` in MVCC mode while the run avoids
    /// [`KnownGap::MvccAssignsOtherRowids`], `Compare` otherwise.
    pub fn for_run(mvcc: bool, avoided: &AvoidedGaps) -> Self {
        if mvcc && avoided.contains(KnownGap::MvccAssignsOtherRowids) {
            HiddenRowids::Ignore
        } else {
            HiddenRowids::Compare
        }
    }
}

impl Oracle for DifferentialOracle {
    fn check(
        &self,
        stmt: &GeneratedStatement,
        turso_result: &QueryResult,
        sqlite_result: &QueryResult,
    ) -> OracleResult {
        self.check_with_chosen_values(stmt, turso_result, sqlite_result, &[])
    }
}

impl DifferentialOracle {
    /// Like `Oracle::check`, but in each result column `i` with
    /// `chosen[i] == Some(chosen_value)` any two values equal under
    /// `chosen_value` match. See `chosen_value_columns`.
    pub fn check_with_chosen_values(
        &self,
        stmt: &GeneratedStatement,
        turso_result: &QueryResult,
        sqlite_result: &QueryResult,
        chosen: &[Option<ChosenValue>],
    ) -> OracleResult {
        let has_unordered_limit = stmt.has_unordered_limit;

        match (turso_result, sqlite_result) {
            (QueryResult::Rows(turso_rows), QueryResult::Rows(sqlite_rows)) => {
                let diff = diff_result_sets_with_chosen_values(turso_rows, sqlite_rows, chosen);
                if !diff.is_empty() {
                    // For non-deterministic LIMIT queries, the result set may legitimately differ
                    // since the chosen rows are not stable across engines. Return a warning instead
                    // of failure.
                    if has_unordered_limit {
                        return OracleResult::Warning(format_nondet_limit_warning(
                            stmt,
                            "row_set_mismatch",
                            turso_rows.len(),
                            sqlite_rows.len(),
                            diff.total_only_in_left as usize,
                            diff.total_only_in_right as usize,
                        ));
                    }
                    return OracleResult::Fail(format!(
                        "Row set mismatch:\n  SQL: {stmt}\n{}",
                        diff.describe("Turso", "SQLite", 20)
                    ));
                }

                OracleResult::Pass
            }
            (QueryResult::Ok, QueryResult::Ok) => OracleResult::Pass,
            (QueryResult::Error(turso_err), QueryResult::Error(_sqlite_err)) => {
                // Both errored - this is acceptable (both rejected invalid SQL)
                tracing::debug!("Both databases errored on: {stmt}: {turso_err}");
                OracleResult::Pass
            }
            (QueryResult::Error(turso_err), _) => OracleResult::Fail(format!(
                "Turso errored but SQLite succeeded:\n  SQL: {stmt}\n  Error: {turso_err}"
            )),
            (_, QueryResult::Error(sqlite_err)) => OracleResult::Fail(format!(
                "SQLite errored but Turso succeeded:\n  SQL: {stmt}\n  Error: {sqlite_err}"
            )),
            (QueryResult::Rows(rows), QueryResult::Ok) => {
                if stmt.is_ddl && rows.is_empty() {
                    // SQLite can expose result metadata for a schema change even
                    // though it returns no rows. The runner compares the resulting
                    // schemas after every successful DDL statement.
                    OracleResult::Pass
                } else if has_unordered_limit {
                    OracleResult::Warning(format_nondet_limit_warning(
                        stmt,
                        "rows_vs_ok",
                        rows.len(),
                        0,
                        rows.len(),
                        0,
                    ))
                } else {
                    OracleResult::Fail(format!(
                        "Turso returned a {}-column result with {} rows but SQLite returned no result columns:\n  SQL: {stmt}",
                        rows.column_count(),
                        rows.len(),
                    ))
                }
            }
            (QueryResult::Ok, QueryResult::Rows(rows)) => {
                if stmt.is_ddl && rows.is_empty() {
                    // Keep the normalization symmetric in case either engine
                    // reports metadata for a zero-row schema change.
                    OracleResult::Pass
                } else if has_unordered_limit {
                    OracleResult::Warning(format_nondet_limit_warning(
                        stmt,
                        "ok_vs_rows",
                        0,
                        rows.len(),
                        0,
                        rows.len(),
                    ))
                } else {
                    OracleResult::Fail(format!(
                        "SQLite returned a {}-column result with {} rows but Turso returned no result columns:\n  SQL: {stmt}",
                        rows.column_count(),
                        rows.len(),
                    ))
                }
            }
        }
    }
}

fn sql_hash(sql: &str) -> u64 {
    let mut hasher = DefaultHasher::new();
    sql.hash(&mut hasher);
    hasher.finish()
}

fn short_sql(sql: &str, max_chars: usize) -> String {
    let mut out = String::new();
    for (i, ch) in sql.chars().enumerate() {
        if i >= max_chars {
            out.push_str("...");
            break;
        }
        out.push(ch);
    }
    out
}

fn format_skipped_statement(
    stmt: &GeneratedStatement,
    turso_error: Option<&str>,
    sqlite_error: Option<&str>,
) -> String {
    let error_prefix = |error: &str| {
        let error = error
            .find(&stmt.sql)
            .map(|sql_start| error[..sql_start].trim_end_matches(" in ").trim())
            .unwrap_or(error);
        short_sql(error, 240)
    };
    let turso_error = turso_error.map(error_prefix);
    let sqlite_error = sqlite_error.map(error_prefix);
    format!(
        "Statement skipped because EXPLAIN failed: sql_hash={:016x} Turso error={turso_error:?} SQLite error={sqlite_error:?}\n  SQL: {}",
        sql_hash(&stmt.sql),
        short_sql(&stmt.sql, 240),
    )
}

fn format_nondet_limit_warning(
    stmt: &GeneratedStatement,
    kind: &str,
    turso_rows: usize,
    sqlite_rows: usize,
    only_in_turso: usize,
    only_in_sqlite: usize,
) -> String {
    let reason = stmt
        .unordered_limit_reason
        .as_deref()
        .unwrap_or("unordered_limit");
    format!(
        "NONDET_LIMIT_WARNING reason={reason} kind={kind} sql_hash={:016x} turso_rows={turso_rows} sqlite_rows={sqlite_rows} only_in_turso={only_in_turso} only_in_sqlite={only_in_sqlite}\n  SQL(prefix): {}",
        sql_hash(&stmt.sql),
        short_sql(&stmt.sql, 240),
    )
}

/// The warning for a mismatch where the rows differ only in TEXT that SQLite
/// returned as invalid UTF-8. `table` names the table whose snapshot differs,
/// if any.
///
/// Turso TEXT is always valid UTF-8, so bytes that are not valid UTF-8 (from
/// `char()` with a surrogate, `CAST(blob AS TEXT)` or `blob || text`) become
/// U+FFFD. SQLite keeps the bytes. This difference is expected, so the oracle
/// reports it as a warning, not a failure. Any other difference in the same
/// rows is still a failure.
fn format_invalid_utf8_warning(
    stmt: &GeneratedStatement,
    kind: &str,
    table: Option<&str>,
) -> String {
    let table = table.map(|t| format!(" table={t}")).unwrap_or_default();
    format!(
        "SQLITE_INVALID_UTF8_WARNING kind={kind}{table} sql_hash={:016x}\n  SQL(prefix): {}",
        sql_hash(&stmt.sql),
        short_sql(&stmt.sql, 240),
    )
}

impl DifferentialOracle {
    /// Execute a query on Turso and return the result.
    pub fn execute_turso(conn: &Arc<turso_core::Connection>, sql: &str) -> QueryResult {
        let execute = || {
            let mut stmt = conn.prepare(sql)?;
            let column_count = stmt.num_columns();

            let mut rows = Vec::new();
            stmt.run_with_row_callback(|row| {
                let mut values = Vec::new();
                for i in 0..row.len() {
                    let value = Self::convert_turso_value(row.get_value(i).clone());
                    values.push(value);
                }
                rows.push(Row(values));
                Ok(())
            })?;

            let res =
                if column_count == 0 {
                    QueryResult::Ok
                } else {
                    QueryResult::Rows(ResultSet::new(column_count, rows).map_err(|error| {
                        turso_core::LimboError::InternalError(error.to_string())
                    })?)
                };
            Ok(res)
        };
        let result: Result<QueryResult, turso_core::LimboError> = execute();
        match result {
            Ok(res) => res,
            Err(e) => QueryResult::Error(e.to_string()),
        }
    }

    /// Execute a query on SQLite and return the result.
    pub fn execute_sqlite(conn: &rusqlite::Connection, sql: &str) -> QueryResult {
        Self::execute_sqlite_reporting_invalid_utf8(conn, sql).0
    }

    /// Like `execute_sqlite`, but also returns whether a TEXT value in the
    /// result is not valid UTF-8. The result holds such a value with U+FFFD in
    /// place of the bad bytes. See `format_invalid_utf8_warning`.
    pub fn execute_sqlite_reporting_invalid_utf8(
        conn: &rusqlite::Connection,
        sql: &str,
    ) -> (QueryResult, bool) {
        let mut invalid_utf8 = false;
        // First try as a query that returns rows
        let mut execute = || {
            let mut stmt = conn.prepare(sql)?;
            let column_count = stmt.column_count();
            let res =
                if column_count == 0 {
                    // Statement doesn't return rows (INSERT, UPDATE, DELETE, etc.)
                    stmt.execute([])?;
                    QueryResult::Ok
                } else {
                    let mut query_rows = stmt.query([])?;
                    let mut rows = Vec::new();
                    while let Some(row) = query_rows.next()? {
                        let mut values = Vec::new();
                        for i in 0..column_count {
                            let value =
                                Self::convert_sqlite_value(row.get_ref(i).ok(), &mut invalid_utf8);
                            values.push(value);
                        }
                        rows.push(Row(values));
                    }
                    QueryResult::Rows(ResultSet::new(column_count, rows).map_err(|error| {
                        rusqlite::Error::ToSqlConversionFailure(Box::new(error))
                    })?)
                };
            stmt.finalize()?;
            Ok(res)
        };
        let result: Result<QueryResult, rusqlite::Error> = execute();
        let result = match result {
            Ok(res) => res,
            Err(e) => QueryResult::Error(e.to_string()),
        };
        (result, invalid_utf8)
    }

    fn convert_turso_value(value: Value) -> QueryValue {
        match value {
            Value::Null => QueryValue::Null,
            Value::Numeric(Numeric::Integer(i)) => QueryValue::Integer(i),
            Value::Numeric(Numeric::Float(f)) => QueryValue::Real(f64::from(f)),
            Value::Text(s) => QueryValue::Text(s.as_str().to_string()),
            Value::Blob(b) => QueryValue::Blob(b),
        }
    }

    /// Sets `invalid_utf8` when `value` is TEXT that is not valid UTF-8.
    fn convert_sqlite_value(
        value: Option<rusqlite::types::ValueRef<'_>>,
        invalid_utf8: &mut bool,
    ) -> QueryValue {
        match value {
            None => QueryValue::Null,
            Some(rusqlite::types::ValueRef::Null) => QueryValue::Null,
            Some(rusqlite::types::ValueRef::Integer(i)) => QueryValue::Integer(i),
            Some(rusqlite::types::ValueRef::Real(f)) => QueryValue::Real(f),
            Some(rusqlite::types::ValueRef::Text(s)) => {
                *invalid_utf8 |= std::str::from_utf8(s).is_err();
                QueryValue::Text(String::from_utf8_lossy(s).to_string())
            }
            Some(rusqlite::types::ValueRef::Blob(b)) => QueryValue::Blob(b.to_vec()),
        }
    }

    fn snapshot_query(table: &sql_gen::Table, rowids: HiddenRowids) -> String {
        match rowids {
            HiddenRowids::Compare => format!(
                "SELECT rowid, * FROM {} ORDER BY rowid",
                table.qualified_name()
            ),
            HiddenRowids::Ignore => format!("SELECT * FROM {}", table.qualified_name()),
        }
    }

    fn verify_table_snapshots(
        turso_conn: &Arc<turso_core::Connection>,
        sqlite_conn: &rusqlite::Connection,
        schema: &Schema,
        stmt: &GeneratedStatement,
        rowids: HiddenRowids,
    ) -> OracleResult {
        let mut warning = None;
        for table in &schema.tables {
            let snapshot_sql = Self::snapshot_query(table, rowids);
            let turso_rows = Self::execute_turso(turso_conn, &snapshot_sql);
            let (sqlite_rows, sqlite_invalid_utf8) =
                Self::execute_sqlite_reporting_invalid_utf8(sqlite_conn, &snapshot_sql);
            match (turso_rows, sqlite_rows) {
                (QueryResult::Rows(turso_rows), QueryResult::Rows(sqlite_rows)) => {
                    let diff = diff_result_sets(&turso_rows, &sqlite_rows);
                    let differs_only_in_invalid_utf8 = !diff.is_empty()
                        && sqlite_invalid_utf8
                        && merge_replacement_runs(&QueryResult::Rows(turso_rows.clone()))
                            == merge_replacement_runs(&QueryResult::Rows(sqlite_rows.clone()));
                    if differs_only_in_invalid_utf8 {
                        // The other tables must still be compared.
                        warning = Some(format_invalid_utf8_warning(
                            stmt,
                            "snapshot_mismatch",
                            Some(&table.qualified_name()),
                        ));
                    } else if !diff.is_empty() {
                        return OracleResult::Fail(format!(
                            "Post-DML table snapshot mismatch for {}:\n  SQL: {stmt}\n{}",
                            table.qualified_name(),
                            diff.describe("Turso", "SQLite", 20),
                        ));
                    }
                }
                (QueryResult::Ok, QueryResult::Ok) => {}
                (QueryResult::Error(turso_err), QueryResult::Error(sqlite_err)) => {
                    return OracleResult::Fail(format!(
                        "Post-DML snapshot failed on both engines for {}:\n  SQL: {stmt}\n  Turso: {turso_err}\n  SQLite: {sqlite_err}",
                        table.qualified_name()
                    ));
                }
                (QueryResult::Error(turso_err), _) => {
                    return OracleResult::Fail(format!(
                        "Turso snapshot failed for {} after DML:\n  SQL: {stmt}\n  Error: {turso_err}",
                        table.qualified_name()
                    ));
                }
                (_, QueryResult::Error(sqlite_err)) => {
                    return OracleResult::Fail(format!(
                        "SQLite snapshot failed for {} after DML:\n  SQL: {stmt}\n  Error: {sqlite_err}",
                        table.qualified_name()
                    ));
                }
                (QueryResult::Rows(turso_rows), QueryResult::Ok) => {
                    return OracleResult::Fail(format!(
                        "Turso snapshot returned a {}-column result for {} but SQLite returned no result columns:\n  SQL: {stmt}",
                        turso_rows.column_count(),
                        table.qualified_name()
                    ));
                }
                (QueryResult::Ok, QueryResult::Rows(sqlite_rows)) => {
                    return OracleResult::Fail(format!(
                        "SQLite snapshot returned a {}-column result for {} but Turso returned no result columns:\n  SQL: {stmt}",
                        sqlite_rows.column_count(),
                        table.qualified_name()
                    ));
                }
            }
        }

        warning.map_or(OracleResult::Pass, OracleResult::Warning)
    }
}

struct RestoreAutomaticUnnesting<'a>(&'a turso_core::Connection);

impl Drop for RestoreAutomaticUnnesting<'_> {
    fn drop(&mut self) {
        self.0
            .set_subquery_unnesting_mode(SubqueryUnnestingMode::Auto);
    }
}

fn format_explain_query_plan(result: &QueryResult) -> String {
    match result {
        QueryResult::Rows(rows) => rows
            .rows()
            .iter()
            .map(|row| match row.0.get(3) {
                Some(QueryValue::Text(detail)) => detail.clone(),
                _ => format!("{row:?}"),
            })
            .collect::<Vec<_>>()
            .join("\n    "),
        QueryResult::Ok => "OK".to_string(),
        QueryResult::Error(error) => format!("ERROR: {error}"),
    }
}

fn check_subquery_unnesting_invariant(
    conn: &Arc<turso_core::Connection>,
    stmt: &GeneratedStatement,
) -> Option<OracleResult> {
    let _restore = RestoreAutomaticUnnesting(conn);
    let explain_sql = format!("EXPLAIN QUERY PLAN {}", stmt.sql);
    conn.set_subquery_unnesting_mode(SubqueryUnnestingMode::Forced);
    let rewritten_plan = DifferentialOracle::execute_turso(conn, &explain_sql);
    conn.set_subquery_unnesting_mode(SubqueryUnnestingMode::Disabled);
    let correlated_plan = DifferentialOracle::execute_turso(conn, &explain_sql);
    let rewritten_plan_output = format_explain_query_plan(&rewritten_plan);
    let correlated_plan_output = format_explain_query_plan(&correlated_plan);
    if rewritten_plan_output == correlated_plan_output {
        return None;
    }
    tracing::debug!(
        target: "subquery_unnesting",
        "Checking distinct subquery plans:\n  SQL: {}\n  Forced EQP:\n    {}\n  Disabled EQP:\n    {}",
        stmt.sql,
        rewritten_plan_output,
        correlated_plan_output
    );

    conn.set_subquery_unnesting_mode(SubqueryUnnestingMode::Forced);
    let rewritten = DifferentialOracle::execute_turso(conn, &stmt.sql);
    conn.set_subquery_unnesting_mode(SubqueryUnnestingMode::Disabled);
    let correlated = DifferentialOracle::execute_turso(conn, &stmt.sql);

    Some(match (&rewritten, &correlated) {
        (QueryResult::Rows(rewritten), QueryResult::Rows(correlated)) => {
            let diff = diff_result_sets(rewritten, correlated);
            if diff.is_empty() {
                OracleResult::Pass
            } else {
                OracleResult::Fail(format!(
                    "Subquery unnesting changed the result:\n  SQL: {stmt}\n{}",
                    diff.describe("forced unnesting", "unnesting disabled", 20)
                ))
            }
        }
        (QueryResult::Ok, QueryResult::Ok) => OracleResult::Pass,
        (QueryResult::Error(_), QueryResult::Error(_)) => OracleResult::Pass,
        (QueryResult::Rows(rows), QueryResult::Ok) | (QueryResult::Ok, QueryResult::Rows(rows))
            if rows.is_empty() =>
        {
            OracleResult::Pass
        }
        _ => OracleResult::Fail(format!(
            "Subquery unnesting changed success or result shape:\n  SQL: {stmt}\n  Forced unnesting: {rewritten:?}\n  Unnesting disabled: {correlated:?}"
        )),
    })
}

/// Execute a statement on both databases and check the differential oracle.
/// With `reexecution_check`, a SELECT that both engines answered is also run
/// again on Turso by `check_reexecution`. `rowids` says whether the table
/// snapshots after a write compare the hidden rowids.
pub fn check_differential(
    turso_conn: &Arc<turso_core::Connection>,
    sqlite_conn: &rusqlite::Connection,
    schema: &Schema,
    stmt: &GeneratedStatement,
    reexecution_check: bool,
    rowids: HiddenRowids,
) -> OracleResult {
    let mut invalid_utf8_warning = None;
    let result = check_differential_inner(
        turso_conn,
        sqlite_conn,
        schema,
        stmt,
        reexecution_check,
        rowids,
        &mut invalid_utf8_warning,
    );
    match invalid_utf8_warning {
        Some(warning) if result.is_pass() => OracleResult::Warning(warning),
        _ => result,
    }
}

/// The checks of `check_differential`. Sets `invalid_utf8_warning` when the
/// result rows differ only in text that SQLite returned as invalid UTF-8. The
/// other checks still run.
fn check_differential_inner(
    turso_conn: &Arc<turso_core::Connection>,
    sqlite_conn: &rusqlite::Connection,
    schema: &Schema,
    stmt: &GeneratedStatement,
    reexecution_check: bool,
    rowids: HiddenRowids,
    invalid_utf8_warning: &mut Option<String>,
) -> OracleResult {
    // Generated SQL can contain an error in a branch that never runs. SQLite
    // may remove that branch before checking it, while Turso may reject it.
    // If the accepted statement writes data, running it in only one database
    // would spoil every comparison that follows. EXPLAIN asks each engine to
    // prepare the statement without changing data. Run it only if both agree
    // that it can run.
    let explain_sql = format!("EXPLAIN {}", stmt.sql);
    let turso_explain = DifferentialOracle::execute_turso(turso_conn, &explain_sql);
    let sqlite_explain = DifferentialOracle::execute_sqlite(sqlite_conn, &explain_sql);
    match (&turso_explain, &sqlite_explain) {
        (QueryResult::Error(turso_error), QueryResult::Error(sqlite_error)) => {
            return OracleResult::Skipped(format_skipped_statement(
                stmt,
                Some(turso_error),
                Some(sqlite_error),
            ));
        }
        (QueryResult::Error(turso_error), _) => {
            return OracleResult::Skipped(format_skipped_statement(stmt, Some(turso_error), None));
        }
        (_, QueryResult::Error(sqlite_error)) => {
            return OracleResult::Skipped(format_skipped_statement(stmt, None, Some(sqlite_error)));
        }
        _ => {}
    }

    let transaction_was_open = !turso_conn.get_auto_commit();
    let turso_result = DifferentialOracle::execute_turso(turso_conn, &stmt.sql);
    let (sqlite_result, sqlite_invalid_utf8) =
        DifferentialOracle::execute_sqlite_reporting_invalid_utf8(sqlite_conn, &stmt.sql);

    let chosen = match (&turso_result, &sqlite_result) {
        (QueryResult::Rows(_), QueryResult::Rows(_)) => {
            chosen_value_columns(sqlite_conn, &stmt.sql)
        }
        _ => Vec::new(),
    };
    let mut direct_result =
        DifferentialOracle.check_with_chosen_values(stmt, &turso_result, &sqlite_result, &chosen);
    if direct_result.is_fail() && sqlite_invalid_utf8 {
        let merged_result = DifferentialOracle.check_with_chosen_values(
            stmt,
            &merge_replacement_runs(&turso_result),
            &merge_replacement_runs(&sqlite_result),
            &chosen,
        );
        if merged_result.is_pass() {
            *invalid_utf8_warning =
                Some(format_invalid_utf8_warning(stmt, "row_set_mismatch", None));
            direct_result = merged_result;
        }
    }
    if !direct_result.is_pass() {
        return direct_result;
    }

    // A conflict resolved with ROLLBACK, an error that ends the transaction, or
    // a COMMIT that fails all change whether a transaction is open. The table
    // contents can match while the transaction state differs, and every later
    // statement then runs under different rules on the two engines.
    let turso_autocommit = turso_conn.get_auto_commit();
    let sqlite_autocommit = sqlite_conn.is_autocommit();
    if turso_autocommit != sqlite_autocommit {
        return OracleResult::Fail(format!(
            "Transaction state differs after the statement:\n  SQL: {stmt}\n  Turso autocommit: {turso_autocommit}\n  SQLite autocommit: {sqlite_autocommit}"
        ));
    }

    if reexecution_check && !stmt.mutates_data && !stmt.is_ddl && !stmt.has_unordered_limit {
        if let QueryResult::Rows(turso_rows) = &turso_result {
            let result = check_reexecution(turso_conn, stmt, turso_rows);
            if !result.is_pass() {
                return result;
            }
        }
    }

    if stmt.check_unnesting_invariant
        && !stmt.is_ddl
        && !stmt.mutates_data
        && !stmt.has_unordered_limit
    {
        if let Some(invariant_result) = check_subquery_unnesting_invariant(turso_conn, stmt) {
            if !invariant_result.is_pass() {
                return invariant_result;
            }
            return OracleResult::PassWithUnnestingInvariant;
        }
    }

    if !stmt.mutates_data {
        return direct_result;
    }

    // A statement that is DDL and changes data can also change the schema.
    // The generator marks ROLLBACK and ROLLBACK TO this way, because they
    // can undo CREATE TABLE and DROP TABLE. In foreign key mode it also marks
    // DROP TABLE this way, because its ON DELETE actions change other
    // tables. A statement that ended the transaction can also change the
    // schema. Then the tables to compare are those of the current schema,
    // not those of the schema the statement was generated for.
    let schema_may_have_changed =
        stmt.is_ddl || transaction_ended(turso_conn, transaction_was_open);
    if schema_may_have_changed {
        return match SchemaIntrospector::from_turso_with_attached(turso_conn, Keys::Skip) {
            Ok(current_schema) => DifferentialOracle::verify_table_snapshots(
                turso_conn,
                sqlite_conn,
                &current_schema,
                stmt,
                rowids,
            ),
            Err(error) => OracleResult::Fail(format!(
                "Reading the Turso schema after a schema change failed:\n  SQL: {stmt}\n  Error: {error:#}"
            )),
        };
    }

    DifferentialOracle::verify_table_snapshots(turso_conn, sqlite_conn, schema, stmt, rowids)
}

/// `result` with each run of U+FFFD in its TEXT values replaced by one U+FFFD.
///
/// SQLite TEXT that is not valid UTF-8 is read with one U+FFFD for each bad
/// byte sequence, so `char(55296)` gives three. Turso gives one U+FFFD for the
/// same SQL. When both sides are merged like this, values that differ only in
/// such bytes compare equal, and every other difference stays. See
/// `format_invalid_utf8_warning`.
fn merge_replacement_runs(result: &QueryResult) -> QueryResult {
    let QueryResult::Rows(rows) = result else {
        return result.clone();
    };
    let merged_rows = rows
        .rows()
        .iter()
        .map(|row| {
            Row(row
                .0
                .iter()
                .map(|value| match value {
                    QueryValue::Text(text) => {
                        let mut merged = String::with_capacity(text.len());
                        for c in text.chars() {
                            if !(c == '\u{FFFD}' && merged.ends_with('\u{FFFD}')) {
                                merged.push(c);
                            }
                        }
                        QueryValue::Text(merged)
                    }
                    other => other.clone(),
                })
                .collect())
        })
        .collect();
    QueryResult::Rows(
        ResultSet::new(rows.column_count(), merged_rows)
            .expect("merging text does not change the number of columns"),
    )
}

/// Whether the last statement on `turso_conn` ended the transaction that was
/// open before it (`transaction_was_open`). A statement can end a transaction
/// with a rollback that its text does not show, for example a conflict
/// resolved with ROLLBACK, and that rollback can undo DDL.
pub fn transaction_ended(
    turso_conn: &Arc<turso_core::Connection>,
    transaction_was_open: bool,
) -> bool {
    transaction_was_open && turso_conn.get_auto_commit()
}

/// Run `PRAGMA foreign_key_check` on every database of both engines and
/// describe how the reported violations differ, or return `None` when they
/// match. The rows are compared as multisets of (table, rowid, parent), or
/// of (table, parent) when `rowids` leaves the rowids out: the order of the
/// rows is not defined, and the engines may number the foreign keys (the
/// fkid column) differently.
///
/// A foreign key whose parent key has no unique index makes the check of
/// its whole database fail with "foreign key mismatch". When both engines
/// fail the check of a database, each of its tables is checked on its own,
/// so that only the tables with such a foreign key go unchecked.
pub fn foreign_key_violations_differ(
    turso_conn: &Arc<turso_core::Connection>,
    sqlite_conn: &rusqlite::Connection,
    rowids: HiddenRowids,
) -> Option<String> {
    for db in ["main", "temp", "aux"] {
        let sql = format!("PRAGMA {db}.foreign_key_check");
        match compare_violation_checks(turso_conn, sqlite_conn, &sql, rowids) {
            ViolationChecks::Same => {}
            ViolationChecks::Differ(diff) => return Some(diff),
            ViolationChecks::BothFailed => {
                // SQLite is the reference for the tables. A replay can lack
                // the `aux` database, and a database that does not exist has
                // no tables to check.
                let Ok(tables) = SchemaIntrospector::get_table_info_sqlite(sqlite_conn, Some(db))
                else {
                    continue;
                };
                for (table, _) in tables {
                    let sql = format!("PRAGMA {db}.foreign_key_check(\"{table}\")");
                    if let ViolationChecks::Differ(diff) =
                        compare_violation_checks(turso_conn, sqlite_conn, &sql, rowids)
                    {
                        return Some(diff);
                    }
                }
            }
        }
    }
    None
}

/// How the violations that one foreign key check reports on the two engines
/// compare.
enum ViolationChecks {
    Same,
    /// Both engines failed the check. The error messages are not compared,
    /// because the engines word the same error differently.
    BothFailed,
    /// A description of the difference.
    Differ(String),
}

/// Run the foreign key check `sql` on both engines and compare the
/// violations that they report.
fn compare_violation_checks(
    turso_conn: &Arc<turso_core::Connection>,
    sqlite_conn: &rusqlite::Connection,
    sql: &str,
    rowids: HiddenRowids,
) -> ViolationChecks {
    let turso = foreign_key_violations(DifferentialOracle::execute_turso(turso_conn, sql), rowids);
    let sqlite =
        foreign_key_violations(DifferentialOracle::execute_sqlite(sqlite_conn, sql), rowids);
    match (&turso, &sqlite) {
        (Err(_), Err(_)) => ViolationChecks::BothFailed,
        _ if turso == sqlite => ViolationChecks::Same,
        _ => ViolationChecks::Differ(format!("  {sql}\n  Turso: {turso:?}\n  SQLite: {sqlite:?}")),
    }
}

/// The sorted (table, rowid, parent) values of each `PRAGMA
/// foreign_key_check` row, without the rowid when `rowids` leaves it out,
/// or the error.
fn foreign_key_violations(
    result: QueryResult,
    rowids: HiddenRowids,
) -> Result<Vec<String>, String> {
    match result {
        QueryResult::Ok => Ok(Vec::new()),
        QueryResult::Rows(rows) => {
            let mut violations: Vec<String> = rows
                .rows()
                .iter()
                .map(|row| {
                    let compared: Vec<&QueryValue> = match rowids {
                        HiddenRowids::Compare => row.0.iter().take(3).collect(),
                        HiddenRowids::Ignore => row.0.iter().take(3).step_by(2).collect(),
                    };
                    format!("{compared:?}")
                })
                .collect();
            violations.sort();
            Ok(violations)
        }
        QueryResult::Error(error) => Err(error),
    }
}

/// Per result column of the SELECT `sql`, how to compare the column when the
/// statement shows in it one value chosen from several that compare equal;
/// `None` when the value is exact.
///
/// DISTINCT, GROUP BY and the compound operators UNION, INTERSECT and EXCEPT
/// keep one member of each class of equal values, and SQL leaves open which
/// one: under RTRIM 'x' or 'x  ', and in a column without type affinity the
/// integer 2 or the real 2.0. Two engines whose plans read the rows in
/// different orders keep different members. Such a construct chooses values
/// in the result columns of the top-level SELECT, and in the columns of a
/// FROM subquery or CTE that has one. A top-level result column shows such a
/// value only when it reads that column of the subquery or CTE, by its name
/// or through `*`; a column that reads a table directly shows the table's
/// value, also when a subquery reads the same table. SQLite, the reference
/// engine, names the table column behind each result column, with its
/// declared type and collation. An expression has none, so it compares
/// exactly.
pub fn chosen_value_columns(
    sqlite_conn: &rusqlite::Connection,
    sql: &str,
) -> Vec<Option<ChosenValue>> {
    let Some(select) = parse_select(sql) else {
        return Vec::new();
    };
    chosen_columns(
        sqlite_conn,
        sql,
        &select,
        &mut Vec::new(),
        &DefinitionColumns::default(),
    )
}

/// Per column of a view, CTE or subquery that the oracle read, how SQLite
/// compares it, by the CTEs whose definitions were open, the text of the
/// definition and the column's position. Nested definitions read each
/// column of the definition below them once, not once per reference.
type DefinitionColumns = RefCell<HashMap<(Vec<String>, String, usize), Comparison>>;

/// Each construct that chose the value of one column in some rows: the
/// collation under which it keeps any member of a class (`None` when the
/// oracle cannot tell it), and whether it keeps the integer 2 for the real
/// 2.0 or the other way round.
type Choices = Vec<(Option<ChosenValueCollation>, bool)>;

/// Per result column of `select`, which SQLite prepares from `sql`: how to
/// compare the column when `select`, or a FROM subquery or CTE whose column
/// it reads, chose its value, otherwise `None`. `open_ctes` names the CTEs
/// whose definitions are being read, so that a recursive CTE is read once.
/// `definitions` holds the columns of views, CTEs and subqueries read so far.
///
/// A chosen column compares with the comparison that SQLite uses to find
/// equal values in it: the collation of the arm's result expression for
/// DISTINCT, of the compound for UNION, INTERSECT and EXCEPT, of the GROUP
/// BY term for a column that shows a grouped value, and of the FROM
/// subquery or CTE for a column that reads a value it chose. When two of
/// these choose in the same row, each keeps any member of its class, so the
/// column compares with the coarser collation. UNION ALL appends rows that
/// no construct of the other arms compared, so the column compares with the
/// finest collation of each group of rows, and exactly when no construct
/// chose the value of some group. When the oracle cannot tell a collation,
/// the column compares exactly. A column of a grouped query that no GROUP BY
/// term groups by shows a value of some row of the group; it is not one of
/// several equal values, and it compares exactly.
fn chosen_columns(
    sqlite_conn: &rusqlite::Connection,
    sql: &str,
    select: &Select,
    open_ctes: &mut Vec<String>,
    definitions: &DefinitionColumns,
) -> Vec<Option<ChosenValue>> {
    let Some(columns) = origin_columns(sqlite_conn, sql) else {
        return Vec::new();
    };
    let width = columns.len();

    let arms: Vec<&OneSelect> = std::iter::once(&select.body.select)
        .chain(
            select
                .body
                .compounds
                .iter()
                .map(|compound| &compound.select),
        )
        .collect();
    // Each arm is prepared once: its FROM items, its result columns with
    // each `*` listed, and how SQLite compares each of its result columns.
    let prepared: Vec<PreparedArm> = arms
        .iter()
        .map(|arm| prepare_arm(sqlite_conn, select, arm, width, definitions))
        .collect();
    // Per arm, per result column, each construct that chooses the value in
    // the arm's rows.
    let mut arm_choices: Vec<Vec<Choices>> = vec![vec![Vec::new(); width]; arms.len()];
    for ((arm, prepared), choices) in arms.iter().zip(&prepared).zip(&mut arm_choices) {
        let OneSelect::Select {
            distinctness,
            columns: result_columns,
            from,
            group_by,
            ..
        } = arm
        else {
            continue;
        };
        // DISTINCT and GROUP BY in an arm compare the arm's own values,
        // with the collation of the arm's own expressions.
        let arm_comparison = |position: usize| {
            let comparison = prepared.comparisons[position];
            (
                comparison.collation.or_binary(),
                comparison
                    .kinds
                    .is_some_and(ValueKinds::integer_matches_real),
            )
        };
        if distinctness == &Some(SelectDistinctness::Distinct)
            && !distinct_reads_a_unique_key(
                sqlite_conn,
                select,
                from.as_ref(),
                result_columns,
                &columns,
            )
        {
            for (position, choices) in choices.iter_mut().enumerate() {
                choices.push(arm_comparison(position));
            }
        }
        let scope = &prepared.scope;
        if let (Some(group_by), Some(expanded)) = (group_by, &prepared.expanded) {
            // A `*` lists the columns of the FROM items, which GROUP BY can
            // name like any other result column.
            for (position, choices) in choices.iter_mut().enumerate() {
                let (column_collation, integer_matches_real) = arm_comparison(position);
                let term_collations: Vec<Option<ChosenValueCollation>> = group_by
                    .exprs
                    .iter()
                    .filter(|term| groups_by_result_column(scope, term, expanded, position))
                    .map(|term| {
                        group_term_collation(scope, term, &expanded[position], column_collation)
                    })
                    .collect();
                if !term_collations.is_empty() {
                    choices.push((finest_collation(&term_collations), integer_matches_real));
                }
            }
        }
        // A FROM subquery or CTE that chose a value passes it on in the
        // result columns that read that column of it.
        let chosen: Vec<Vec<Option<ChosenValue>>> = scope
            .items
            .iter()
            .map(|item| chosen_item_columns(sqlite_conn, item, open_ctes, definitions))
            .collect();
        for (choices, read) in
            choices
                .iter_mut()
                .zip(read_columns(result_columns, &scope.items, &chosen))
        {
            if let Some(read) = read {
                choices.push((Some(read.collation), read.integer_matches_real));
            }
        }
    }

    // UNION, INTERSECT and EXCEPT compare the rows of every arm to their
    // left; UNION ALL appends the rows of its right arm without comparing
    // them. So the rows of the arms up to the last such operator form one
    // group, in which that operator also chooses, and each later arm forms
    // a group of its own.
    let compared_arms = select
        .body
        .compounds
        .iter()
        .rposition(|compound| compound.operator != CompoundOperator::UnionAll)
        .map_or(0, |last| last + 2);
    let mut groups: Vec<Vec<Choices>> = Vec::new();
    if compared_arms > 0 {
        let mut group = vec![Vec::new(); width];
        for (position, choices) in group.iter_mut().enumerate() {
            choices.push(compound_comparison(&prepared, compared_arms, position));
            for arm in &arm_choices[..compared_arms] {
                choices.extend_from_slice(&arm[position]);
            }
        }
        groups.push(group);
    }
    groups.extend(arm_choices.into_iter().skip(compared_arms));

    (0..width)
        .map(|position| {
            let group_values: Vec<ChosenValue> = groups
                .iter()
                .map(|group| group_chosen_value(&group[position]))
                .collect::<Option<_>>()?;
            // A value that one group chose must compare under that group's
            // collation, so the column compares under the finest of them.
            let collations: Vec<Option<ChosenValueCollation>> = group_values
                .iter()
                .map(|value| Some(value.collation))
                .collect();
            Some(ChosenValue {
                collation: finest_collation(&collations)?,
                integer_matches_real: group_values.iter().all(|value| value.integer_matches_real),
            })
        })
        .collect()
}

/// How to compare the values of one column in a group of rows where the
/// constructs `choices` each chose the value: under the coarsest of their
/// collations, since each keeps any member of its class, and with the
/// integer 2 equal to the real 2.0 when one of them keeps either. `None`
/// when no construct chose the value or the oracle cannot tell a collation.
fn group_chosen_value(choices: &[(Option<ChosenValueCollation>, bool)]) -> Option<ChosenValue> {
    if choices.is_empty() {
        return None;
    }
    let collations: Vec<Option<ChosenValueCollation>> =
        choices.iter().map(|(collation, _)| *collation).collect();
    Some(ChosenValue {
        collation: coarsest_collation(&collations)?,
        integer_matches_real: choices
            .iter()
            .any(|(_, integer_matches_real)| *integer_matches_real),
    })
}

/// The collation under which two values are equal when each of several
/// GROUP BY terms, with the collations `collations`, groups them together:
/// the one collation when all agree, otherwise BINARY, which is finer than
/// NOCASE and RTRIM. `None` when the oracle cannot tell one of them.
fn finest_collation(collations: &[Option<ChosenValueCollation>]) -> Option<ChosenValueCollation> {
    let first = collations[0]?;
    for collation in &collations[1..] {
        if (*collation)? != first {
            return Some(ChosenValueCollation::Binary);
        }
    }
    Some(first)
}

/// The collation under which a value chosen in turn by constructs that each
/// keep any member of a class under one of `collations` can differ: the one
/// collation when all agree, or the one besides BINARY, which is finer than
/// both others. `None` when the oracle cannot tell one of them, or when
/// NOCASE and RTRIM both choose, since no built-in collation covers both.
fn coarsest_collation(collations: &[Option<ChosenValueCollation>]) -> Option<ChosenValueCollation> {
    let mut coarsest = ChosenValueCollation::Binary;
    for collation in collations {
        match ((*collation)?, coarsest) {
            (collation, ChosenValueCollation::Binary) => coarsest = collation,
            (ChosenValueCollation::Binary, _) => {}
            (collation, coarsest) if collation == coarsest => {}
            _ => return None,
        }
    }
    Some(coarsest)
}

/// One arm of a compound SELECT, or a SELECT without a compound operator,
/// with how SQLite compares each of its result columns.
struct PreparedArm<'a> {
    /// The FROM clause of the arm; empty for VALUES.
    scope: ArmScope<'a>,
    /// The result columns of the arm with each `*` replaced by a reference
    /// to each column it lists; `None` for VALUES and where SQLite could not
    /// list the columns of a `*`.
    expanded: Option<Vec<ResultColumn>>,
    /// Per result column, how SQLite compares it.
    comparisons: Vec<Comparison>,
}

/// How SQLite compares the values of one result column of one arm.
#[derive(Clone, Copy, Debug)]
struct Comparison {
    /// The collation of the result expression.
    collation: ExprCollation,
    /// The kinds of value the column holds; `None` when the oracle cannot
    /// tell them.
    kinds: Option<ValueKinds>,
}

impl Comparison {
    /// A column that the oracle cannot read.
    const UNKNOWN: Comparison = Comparison {
        collation: ExprCollation::Unknown,
        kinds: None,
    };
}

/// The arm `arm` of `select`, whose result has `width` columns, prepared
/// once for every rule that reads it. `definitions` holds the columns of
/// views, CTEs and subqueries read so far.
fn prepare_arm<'a>(
    sqlite_conn: &'a rusqlite::Connection,
    select: &'a Select,
    arm: &'a OneSelect,
    width: usize,
    definitions: &'a DefinitionColumns,
) -> PreparedArm<'a> {
    let reader = ArmReader::new(sqlite_conn, select, arm, Vec::new(), definitions);
    let comparisons = (0..width)
        .map(|position| reader.comparison(position))
        .collect();
    PreparedArm {
        scope: reader.scope,
        expanded: reader.expanded,
        comparisons,
    }
}

/// One arm of a compound SELECT, or a SELECT without a compound operator,
/// as the oracle reads it, to tell how SQLite compares one of its result
/// columns at a time.
struct ArmReader<'a> {
    /// The arm.
    arm: &'a OneSelect,
    /// The FROM clause of the arm; empty for VALUES.
    scope: ArmScope<'a>,
    /// The result columns of the arm with each `*` replaced by a reference
    /// to each column it lists; `None` for VALUES and where SQLite could not
    /// list the columns of a `*`.
    expanded: Option<Vec<ResultColumn>>,
    /// Per result column, the table column behind it, as SQLite reports it;
    /// `None` when the arm does not read only tables or SQLite cannot
    /// prepare it.
    origins: Option<Vec<Option<OriginColumn>>>,
}

impl<'a> ArmReader<'a> {
    /// The arm `arm` of `select`. `open_ctes` names the CTEs whose
    /// definitions the oracle is reading to reach `select`, and
    /// `definitions` holds the columns of views, CTEs and subqueries read so
    /// far.
    fn new(
        sqlite_conn: &'a rusqlite::Connection,
        select: &'a Select,
        arm: &'a OneSelect,
        open_ctes: Vec<String>,
        definitions: &'a DefinitionColumns,
    ) -> Self {
        match arm {
            OneSelect::Values(_) => ArmReader {
                arm,
                scope: ArmScope::new(sqlite_conn, None, None, open_ctes, definitions),
                expanded: None,
                origins: None,
            },
            OneSelect::Select {
                columns: result_columns,
                from,
                ..
            } => {
                let scope = ArmScope::new(
                    sqlite_conn,
                    select.with.as_ref(),
                    from.as_ref(),
                    open_ctes,
                    definitions,
                );
                let expanded = expand_result_columns(result_columns, &scope.items);
                // Reading all columns with one prepare is faster than reading
                // each reference alone.
                let origins = scope
                    .reads_only_tables
                    .then(|| origin_columns(sqlite_conn, &arm_select(select, arm).to_string()))
                    .flatten();
                ArmReader {
                    arm,
                    scope,
                    expanded,
                    origins,
                }
            }
        }
    }

    /// How SQLite compares the result column at `position`.
    fn comparison(&self, position: usize) -> Comparison {
        match self.arm {
            // SQLite reads a VALUES clause of several rows either as a UNION
            // ALL of one arm per row, where a collation in any row counts, or
            // as a subquery whose columns have BINARY collation; which one
            // depends on the statement and the rows. The oracle only tells
            // one row without a collation.
            OneSelect::Values(rows) => {
                let Some(exprs) = rows
                    .iter()
                    .map(|row| row.get(position))
                    .collect::<Option<Vec<_>>>()
                else {
                    return Comparison::UNKNOWN;
                };
                let undefined = exprs.len() == 1
                    && expr_collation(exprs[0], &self.scope) == ExprCollation::Undefined;
                Comparison {
                    collation: if undefined {
                        ExprCollation::Undefined
                    } else {
                        ExprCollation::Unknown
                    },
                    kinds: exprs.iter().try_fold(ValueKinds::NONE, |union, expr| {
                        Some(union.union(expr_kinds(expr, &self.scope)?))
                    }),
                }
            }
            OneSelect::Select { .. } => {
                let expr = match self
                    .expanded
                    .as_ref()
                    .and_then(|expanded| expanded.get(position))
                {
                    Some(ResultColumn::Expr(expr, _)) => expr,
                    _ => return Comparison::UNKNOWN,
                };
                // SQLite reports the table column behind a column reference,
                // also one through a view, CTE or subquery, and behind a
                // scalar subquery, which has no collation; so only a column
                // reference takes the column's collation and type, and only
                // when the arm reads tables alone.
                let origin = self
                    .origins
                    .as_ref()
                    .and_then(|origins| origins.get(position))
                    .and_then(Option::as_ref);
                match origin {
                    Some(origin) if is_column_reference(expr) => origin.comparison(),
                    _ if is_column_reference(expr) && !self.scope.reads_only_tables => {
                        self.scope.column_comparison(without_parentheses(expr))
                    }
                    _ => Comparison {
                        collation: expr_collation(expr, &self.scope),
                        kinds: expr_kinds(expr, &self.scope),
                    },
                }
            }
        }
    }
}

/// How the UNION, INTERSECT and EXCEPT operators of a SELECT with the arms
/// `arms` compare the result column at `position`, where they compare the
/// rows of the first `compared_arms` arms: with the collation of the
/// leftmost arm whose expression in the column has one, else BINARY
/// (`None` when the oracle cannot tell the collation of an arm that SQLite
/// looks at); SQLite looks also at the arms after the last such operator.
/// And with the integer 2 equal to the real 2.0 when some compared arm
/// holds both in the column, or one holds the integer and another the real.
fn compound_comparison(
    arms: &[PreparedArm],
    compared_arms: usize,
    position: usize,
) -> (Option<ChosenValueCollation>, bool) {
    let collation = arms
        .iter()
        .map(|arm| arm.comparisons[position].collation)
        .find(|collation| *collation != ExprCollation::Undefined)
        .map_or(Some(ChosenValueCollation::Binary), ExprCollation::or_binary);
    let kinds = arms[..compared_arms]
        .iter()
        .try_fold(ValueKinds::NONE, |union, arm| {
            Some(union.union(arm.comparisons[position].kinds?))
        });
    (
        collation,
        kinds.is_some_and(ValueKinds::integer_matches_real),
    )
}

/// The collation of GROUP BY `term`, which groups by the result column
/// `result_column` whose collation under DISTINCT is `column_collation`. A
/// COLLATE operator on the term sets it. Otherwise the term names the result
/// column, so it has the column's collation, unless the column has a COLLATE
/// operator that the term leaves out; then the term has its own collation.
fn group_term_collation(
    scope: &ArmScope,
    term: &Expr,
    result_column: &ResultColumn,
    column_collation: Option<ChosenValueCollation>,
) -> Option<ChosenValueCollation> {
    let term_has_collate = matches!(without_parentheses(term), Expr::Collate(..));
    let column_has_collate = match result_column {
        ResultColumn::Expr(expr, _) => has_collate(expr) != Some(false),
        _ => false,
    };
    if term_has_collate
        || (column_has_collate && !is_result_column_name(scope, term, result_column))
    {
        expr_collation(term, scope).or_binary()
    } else {
        column_collation
    }
}

/// Whether GROUP BY `term` names `result_column` by its position or alias,
/// so that SQLite groups by the result expression itself.
fn is_result_column_name(scope: &ArmScope, term: &Expr, result_column: &ResultColumn) -> bool {
    match (term, result_column) {
        (Expr::Literal(Literal::Numeric(_)), _) => true,
        (Expr::Id(name), ResultColumn::Expr(_, Some(alias))) => {
            names_alias(scope, name, alias.name())
        }
        _ => false,
    }
}

/// Whether the GROUP BY name `name` names the result column alias `alias`.
/// SQLite looks a GROUP BY name up in the FROM items first, and uses a result
/// column alias only when no FROM item has a column with that name.
fn names_alias(scope: &ArmScope, name: &Name, alias: &Name) -> bool {
    name.as_str().eq_ignore_ascii_case(alias.as_str()) && !scope.has_from_column(name)
}

/// `expr` without the parentheses around it.
fn without_parentheses(expr: &Expr) -> &Expr {
    match expr {
        Expr::Parenthesized(exprs) if exprs.len() == 1 => without_parentheses(&exprs[0]),
        _ => expr,
    }
}

/// The compound arm `arm` of `select` as a SELECT of its own, with the CTEs
/// of `select` in scope.
fn arm_select(select: &Select, arm: &OneSelect) -> Select {
    Select {
        with: select.with.clone(),
        body: SelectBody {
            select: arm.clone(),
            compounds: Vec::new(),
        },
        order_by: Vec::new(),
        limit: None,
    }
}

/// One result column of a SELECT after each `*` is replaced by the columns
/// it lists.
enum ListedColumn<'a> {
    /// A result column that is an expression.
    Expr(&'a ResultColumn),
    /// The column at `index` of the FROM item at `item`, which a `*` lists.
    ItemColumn { item: usize, index: usize },
    /// The column `name`, in lowercase, that a RIGHT or FULL JOIN merges
    /// and a `*` lists. SQLite reads it from the right item or as the
    /// coalesce of both items, not from one column of the leftmost item.
    RightJoinColumn(String),
}

/// `result_columns`, which read `items`, with each `*` replaced by the
/// columns it lists. `*` lists every column of every item, except the column
/// of the right item of a USING or NATURAL join that the join merges with a
/// column to its left, which SQLite lists in place of the left column;
/// `table.*` lists every column of that item. `None` where SQLite could not
/// list the columns of a `*`.
fn list_result_columns<'a>(
    result_columns: &'a [ResultColumn],
    items: &[FromItem],
) -> Option<Vec<ListedColumn<'a>>> {
    let mut listed = Vec::new();
    for result_column in result_columns {
        match result_column {
            ResultColumn::Expr(..) => listed.push(ListedColumn::Expr(result_column)),
            ResultColumn::Star => {
                let item_columns = items
                    .iter()
                    .map(|item| item.columns.as_ref())
                    .collect::<Option<Vec<_>>>()?;
                for (position, (item, columns)) in items.iter().zip(&item_columns).enumerate() {
                    for (index, column) in columns.iter().enumerate() {
                        if item.merges(column, &item_columns[..position]) {
                            continue;
                        }
                        let right_join_merges =
                            items
                                .iter()
                                .enumerate()
                                .skip(position + 1)
                                .any(|(right, item)| {
                                    item.right && item.merges(column, &item_columns[..right])
                                });
                        listed.push(if right_join_merges {
                            ListedColumn::RightJoinColumn(column.clone())
                        } else {
                            ListedColumn::ItemColumn {
                                item: position,
                                index,
                            }
                        });
                    }
                }
            }
            ResultColumn::TableStar(name) => {
                let position = items.iter().position(|item| item.is_named(name))?;
                let columns = items[position].columns.as_ref()?;
                listed.extend((0..columns.len()).map(|index| ListedColumn::ItemColumn {
                    item: position,
                    index,
                }));
            }
        }
    }
    Some(listed)
}

/// `result_columns`, which read `items`, with each `*` replaced by a
/// reference to each column it lists; `None` where SQLite could not list
/// the columns of a `*`.
fn expand_result_columns(
    result_columns: &[ResultColumn],
    items: &[FromItem],
) -> Option<Vec<ResultColumn>> {
    let listed = list_result_columns(result_columns, items)?;
    Some(
        listed
            .into_iter()
            .map(|listed| match listed {
                ListedColumn::Expr(result_column) => result_column.clone(),
                ListedColumn::ItemColumn { item, index } => {
                    let item = &items[item];
                    let columns = item
                        .columns
                        .as_ref()
                        .expect("a `*` lists only items whose columns SQLite listed");
                    let column = Name::from_string(&columns[index]);
                    let expr = match &item.name {
                        Some(name) => Expr::Qualified(Name::from_string(name), column),
                        None => Expr::Id(column),
                    };
                    ResultColumn::Expr(Box::new(expr), None)
                }
                ListedColumn::RightJoinColumn(column) => {
                    ResultColumn::Expr(Box::new(Expr::Id(Name::from_string(&column))), None)
                }
            })
            .collect(),
    )
}

/// The collation that SQLite gives an expression, by the rules of its
/// function sqlite3ExprCollSeq.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ExprCollation {
    /// A COLLATE operator or a column reference gives the expression this
    /// collation.
    Defined(ChosenValueCollation),
    /// Nothing gives the expression a collation. It compares with BINARY,
    /// and in a compound, a later arm can give the column a collation.
    Undefined,
    /// The oracle cannot tell the collation.
    Unknown,
}

impl ExprCollation {
    /// The collation that the expression compares with; `None` when the
    /// oracle cannot tell it.
    fn or_binary(self) -> Option<ChosenValueCollation> {
        match self {
            ExprCollation::Defined(collation) => Some(collation),
            ExprCollation::Undefined => Some(ChosenValueCollation::Binary),
            ExprCollation::Unknown => None,
        }
    }
}

/// The FROM clause of one SELECT, to look up the table columns that the
/// expressions of the SELECT reference.
struct ArmScope<'a> {
    sqlite_conn: &'a rusqlite::Connection,
    with: Option<&'a With>,
    from: Option<&'a FromClause>,
    /// Whether every item of `from` is a table, not a view, a CTE, a
    /// subquery or a table function. Then SQLite's column metadata tells
    /// the column behind each reference. A column of a view, CTE or
    /// subquery has the collation of the expression that defines it, which
    /// the column metadata does not report, so the oracle reads its
    /// definition.
    reads_only_tables: bool,
    /// The items of `from`.
    items: Vec<FromItem>,
    /// The CTEs whose definitions the oracle is reading to reach this
    /// SELECT. A recursive CTE reads itself, so the oracle does not read
    /// the definition of an open CTE again.
    open_ctes: Vec<String>,
    /// The columns of views, CTEs and subqueries read so far.
    definitions: &'a DefinitionColumns,
}

impl<'a> ArmScope<'a> {
    fn new(
        sqlite_conn: &'a rusqlite::Connection,
        with: Option<&'a With>,
        from: Option<&'a FromClause>,
        open_ctes: Vec<String>,
        definitions: &'a DefinitionColumns,
    ) -> Self {
        let reads_only_tables = from.is_none_or(|from| {
            std::iter::once(from.select.as_ref())
                .chain(from.joins.iter().map(|join| join.table.as_ref()))
                .all(|table| is_plain_table(sqlite_conn, with, table))
        });
        ArmScope {
            sqlite_conn,
            with,
            from,
            reads_only_tables,
            items: from
                .map(|from| from_items(sqlite_conn, with, from))
                .unwrap_or_default(),
            open_ctes,
            definitions,
        }
    }

    /// How SQLite compares the column that the column reference `expr`
    /// reads. A table column has its collation, or none for the rowid, and
    /// holds what its type affinity stores. A column of a view, CTE or
    /// subquery has the collation of its expression in the leftmost arm,
    /// and holds what any arm gives it. `Comparison::UNKNOWN` when the oracle
    /// cannot find the column, or when the name of an unqualified reference
    /// is a column of more than one item.
    fn column_comparison(&self, expr: &Expr) -> Comparison {
        if self.reads_only_tables {
            return self
                .column_origin(expr, self.from.cloned())
                .map_or(Comparison::UNKNOWN, |origin| origin.comparison());
        }
        let Some((item, index)) = resolve_column(&self.items, expr) else {
            return Comparison::UNKNOWN;
        };
        let width = self.items[item].columns.as_ref().map_or(0, Vec::len);
        match &self.items[item].source {
            ItemSource::Table(table) => self
                .column_origin(expr, Some(from_table(table)))
                .map_or(Comparison::UNKNOWN, |origin| origin.comparison()),
            ItemSource::Subquery(select) | ItemSource::View(select) => {
                definition_column_comparison(
                    self.sqlite_conn,
                    select,
                    index,
                    width,
                    self.open_ctes.clone(),
                    self.definitions,
                )
            }
            ItemSource::Cte { name, select } if !self.open_ctes.contains(name) => {
                let mut open_ctes = self.open_ctes.clone();
                open_ctes.push(name.clone());
                definition_column_comparison(
                    self.sqlite_conn,
                    select,
                    index,
                    width,
                    open_ctes,
                    self.definitions,
                )
            }
            _ => Comparison::UNKNOWN,
        }
    }

    /// Whether a FROM item has a column named `name`, or `name` names the
    /// rowid of one: SQLite can prepare a SELECT of `name` from the FROM
    /// clause. When the name has a `]`, which cannot be bracket-quoted, the
    /// oracle cannot tell and answers true.
    fn has_from_column(&self, name: &Name) -> bool {
        let Some(from) = self.from else {
            return false;
        };
        if name.as_str().contains(']') {
            return true;
        }
        // A bracket-quoted name, unlike a double-quoted one, never becomes a
        // string literal when no column has the name.
        let column = ResultColumn::Expr(
            Box::new(Expr::Id(Name::bracketed(name.as_str().to_string()))),
            None,
        );
        let sql = one_column_select(self.with, column, Some(from.clone()));
        self.sqlite_conn.prepare(&sql).is_ok()
    }

    /// The table column that the column reference `expr` reads from `from`,
    /// which reads only tables, as SQLite reports it; `None` when SQLite
    /// cannot resolve the reference.
    fn column_origin(&self, expr: &Expr, from: Option<FromClause>) -> Option<OriginColumn> {
        let column = ResultColumn::Expr(Box::new(expr.clone()), None);
        let sql = one_column_select(self.with, column, from);
        origin_columns(self.sqlite_conn, &sql)?.into_iter().next()?
    }
}

/// How SQLite compares a reference to the column at `index` of the view,
/// CTE or subquery defined by `select`, which has `width` columns: with the
/// collation of the column's expression in the leftmost arm, which SQLite
/// gives the column, or BINARY when that expression has none, as for a
/// table column without a COLLATE clause; and with the kinds of value of
/// every arm. `open_ctes` names the CTEs whose definitions the oracle is
/// reading, `select` included when it defines a CTE. `definitions` holds the
/// columns of views, CTEs and subqueries read so far.
fn definition_column_comparison(
    sqlite_conn: &rusqlite::Connection,
    select: &Select,
    index: usize,
    width: usize,
    open_ctes: Vec<String>,
    definitions: &DefinitionColumns,
) -> Comparison {
    if index >= width {
        return Comparison::UNKNOWN;
    }
    let key = (open_ctes, select.to_string(), index);
    let read = definitions.borrow().get(&key).copied();
    if let Some(comparison) = read {
        return comparison;
    }
    let open_ctes = &key.0;
    let arms = std::iter::once(&select.body.select).chain(
        select
            .body
            .compounds
            .iter()
            .map(|compound| &compound.select),
    );
    let comparisons: Vec<Comparison> = arms
        .map(|arm| {
            ArmReader::new(sqlite_conn, select, arm, open_ctes.clone(), definitions)
                .comparison(index)
        })
        .collect();
    let comparison = Comparison {
        collation: match comparisons[0].collation {
            ExprCollation::Undefined => ExprCollation::Defined(ChosenValueCollation::Binary),
            collation => collation,
        },
        kinds: comparisons
            .iter()
            .try_fold(ValueKinds::NONE, |union, comparison| {
                Some(union.union(comparison.kinds?))
            }),
    };
    definitions.borrow_mut().insert(key, comparison);
    comparison
}

/// Whether the FROM item `table` is a table, or a parenthesized join of
/// tables: not a CTE of `with`, a view, a subquery or a table function.
fn is_plain_table(
    sqlite_conn: &rusqlite::Connection,
    with: Option<&With>,
    table: &SelectTable,
) -> bool {
    let qualified = match table {
        SelectTable::Table(qualified, ..) => qualified,
        // A parenthesized join reads tables when each of its items does.
        SelectTable::Sub(from, _) => {
            return std::iter::once(from.select.as_ref())
                .chain(from.joins.iter().map(|join| join.table.as_ref()))
                .all(|table| is_plain_table(sqlite_conn, with, table));
        }
        _ => return false,
    };
    let name = qualified.name.as_str();
    let is_cte = with.is_some_and(|with| {
        with.ctes
            .iter()
            .any(|cte| cte.tbl_name.as_str().eq_ignore_ascii_case(name))
    });
    if is_cte {
        return false;
    }
    // Every schema's object with this name is a table, so the name reads a
    // table whichever schema it resolves to.
    sqlite_conn
        .query_row(
            "SELECT count(*) > 0 AND count(*) = sum(type = 'table') \
             FROM pragma_table_list WHERE name = ?1 COLLATE NOCASE",
            [name],
            |row| row.get(0),
        )
        .unwrap_or(false)
}

/// The collation that SQLite gives the expression `expr`, by the rules of
/// sqlite3ExprCollSeq: a COLLATE operator gives its collation; a column
/// reference, also under CAST or a unary `+`, gives the column's collation;
/// another expression with a COLLATE operator in an operand takes the
/// collation from its leftmost such operand; any other expression has none.
/// A scalar subquery has none. A column of a view, CTE or subquery has the
/// collation of its expression in the leftmost arm. The oracle cannot tell
/// the collation of an expression with an IN subquery or a FILTER, OVER or
/// ORDER BY clause.
fn expr_collation(expr: &Expr, scope: &ArmScope) -> ExprCollation {
    match expr {
        Expr::Collate(_, name) => ChosenValueCollation::from_name(name.as_str())
            .map_or(ExprCollation::Unknown, ExprCollation::Defined),
        Expr::Id(_) | Expr::Name(_) | Expr::Qualified(..) | Expr::DoublyQualified(..) => {
            scope.column_comparison(expr).collation
        }
        Expr::Cast { expr, .. } | Expr::Unary(UnaryOperator::Positive, expr) => {
            expr_collation(expr, scope)
        }
        Expr::Parenthesized(exprs) if exprs.len() == 1 => expr_collation(&exprs[0], scope),
        _ => match has_collate(expr) {
            Some(false) => ExprCollation::Undefined,
            Some(true) => match collated_operand(expr) {
                Some(operand) => expr_collation(operand, scope),
                None => ExprCollation::Unknown,
            },
            None => ExprCollation::Unknown,
        },
    }
}

/// The operand of `expr` that SQLite takes the collation from: the first,
/// in SQLite's order of operands, that has a COLLATE operator in it. SQLite
/// calls LIKE, GLOB, REGEXP and MATCH with the pattern first.
fn collated_operand(expr: &Expr) -> Option<&Expr> {
    operands(expr)?
        .into_iter()
        .find(|operand| has_collate(operand) == Some(true))
}

/// Whether `expr` has a COLLATE operator in it; `None` when the oracle
/// cannot see into it (see `operands`).
fn has_collate(expr: &Expr) -> Option<bool> {
    if let Expr::Collate(..) = expr {
        return Some(true);
    }
    let mut found = false;
    for operand in operands(expr)? {
        found |= has_collate(operand)?;
    }
    Some(found)
}

/// The operands of `expr` in SQLite's order: the left operand, then the
/// arguments or list, then the right operand. `None` for a subquery, a
/// function with a FILTER, OVER or ORDER BY clause, and other expressions
/// whose collation the oracle does not follow.
fn operands(expr: &Expr) -> Option<Vec<&Expr>> {
    Some(match expr {
        Expr::Literal(_)
        | Expr::Id(_)
        | Expr::Name(_)
        | Expr::Qualified(..)
        | Expr::DoublyQualified(..)
        | Expr::Variable(_)
        | Expr::FunctionCallStar { .. } => Vec::new(),
        // SQLite does not carry a COLLATE operator out of a subquery, so a
        // subquery has no collation, also when its result column has one.
        Expr::Subquery(_) | Expr::Exists(_) => Vec::new(),
        Expr::Collate(operand, _)
        | Expr::Unary(_, operand)
        | Expr::IsNull(operand)
        | Expr::NotNull(operand)
        | Expr::Cast { expr: operand, .. } => vec![operand],
        Expr::Binary(left, _, right) => vec![left, right],
        Expr::Parenthesized(exprs) => exprs.iter().map(|expr| &**expr).collect(),
        Expr::Between {
            lhs, start, end, ..
        } => vec![lhs, start, end],
        Expr::InList { lhs, rhs, .. } => std::iter::once(&**lhs)
            .chain(rhs.iter().map(|expr| &**expr))
            .collect(),
        Expr::Like {
            lhs, rhs, escape, ..
        } => std::iter::once(&**rhs)
            .chain(std::iter::once(&**lhs))
            .chain(escape.as_deref())
            .collect(),
        Expr::Case {
            base,
            when_then_pairs,
            else_expr,
        } => base
            .as_deref()
            .into_iter()
            .chain(
                when_then_pairs
                    .iter()
                    .flat_map(|(when, then)| [&**when, &**then]),
            )
            .chain(else_expr.as_deref())
            .collect(),
        Expr::FunctionCall {
            args,
            order_by,
            within_group,
            filter_over,
            ..
        } if order_by.is_empty()
            && within_group.is_empty()
            && filter_over.filter_clause.is_none()
            && filter_over.over_clause.is_none() =>
        {
            args.iter().map(|expr| &**expr).collect()
        }
        _ => return None,
    })
}

/// The kinds of value that the result column `expr` can produce; `None`
/// when the oracle cannot tell them. A table column produces what its type
/// affinity stores; other expressions follow SQLite's rules for operators
/// and functions, which `typeof` shows. An expression or function that is
/// not listed here gives `None`, so that its column compares exactly.
fn expr_kinds(expr: &Expr, scope: &ArmScope) -> Option<ValueKinds> {
    let kinds = |expr: &Expr| expr_kinds(expr, scope);
    let all = |exprs: &mut dyn Iterator<Item = &Expr>| {
        let mut union = ValueKinds::NONE;
        for expr in exprs {
            union = union.union(kinds(expr)?);
        }
        Some(union)
    };
    Some(match expr {
        Expr::Literal(literal) => literal_kinds(literal)?,
        Expr::Id(_) | Expr::Name(_) | Expr::Qualified(..) | Expr::DoublyQualified(..) => {
            scope.column_comparison(expr).kinds?
        }
        Expr::Parenthesized(exprs) if exprs.len() == 1 => kinds(&exprs[0])?,
        // A unary `+` and COLLATE keep the value.
        Expr::Unary(UnaryOperator::Positive, operand) | Expr::Collate(operand, _) => {
            kinds(operand)?
        }
        Expr::Unary(UnaryOperator::Negative, operand) => {
            let operand = kinds(operand)?;
            ValueKinds {
                fraction: operand.fraction,
                ..operand.as_numbers()
            }
        }
        Expr::Unary(UnaryOperator::Not | UnaryOperator::BitwiseNot, _) => ValueKinds::INTEGER,
        Expr::Binary(left, operator, right) => match operator {
            Operator::Add
            | Operator::Subtract
            | Operator::Multiply
            | Operator::Divide
            | Operator::Modulus => arithmetic_kinds(kinds(left)?, *operator, kinds(right)?),
            Operator::Concat => ValueKinds::TEXT,
            Operator::ArrowRight
            | Operator::ArrowRightShift
            | Operator::ArrayContains
            | Operator::ArrayOverlap => return None,
            _ => ValueKinds::INTEGER,
        },
        Expr::Between { .. }
        | Expr::InList { .. }
        | Expr::InSelect { .. }
        | Expr::InTable { .. }
        | Expr::Exists(_)
        | Expr::IsNull(_)
        | Expr::NotNull(_)
        | Expr::Like { .. } => ValueKinds::INTEGER,
        Expr::Cast { expr, type_name } => {
            let operand = kinds(expr)?;
            let type_name = type_name.as_ref().map_or(String::new(), |type_name| {
                type_name.name.to_ascii_uppercase()
            });
            cast_kinds(operand, &type_name)
        }
        Expr::Case {
            when_then_pairs,
            else_expr,
            ..
        } => all(&mut when_then_pairs
            .iter()
            .map(|(_, then)| &**then)
            .chain(else_expr.as_deref()))?,
        Expr::FunctionCallStar { name, filter_over } => {
            if filter_over.over_clause.is_none() && name.as_str().eq_ignore_ascii_case("count") {
                ValueKinds::INTEGER
            } else {
                return None;
            }
        }
        Expr::FunctionCall {
            name,
            args,
            order_by,
            within_group,
            filter_over,
            ..
        } => {
            if !order_by.is_empty() || !within_group.is_empty() || filter_over.over_clause.is_some()
            {
                return None;
            }
            let arg = |index: usize| args.get(index).map(|arg| &**arg);
            match name.as_str().to_ascii_lowercase().as_str() {
                // These return one of their arguments unchanged.
                "coalesce" | "ifnull" | "min" | "max" => all(&mut args.iter().map(|arg| &**arg))?,
                // iif(condition, value, ..., else): a value follows each
                // condition, and an odd count of arguments ends with else.
                "iif" | "if" => all(&mut args.iter().enumerate().filter_map(|(index, arg)| {
                    (index % 2 == 1 || (args.len() % 2 == 1 && index == args.len() - 1))
                        .then_some(&**arg)
                }))?,
                "nullif" | "likely" | "unlikely" | "likelihood" => kinds(arg(0)?)?,
                "count" | "length" | "octet_length" | "instr" | "unicode" | "sign" | "random"
                | "changes" | "total_changes" | "last_insert_rowid" | "glob" | "like" => {
                    ValueKinds::INTEGER
                }
                "total" | "avg" | "round" => ValueKinds::REAL,
                "abs" => {
                    let operand = kinds(arg(0)?)?;
                    ValueKinds {
                        integer: operand.integer,
                        real: operand.real || operand.text,
                        fraction: operand.fraction,
                        text: false,
                    }
                }
                // sum() returns an integer while every value is an integer,
                // and a real once one is a real; text counts as the number
                // it starts with.
                "sum" | "ceil" | "ceiling" | "floor" | "trunc" => {
                    let operand = kinds(arg(0)?)?.as_numbers();
                    ValueKinds {
                        real: operand.real || operand.fraction,
                        fraction: false,
                        ..operand
                    }
                }
                "upper" | "lower" | "trim" | "ltrim" | "rtrim" | "substr" | "substring"
                | "replace" | "hex" | "quote" | "printf" | "format" | "char" | "typeof"
                | "group_concat" | "string_agg" | "unhex" | "zeroblob" | "randomblob"
                | "soundex" | "concat" | "concat_ws" => ValueKinds::TEXT,
                _ => return None,
            }
        }
        _ => return None,
    })
}

/// The kinds of value of the literal `literal`. A numeric literal is an
/// integer when it is written without a decimal point or exponent and fits
/// in 64 bits; otherwise it is a real. `None` for a keyword.
fn literal_kinds(literal: &Literal) -> Option<ValueKinds> {
    Some(match literal {
        Literal::Numeric(number) => {
            let is_hex = number.starts_with("0x") || number.starts_with("0X");
            if is_hex || (!number.contains(['.', 'e', 'E']) && number.parse::<i64>().is_ok()) {
                ValueKinds::INTEGER
            } else {
                match number.parse::<f64>() {
                    Ok(real) if real_equals_an_integer(real) => ValueKinds::REAL,
                    _ => ValueKinds::FRACTION,
                }
            }
        }
        Literal::True | Literal::False => ValueKinds::INTEGER,
        Literal::Null => ValueKinds::NONE,
        Literal::String(_)
        | Literal::Blob(_)
        | Literal::CurrentDate
        | Literal::CurrentTime
        | Literal::CurrentTimestamp => ValueKinds::TEXT,
        Literal::Keyword(_) => return None,
    })
}

/// Whether the real `real` equals some 64-bit integer.
fn real_equals_an_integer(real: f64) -> bool {
    real.fract() == 0.0
        // -2^63 and 2^63, which f64 holds exactly.
        && (i64::MIN as f64..-(i64::MIN as f64)).contains(&real)
}

/// The kinds of value of `left operator right` for the arithmetic operators
/// `+`, `-`, `*`, `/` and `%`: an integer when both operands are integers,
/// else a real. SQLite converts text and blobs to the number they start
/// with, which is an integer or a real. Adding an integer to a real with a
/// fractional part keeps the fractional part; other mixes can give a real
/// that equals an integer, such as 2.5 * 2 or 2.5 % 2.
fn arithmetic_kinds(left: ValueKinds, operator: Operator, right: ValueKinds) -> ValueKinds {
    let (left, right) = (left.as_numbers(), right.as_numbers());
    if left == ValueKinds::NONE || right == ValueKinds::NONE {
        return ValueKinds::NONE;
    }
    let real = match operator {
        Operator::Add | Operator::Subtract => {
            left.real || right.real || (left.fraction && right.fraction)
        }
        _ => left.real || left.fraction || right.real || right.fraction,
    };
    ValueKinds {
        integer: left.integer && right.integer,
        real,
        fraction: left.fraction || right.fraction,
        text: false,
    }
}

/// The kinds of value of `CAST(x AS type_name)` where `x` has the kinds
/// `operand` and `type_name` is in uppercase. The type name gives the
/// affinity as for a column (see `declared_type_kinds`). A cast to NUMERIC
/// turns text into an integer when it can and keeps a real a real.
fn cast_kinds(operand: ValueKinds, type_name: &str) -> ValueKinds {
    match affinity(type_name) {
        Affinity::Integer => ValueKinds::INTEGER,
        Affinity::Real => ValueKinds {
            real: operand.integer || operand.real || operand.text,
            fraction: operand.fraction,
            ..ValueKinds::NONE
        },
        Affinity::Numeric => ValueKinds {
            integer: operand.integer || operand.text,
            text: false,
            ..operand
        },
        Affinity::Text | Affinity::Blob => ValueKinds::TEXT,
    }
}

/// Per result column of the SELECT `sql`, the table column behind it as
/// SQLite reports it, or `None` for an expression; `None` in all when SQLite
/// cannot prepare `sql`.
fn origin_columns(
    sqlite_conn: &rusqlite::Connection,
    sql: &str,
) -> Option<Vec<Option<OriginColumn>>> {
    let prepared = sqlite_conn.prepare(sql).ok()?;
    Some(
        (0..prepared.column_count())
            .map(|column| {
                let (database, table, origin, declared_type, collation, not_null, primary_key, _) =
                    prepared.column_metadata(column).ok()??;
                let is_rowid = primary_key
                    && declared_type_is_integer(declared_type)
                    && reads_rowid(sqlite_conn, database, table, origin)?;
                let declared_type = declared_type
                    .and_then(|declared_type| declared_type.to_str().ok())
                    .unwrap_or("")
                    .to_ascii_uppercase();
                Some(OriginColumn {
                    table: table.to_str().ok()?.to_ascii_lowercase(),
                    kinds: if is_rowid {
                        ValueKinds::INTEGER
                    } else if is_strict(sqlite_conn, database, table)? {
                        strict_declared_type_kinds(&declared_type)
                    } else {
                        declared_type_kinds(&declared_type)
                    },
                    collation: if is_rowid {
                        ExprCollation::Undefined
                    } else {
                        ChosenValueCollation::from_name(
                            collation.and_then(|collation| collation.to_str().ok())?,
                        )
                        .map_or(ExprCollation::Unknown, ExprCollation::Defined)
                    },
                    unique: !origin.is_empty()
                        && primary_key
                        && (not_null || declared_type == "INTEGER"),
                })
            })
            .collect(),
    )
}

/// Whether the table `table` in the schema `database` is a STRICT table;
/// `None` when SQLite does not list it.
fn is_strict(
    sqlite_conn: &rusqlite::Connection,
    database: &std::ffi::CStr,
    table: &std::ffi::CStr,
) -> Option<bool> {
    sqlite_conn
        .query_row(
            "SELECT strict FROM pragma_table_list WHERE schema = ?1 AND name = ?2",
            [database.to_str().ok()?, table.to_str().ok()?],
            |row| row.get(0),
        )
        .ok()
}

/// Whether the column `column` of the table `table` in the schema `database`
/// is the rowid: the rowid itself or an INTEGER PRIMARY KEY, which SQLite
/// reads with the Rowid opcode instead of the Column opcode. A reference to
/// the rowid has no collation, also when the column declares one. `None`
/// when SQLite cannot prepare the read.
fn reads_rowid(
    sqlite_conn: &rusqlite::Connection,
    database: &std::ffi::CStr,
    table: &std::ffi::CStr,
    column: &std::ffi::CStr,
) -> Option<bool> {
    let quoted = |name: &std::ffi::CStr| -> Option<String> {
        Some(format!("\"{}\"", name.to_str().ok()?.replace('"', "\"\"")))
    };
    let sql = format!(
        "EXPLAIN SELECT {} FROM {}.{}",
        quoted(column)?,
        quoted(database)?,
        quoted(table)?
    );
    let mut explain = sqlite_conn.prepare(&sql).ok()?;
    let opcodes: Vec<String> = explain
        .query_map([], |row| row.get::<_, String>(1))
        .ok()?
        .collect::<Result<_, _>>()
        .ok()?;
    Some(
        opcodes
            .iter()
            .any(|opcode| opcode == "Rowid" || opcode == "IdxRowid")
            && !opcodes.iter().any(|opcode| opcode == "Column"),
    )
}

/// The table column behind a result column, as SQLite reports it.
struct OriginColumn {
    /// Table name, in lowercase.
    table: String,
    /// The kinds of value that the column holds.
    kinds: ValueKinds,
    /// The collation of a reference to the column: the column's, or none
    /// for the rowid and an INTEGER PRIMARY KEY.
    collation: ExprCollation,
    /// Whether the column alone is a primary key that holds no NULL, so no
    /// two rows of the table share its value.
    unique: bool,
}

impl OriginColumn {
    /// How SQLite compares a reference to the column.
    fn comparison(&self) -> Comparison {
        Comparison {
            collation: self.collation,
            kinds: Some(self.kinds),
        }
    }
}

fn declared_type_is_integer(declared_type: Option<&std::ffi::CStr>) -> bool {
    declared_type
        .and_then(|declared_type| declared_type.to_str().ok())
        .is_some_and(|declared_type| declared_type.eq_ignore_ascii_case("INTEGER"))
}

/// The kinds of value that a result column can hold, as far as they decide
/// whether it can hold an integer and a real that compare equal, such as 2
/// and 2.0.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct ValueKinds {
    /// An integer.
    integer: bool,
    /// A real that can equal an integer, such as 2.0.
    real: bool,
    /// A real that equals no integer, such as 2.5: one with a fractional
    /// part or outside the range of 64-bit integers.
    fraction: bool,
    /// Text or a blob, which arithmetic converts to an integer or a real.
    text: bool,
}

impl ValueKinds {
    const NONE: ValueKinds = ValueKinds {
        integer: false,
        real: false,
        fraction: false,
        text: false,
    };
    const INTEGER: ValueKinds = ValueKinds {
        integer: true,
        ..ValueKinds::NONE
    };
    const REAL: ValueKinds = ValueKinds {
        real: true,
        ..ValueKinds::NONE
    };
    const FRACTION: ValueKinds = ValueKinds {
        fraction: true,
        ..ValueKinds::NONE
    };
    const TEXT: ValueKinds = ValueKinds {
        text: true,
        ..ValueKinds::NONE
    };

    fn union(self, other: ValueKinds) -> ValueKinds {
        ValueKinds {
            integer: self.integer || other.integer,
            real: self.real || other.real,
            fraction: self.fraction || other.fraction,
            text: self.text || other.text,
        }
    }

    /// Whether these values can include an integer and a real equal to it.
    fn integer_matches_real(self) -> bool {
        self.integer && self.real
    }

    /// The numbers that arithmetic converts these values to: text or a blob
    /// becomes an integer or a real, depending on its characters.
    fn as_numbers(self) -> ValueKinds {
        ValueKinds {
            integer: self.integer || self.text,
            real: self.real || self.text,
            fraction: self.fraction || self.text,
            text: false,
        }
    }
}

/// The type affinity of a column or a CAST, by the rules in
/// <https://sqlite.org/datatype3.html#determination_of_column_affinity>.
enum Affinity {
    Integer,
    Text,
    Blob,
    Real,
    Numeric,
}

/// The affinity of the declared type `declared_type`, in uppercase.
fn affinity(declared_type: &str) -> Affinity {
    let has = |part| declared_type.contains(part);
    if has("INT") {
        Affinity::Integer
    } else if has("CHAR") || has("CLOB") || has("TEXT") {
        Affinity::Text
    } else if declared_type.is_empty() || has("BLOB") {
        Affinity::Blob
    } else if has("REAL") || has("FLOA") || has("DOUB") {
        Affinity::Real
    } else {
        Affinity::Numeric
    }
}

/// The kinds of value that a column with the declared type `declared_type`
/// (in uppercase) of a table that is not STRICT holds. INTEGER and NUMERIC
/// affinity store a real that equals an integer as that integer and keep
/// other reals; REAL affinity stores an integer as a real; TEXT affinity
/// stores numbers as text; BLOB affinity keeps each value as it is. The
/// three numeric affinities keep text that does not look like a number,
/// which arithmetic turns into an integer or a real. The real
/// -9223372036854775808.0, which INTEGER and NUMERIC affinity keep a real
/// although it equals an integer, is left out.
fn declared_type_kinds(declared_type: &str) -> ValueKinds {
    match affinity(declared_type) {
        Affinity::Integer | Affinity::Numeric => ValueKinds::INTEGER
            .union(ValueKinds::FRACTION)
            .union(ValueKinds::TEXT),
        Affinity::Real => ValueKinds::REAL
            .union(ValueKinds::FRACTION)
            .union(ValueKinds::TEXT),
        Affinity::Text => ValueKinds::TEXT,
        Affinity::Blob => ValueKinds {
            integer: true,
            real: true,
            fraction: true,
            text: true,
        },
    }
}

/// The kinds of value that a column with the declared type `declared_type`
/// (in uppercase) of a STRICT table holds: values of that type alone, which
/// is one of INT, INTEGER, REAL, TEXT, BLOB and ANY. A REAL column stores
/// an integer as a real. An ANY column keeps each value as it is.
fn strict_declared_type_kinds(declared_type: &str) -> ValueKinds {
    match declared_type {
        "INT" | "INTEGER" => ValueKinds::INTEGER,
        "REAL" => ValueKinds::REAL.union(ValueKinds::FRACTION),
        "TEXT" | "BLOB" => ValueKinds::TEXT,
        _ => ValueKinds {
            integer: true,
            real: true,
            fraction: true,
            text: true,
        },
    }
}

/// Whether the DISTINCT of `select` keeps every row, because `select` reads
/// one table without joins and a result column that is a plain reference to
/// a column of that table is a unique key of it. Then no two rows compare
/// equal and DISTINCT chooses no value.
fn distinct_reads_a_unique_key(
    sqlite_conn: &rusqlite::Connection,
    select: &Select,
    from: Option<&FromClause>,
    result_columns: &[ResultColumn],
    columns: &[Option<OriginColumn>],
) -> bool {
    let Some(from) = from else {
        return false;
    };
    let SelectTable::Table(table, ..) = from.select.as_ref() else {
        return false;
    };
    if !select.body.compounds.is_empty() || !from.joins.is_empty() {
        return false;
    }
    let table = table.name.as_str().to_ascii_lowercase();
    let reads_a_cte = select.with.as_ref().is_some_and(|with| {
        with.ctes
            .iter()
            .any(|cte| cte.tbl_name.as_str().eq_ignore_ascii_case(&table))
    });
    if reads_a_cte {
        return false;
    }
    let primary_key_columns: i64 = sqlite_conn
        .query_row(
            "SELECT count(*) FROM pragma_table_info(?1) WHERE pk > 0",
            [&table],
            |row| row.get(0),
        )
        .unwrap_or(0);
    if primary_key_columns != 1 {
        return false;
    }
    // Each `*` lists every column of the one table.
    let stars = result_columns
        .iter()
        .filter(|column| !matches!(column, ResultColumn::Expr(..)))
        .count();
    let star_width = match stars {
        0 => 0,
        _ => columns.len().saturating_sub(result_columns.len() - stars) / stars,
    };
    let reads_a_column = result_columns.iter().flat_map(|column| match column {
        ResultColumn::Expr(expr, _) => vec![is_column_reference(expr)],
        ResultColumn::Star | ResultColumn::TableStar(_) => vec![true; star_width],
    });
    reads_a_column.zip(columns).any(|(reads_a_column, column)| {
        reads_a_column
            && column
                .as_ref()
                .is_some_and(|column| column.unique && column.table == table)
    })
}

/// Whether `expr` is a plain reference to a column.
fn is_column_reference(expr: &Expr) -> bool {
    match expr {
        Expr::Id(_) | Expr::Name(_) | Expr::Qualified(..) | Expr::DoublyQualified(..) => true,
        Expr::Parenthesized(exprs) if exprs.len() == 1 => is_column_reference(&exprs[0]),
        _ => false,
    }
}

/// Whether GROUP BY `term` groups by the result column at `position` of
/// `result_columns`, which list no `*`: it names the column's position or
/// alias, has the same text, or names the same column, leaving out the
/// parentheses, COLLATE operators and unary `+` around either, which keep
/// the value.
fn groups_by_result_column(
    scope: &ArmScope,
    term: &Expr,
    result_columns: &[ResultColumn],
    position: usize,
) -> bool {
    let Some(ResultColumn::Expr(expr, alias)) = result_columns.get(position) else {
        return false;
    };
    if let Expr::Literal(Literal::Numeric(number)) = term {
        return number.parse::<usize>() == Ok(position + 1);
    }
    if let (Expr::Id(name), Some(alias)) = (term, alias) {
        if names_alias(scope, name, alias.name()) {
            return true;
        }
    }
    let term = grouped_value(term);
    let expr = grouped_value(expr);
    if term.to_string() == expr.to_string() {
        return true;
    }
    match (term, expr) {
        (Expr::Qualified(term_table, term_column), Expr::Qualified(table, column)) => {
            term_table.as_str().eq_ignore_ascii_case(table.as_str())
                && term_column.as_str().eq_ignore_ascii_case(column.as_str())
        }
        _ => match (column_name(term), column_name(expr)) {
            (Some(term), Some(expr)) => term.eq_ignore_ascii_case(expr),
            _ => false,
        },
    }
}

/// `expr` without the parentheses, COLLATE operators and unary `+` around
/// it, which keep its value.
fn grouped_value(expr: &Expr) -> &Expr {
    match expr {
        Expr::Parenthesized(exprs) if exprs.len() == 1 => grouped_value(&exprs[0]),
        Expr::Collate(operand, _) | Expr::Unary(UnaryOperator::Positive, operand) => {
            grouped_value(operand)
        }
        _ => expr,
    }
}

/// The column name of a column reference, without its table qualifier.
fn column_name(expr: &Expr) -> Option<&str> {
    match expr {
        Expr::Id(name) | Expr::Qualified(_, name) | Expr::DoublyQualified(_, _, name) => {
            Some(name.as_str())
        }
        _ => None,
    }
}

/// A table, table function, FROM subquery or CTE of a FROM clause, as the
/// result columns of the SELECT read it.
struct FromItem {
    /// The name that qualifies its columns, in lowercase: the alias, else
    /// the table name. A subquery without an alias has none.
    name: Option<String>,
    /// Its column names in lowercase, in the order `*` lists them; `None`
    /// when SQLite cannot prepare a SELECT of it alone.
    columns: Option<Vec<String>>,
    /// What the item reads.
    source: ItemSource,
    /// The columns in the USING clause of its join, in lowercase.
    using: Vec<String>,
    /// Whether its join is NATURAL.
    natural: bool,
    /// Whether its join is a RIGHT or FULL JOIN.
    right: bool,
}

/// What a FROM item reads.
enum ItemSource {
    /// A FROM subquery, with the CTEs of the outer SELECT in scope.
    Subquery(Select),
    /// The CTE `name`, defined by `select`, with the CTEs of the outer SELECT
    /// in scope.
    Cte { name: String, select: Select },
    /// A view, defined by `select`.
    View(Select),
    /// A table.
    Table(SelectTable),
    /// A table function or a parenthesized join.
    Other,
}

impl FromItem {
    fn is_named(&self, name: &Name) -> bool {
        self.name
            .as_deref()
            .is_some_and(|own| own.eq_ignore_ascii_case(name.as_str()))
    }

    /// Whether its join merges its column `column` with the column of that
    /// name of an item to its left, where `left` holds the columns of each
    /// item to its left.
    fn merges(&self, column: &str, left: &[&Vec<String>]) -> bool {
        self.using.iter().any(|own| own == column)
            || (self.natural
                && left
                    .iter()
                    .any(|columns| columns.iter().any(|own| own == column)))
    }
}

/// The items of `from`, in order, with the CTEs of `with` in scope. A
/// parenthesized join is one item.
fn from_items(
    sqlite_conn: &rusqlite::Connection,
    with: Option<&With>,
    from: &FromClause,
) -> Vec<FromItem> {
    let tables = std::iter::once((from.select.as_ref(), None)).chain(
        from.joins
            .iter()
            .map(|join| (join.table.as_ref(), Some(join))),
    );
    let mut items = Vec::new();
    for (table, join) in tables {
        let lowercase = |name: &Name| name.as_str().to_ascii_lowercase();
        let alias = |alias: &Option<As>| alias.as_ref().map(|alias| lowercase(alias.name()));
        let (name, source) = match table {
            SelectTable::Select {
                select, alias: as_, ..
            } => (alias(as_), ItemSource::Subquery(with_scope(select, with))),
            SelectTable::Table(qualified, as_, _) => {
                let table_name = lowercase(&qualified.name);
                let cte = with
                    .filter(|_| qualified.namespace.is_none())
                    .and_then(|with| {
                        with.ctes
                            .iter()
                            .find(|cte| lowercase(&cte.tbl_name) == table_name)
                    });
                let source = match cte {
                    Some(cte) => ItemSource::Cte {
                        name: table_name.clone(),
                        select: with_scope(&cte.select, with),
                    },
                    None if is_plain_table(sqlite_conn, with, table) => {
                        ItemSource::Table(table.clone())
                    }
                    None => view_definition(sqlite_conn, &qualified.name)
                        .map_or(ItemSource::Other, ItemSource::View),
                };
                (alias(as_).or(Some(table_name)), source)
            }
            SelectTable::TableCall(qualified, _, as_) => (
                alias(as_).or_else(|| Some(lowercase(&qualified.name))),
                ItemSource::Other,
            ),
            SelectTable::Sub(_, as_) => (alias(as_), ItemSource::Other),
        };
        items.push(FromItem {
            name,
            columns: star_columns(sqlite_conn, with, table),
            source,
            using: match join.and_then(|join| join.constraint.as_ref()) {
                Some(JoinConstraint::Using(names)) => names.iter().map(lowercase).collect(),
                _ => Vec::new(),
            },
            natural: join.is_some_and(|join| {
                matches!(join.operator, JoinOperator::TypedJoin(Some(join_type))
                    if join_type.contains(JoinType::NATURAL))
            }),
            right: join.is_some_and(|join| {
                matches!(join.operator, JoinOperator::TypedJoin(Some(join_type))
                    if join_type.contains(JoinType::RIGHT))
            }),
        });
    }
    items
}

/// The SELECT that defines the view `name`; `None` when no view or more
/// than one object of any schema has that name.
fn view_definition(sqlite_conn: &rusqlite::Connection, name: &Name) -> Option<Select> {
    let schema: String = sqlite_conn
        .query_row(
            "SELECT schema FROM pragma_table_list WHERE name = ?1 COLLATE NOCASE \
             GROUP BY name HAVING count(*) = 1 AND type = 'view'",
            [name.as_str()],
            |row| row.get(0),
        )
        .ok()?;
    let sql: String = sqlite_conn
        .query_row(
            &format!(
                "SELECT sql FROM \"{}\".sqlite_schema WHERE type = 'view' \
                 AND name = ?1 COLLATE NOCASE",
                schema.replace('"', "\"\"")
            ),
            [name.as_str()],
            |row| row.get(0),
        )
        .ok()?;
    let mut parser = turso_parser::parser::Parser::new(sql.as_bytes());
    match parser.next()?.ok()? {
        Cmd::Stmt(Stmt::CreateView { select, .. }) => Some(select),
        _ => None,
    }
}

/// Per column of the FROM item `item`, how to compare it when the FROM
/// subquery, CTE or view chose its value; empty for another item. `open_ctes`
/// names the CTEs whose definitions are being read, so that a recursive CTE
/// is read once. `definitions` holds the columns of views, CTEs and
/// subqueries read so far.
fn chosen_item_columns(
    sqlite_conn: &rusqlite::Connection,
    item: &FromItem,
    open_ctes: &mut Vec<String>,
    definitions: &DefinitionColumns,
) -> Vec<Option<ChosenValue>> {
    match &item.source {
        ItemSource::Subquery(select) | ItemSource::View(select) => chosen_columns(
            sqlite_conn,
            &select.to_string(),
            select,
            open_ctes,
            definitions,
        ),
        ItemSource::Cte { name, select } if !open_ctes.contains(name) => {
            open_ctes.push(name.clone());
            let chosen = chosen_columns(
                sqlite_conn,
                &select.to_string(),
                select,
                open_ctes,
                definitions,
            );
            open_ctes.pop();
            chosen
        }
        _ => Vec::new(),
    }
}

/// The column names, in lowercase, of `SELECT * FROM table` with the CTEs
/// of `with` in scope; `None` when SQLite cannot prepare it.
fn star_columns(
    sqlite_conn: &rusqlite::Connection,
    with: Option<&With>,
    table: &SelectTable,
) -> Option<Vec<String>> {
    let sql = one_column_select(with, ResultColumn::Star, Some(from_table(table)));
    let prepared = sqlite_conn.prepare(&sql).ok()?;
    Some(
        prepared
            .column_names()
            .into_iter()
            .map(str::to_ascii_lowercase)
            .collect(),
    )
}

/// The text of `SELECT column FROM from`, with the CTEs of `with` in scope.
fn one_column_select(
    with: Option<&With>,
    column: ResultColumn,
    from: Option<FromClause>,
) -> String {
    Select {
        with: with.cloned(),
        body: SelectBody {
            select: OneSelect::Select {
                distinctness: None,
                columns: vec![column],
                from,
                where_clause: None,
                group_by: None,
                window_clause: Vec::new(),
            },
            compounds: Vec::new(),
        },
        order_by: Vec::new(),
        limit: None,
    }
    .to_string()
}

/// A FROM clause that reads `table` alone.
fn from_table(table: &SelectTable) -> FromClause {
    FromClause {
        select: Box::new(table.clone()),
        joins: Vec::new(),
    }
}

/// Per result column of `result_columns`, which read `items`, the chosen
/// value of the subquery or CTE column that it reads, where `chosen` holds
/// the chosen columns of each item; `None` for a column that reads a table
/// or no column. Empty where SQLite could not list the columns of a `*`.
fn read_columns(
    result_columns: &[ResultColumn],
    items: &[FromItem],
    chosen: &[Vec<Option<ChosenValue>>],
) -> Vec<Option<ChosenValue>> {
    let chosen_at = |item: usize, index: usize| chosen[item].get(index).copied().flatten();
    list_result_columns(result_columns, items)
        .unwrap_or_default()
        .into_iter()
        .map(|listed| match listed {
            ListedColumn::Expr(ResultColumn::Expr(expr, _)) => read_column(expr, items, &chosen_at),
            ListedColumn::Expr(_) => None,
            ListedColumn::ItemColumn { item, index } => chosen_at(item, index),
            ListedColumn::RightJoinColumn(_) => None,
        })
        .collect()
}

/// The chosen value, as `chosen_at` gives it by item and column position,
/// of the subquery or CTE column of `items` that the result column `expr`
/// reads, as `resolve_column` finds it.
fn read_column(
    expr: &Expr,
    items: &[FromItem],
    chosen_at: &impl Fn(usize, usize) -> Option<ChosenValue>,
) -> Option<ChosenValue> {
    match expr {
        Expr::Parenthesized(exprs) if exprs.len() == 1 => read_column(&exprs[0], items, chosen_at),
        _ => {
            let (item, index) = resolve_column(items, expr)?;
            chosen_at(item, index)
        }
    }
}

/// The FROM item of `items` and the position in it of the column that the
/// column reference `expr` reads. A qualified reference reads the item with
/// that name. An unqualified one reads the only item that has the column,
/// or, when USING or NATURAL joins merge the column of every other such
/// item into it, the leftmost such item, as SQLite does for an INNER or
/// LEFT JOIN. `None` when the oracle cannot find the column, when the name
/// is a column of several items that no join merges, and when a RIGHT or
/// FULL JOIN merges the column: SQLite then reads the right item or the
/// coalesce of both items.
fn resolve_column(items: &[FromItem], expr: &Expr) -> Option<(usize, usize)> {
    let column_index = |item: &FromItem, column: &Name| {
        item.columns
            .as_ref()?
            .iter()
            .position(|own| own.eq_ignore_ascii_case(column.as_str()))
    };
    match expr {
        Expr::Id(column) | Expr::Name(column) => {
            let item_columns = items
                .iter()
                .map(|item| item.columns.as_ref())
                .collect::<Option<Vec<_>>>()?;
            let lowercase = column.as_str().to_ascii_lowercase();
            let mut found = items
                .iter()
                .enumerate()
                .filter_map(|(position, item)| Some((position, column_index(item, column)?)));
            let first = found.next()?;
            for (position, _) in found {
                let item = &items[position];
                if item.right || !item.merges(&lowercase, &item_columns[..position]) {
                    return None;
                }
            }
            Some(first)
        }
        Expr::Qualified(table, column) => {
            let position = items.iter().position(|item| item.is_named(table))?;
            Some((position, column_index(&items[position], column)?))
        }
        _ => None,
    }
}

/// `select` with the CTEs of `with` in scope, so that SQLite can prepare it
/// alone. A SELECT with its own WITH clause keeps it.
fn with_scope(select: &Select, with: Option<&With>) -> Select {
    let mut select = select.clone();
    if select.with.is_none() {
        select.with = with.cloned();
    }
    select
}

/// The lowercase `name(` of every function that sql_gen or sql_gen_prop defines
/// as non-deterministic. A call to one can return a different value on each
/// run of the same statement, so `check_reexecution` skips a statement that
/// contains one. The list is read from the generators' function definitions so
/// that a new non-deterministic function needs no edit here.
/// The date and time functions are defined as deterministic. They depend on the
/// clock only with the argument 'now', and no generator writes that literal or
/// the CURRENT_TIME, CURRENT_DATE and CURRENT_TIMESTAMP keywords.
fn nondeterministic_call_prefixes() -> &'static [String] {
    static PREFIXES: OnceLock<Vec<String>> = OnceLock::new();
    PREFIXES.get_or_init(|| {
        let prop_registry = sql_gen_prop::function::builtin_functions();
        let prop_names = prop_registry
            .all()
            .iter()
            .filter(|function| !function.is_deterministic)
            .map(|function| function.name);
        sql_gen::functions::scalar_functions()
            .chain(sql_gen::functions::aggregate_functions())
            .filter(|function| !function.is_deterministic)
            .map(|function| function.name)
            .chain(prop_names)
            .map(|name| format!("{}(", name.to_ascii_lowercase()))
            .collect()
    })
}

/// Run a SELECT on one prepared statement, stop after a few rows, reset the
/// statement and run it to the end again. Do this twice. Every complete run must
/// return the rows of the first run: the same sequence when the ORDER BY covers
/// every result column, otherwise the same multiset.
fn check_reexecution(
    turso_conn: &Arc<turso_core::Connection>,
    stmt: &GeneratedStatement,
    first_run: &ResultSet,
) -> OracleResult {
    if is_nondeterministic(&stmt.sql) {
        return OracleResult::Pass;
    }
    let ordered = parse_select(&stmt.sql).is_some_and(|select| order_by_is_total(&select));
    let mut prepared = match turso_conn.prepare(&stmt.sql) {
        Ok(prepared) => prepared,
        Err(error) => {
            return OracleResult::Fail(format!(
                "Turso prepared the statement once but not again:\n  SQL: {stmt}\n  Error: {error}"
            ));
        }
    };
    let column_count = prepared.num_columns();
    for attempt in 0..2u64 {
        // The number of rows read before the reset is derived from the
        // statement text, so that a failing seed reproduces.
        let rows_before_reset =
            (sql_hash(&format!("{attempt}:{}", stmt.sql)) % (first_run.len() as u64 + 2)) as usize;
        let rerun = match run_partially_then_fully(&mut prepared, rows_before_reset, column_count) {
            Ok(rerun) => rerun,
            Err(error) => {
                return OracleResult::Fail(format!(
                    "Re-executing after a reset failed (attempt {attempt}, reset after {rows_before_reset} rows):\n  SQL: {stmt}\n  Error: {error}"
                ));
            }
        };
        let same = if ordered {
            rerun.rows() == first_run.rows()
        } else {
            diff_result_sets(&rerun, first_run).is_empty()
        };
        if !same {
            let compared = if ordered {
                "sequence compared"
            } else {
                "multiset compared"
            };
            return OracleResult::Fail(format!(
                "Re-execution after a reset returned different rows (attempt {attempt}, reset after {rows_before_reset} rows, {compared}):\n  SQL: {stmt}\n  First run: {} rows\n  Rerun: {} rows\n{}",
                first_run.len(),
                rerun.len(),
                diff_result_sets(&rerun, first_run).describe("Rerun", "First run", 20),
            ));
        }
    }
    OracleResult::Pass
}

fn is_nondeterministic(sql: &str) -> bool {
    let lower = sql.to_ascii_lowercase();
    nondeterministic_call_prefixes()
        .iter()
        .any(|prefix| lower.contains(prefix.as_str()))
}

fn parse_select(sql: &str) -> Option<Select> {
    let mut parser = turso_parser::parser::Parser::new(sql.as_bytes());
    match parser.next()?.ok()? {
        Cmd::Stmt(Stmt::Select(select)) => Some(select),
        _ => None,
    }
}

/// Whether the ORDER BY fixes the order of the result completely. That holds
/// when every result column appears as an ORDER BY term (by position or by
/// identical text). Two rows can still tie and differ, for example 'a' and 'A'
/// under NOCASE, or 1 and 1.0. Their order is not fixed by SQL, but the same
/// prepared statement runs the same plan each time, so `check_reexecution`
/// still compares such results as sequences.
/// A `*` column, a compound SELECT, or a missing ORDER BY is not total.
fn order_by_is_total(select: &Select) -> bool {
    if select.order_by.is_empty() || !select.body.compounds.is_empty() {
        return false;
    }
    let OneSelect::Select { columns, .. } = &select.body.select else {
        return false;
    };
    let mut result_columns = Vec::new();
    for column in columns {
        match column {
            ResultColumn::Expr(expr, _) => result_columns.push(expr.to_string()),
            _ => return false,
        }
    }
    let mut covered = vec![false; result_columns.len()];
    for term in &select.order_by {
        match term.expr.as_ref() {
            Expr::Literal(Literal::Numeric(n)) => {
                if let Ok(position) = n.parse::<usize>() {
                    if (1..=covered.len()).contains(&position) {
                        covered[position - 1] = true;
                    }
                }
            }
            expr => {
                let text = expr.to_string();
                for (i, column) in result_columns.iter().enumerate() {
                    if *column == text {
                        covered[i] = true;
                    }
                }
            }
        }
    }
    covered.iter().all(|c| *c)
}

/// Read up to `rows_before_reset` rows, reset the statement, and return every
/// row of a complete run.
fn run_partially_then_fully(
    prepared: &mut turso_core::Statement,
    rows_before_reset: usize,
    column_count: usize,
) -> Result<ResultSet, String> {
    for _ in 0..rows_before_reset {
        let row = prepared
            .run_one_step_blocking(|| Ok(()), || Ok(()))
            .map_err(|error| error.to_string())?;
        if row.is_none() {
            break;
        }
    }
    prepared.reset().map_err(|error| error.to_string())?;
    let mut rows = Vec::new();
    prepared
        .run_with_row_callback(|row| {
            rows.push(Row(row
                .get_values()
                .map(|value| DifferentialOracle::convert_turso_value(value.clone()))
                .collect()));
            Ok(())
        })
        .map_err(|error| error.to_string())?;
    ResultSet::new(column_count, rows).map_err(|error| error.to_string())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use turso_core::{ConnectOpts, SessionRole};
    use turso_sqlite::SqliteDialect;

    use core::f64;

    use super::*;
    use crate::memory::MemorySimIO;
    use sql_gen::{ColumnDef, DataType, SchemaBuilder, Table};
    use turso_core::Database;

    #[test]
    fn test_query_value_equality() {
        assert_eq!(QueryValue::Null, QueryValue::Null);
        assert_eq!(QueryValue::Integer(42), QueryValue::Integer(42));
        assert_ne!(QueryValue::Integer(42), QueryValue::Integer(43));
        assert_eq!(
            QueryValue::Text("hello".into()),
            QueryValue::Text("hello".into())
        );
        assert_eq!(
            QueryValue::Real(f64::consts::PI),
            QueryValue::Real(f64::consts::PI)
        );
    }

    #[test]
    fn test_oracle_result() {
        assert!(OracleResult::Pass.is_pass());
        assert!(!OracleResult::Pass.is_fail());
        assert!(!OracleResult::Pass.is_skipped());
        assert!(!OracleResult::Pass.is_warning());
        assert!(OracleResult::PassWithUnnestingInvariant.is_pass());

        assert!(OracleResult::Skipped("test".into()).is_skipped());
        assert!(!OracleResult::Skipped("test".into()).is_pass());
        assert!(!OracleResult::Skipped("test".into()).is_fail());
        assert!(!OracleResult::Skipped("test".into()).is_warning());

        assert!(OracleResult::Warning("test".into()).is_warning());
        assert!(!OracleResult::Warning("test".into()).is_pass());
        assert!(!OracleResult::Warning("test".into()).is_fail());

        assert!(OracleResult::Fail("test".into()).is_fail());
        assert!(!OracleResult::Fail("test".into()).is_pass());
        assert!(!OracleResult::Fail("test".into()).is_warning());
    }

    #[test]
    fn test_nondet_warning_is_structured_and_reasoned() {
        let stmt = GeneratedStatement {
            sql: "SELECT 1 LIMIT 1".to_string(),
            is_ddl: false,
            mutates_data: false,
            has_unordered_limit: true,
            unordered_limit_reason: Some("limit_order_by_scalar_subquery".to_string()),
            check_unnesting_invariant: false,
            written_table: None,
        };
        let turso =
            QueryResult::Rows(ResultSet::new(1, vec![Row(vec![QueryValue::Integer(1)])]).unwrap());
        let sqlite =
            QueryResult::Rows(ResultSet::new(1, vec![Row(vec![QueryValue::Integer(2)])]).unwrap());

        let oracle = DifferentialOracle;
        let res = oracle.check(&stmt, &turso, &sqlite);
        match res {
            OracleResult::Warning(msg) => {
                assert!(msg.contains("NONDET_LIMIT_WARNING"));
                assert!(msg.contains("reason=limit_order_by_scalar_subquery"));
                assert!(msg.contains("kind=row_set_mismatch"));
                assert!(msg.contains("sql_hash="));
                assert!(msg.contains("SQL(prefix): SELECT 1 LIMIT 1"));
            }
            other => panic!("expected warning, got {other:?}"),
        }
    }

    #[test]
    fn empty_result_schema_normalization_is_ddl_only() {
        let empty_rows = || QueryResult::Rows(ResultSet::new(1, Vec::new()).unwrap());
        let mut stmt = GeneratedStatement {
            sql: "ALTER TABLE t ADD COLUMN b TEXT".to_string(),
            is_ddl: true,
            mutates_data: false,
            has_unordered_limit: false,
            unordered_limit_reason: None,
            check_unnesting_invariant: false,
            written_table: None,
        };
        let oracle = DifferentialOracle;

        assert!(
            oracle
                .check(&stmt, &QueryResult::Ok, &empty_rows())
                .is_pass()
        );
        assert!(
            oracle
                .check(&stmt, &empty_rows(), &QueryResult::Ok)
                .is_pass()
        );

        stmt.sql = "SELECT b FROM t WHERE 0".to_string();
        stmt.is_ddl = false;
        assert!(
            oracle
                .check(&stmt, &QueryResult::Ok, &empty_rows())
                .is_fail()
        );
        assert!(
            oracle
                .check(&stmt, &empty_rows(), &QueryResult::Ok)
                .is_fail()
        );
    }

    #[test]
    fn test_check_differential_fails_on_hidden_table_state_mismatch() {
        let io = Arc::new(MemorySimIO::new(123));
        let turso_db = Database::open_file_with_flags(
            io,
            "oracle-state-mismatch.db",
            turso_core::OpenFlags::default(),
            turso_core::DatabaseOpts::new(),
            None,
            Arc::new(SqliteDialect),
        )
        .unwrap();
        let turso_conn = turso_db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        let sqlite_conn = rusqlite::Connection::open_in_memory().unwrap();

        let schema = SchemaBuilder::new()
            .table(Table::new(
                "t",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("v", DataType::Integer),
                ],
            ))
            .build();

        for sql in [
            "CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)",
            "INSERT INTO t VALUES (1, 10)",
        ] {
            assert!(matches!(
                DifferentialOracle::execute_turso(&turso_conn, sql),
                QueryResult::Ok
            ));
            assert!(matches!(
                DifferentialOracle::execute_sqlite(&sqlite_conn, sql),
                QueryResult::Ok
            ));
        }

        assert!(matches!(
            DifferentialOracle::execute_turso(&turso_conn, "UPDATE t SET v = 11 WHERE id = 1"),
            QueryResult::Ok
        ));

        let stmt = GeneratedStatement {
            sql: "UPDATE t SET v = v WHERE id = 999".to_string(),
            is_ddl: false,
            mutates_data: true,
            has_unordered_limit: false,
            unordered_limit_reason: None,
            check_unnesting_invariant: false,
            written_table: None,
        };

        let result = check_differential(
            &turso_conn,
            &sqlite_conn,
            &schema,
            &stmt,
            true,
            HiddenRowids::Compare,
        );
        assert!(
            result.is_fail(),
            "post-DML state verification should catch hidden row mismatches"
        );
    }

    /// A Turso connection and a SQLite connection, each on an empty database.
    fn engine_pair(name: &str) -> (Arc<turso_core::Connection>, rusqlite::Connection) {
        let io = Arc::new(MemorySimIO::new(123));
        let turso_db = Database::open_file_with_flags(
            io,
            name,
            turso_core::OpenFlags::default(),
            turso_core::DatabaseOpts::new(),
            None,
            Arc::new(SqliteDialect),
        )
        .unwrap();
        let turso_conn = turso_db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        (turso_conn, rusqlite::Connection::open_in_memory().unwrap())
    }

    fn select_stmt(sql: &str) -> GeneratedStatement {
        GeneratedStatement {
            sql: sql.to_string(),
            is_ddl: false,
            mutates_data: false,
            has_unordered_limit: false,
            unordered_limit_reason: None,
            check_unnesting_invariant: false,
            written_table: None,
        }
    }

    #[test]
    fn ignored_hidden_rowids_compare_rows_as_multisets() {
        let (turso_conn, sqlite_conn) = engine_pair("oracle-hidden-rowids.db");
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "p",
                vec![ColumnDef::new("id", DataType::Integer).primary_key()],
            ))
            .table(Table::new(
                "c",
                vec![ColumnDef::new("x", DataType::Integer)],
            ))
            .build();
        // Foreign keys are off, so that the orphan row below can be written.
        let setup = [
            "PRAGMA foreign_keys = OFF",
            "CREATE TABLE p(id INTEGER PRIMARY KEY)",
            "CREATE TABLE c(x INTEGER REFERENCES p(id))",
        ];
        for sql in setup {
            DifferentialOracle::execute_turso(&turso_conn, sql);
            DifferentialOracle::execute_sqlite(&sqlite_conn, sql);
        }
        // The same orphan row, under another rowid in each engine.
        DifferentialOracle::execute_turso(&turso_conn, "INSERT INTO c(rowid, x) VALUES (5, 1)");
        DifferentialOracle::execute_sqlite(&sqlite_conn, "INSERT INTO c(rowid, x) VALUES (1, 1)");
        let write = GeneratedStatement {
            sql: "DELETE FROM c WHERE 0".to_string(),
            is_ddl: false,
            mutates_data: true,
            has_unordered_limit: false,
            unordered_limit_reason: None,
            check_unnesting_invariant: false,
            written_table: None,
        };
        let check =
            |rowids| check_differential(&turso_conn, &sqlite_conn, &schema, &write, false, rowids);
        assert!(check(HiddenRowids::Compare).is_fail());
        assert!(check(HiddenRowids::Ignore).is_pass());
        let violations_differ =
            |rowids| foreign_key_violations_differ(&turso_conn, &sqlite_conn, rowids).is_some();
        assert!(violations_differ(HiddenRowids::Compare));
        assert!(!violations_differ(HiddenRowids::Ignore));
    }

    #[test]
    fn a_foreign_key_mismatch_leaves_the_other_tables_checked() {
        let (turso_conn, sqlite_conn) = engine_pair("oracle-fk-mismatch.db");
        // The key of `c` loses its unique parent key, so the check of the
        // whole database fails on both engines. Foreign keys are off, so
        // that the orphan row below can be written.
        let setup = [
            "PRAGMA foreign_keys = OFF",
            "CREATE TABLE p(a INTEGER)",
            "CREATE UNIQUE INDEX pa ON p(a)",
            "CREATE TABLE c(x INTEGER REFERENCES p(a))",
            "DROP INDEX pa",
            "CREATE TABLE q(id INTEGER PRIMARY KEY)",
            "CREATE TABLE d(y INTEGER REFERENCES q(id))",
        ];
        for sql in setup {
            DifferentialOracle::execute_turso(&turso_conn, sql);
            DifferentialOracle::execute_sqlite(&sqlite_conn, sql);
        }
        assert!(
            foreign_key_violations_differ(&turso_conn, &sqlite_conn, HiddenRowids::Compare)
                .is_none()
        );

        // An orphan row in `d`, which only Turso has.
        DifferentialOracle::execute_turso(&turso_conn, "INSERT INTO d VALUES (1)");
        let diff = foreign_key_violations_differ(&turso_conn, &sqlite_conn, HiddenRowids::Compare);
        assert!(
            diff.as_deref()
                .is_some_and(|diff| diff.contains("foreign_key_check(\"d\")")),
            "{diff:?}"
        );
    }

    #[test]
    fn the_tables_that_drop_table_changes_are_compared() {
        let (turso_conn, sqlite_conn) = engine_pair("oracle-drop-table-actions.db");
        // The child's ON DELETE action differs, so DROP TABLE p, which first
        // deletes the rows of `p`, changes `q` differently in each engine.
        // `p` comes first in the schema, so a comparison that used the
        // schema from before the statement would stop at the missing `p`.
        let setup = |action: &str| {
            [
                "PRAGMA foreign_keys = ON".to_string(),
                "CREATE TABLE p(id INTEGER PRIMARY KEY)".to_string(),
                format!(
                    "CREATE TABLE q(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES p(id) ON DELETE {action})"
                ),
                "INSERT INTO p VALUES (1)".to_string(),
                "INSERT INTO q VALUES (1, 1)".to_string(),
            ]
        };
        for sql in setup("CASCADE") {
            assert!(!DifferentialOracle::execute_turso(&turso_conn, &sql).is_error());
        }
        for sql in setup("SET NULL") {
            assert!(!DifferentialOracle::execute_sqlite(&sqlite_conn, &sql).is_error());
        }
        let schema =
            SchemaIntrospector::from_sqlite_with_attached(&sqlite_conn, Keys::Read).unwrap();
        // What the generator makes of a DROP TABLE in foreign key mode.
        let drop_table = GeneratedStatement {
            is_ddl: true,
            mutates_data: true,
            ..select_stmt("DROP TABLE p")
        };

        let result = check_differential(
            &turso_conn,
            &sqlite_conn,
            &schema,
            &drop_table,
            false,
            HiddenRowids::Compare,
        );
        match result {
            OracleResult::Fail(msg) => assert!(
                msg.contains("Post-DML table snapshot mismatch for q"),
                "{msg}"
            ),
            other => panic!("expected a snapshot mismatch for q, got {other:?}"),
        }
    }

    /// SQLite returns the bytes of a surrogate code point. Turso returns
    /// U+FFFD. The oracle reports this as a warning
    /// (see `format_invalid_utf8_warning`), both for a result row and for a
    /// table snapshot after a write.
    #[test]
    fn sqlite_invalid_utf8_text_is_a_warning() {
        let (turso_conn, sqlite_conn) = engine_pair("oracle-invalid-utf8.db");
        let create = "CREATE TABLE t (id INTEGER PRIMARY KEY, x TEXT)";
        assert!(!DifferentialOracle::execute_turso(&turso_conn, create).is_error());
        assert!(!DifferentialOracle::execute_sqlite(&sqlite_conn, create).is_error());

        let empty_schema = SchemaBuilder::new().build();
        let result = check_differential(
            &turso_conn,
            &sqlite_conn,
            &empty_schema,
            &select_stmt("SELECT char(55296)"),
            false,
            HiddenRowids::Compare,
        );
        match result {
            OracleResult::Warning(msg) => {
                assert!(msg.contains("SQLITE_INVALID_UTF8_WARNING kind=row_set_mismatch"))
            }
            other => panic!("expected warning, got {other:?}"),
        }

        let schema = SchemaIntrospector::from_turso_with_attached(&turso_conn, Keys::Read).unwrap();
        let insert = GeneratedStatement {
            mutates_data: true,
            ..select_stmt("INSERT INTO t VALUES (1, char(55296))")
        };
        let result = check_differential(
            &turso_conn,
            &sqlite_conn,
            &schema,
            &insert,
            false,
            HiddenRowids::Compare,
        );
        match result {
            OracleResult::Warning(msg) => assert!(
                msg.contains("SQLITE_INVALID_UTF8_WARNING kind=snapshot_mismatch table=t"),
                "{msg}"
            ),
            other => panic!("expected warning, got {other:?}"),
        }
    }

    /// The warning covers only the bad text. `random()` and a row that only
    /// Turso has stand in for a Turso bug next to such text: each is still a
    /// failure, also when the bad text is in RETURNING.
    #[test]
    fn invalid_utf8_text_does_not_hide_other_mismatches() {
        let (turso_conn, sqlite_conn) = engine_pair("oracle-invalid-utf8-other.db");
        for sql in [
            "CREATE TABLE t (id INTEGER PRIMARY KEY, x TEXT, n INT)",
            "CREATE TABLE u (id INTEGER PRIMARY KEY, n INT)",
            "INSERT INTO t VALUES (1, char(55296), 0)",
        ] {
            assert!(!DifferentialOracle::execute_turso(&turso_conn, sql).is_error());
            assert!(!DifferentialOracle::execute_sqlite(&sqlite_conn, sql).is_error());
        }
        let only_turso = "INSERT INTO t VALUES (2, 'a', 5)";
        assert!(!DifferentialOracle::execute_turso(&turso_conn, only_turso).is_error());
        let schema = SchemaIntrospector::from_turso_with_attached(&turso_conn, Keys::Read).unwrap();

        for sql in ["SELECT char(55296), random()", "SELECT * FROM t"] {
            let result = check_differential(
                &turso_conn,
                &sqlite_conn,
                &schema,
                &select_stmt(sql),
                false,
                HiddenRowids::Compare,
            );
            assert!(result.is_fail(), "{sql}: {result:?}");
        }

        let delete = "DELETE FROM t WHERE id = 2";
        assert!(!DifferentialOracle::execute_turso(&turso_conn, delete).is_error());
        let returning = GeneratedStatement {
            mutates_data: true,
            ..select_stmt("INSERT INTO u VALUES (1, random()) RETURNING char(55296)")
        };
        let result = check_differential(
            &turso_conn,
            &sqlite_conn,
            &schema,
            &returning,
            false,
            HiddenRowids::Compare,
        );
        match result {
            OracleResult::Fail(msg) => assert!(
                msg.contains("Post-DML table snapshot mismatch for u"),
                "{msg}"
            ),
            other => panic!("expected failure, got {other:?}"),
        }
    }

    fn chosen(collation: ChosenValueCollation, integer_matches_real: bool) -> Option<ChosenValue> {
        Some(ChosenValue {
            collation,
            integer_matches_real,
        })
    }

    /// DISTINCT keeps one member of each class of equal values and SQL leaves
    /// open which one. Here Turso reads the rows through an ephemeral index
    /// and SQLite in rowid order, so they keep different members of the RTRIM
    /// class {'x', 'x  '} and, in a column without type affinity, of the
    /// class {2, 2.0}. That is not a mismatch, but keeping one row too many
    /// still is.
    #[test]
    fn distinct_may_keep_any_member_of_a_class_of_equal_values() {
        let (turso_conn, sqlite_conn) = engine_pair("oracle-chosen-values.db");
        for sql in [
            "CREATE TABLE p (id INTEGER PRIMARY KEY, rtrim_key TEXT COLLATE RTRIM, \
             plain_key TEXT, mix_num BLOB, real_num REAL)",
            "CREATE TABLE q (id INTEGER PRIMARY KEY)",
            "INSERT INTO p VALUES (1, 'x', 'a', 2, 1), (2, 'x  ', 'A', 2.0, 1)",
            "INSERT INTO q VALUES (1)",
        ] {
            assert!(!DifferentialOracle::execute_turso(&turso_conn, sql).is_error());
            assert!(!DifferentialOracle::execute_sqlite(&sqlite_conn, sql).is_error());
        }
        let schema = SchemaBuilder::new().build();

        let stmt = select_stmt(
            "SELECT DISTINCT p.rtrim_key, p.mix_num FROM q LEFT JOIN p ON 1 <= p.plain_key",
        );
        let turso_rows = DifferentialOracle::execute_turso(&turso_conn, &stmt.sql);
        let sqlite_rows = DifferentialOracle::execute_sqlite(&sqlite_conn, &stmt.sql);
        assert!(
            DifferentialOracle
                .check(&stmt, &turso_rows, &sqlite_rows)
                .is_fail(),
            "the engines should keep different members, or this test checks nothing: \
             Turso {turso_rows:?}, SQLite {sqlite_rows:?}"
        );
        let result = check_differential(
            &turso_conn,
            &sqlite_conn,
            &schema,
            &stmt,
            false,
            HiddenRowids::Compare,
        );
        assert!(result.is_pass(), "{result:?}");

        use ChosenValueCollation::{Binary, RTrim};
        assert_eq!(
            chosen_value_columns(
                &sqlite_conn,
                "SELECT DISTINCT rtrim_key, plain_key, mix_num, real_num, rtrim_key || '' FROM p"
            ),
            [
                chosen(RTrim, false),
                chosen(Binary, false),
                chosen(Binary, true),
                chosen(Binary, false),
                chosen(Binary, false),
            ]
        );
        assert_eq!(
            chosen_value_columns(&sqlite_conn, "SELECT rtrim_key FROM p"),
            [None]
        );

        let rtrim = [chosen(RTrim, false)];
        let stmt = select_stmt("SELECT DISTINCT rtrim_key FROM p");
        assert!(
            DifferentialOracle
                .check_with_chosen_values(
                    &stmt,
                    &text_rows(&["x", "x  "]),
                    &text_rows(&["x"]),
                    &rtrim
                )
                .is_fail()
        );
    }

    /// Only the result columns that DISTINCT, GROUP BY or a deduplicating
    /// compound operator chooses compare up to their collation, whatever
    /// words the SQL text contains. The engines hold different rows that
    /// compare equal, and no query here chooses between them.
    #[test]
    fn a_query_that_chooses_no_value_compares_exactly() {
        let (turso_conn, sqlite_conn) = engine_pair("oracle-no-chosen-values.db");
        let create = "CREATE TABLE t (id INTEGER PRIMARY KEY, a, \
                      b TEXT COLLATE NOCASE, r TEXT COLLATE RTRIM)";
        for (conn_sql, sqlite_sql) in [
            (create, create),
            (
                "INSERT INTO t VALUES (1, 2, 'a', 'x')",
                "INSERT INTO t VALUES (1, 2.0, 'A', 'x   ')",
            ),
        ] {
            assert!(!DifferentialOracle::execute_turso(&turso_conn, conn_sql).is_error());
            assert!(!DifferentialOracle::execute_sqlite(&sqlite_conn, sqlite_sql).is_error());
        }
        let schema = SchemaBuilder::new().build();
        for sql in [
            "SELECT a, b, r FROM t",
            "SELECT a, b, r FROM t UNION ALL SELECT 9, 'z', 'z'",
            "SELECT a, b, r FROM t WHERE id NOT IN (SELECT DISTINCT 5)",
            "SELECT a, b, r FROM t WHERE a IN (SELECT DISTINCT a FROM t)",
            "SELECT a, b, r FROM t WHERE 'group by' <> 'except'",
            "SELECT DISTINCT id, a, b, r FROM t",
            "SELECT id, a, b, r FROM t GROUP BY id",
        ] {
            let result = check_differential(
                &turso_conn,
                &sqlite_conn,
                &schema,
                &select_stmt(sql),
                false,
                HiddenRowids::Compare,
            );
            assert!(result.is_fail(), "{sql}: {result:?}");
        }
    }

    /// The constructs that choose a value relax only the columns they choose,
    /// also when they sit in a FROM subquery or a CTE that the top-level
    /// SELECT reads, or in one arm of a UNION ALL.
    #[test]
    fn chosen_columns_follow_the_construct_that_chooses_them() {
        let (_, sqlite_conn) = engine_pair("oracle-chosen-columns.db");
        sqlite_conn
            .execute_batch(
                "CREATE TABLE t (id INTEGER PRIMARY KEY, a, \
                 b TEXT COLLATE NOCASE, r TEXT COLLATE RTRIM);\
                 CREATE TABLE u (id INTEGER PRIMARY KEY, b TEXT COLLATE NOCASE);",
            )
            .unwrap();
        use ChosenValueCollation::{Binary, NoCase, RTrim};
        for (sql, expected) in [
            (
                "SELECT a, b, r FROM t GROUP BY b",
                vec![None, chosen(NoCase, false), None],
            ),
            (
                "SELECT t.b, r FROM t GROUP BY 2",
                vec![None, chosen(RTrim, false)],
            ),
            (
                "SELECT r AS key, a FROM t GROUP BY key",
                vec![chosen(RTrim, false), None],
            ),
            (
                "SELECT a, b FROM t EXCEPT SELECT a, b FROM t WHERE id = 1",
                vec![chosen(Binary, true), chosen(NoCase, false)],
            ),
            (
                "SELECT DISTINCT b FROM t UNION ALL SELECT DISTINCT b FROM u",
                vec![chosen(NoCase, false)],
            ),
            (
                "SELECT r, a FROM (SELECT DISTINCT r, 1 AS a FROM t)",
                vec![chosen(RTrim, false), chosen(Binary, false)],
            ),
            (
                "WITH c AS (SELECT b FROM t GROUP BY b) SELECT a, c.b FROM c JOIN t USING (b)",
                vec![None, chosen(NoCase, false)],
            ),
            (
                "WITH c AS (SELECT r FROM t) SELECT r FROM c WHERE r IN (SELECT DISTINCT r FROM t)",
                vec![None],
            ),
            ("SELECT DISTINCT id, b FROM t", vec![None, None]),
            (
                "SELECT DISTINCT t.id, u.b FROM t JOIN u USING (id)",
                vec![chosen(Binary, false), chosen(NoCase, false)],
            ),
        ] {
            assert_eq!(chosen_value_columns(&sqlite_conn, sql), expected, "{sql}");
        }
    }

    /// DISTINCT and GROUP BY in one arm of a compound compare the arm's own
    /// values, with the collation of the arm's own expressions, not with the
    /// collation of the compound. Here the compound column has NOCASE from
    /// n, but GROUP BY n COLLATE BINARY keeps 'a' and 'A' apart, so Turso
    /// must return both.
    #[test]
    fn distinct_and_group_by_in_a_compound_arm_use_the_arms_collation() {
        let (_, sqlite_conn) = engine_pair("oracle-compound-arm-collation.db");
        sqlite_conn
            .execute_batch(
                "CREATE TABLE t (id INTEGER PRIMARY KEY, n TEXT COLLATE NOCASE, plain TEXT);\
                 INSERT INTO t VALUES (1, 'a', 'a'), (2, 'A', 'A');",
            )
            .unwrap();
        use ChosenValueCollation::{Binary, NoCase};
        let grouped = "SELECT n FROM t GROUP BY n COLLATE BINARY UNION ALL SELECT 'z'";
        for (sql, expected) in [
            (grouped, vec![None]),
            (
                "SELECT n FROM t GROUP BY n COLLATE BINARY UNION ALL SELECT DISTINCT n FROM t",
                vec![chosen(Binary, false)],
            ),
            (
                "SELECT DISTINCT plain FROM t UNION ALL SELECT DISTINCT n FROM t",
                vec![chosen(Binary, false)],
            ),
            (
                "SELECT DISTINCT n FROM t UNION ALL SELECT DISTINCT n FROM t",
                vec![chosen(NoCase, false)],
            ),
        ] {
            assert_eq!(chosen_value_columns(&sqlite_conn, sql), expected, "{sql}");
        }
        assert_eq!(
            DifferentialOracle::execute_sqlite(&sqlite_conn, grouped),
            text_rows(&["A", "a", "z"])
        );
        assert!(
            DifferentialOracle
                .check_with_chosen_values(
                    &select_stmt(grouped),
                    &text_rows(&["A", "A", "z"]),
                    &text_rows(&["A", "a", "z"]),
                    &chosen_value_columns(&sqlite_conn, grouped),
                )
                .is_fail()
        );
    }

    /// A reference to the rowid or to an INTEGER PRIMARY KEY has no
    /// collation, also when the column declares one, so a compound takes the
    /// collation of a later arm.
    #[test]
    fn a_rowid_reference_has_no_collation() {
        let (_, sqlite_conn) = engine_pair("oracle-rowid-collation.db");
        sqlite_conn
            .execute_batch(
                "CREATE TABLE t (id INTEGER PRIMARY KEY, n TEXT COLLATE NOCASE);\
                 CREATE TABLE w (id INTEGER PRIMARY KEY COLLATE NOCASE, k INT COLLATE NOCASE);\
                 CREATE TABLE p (id TEXT PRIMARY KEY);",
            )
            .unwrap();
        use ChosenValueCollation::{Binary, NoCase};
        for (sql, expected) in [
            (
                "SELECT id FROM t WHERE 0 UNION SELECT n FROM t",
                vec![chosen(NoCase, false)],
            ),
            (
                "SELECT rowid FROM t WHERE 0 UNION SELECT n FROM t",
                vec![chosen(NoCase, false)],
            ),
            (
                "SELECT t.id FROM t WHERE 0 UNION SELECT n FROM t",
                vec![chosen(NoCase, false)],
            ),
            (
                "SELECT id FROM w UNION SELECT 'x'",
                vec![chosen(Binary, false)],
            ),
            // A column that is not the rowid keeps its collation.
            (
                "SELECT k FROM w WHERE 0 UNION SELECT n FROM t",
                vec![chosen(NoCase, false)],
            ),
            (
                "SELECT id FROM p WHERE 0 UNION SELECT n FROM t",
                vec![chosen(Binary, false)],
            ),
        ] {
            assert_eq!(chosen_value_columns(&sqlite_conn, sql), expected, "{sql}");
        }
    }

    /// A column of a compound view, CTE or subquery has the collation of its
    /// expression in the leftmost arm only, or BINARY when that expression
    /// has none, whatever the later arms give. Here plain comes first, so
    /// DISTINCT compares with BINARY and keeps both 'a' and 'A'.
    #[test]
    fn a_column_of_a_compound_definition_has_the_leftmost_arms_collation() {
        let (_, sqlite_conn) = engine_pair("oracle-compound-definition-collation.db");
        sqlite_conn
            .execute_batch(
                "CREATE TABLE t (id INTEGER PRIMARY KEY, n TEXT COLLATE NOCASE, plain TEXT);\
                 INSERT INTO t VALUES (1, 'a', 'a'), (2, 'A', 'A');\
                 CREATE VIEW vp AS SELECT plain AS p FROM t UNION ALL SELECT n FROM t;\
                 CREATE VIEW vn AS SELECT n AS p FROM t UNION ALL SELECT plain FROM t;\
                 CREATE VIEW vl AS SELECT 'a' AS p UNION ALL SELECT n FROM t;",
            )
            .unwrap();
        use ChosenValueCollation::{Binary, NoCase};
        let plain_first = "SELECT DISTINCT p FROM \
             (SELECT plain AS p FROM t UNION ALL SELECT n FROM t)";
        for (sql, expected) in [
            (plain_first, chosen(Binary, false)),
            (
                "SELECT DISTINCT p FROM (SELECT n AS p FROM t UNION ALL SELECT plain FROM t)",
                chosen(NoCase, false),
            ),
            (
                "SELECT DISTINCT p FROM (SELECT 'a' AS p UNION ALL SELECT n FROM t)",
                chosen(Binary, false),
            ),
            ("SELECT DISTINCT p FROM vp", chosen(Binary, false)),
            ("SELECT DISTINCT p FROM vn", chosen(NoCase, false)),
            ("SELECT DISTINCT p FROM vl", chosen(Binary, false)),
            (
                "WITH c(p) AS (SELECT plain FROM t UNION ALL SELECT n FROM t) \
                 SELECT DISTINCT p FROM c",
                chosen(Binary, false),
            ),
            (
                "WITH c(p) AS (SELECT n FROM t UNION ALL SELECT plain FROM t) \
                 SELECT DISTINCT p FROM c",
                chosen(NoCase, false),
            ),
            // A reference to a subquery column whose leftmost expression has
            // no collation compares with BINARY, so an outer compound does
            // not take NOCASE from a later arm.
            (
                "SELECT p FROM (SELECT 'a' AS p UNION ALL SELECT n FROM t) \
                 UNION SELECT n FROM t",
                chosen(Binary, false),
            ),
            // A table column next to a subquery keeps its collation.
            (
                "SELECT DISTINCT t.n, s.p FROM t JOIN \
                 (SELECT plain AS p FROM t UNION ALL SELECT n FROM t) AS s",
                chosen(NoCase, false),
            ),
        ] {
            let columns = chosen_value_columns(&sqlite_conn, sql);
            assert_eq!(columns[0], expected, "{sql}");
        }
        assert_eq!(
            chosen_value_columns(
                &sqlite_conn,
                "SELECT DISTINCT t.n, s.p FROM t JOIN \
                 (SELECT plain AS p FROM t UNION ALL SELECT n FROM t) AS s",
            ),
            [chosen(NoCase, false), chosen(Binary, false)]
        );
        assert_eq!(
            DifferentialOracle::execute_sqlite(&sqlite_conn, plain_first),
            text_rows(&["a", "A"])
        );
        assert!(
            DifferentialOracle
                .check_with_chosen_values(
                    &select_stmt(plain_first),
                    &text_rows(&["a", "a"]),
                    &text_rows(&["a", "A"]),
                    &chosen_value_columns(&sqlite_conn, plain_first),
                )
                .is_fail()
        );
    }

    /// SQLite looks a GROUP BY name up in the FROM items before the result
    /// column aliases, so a name that is both an alias and a FROM column
    /// groups by the FROM column. Here GROUP BY plain groups by the column
    /// plain, not by `n COLLATE NOCASE`, so 'a' and 'A' are in different
    /// groups and Turso must return each with its own id.
    #[test]
    fn group_by_a_name_of_a_from_column_and_an_alias_groups_by_the_from_column() {
        let (_, sqlite_conn) = engine_pair("oracle-group-by-alias-or-column.db");
        sqlite_conn
            .execute_batch(
                "CREATE TABLE t (id INTEGER PRIMARY KEY, n TEXT COLLATE NOCASE, plain TEXT);\
                 INSERT INTO t VALUES (1, 'a', 'x'), (2, 'A', 'y');\
                 CREATE TABLE v (a TEXT COLLATE NOCASE, x TEXT);",
            )
            .unwrap();
        use ChosenValueCollation::{Binary, NoCase};
        for (sql, expected) in [
            (
                "SELECT n COLLATE NOCASE AS plain, id FROM t GROUP BY plain",
                vec![None, None],
            ),
            (
                "SELECT a AS x, x FROM v GROUP BY x",
                vec![None, chosen(Binary, false)],
            ),
            // A name that no FROM item has names the alias.
            (
                "SELECT n COLLATE NOCASE AS k, id FROM t GROUP BY k",
                vec![chosen(NoCase, false), None],
            ),
        ] {
            assert_eq!(chosen_value_columns(&sqlite_conn, sql), expected, "{sql}");
        }
        let sql = "SELECT n COLLATE NOCASE AS plain, id FROM t GROUP BY plain";
        let rows = |rows: [(&str, i64); 2]| {
            QueryResult::Rows(
                ResultSet::new(
                    2,
                    rows.into_iter()
                        .map(|(n, id)| {
                            Row(vec![
                                QueryValue::Text(n.to_string()),
                                QueryValue::Integer(id),
                            ])
                        })
                        .collect(),
                )
                .unwrap(),
            )
        };
        assert_eq!(
            DifferentialOracle::execute_sqlite(&sqlite_conn, sql),
            rows([("a", 1), ("A", 2)])
        );
        assert!(
            DifferentialOracle
                .check_with_chosen_values(
                    &select_stmt(sql),
                    &rows([("A", 1), ("a", 2)]),
                    &rows([("a", 1), ("A", 2)]),
                    &chosen_value_columns(&sqlite_conn, sql),
                )
                .is_fail()
        );
    }

    /// DISTINCT over an expression keeps one member of each class of values
    /// that compare equal under the expression's collation, and SQLite
    /// compares the integer 2 and the real 2.0 as equal. Here Turso reads the
    /// rows in another order than SQLite and keeps 2.0 where SQLite keeps 2.
    #[test]
    fn distinct_over_an_expression_may_keep_any_member_of_a_class_of_equal_values() {
        let (turso_conn, sqlite_conn) = engine_pair("oracle-chosen-expression.db");
        for sql in [
            "CREATE TABLE p (id INTEGER PRIMARY KEY, plain_key TEXT, i INTEGER, r REAL)",
            "CREATE TABLE q (id INTEGER PRIMARY KEY)",
            "INSERT INTO p VALUES (1, 'a', 2, NULL), (2, 'A', NULL, 2.0)",
            "INSERT INTO q VALUES (1)",
        ] {
            assert!(!DifferentialOracle::execute_turso(&turso_conn, sql).is_error());
            assert!(!DifferentialOracle::execute_sqlite(&sqlite_conn, sql).is_error());
        }
        let schema = SchemaBuilder::new().build();
        let stmt = select_stmt(
            "SELECT DISTINCT coalesce(p.i, p.r) FROM q LEFT JOIN p ON 1 <= p.plain_key",
        );
        let turso_rows = DifferentialOracle::execute_turso(&turso_conn, &stmt.sql);
        let sqlite_rows = DifferentialOracle::execute_sqlite(&sqlite_conn, &stmt.sql);
        assert!(
            DifferentialOracle
                .check(&stmt, &turso_rows, &sqlite_rows)
                .is_fail(),
            "the engines should keep different members, or this test checks nothing: \
             Turso {turso_rows:?}, SQLite {sqlite_rows:?}"
        );
        let result = check_differential(&turso_conn, &sqlite_conn, &schema, &stmt, false);
        assert!(result.is_pass(), "{result:?}");

        // The expression has no collation, so it compares with BINARY: 'a'
        // and 'A' are different values, and a DISTINCT that merged them is
        // a bug.
        let stmt = select_stmt("SELECT DISTINCT coalesce(p.plain_key, '') FROM p");
        let result = check_differential(&turso_conn, &sqlite_conn, &schema, &stmt, false);
        assert!(result.is_pass(), "{result:?}");
        let chosen = chosen_value_columns(&sqlite_conn, &stmt.sql);
        for (turso, sqlite) in [(&["a"][..], &["a", "A"][..]), (&["a", "a"], &["a", "A"])] {
            assert!(
                DifferentialOracle
                    .check_with_chosen_values(&stmt, &text_rows(turso), &text_rows(sqlite), &chosen)
                    .is_fail(),
                "{turso:?} passed against {sqlite:?}"
            );
        }
    }

    /// A result column that is an expression, a `*` column of a grouped
    /// query, and a column grouped by a term with a COLLATE operator compare
    /// with the comparison that SQLite uses to choose their value: the
    /// collation that SQLite gives the expression or the GROUP BY term, and
    /// 2 equal to 2.0 when the expression can hold both.
    #[test]
    fn chosen_expressions_compare_under_the_collation_sqlite_gives_them() {
        let (_, sqlite_conn) = engine_pair("oracle-chosen-expressions.db");
        sqlite_conn
            .execute_batch(
                "CREATE TABLE t (id INTEGER PRIMARY KEY, x, i INTEGER, r REAL, \
                 plain TEXT, n TEXT COLLATE NOCASE, rt TEXT COLLATE RTRIM);\
                 CREATE TABLE u (id INTEGER PRIMARY KEY, n TEXT COLLATE NOCASE);\
                 CREATE VIEW v AS SELECT plain COLLATE NOCASE AS w FROM t;",
            )
            .unwrap();
        use ChosenValueCollation::{Binary, NoCase, RTrim};
        for (sql, expected) in [
            // An expression without a COLLATE operator or a column at its
            // root has no collation, also when it reads a NOCASE column.
            (
                "SELECT DISTINCT coalesce(i, r), coalesce(n, '') FROM t",
                vec![chosen(Binary, true), chosen(Binary, false)],
            ),
            ("SELECT DISTINCT -x FROM t", vec![chosen(Binary, true)]),
            ("SELECT DISTINCT x + 0 FROM t", vec![chosen(Binary, true)]),
            // A REAL column can hold text, which `-` turns into an integer.
            ("SELECT DISTINCT -r FROM t", vec![chosen(Binary, true)]),
            (
                "SELECT DISTINCT n || 'z' FROM t",
                vec![chosen(Binary, false)],
            ),
            // A unary `+` or CAST keeps the column's collation, and `+` its
            // numbers.
            (
                "SELECT DISTINCT +rt, +i, +x, CAST(n AS TEXT) FROM t",
                vec![
                    chosen(RTrim, false),
                    chosen(Binary, false),
                    chosen(Binary, true),
                    chosen(NoCase, false),
                ],
            ),
            // An explicit COLLATE wins, also inside a larger expression,
            // where the leftmost operand with one gives it.
            (
                "SELECT DISTINCT plain COLLATE NOCASE, n COLLATE BINARY, \
                 plain || (rt COLLATE RTRIM), (plain COLLATE NOCASE) || (rt COLLATE RTRIM) FROM t",
                vec![
                    chosen(NoCase, false),
                    chosen(Binary, false),
                    chosen(RTrim, false),
                    chosen(NoCase, false),
                ],
            ),
            (
                "SELECT DISTINCT t.n, u.n FROM t JOIN u ON t.id = u.id",
                vec![chosen(NoCase, false), chosen(NoCase, false)],
            ),
            // GROUP BY chooses the grouped column under the term's collation.
            (
                "SELECT plain, count(*) FROM t GROUP BY plain COLLATE NOCASE",
                vec![chosen(NoCase, false), None],
            ),
            (
                "SELECT plain COLLATE NOCASE FROM t GROUP BY plain",
                vec![chosen(Binary, false)],
            ),
            (
                "SELECT plain COLLATE NOCASE FROM t GROUP BY 1",
                vec![chosen(NoCase, false)],
            ),
            ("SELECT +rt FROM t GROUP BY rt", vec![chosen(RTrim, false)]),
            // Two terms on one column group only values equal under both.
            (
                "SELECT plain FROM t GROUP BY plain, plain COLLATE NOCASE",
                vec![chosen(Binary, false)],
            ),
            // DISTINCT over a grouped value keeps any member of the group.
            (
                "SELECT DISTINCT plain FROM t GROUP BY plain COLLATE NOCASE",
                vec![chosen(NoCase, false)],
            ),
            // `*` lists the grouped column, which is chosen; the other
            // columns show a value of some row of the group and compare
            // exactly.
            (
                "SELECT * FROM t GROUP BY n",
                vec![None, None, None, None, None, chosen(NoCase, false), None],
            ),
            (
                "SELECT * FROM t GROUP BY rt COLLATE NOCASE",
                vec![None, None, None, None, None, None, chosen(NoCase, false)],
            ),
            (
                "SELECT t.*, u.id FROM t JOIN u ON t.id = u.id GROUP BY u.n",
                vec![None; 8],
            ),
            // A compound takes the collation of the leftmost arm whose
            // column has one.
            (
                "SELECT x + 0 FROM t UNION SELECT n FROM t",
                vec![chosen(NoCase, true)],
            ),
            (
                "SELECT rt FROM t INTERSECT SELECT n FROM t",
                vec![chosen(RTrim, false)],
            ),
            (
                "SELECT 1 UNION SELECT plain COLLATE NOCASE FROM t",
                vec![chosen(NoCase, false)],
            ),
            // UNION ALL chooses nothing.
            ("SELECT x + 0 FROM t UNION ALL SELECT n FROM t", vec![None]),
            // A column of a view, CTE or subquery has the collation of the
            // expression that defines it.
            ("SELECT DISTINCT +w FROM v", vec![chosen(NoCase, false)]),
            (
                "SELECT DISTINCT +w FROM (SELECT plain COLLATE NOCASE AS w FROM t)",
                vec![chosen(NoCase, false)],
            ),
            (
                "WITH c AS (SELECT n AS w FROM t) SELECT DISTINCT +w FROM c",
                vec![chosen(NoCase, false)],
            ),
            // SQLite names the column behind a scalar subquery, but gives
            // the subquery no collation, so it compares with BINARY.
            (
                "SELECT DISTINCT (SELECT n FROM u) || '' FROM t",
                vec![chosen(Binary, false)],
            ),
            (
                "SELECT DISTINCT (SELECT n FROM u) FROM t",
                vec![chosen(Binary, false)],
            ),
        ] {
            assert_eq!(chosen_value_columns(&sqlite_conn, sql), expected, "{sql}");
        }
    }

    /// The integer 2 matches the real 2.0 only in a column whose expression
    /// can produce both, as `typeof` shows in SQLite: one that returns an
    /// integer source or a real source, or reads a column without type
    /// affinity. Elsewhere an engine that returns the other kind is wrong.
    #[test]
    fn integer_matches_real_only_where_the_expression_can_produce_both() {
        let (_, sqlite_conn) = engine_pair("oracle-expression-kinds.db");
        sqlite_conn
            .execute_batch(
                "CREATE TABLE t (id INTEGER PRIMARY KEY, x, i INTEGER, r REAL, \
                 plain TEXT, n TEXT COLLATE NOCASE, rt TEXT COLLATE RTRIM);\
                 CREATE TABLE s (id INTEGER PRIMARY KEY, i INTEGER, r REAL) STRICT;",
            )
            .unwrap();
        for (sql, integer_matches_real) in [
            // typeof gives one kind for every row. A column of a STRICT
            // table holds no text that arithmetic could turn into a number.
            ("SELECT DISTINCT -r FROM s", false),
            ("SELECT DISTINCT length(plain) FROM t", false),
            ("SELECT DISTINCT r + 0 FROM s", false),
            ("SELECT DISTINCT CAST(x AS REAL) FROM t", false),
            ("SELECT DISTINCT abs(i) FROM s", false),
            ("SELECT DISTINCT i + 0 FROM s", false),
            ("SELECT DISTINCT CAST(plain AS NUMERIC) FROM t", false),
            ("SELECT DISTINCT round(i) FROM t", false),
            ("SELECT DISTINCT i, r FROM t", false),
            // The function or operator is not one the oracle knows.
            ("SELECT DISTINCT unknown_function(x) FROM t", false),
            ("SELECT DISTINCT (SELECT x) + 0 FROM t", false),
            // These can produce 2 in one row and 2.0 in another.
            ("SELECT DISTINCT coalesce(i, r) FROM t", true),
            (
                "SELECT DISTINCT CASE WHEN id > 1 THEN i ELSE r END FROM t",
                true,
            ),
            ("SELECT DISTINCT iif(id > 1, i, r) FROM t", true),
            ("SELECT DISTINCT max(i, r) FROM t", true),
            ("SELECT DISTINCT x FROM t", true),
            // A parenthesized join of tables reads the table columns.
            (
                "SELECT t.x FROM (t JOIN t AS k ON t.id = k.id) AS j GROUP BY t.x",
                true,
            ),
            ("SELECT DISTINCT -x FROM t", true),
            ("SELECT DISTINCT abs(x) FROM t", true),
            // Text converts to the integer 2 or the real 2.0.
            ("SELECT DISTINCT plain + 0 FROM t", true),
            // 2.5 % 2 is the real 0.0, 4 % 2 the integer 0.
            ("SELECT DISTINCT i % 2 FROM t", true),
            ("SELECT i FROM t UNION SELECT r FROM t", true),
            ("SELECT i FROM t UNION SELECT 2.5", false),
        ] {
            let chosen = chosen_value_columns(&sqlite_conn, sql);
            assert!(
                chosen.iter().all(|column| column
                    .is_some_and(|column| column.integer_matches_real)
                    == integer_matches_real),
                "{sql}: {chosen:?}"
            );
        }

        let rows = |value: QueryValue| {
            QueryResult::Rows(ResultSet::new(1, vec![Row(vec![value])]).unwrap())
        };
        for (sql, turso, sqlite) in [
            (
                "SELECT DISTINCT -r FROM s",
                QueryValue::Integer(-2),
                QueryValue::Real(-2.0),
            ),
            (
                "SELECT DISTINCT length(plain) FROM t",
                QueryValue::Real(2.0),
                QueryValue::Integer(2),
            ),
        ] {
            let stmt = select_stmt(sql);
            let chosen = chosen_value_columns(&sqlite_conn, sql);
            assert!(
                DifferentialOracle
                    .check_with_chosen_values(&stmt, &rows(turso), &rows(sqlite), &chosen)
                    .is_fail(),
                "{sql}"
            );
        }
    }

    /// A column of numeric affinity in a table that is not STRICT keeps text
    /// that does not look like a number, and arithmetic turns such text into
    /// the integer or the real it starts with: 'x' into 0, '2.0x' into 2.0.
    /// So arithmetic on a REAL column can give the integer 2 in one row and
    /// on an INTEGER column the real 2.0, and DISTINCT may keep either. A
    /// STRICT table holds only values of the column's type, except in an ANY
    /// column, which keeps each value as it is.
    #[test]
    fn arithmetic_on_a_numeric_column_may_give_an_integer_or_a_real() {
        let (_, sqlite_conn) = engine_pair("oracle-numeric-column-text.db");
        sqlite_conn
            .execute_batch(
                "CREATE TABLE t (id INTEGER PRIMARY KEY, e INT, f REAL, n NUMERIC);\
                 INSERT INTO t VALUES (1, 2, 'x', '2.0x'), (2, 1, 1.0, 2);\
                 CREATE TABLE s (id INTEGER PRIMARY KEY, e INT, f REAL, a ANY) STRICT;",
            )
            .unwrap();
        for (sql, integer_matches_real) in [
            ("SELECT DISTINCT e + f FROM t", true),
            ("SELECT DISTINCT f * 1 FROM t", true),
            ("SELECT DISTINCT f + 0 FROM t", true),
            ("SELECT DISTINCT -f FROM t", true),
            ("SELECT DISTINCT f + f FROM t", true),
            ("SELECT DISTINCT f - e FROM t", true),
            ("SELECT DISTINCT e * f FROM t", true),
            ("SELECT DISTINCT e + 0 FROM t", true),
            ("SELECT DISTINCT n + 0 FROM t", true),
            ("SELECT DISTINCT abs(e) FROM t", true),
            // A column of numeric affinity does not keep text that equals
            // a number.
            ("SELECT DISTINCT f FROM t", false),
            ("SELECT DISTINCT e FROM t", false),
            // The rowid is always an integer.
            ("SELECT DISTINCT id + 0 FROM t", false),
            ("SELECT DISTINCT e + f FROM s", false),
            ("SELECT DISTINCT -f FROM s", false),
            ("SELECT DISTINCT e + 0 FROM s", false),
            ("SELECT DISTINCT a FROM s", true),
        ] {
            assert_eq!(
                chosen_value_columns(&sqlite_conn, sql),
                [chosen(ChosenValueCollation::Binary, integer_matches_real)],
                "{sql}"
            );
        }

        let rows = |value: QueryValue| {
            QueryResult::Rows(ResultSet::new(1, vec![Row(vec![value])]).unwrap())
        };
        let sql = "SELECT DISTINCT e + f FROM t";
        assert_eq!(
            DifferentialOracle::execute_sqlite(&sqlite_conn, sql),
            rows(QueryValue::Integer(2))
        );
        assert_eq!(
            DifferentialOracle::execute_sqlite(&sqlite_conn, &format!("{sql} ORDER BY id DESC")),
            rows(QueryValue::Real(2.0))
        );
        assert!(
            DifferentialOracle
                .check_with_chosen_values(
                    &select_stmt(sql),
                    &rows(QueryValue::Real(2.0)),
                    &rows(QueryValue::Integer(2)),
                    &chosen_value_columns(&sqlite_conn, sql),
                )
                .is_pass()
        );
    }

    /// In a REAL column both engines must return the real 2.0. Only a column
    /// without type affinity can hold the integer 2 and the real 2.0 as
    /// different values, so only there may DISTINCT return either.
    #[test]
    fn distinct_over_a_real_column_does_not_accept_an_integer() {
        let (turso_conn, sqlite_conn) = engine_pair("oracle-real-column.db");
        // Turso's column has no type, so it keeps the integer 2 that a buggy
        // engine could return from a REAL column.
        for (turso_sql, sqlite_sql) in [
            (
                "CREATE TABLE u (id INTEGER PRIMARY KEY, n)",
                "CREATE TABLE u (id INTEGER PRIMARY KEY, n REAL)",
            ),
            ("INSERT INTO u VALUES (1, 2)", "INSERT INTO u VALUES (1, 2)"),
        ] {
            assert!(!DifferentialOracle::execute_turso(&turso_conn, turso_sql).is_error());
            assert!(!DifferentialOracle::execute_sqlite(&sqlite_conn, sqlite_sql).is_error());
        }
        let schema = SchemaBuilder::new().build();
        for sql in ["SELECT DISTINCT n FROM u", "SELECT n FROM u GROUP BY n"] {
            let result = check_differential(
                &turso_conn,
                &sqlite_conn,
                &schema,
                &select_stmt(sql),
                false,
                HiddenRowids::Compare,
            );
            assert!(result.is_fail(), "{sql}: {result:?}");
        }
    }

    /// A FROM subquery that chooses a value from a table column relaxes only
    /// the result columns that read the subquery. A result column that reads
    /// the same table directly holds the table's value and compares exactly.
    #[test]
    fn a_column_that_reads_the_table_beside_a_choosing_subquery_compares_exactly() {
        let (turso_conn, sqlite_conn) = engine_pair("oracle-table-beside-subquery.db");
        for (turso_sql, sqlite_sql) in [
            (
                "CREATE TABLE t (a TEXT COLLATE NOCASE)",
                "CREATE TABLE t (a TEXT COLLATE NOCASE)",
            ),
            ("INSERT INTO t VALUES ('A')", "INSERT INTO t VALUES ('a')"),
        ] {
            assert!(!DifferentialOracle::execute_turso(&turso_conn, turso_sql).is_error());
            assert!(!DifferentialOracle::execute_sqlite(&sqlite_conn, sqlite_sql).is_error());
        }
        let schema = SchemaBuilder::new().build();
        for sql in [
            "SELECT t.a FROM (SELECT DISTINCT a FROM t) s, t",
            "SELECT t.a FROM t, (SELECT DISTINCT a FROM t) s",
            "WITH c AS (SELECT DISTINCT a FROM t) SELECT t.a FROM c, t",
            "SELECT t.a FROM t JOIN (SELECT DISTINCT a FROM t) s USING (a)",
            "SELECT a FROM t JOIN (SELECT DISTINCT a FROM t) s USING (a)",
        ] {
            let result = check_differential(
                &turso_conn,
                &sqlite_conn,
                &schema,
                &select_stmt(sql),
                false,
                HiddenRowids::Compare,
            );
            assert!(result.is_fail(), "{sql}: {result:?}");
        }
        use ChosenValueCollation::NoCase;
        for (sql, expected) in [
            (
                "SELECT s.a, t.a FROM (SELECT DISTINCT a FROM t) s, t",
                vec![chosen(NoCase, false), None],
            ),
            (
                "SELECT * FROM (SELECT DISTINCT a FROM t) s, t",
                vec![chosen(NoCase, false), None],
            ),
            (
                "SELECT * FROM t, (SELECT DISTINCT a FROM t) s",
                vec![None, chosen(NoCase, false)],
            ),
            (
                "SELECT * FROM (SELECT DISTINCT a FROM t) s JOIN t USING (a)",
                vec![chosen(NoCase, false)],
            ),
            (
                "SELECT t.*, s.* FROM (SELECT DISTINCT a FROM t) s, t",
                vec![None, chosen(NoCase, false)],
            ),
            (
                "WITH c AS (SELECT DISTINCT a FROM t) SELECT c.a, t.a FROM c, t",
                vec![chosen(NoCase, false), None],
            ),
        ] {
            assert_eq!(chosen_value_columns(&sqlite_conn, sql), expected, "{sql}");
        }
    }

    /// A scalar subquery that reads the primary key is not a column of the
    /// table that DISTINCT reads, so it does not make the rows unique.
    #[test]
    fn distinct_over_a_scalar_subquery_of_the_primary_key_chooses_values() {
        let (_, sqlite_conn) = engine_pair("oracle-distinct-scalar-subquery.db");
        sqlite_conn
            .execute_batch(
                "CREATE TABLE t (id INTEGER PRIMARY KEY, b TEXT COLLATE NOCASE);\
                 INSERT INTO t VALUES (1, 'a'), (2, 'A');",
            )
            .unwrap();
        use ChosenValueCollation::{Binary, NoCase};
        assert_eq!(
            chosen_value_columns(
                &sqlite_conn,
                "SELECT DISTINCT b, (SELECT id FROM t ORDER BY id LIMIT 1) FROM t"
            ),
            [chosen(NoCase, false), chosen(Binary, false)]
        );
        assert_eq!(
            chosen_value_columns(&sqlite_conn, "SELECT DISTINCT b, id FROM t"),
            [None, None]
        );
        assert_eq!(
            chosen_value_columns(&sqlite_conn, "SELECT DISTINCT * FROM t"),
            [None, None]
        );
    }

    /// A compound operator compares the values of every arm. When one arm
    /// reads an INTEGER column and another a column without type affinity or
    /// a REAL column, the integer 2 and the real 2.0 compare equal and the
    /// operator may keep either.
    #[test]
    fn compound_accepts_an_integer_for_a_real_when_some_arm_holds_either() {
        let (_, sqlite_conn) = engine_pair("oracle-compound-numeric-forms.db");
        sqlite_conn
            .execute_batch(
                "CREATE TABLE ti (a INTEGER); CREATE TABLE ti2 (a INT);\
                 CREATE TABLE tu (b); CREATE TABLE tr (r REAL); CREATE TABLE tt (s TEXT);",
            )
            .unwrap();
        use ChosenValueCollation::Binary;
        for (sql, integer_matches_real) in [
            ("SELECT a FROM ti UNION SELECT b FROM tu", true),
            ("SELECT a FROM ti UNION SELECT r FROM tr", true),
            ("SELECT a FROM ti UNION SELECT 2.0", true),
            ("SELECT a FROM ti INTERSECT SELECT a FROM ti2", false),
            // The UNION compares only integers; the DISTINCT after the
            // UNION ALL may keep 2 or 2.0, but only in its own rows.
            (
                "SELECT a FROM ti UNION SELECT a FROM ti2 UNION ALL SELECT DISTINCT b FROM tu",
                false,
            ),
            ("SELECT a FROM ti UNION SELECT s FROM tt", false),
            ("SELECT a FROM ti UNION SELECT 2", false),
            ("SELECT r FROM tr EXCEPT SELECT 2.5", false),
        ] {
            assert_eq!(
                chosen_value_columns(&sqlite_conn, sql),
                [chosen(Binary, integer_matches_real)],
                "{sql}"
            );
        }

        let stmt = select_stmt("SELECT a FROM ti UNION SELECT b FROM tu");
        let rows = |value: QueryValue| {
            QueryResult::Rows(ResultSet::new(1, vec![Row(vec![value])]).unwrap())
        };
        let chosen_values = chosen_value_columns(&sqlite_conn, &stmt.sql);
        assert!(
            DifferentialOracle
                .check_with_chosen_values(
                    &stmt,
                    &rows(QueryValue::Integer(2)),
                    &rows(QueryValue::Real(2.0)),
                    &chosen_values,
                )
                .is_pass()
        );
    }

    /// Whether the oracle accepts `turso` for the single-column rows that
    /// SQLite returns as `sqlite` for `sql`.
    fn accepts_text_rows(
        sqlite_conn: &rusqlite::Connection,
        sql: &str,
        turso: &[&str],
        sqlite: &[&str],
    ) -> bool {
        let chosen_values = chosen_value_columns(sqlite_conn, sql);
        DifferentialOracle
            .check_with_chosen_values(
                &select_stmt(sql),
                &text_rows(turso),
                &text_rows(sqlite),
                &chosen_values,
            )
            .is_pass()
    }

    /// Rows of one text column with the values `values`.
    fn text_rows(values: &[&str]) -> QueryResult {
        QueryResult::Rows(
            ResultSet::new(
                1,
                values
                    .iter()
                    .map(|value| Row(vec![QueryValue::Text(value.to_string())]))
                    .collect(),
            )
            .unwrap(),
        )
    }

    /// A table `t` with a column without a COLLATE clause and a NOCASE
    /// column, and the rows 'a' and 'A'.
    fn nocase_table(name: &str) -> rusqlite::Connection {
        let (_, sqlite_conn) = engine_pair(name);
        sqlite_conn
            .execute_batch(
                "CREATE TABLE t (plain TEXT, n TEXT COLLATE NOCASE);\
                 INSERT INTO t VALUES ('a', 'a'), ('A', 'A');",
            )
            .unwrap();
        sqlite_conn
    }

    /// An unqualified USING or NATURAL column of a RIGHT or FULL JOIN does
    /// not read the left item: SQLite reads the right item for a RIGHT JOIN
    /// and the coalesce of both for a FULL JOIN. So a value that a subquery
    /// on the left chose does not show in it.
    #[test]
    fn a_using_column_of_a_right_or_full_join_compares_exactly() {
        let sqlite_conn = nocase_table("oracle-right-join-using.db");
        let sql = "SELECT w FROM (SELECT DISTINCT n AS w FROM t) a \
                   RIGHT JOIN (SELECT plain AS w FROM t) b USING (w)";
        assert!(!accepts_text_rows(
            &sqlite_conn,
            sql,
            &["a", "a"],
            &["a", "A"]
        ));
        use ChosenValueCollation::NoCase;
        for (sql, expected) in [
            (sql, vec![None]),
            (
                "SELECT * FROM (SELECT DISTINCT n AS w FROM t) a \
                 RIGHT JOIN (SELECT plain AS w FROM t) b USING (w)",
                vec![None],
            ),
            (
                "SELECT w FROM (SELECT DISTINCT n AS w FROM t) a \
                 FULL JOIN (SELECT plain AS w FROM t) b USING (w)",
                vec![None],
            ),
            (
                "SELECT * FROM (SELECT DISTINCT n AS w FROM t) a \
                 NATURAL FULL JOIN (SELECT plain AS w FROM t) b",
                vec![None],
            ),
            (
                "SELECT w FROM (SELECT DISTINCT n AS w FROM t) a \
                 LEFT JOIN (SELECT plain AS w FROM t) b USING (w)",
                vec![chosen(NoCase, false)],
            ),
            (
                "SELECT a.w FROM (SELECT DISTINCT n AS w FROM t) a \
                 RIGHT JOIN (SELECT plain AS w FROM t) b USING (w)",
                vec![chosen(NoCase, false)],
            ),
        ] {
            assert_eq!(chosen_value_columns(&sqlite_conn, sql), expected, "{sql}");
        }
    }

    /// UNION ALL appends the rows of its right arm without comparing them,
    /// so the DISTINCT of one arm chooses values only in that arm's rows.
    #[test]
    fn distinct_in_one_arm_of_union_all_does_not_relax_the_other_arms() {
        let sqlite_conn = nocase_table("oracle-distinct-union-all.db");
        let sql = "SELECT DISTINCT n FROM t UNION ALL SELECT plain FROM t";
        assert!(!accepts_text_rows(
            &sqlite_conn,
            sql,
            &["a", "a", "a"],
            &["a", "a", "A"]
        ));
        use ChosenValueCollation::{Binary, NoCase};
        for (sql, expected) in [
            (sql, vec![None]),
            (
                "SELECT plain FROM t UNION ALL SELECT DISTINCT n FROM t",
                vec![None],
            ),
            (
                "SELECT DISTINCT n FROM t UNION ALL SELECT DISTINCT n FROM t",
                vec![chosen(NoCase, false)],
            ),
            (
                "SELECT DISTINCT n FROM t UNION ALL SELECT DISTINCT plain FROM t",
                vec![chosen(Binary, false)],
            ),
            // UNION compares the rows of every arm to its left.
            (
                "SELECT n FROM t UNION ALL SELECT plain FROM t UNION SELECT n FROM t",
                vec![chosen(NoCase, false)],
            ),
            (
                "SELECT n FROM t UNION SELECT plain FROM t UNION ALL SELECT plain FROM t",
                vec![None],
            ),
            // UNION compares under the collation of the leftmost arm that
            // has one, also when that arm follows a UNION ALL to its right:
            // SQLite returns two rows here.
            (
                "SELECT 'a' UNION SELECT 'A' UNION ALL SELECT DISTINCT n FROM t",
                vec![chosen(NoCase, false)],
            ),
            (
                "SELECT 'a' UNION SELECT 'A' UNION ALL SELECT plain FROM t",
                vec![None],
            ),
        ] {
            assert_eq!(chosen_value_columns(&sqlite_conn, sql), expected, "{sql}");
        }
    }

    /// SQLite reads a VALUES clause of several rows either as a subquery
    /// whose columns have BINARY collation or as a UNION ALL of one SELECT
    /// per row, whose columns have none. A compound whose collation such an
    /// arm decides compares exactly.
    #[test]
    fn a_compound_with_a_values_arm_of_several_rows_compares_exactly() {
        let sqlite_conn = nocase_table("oracle-values-union.db");
        let sql = "VALUES ('a'), ('A') UNION SELECT n FROM t";
        assert!(!accepts_text_rows(
            &sqlite_conn,
            sql,
            &["a", "a"],
            &["A", "a"]
        ));
        use ChosenValueCollation::NoCase;
        for (sql, expected) in [
            (sql, vec![None]),
            (
                "VALUES ('a') UNION SELECT n FROM t",
                vec![chosen(NoCase, false)],
            ),
            (
                "SELECT n FROM t UNION VALUES ('a'), ('A')",
                vec![chosen(NoCase, false)],
            ),
        ] {
            assert_eq!(chosen_value_columns(&sqlite_conn, sql), expected, "{sql}");
        }
    }

    /// The oracle reads a column of a subquery by reading only that column
    /// of the subquery's definition, so the time to read nested subqueries
    /// grows with their depth and width, not with the width to the power of
    /// the depth.
    #[test]
    fn nested_subqueries_are_read_in_time_linear_in_their_depth() {
        let (_, sqlite_conn) = engine_pair("oracle-nested-subqueries.db");
        let columns: Vec<String> = (0..10).map(|column| format!("c{column}")).collect();
        sqlite_conn
            .execute_batch(&format!(
                "CREATE TABLE t ({} TEXT COLLATE NOCASE)",
                columns.join(" TEXT COLLATE NOCASE, ")
            ))
            .unwrap();
        let mut sql = "SELECT * FROM t".to_string();
        for _ in 0..5 {
            sql = format!("SELECT * FROM ({sql})");
        }
        let sql = sql.replacen("SELECT", "SELECT DISTINCT", 1);
        let start = std::time::Instant::now();
        let chosen_values = chosen_value_columns(&sqlite_conn, &sql);
        let elapsed = start.elapsed();
        assert_eq!(
            chosen_values,
            vec![chosen(ChosenValueCollation::NoCase, false); columns.len()]
        );
        assert!(
            elapsed < std::time::Duration::from_secs(1),
            "reading {sql} took {elapsed:?}"
        );
    }

    #[test]
    fn statement_rejected_by_one_engine_is_skipped() {
        let io = Arc::new(MemorySimIO::new(456));
        let turso_db = Database::open_file_with_flags(
            io,
            "oracle-validation-skip.db",
            turso_core::OpenFlags::default(),
            turso_core::DatabaseOpts::new(),
            None,
            Arc::new(SqliteDialect),
        )
        .unwrap();
        let turso_conn = turso_db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        let sqlite_conn = rusqlite::Connection::open_in_memory().unwrap();
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "t",
                vec![ColumnDef::new("a", DataType::Integer)],
            ))
            .build();

        for sql in ["CREATE TABLE t(a)", "INSERT INTO t VALUES (1)"] {
            assert!(matches!(
                DifferentialOracle::execute_turso(&turso_conn, sql),
                QueryResult::Ok
            ));
            assert!(matches!(
                DifferentialOracle::execute_sqlite(&sqlite_conn, sql),
                QueryResult::Ok
            ));
        }

        let stmt = GeneratedStatement {
            sql: "WITH cte(x) AS (SELECT 1, 2) \
                  UPDATE t SET a = 2 WHERE 0 AND EXISTS (SELECT * FROM cte)"
                .to_string(),
            is_ddl: false,
            mutates_data: true,
            has_unordered_limit: false,
            unordered_limit_reason: None,
            check_unnesting_invariant: false,
            written_table: None,
        };

        let result = check_differential(
            &turso_conn,
            &sqlite_conn,
            &schema,
            &stmt,
            true,
            HiddenRowids::Compare,
        );
        match result {
            OracleResult::Skipped(reason) => {
                assert!(reason.contains("Statement skipped because EXPLAIN failed"));
                assert!(reason.contains("Turso error=Some"));
                assert!(reason.contains("SQLite error=None"));
            }
            other => panic!("expected skipped statement, got {other:?}"),
        }
    }

    #[test]
    fn every_supported_unnesting_form_returns_the_same_rows() {
        let io = Arc::new(MemorySimIO::new(789));
        let turso_db = Database::open_file_with_flags(
            io,
            "oracle-subquery-unnesting.db",
            turso_core::OpenFlags::default(),
            turso_core::DatabaseOpts::new(),
            None,
            Arc::new(SqliteDialect),
        )
        .unwrap();
        let conn = turso_db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        for sql in [
            "CREATE TABLE outer_rows(id INTEGER, key1 INTEGER, amount INTEGER)",
            "CREATE TABLE inner_rows(key1 INTEGER, amount INTEGER)",
            "INSERT INTO outer_rows VALUES (1, 1, 15), (2, 2, 5), (3, 3, NULL)",
            "INSERT INTO inner_rows VALUES (1, 7), (1, 8), (2, NULL), (3, 2)",
        ] {
            assert!(matches!(
                DifferentialOracle::execute_turso(&conn, sql),
                QueryResult::Ok
            ));
        }
        let queries = [
            (
                "scalar aggregate",
                "SELECT o.id FROM outer_rows o
                 WHERE o.amount >= (
                     SELECT sum(i.amount) FROM inner_rows i WHERE i.key1 = o.key1
                 )",
            ),
            (
                "EXISTS",
                "SELECT o.id FROM outer_rows o
                 WHERE EXISTS (
                     SELECT i.amount FROM inner_rows i WHERE i.key1 = o.key1
                 )",
            ),
            (
                "NOT EXISTS",
                "SELECT o.id FROM outer_rows o
                 WHERE NOT EXISTS (
                     SELECT i.amount FROM inner_rows i WHERE i.key1 = o.key1
                 )",
            ),
            (
                "IN",
                "SELECT o.id FROM outer_rows o
                 WHERE o.amount IN (
                     SELECT i.amount FROM inner_rows i WHERE i.key1 = o.key1
                 )",
            ),
        ];

        for (form, sql) in queries {
            let stmt = GeneratedStatement {
                sql: sql.to_string(),
                is_ddl: false,
                mutates_data: false,
                has_unordered_limit: false,
                unordered_limit_reason: None,
                check_unnesting_invariant: true,
                written_table: None,
            };
            assert!(
                check_subquery_unnesting_invariant(&conn, &stmt)
                    .is_some_and(|result| result.is_pass()),
                "expected a passing {form} invariant"
            );

            conn.set_subquery_unnesting_mode(SubqueryUnnestingMode::Forced);
            let forced_plan =
                DifferentialOracle::execute_turso(&conn, &format!("EXPLAIN QUERY PLAN {sql}"));
            conn.set_subquery_unnesting_mode(SubqueryUnnestingMode::Disabled);
            let correlated_plan =
                DifferentialOracle::execute_turso(&conn, &format!("EXPLAIN QUERY PLAN {sql}"));
            conn.set_subquery_unnesting_mode(SubqueryUnnestingMode::Auto);
            let forced_plan_output = format_explain_query_plan(&forced_plan);
            let correlated_plan_output = format_explain_query_plan(&correlated_plan);
            assert_ne!(
                forced_plan_output, correlated_plan_output,
                "the {form} test must compare distinct plan forms:\n\
                 forced:\n{forced_plan_output}\n\
                 disabled:\n{correlated_plan_output}"
            );
        }

        let non_equality = GeneratedStatement {
            sql: queries[0].1.replace("i.key1 = o.key1", "i.key1 < o.key1"),
            is_ddl: false,
            mutates_data: false,
            has_unordered_limit: false,
            unordered_limit_reason: None,
            check_unnesting_invariant: true,
            written_table: None,
        };
        assert!(
            check_subquery_unnesting_invariant(&conn, &non_equality).is_none(),
            "an unsupported correlation must not count as a rewrite invariant"
        );
    }

    #[test]
    fn order_by_is_total_only_when_every_result_column_is_ordered() {
        let total = |sql: &str| order_by_is_total(&parse_select(sql).unwrap());
        assert!(total("SELECT a, b FROM t ORDER BY a, b"));
        assert!(total("SELECT a, b FROM t ORDER BY 2, 1"));
        assert!(!total("SELECT a, b FROM t ORDER BY a"));
        assert!(!total("SELECT * FROM t ORDER BY id"));
        assert!(!total("SELECT a FROM t"));
    }

    #[test]
    fn reexecution_check_skips_every_nondeterministic_function() {
        let prop_registry = sql_gen_prop::function::builtin_functions();
        let prop_names = prop_registry
            .all()
            .iter()
            .filter(|function| !function.is_deterministic)
            .map(|function| function.name);
        let names: Vec<&str> = sql_gen::functions::scalar_functions()
            .chain(sql_gen::functions::aggregate_functions())
            .filter(|function| !function.is_deterministic)
            .map(|function| function.name)
            .chain(prop_names)
            .collect();
        for expected in [
            "RANDOM",
            "RANDOMBLOB",
            "CHANGES",
            "TOTAL_CHANGES",
            "LAST_INSERT_ROWID",
        ] {
            assert!(
                names.contains(&expected),
                "{expected} is not defined as non-deterministic"
            );
        }
        for name in names {
            assert!(
                is_nondeterministic(&format!("SELECT {name}(1) FROM t")),
                "{name} is not skipped"
            );
            assert!(
                is_nondeterministic(&format!(
                    "SELECT a FROM t WHERE a > {}()",
                    name.to_ascii_lowercase()
                )),
                "lowercase {name} is not skipped"
            );
        }
        assert!(!is_nondeterministic("SELECT abs(a), date(b) FROM t"));
    }

    #[test]
    fn reexecution_check_passes_on_a_correct_select() {
        let io = Arc::new(MemorySimIO::new(7));
        let db = Database::open_file_with_flags(
            io,
            "oracle-reexecution.db",
            turso_core::OpenFlags::default(),
            turso_core::DatabaseOpts::new(),
            None,
            Arc::new(SqliteDialect),
        )
        .unwrap();
        let turso_conn = db
            .connect(ConnectOpts::new(SessionRole::Superuser))
            .unwrap();
        let sqlite_conn = rusqlite::Connection::open_in_memory().unwrap();
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "t",
                vec![
                    ColumnDef::new("id", DataType::Integer).primary_key(),
                    ColumnDef::new("a", DataType::Integer),
                ],
            ))
            .build();
        for sql in [
            "CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER)",
            "INSERT INTO t VALUES (1, 10), (2, 20), (3, 10)",
        ] {
            DifferentialOracle::execute_turso(&turso_conn, sql);
            DifferentialOracle::execute_sqlite(&sqlite_conn, sql);
        }
        for sql in [
            "SELECT id, a FROM t ORDER BY a, id",
            "SELECT a FROM t WHERE a = 10",
        ] {
            let stmt = GeneratedStatement {
                sql: sql.to_string(),
                is_ddl: false,
                mutates_data: false,
                has_unordered_limit: false,
                unordered_limit_reason: None,
                check_unnesting_invariant: false,
                written_table: None,
            };
            let result = check_differential(
                &turso_conn,
                &sqlite_conn,
                &schema,
                &stmt,
                true,
                HiddenRowids::Compare,
            );
            assert!(result.is_pass(), "{result:?}");
        }
    }
}
