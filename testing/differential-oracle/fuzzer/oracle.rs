//! Oracle implementations for validating database behavior.
//!
//! Oracles are predicates that verify properties of database execution.
//! The primary oracle is the DifferentialOracle which compares Turso
//! results against SQLite.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::{
    collections::{HashSet, hash_map::DefaultHasher},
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
    Name, OneSelect, ResultColumn, Select, SelectBody, SelectDistinctness, SelectTable, Stmt,
    UnaryOperator, With,
};
use turso_core::{Numeric, Value};

use crate::divergence::{Divergence, Failure, RowsDifference, error_class};
use crate::generate::GeneratedStatement;
use crate::schema::{Keys, SchemaIntrospector};
use crate::tokens::{Nesting, Token, TokenKind, render, tokenize};

/// Result of an oracle check.
#[derive(Debug, Clone)]
pub enum OracleResult {
    /// The oracle check passed.
    Pass,
    /// The oracle passed after comparing distinct forced and disabled plans.
    PassWithUnnestingInvariant,
    /// EXPLAIN failed in at least one engine, so neither engine ran the statement.
    Skipped(String),
    /// Turso failed in a way that the known gap explains. SQLite did not run
    /// the statement, so that both databases stay the same.
    AcceptedGap(KnownGap),
    /// The oracle check passed but with a warning (e.g., LIMIT without ORDER BY).
    Warning(String),
    /// The oracle check failed.
    Fail(Failure),
}

impl OracleResult {
    pub(crate) fn is_pass(&self) -> bool {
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

    pub(crate) fn is_fail(&self) -> bool {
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
    pub(crate) fn is_error(&self) -> bool {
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
    pub(crate) fn for_run(mvcc: bool, avoided: &AvoidedGaps) -> Self {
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
    fn check_with_chosen_values(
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
                    return OracleResult::Fail(Failure::new(
                        Divergence::Rows(RowsDifference::of(&diff)),
                        format!(
                            "Row set mismatch:\n  SQL: {stmt}\n{}",
                            diff.describe("Turso", "SQLite", 20)
                        ),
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
            (QueryResult::Error(turso_err), _) => OracleResult::Fail(Failure::new(
                Divergence::TursoError(error_class(turso_err)),
                format!("Turso errored but SQLite succeeded:\n  SQL: {stmt}\n  Error: {turso_err}"),
            )),
            (_, QueryResult::Error(sqlite_err)) => OracleResult::Fail(Failure::new(
                Divergence::ReferenceError(error_class(sqlite_err)),
                format!(
                    "SQLite errored but Turso succeeded:\n  SQL: {stmt}\n  Error: {sqlite_err}"
                ),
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
                    OracleResult::Fail(Failure::new(
                        Divergence::ResultKind,
                        format!(
                            "Turso returned a {}-column result with {} rows but SQLite returned no result columns:\n  SQL: {stmt}",
                            rows.column_count(),
                            rows.len(),
                        ),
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
                    OracleResult::Fail(Failure::new(
                        Divergence::ResultKind,
                        format!(
                            "SQLite returned a {}-column result with {} rows but Turso returned no result columns:\n  SQL: {stmt}",
                            rows.column_count(),
                            rows.len(),
                        ),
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
    let error_prefix = |error: &str| short_sql(without_statement(error, &stmt.sql), 240);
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
    fn execute_sqlite_reporting_invalid_utf8(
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

    /// The query that reads every row of `table`. The name is in quotes,
    /// because a script can name a table `"order"` or `"a b"`.
    fn snapshot_query(table: &sql_gen::Table, rowids: HiddenRowids) -> String {
        let name = match &table.database {
            Some(database) => format!("{}.{}", quoted(database), quoted(&table.name)),
            None => quoted(&table.name),
        };
        match rowids {
            HiddenRowids::Compare => format!("SELECT rowid, * FROM {name} ORDER BY rowid"),
            HiddenRowids::Ignore => format!("SELECT * FROM {name}"),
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
                        return OracleResult::Fail(Failure::new(
                            Divergence::Tables(RowsDifference::of(&diff)),
                            format!(
                                "Post-DML table snapshot mismatch for {}:\n  SQL: {stmt}\n{}",
                                table.qualified_name(),
                                diff.describe("Turso", "SQLite", 20),
                            ),
                        ));
                    }
                }
                (QueryResult::Ok, QueryResult::Ok) => {}
                (QueryResult::Error(turso_err), QueryResult::Error(sqlite_err)) => {
                    return OracleResult::Fail(Failure::new(
                        Divergence::Harness,
                        format!(
                            "Post-DML snapshot failed on both engines for {}:\n  SQL: {stmt}\n  Turso: {turso_err}\n  SQLite: {sqlite_err}",
                            table.qualified_name()
                        ),
                    ));
                }
                (QueryResult::Error(turso_err), _) => {
                    return OracleResult::Fail(Failure::new(
                        Divergence::TursoError(error_class(&turso_err)),
                        format!(
                            "Turso snapshot failed for {} after DML:\n  SQL: {stmt}\n  Error: {turso_err}",
                            table.qualified_name()
                        ),
                    ));
                }
                (_, QueryResult::Error(sqlite_err)) => {
                    return OracleResult::Fail(Failure::new(
                        Divergence::ReferenceError(error_class(&sqlite_err)),
                        format!(
                            "SQLite snapshot failed for {} after DML:\n  SQL: {stmt}\n  Error: {sqlite_err}",
                            table.qualified_name()
                        ),
                    ));
                }
                (QueryResult::Rows(turso_rows), QueryResult::Ok) => {
                    return OracleResult::Fail(Failure::new(
                        Divergence::ResultKind,
                        format!(
                            "Turso snapshot returned a {}-column result for {} but SQLite returned no result columns:\n  SQL: {stmt}",
                            turso_rows.column_count(),
                            table.qualified_name()
                        ),
                    ));
                }
                (QueryResult::Ok, QueryResult::Rows(sqlite_rows)) => {
                    return OracleResult::Fail(Failure::new(
                        Divergence::ResultKind,
                        format!(
                            "SQLite snapshot returned a {}-column result for {} but Turso returned no result columns:\n  SQL: {stmt}",
                            sqlite_rows.column_count(),
                            table.qualified_name()
                        ),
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
                OracleResult::Fail(Failure::new(
                    Divergence::Unnesting,
                    format!(
                        "Subquery unnesting changed the result:\n  SQL: {stmt}\n{}",
                        diff.describe("forced unnesting", "unnesting disabled", 20)
                    ),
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
        _ => OracleResult::Fail(Failure::new(
            Divergence::Unnesting,
            format!(
                "Subquery unnesting changed success or result shape:\n  SQL: {stmt}\n  Forced unnesting: {rewritten:?}\n  Unnesting disabled: {correlated:?}"
            ),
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
    // One engine can refuse a statement that the other engine accepts. If
    // the accepted statement writes data, running it in only one database
    // would spoil every comparison that follows. EXPLAIN asks each engine to
    // prepare the statement without changing data. Run it only if both agree
    // that it can run.
    let explain_sql = format!("EXPLAIN {}", stmt.sql);
    let turso_explain = DifferentialOracle::execute_turso(turso_conn, &explain_sql);
    let sqlite_explain = DifferentialOracle::execute_sqlite(sqlite_conn, &explain_sql);
    let (turso_error, sqlite_error) = match (&turso_explain, &sqlite_explain) {
        (QueryResult::Error(turso_error), QueryResult::Error(sqlite_error)) => {
            (Some(turso_error), Some(sqlite_error))
        }
        (QueryResult::Error(turso_error), _) => (Some(turso_error), None),
        (_, QueryResult::Error(sqlite_error)) => (None, Some(sqlite_error)),
        _ => (None, None),
    };
    if turso_error.is_some() || sqlite_error.is_some() {
        if let Some(failure) = refusal_of_one_engine(turso_conn, sqlite_conn, stmt) {
            return OracleResult::Fail(failure);
        }
        return OracleResult::Skipped(format_skipped_statement(
            stmt,
            turso_error.map(String::as_str),
            sqlite_error.map(String::as_str),
        ));
    }

    let transaction_was_open = !turso_conn.get_auto_commit();
    let turso_result = DifferentialOracle::execute_turso(turso_conn, &stmt.sql);
    if let (QueryResult::Error(turso_error), Some(gap)) = (&turso_result, stmt.turso_overflow_gap) {
        if *turso_error == turso_core::LimboError::IntegerOverflow.to_string() {
            return OracleResult::AcceptedGap(gap);
        }
    }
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
    if let OracleResult::Fail(failure) = &direct_result {
        // An error can depend on the order of the rows too: sum() fails
        // with "integer overflow" for 1, MAX, -1 and not for -1, 1, MAX.
        let depends_on_rows = matches!(
            failure.divergence,
            Divergence::Rows(_) | Divergence::TursoError(_) | Divergence::ReferenceError(_)
        );
        if depends_on_rows
            && reference_result_is_unstable(sqlite_conn, &stmt.sql, &sqlite_result, &turso_result)
        {
            return OracleResult::Warning(format_unstable_reference_warning(stmt));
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
        return OracleResult::Fail(Failure::new(
            Divergence::TransactionState,
            format!(
                "Transaction state differs after the statement:\n  SQL: {stmt}\n  Turso autocommit: {turso_autocommit}\n  SQLite autocommit: {sqlite_autocommit}"
            ),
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
            Err(error) => OracleResult::Fail(Failure::new(
                Divergence::Harness,
                format!(
                    "Reading the Turso schema after a schema change failed:\n  SQL: {stmt}\n  Error: {error:#}"
                ),
            )),
        };
    }

    DifferentialOracle::verify_table_snapshots(turso_conn, sqlite_conn, schema, stmt, rowids)
}

/// The failure when one engine refuses to prepare the statement and the
/// other engine runs it. Example: Turso gives "no such table: aux.u" for an
/// INSERT that fires a TEMP trigger of an attached table, and SQLite
/// inserts the row.
///
/// The other engine runs the statement in a way that leaves its database
/// as it was (see [`sqlite_result_without_a_change`]), so the databases
/// stay equal and the run can go on. `None` when both engines refuse the
/// statement, or when the other engine cannot run it in that way. SQLite
/// refuses some statements only when it runs them: it prepares `ALTER
/// TABLE t DROP COLUMN a` for a column with an index, and then fails.
fn refusal_of_one_engine(
    turso_conn: &Arc<turso_core::Connection>,
    sqlite_conn: &rusqlite::Connection,
    stmt: &GeneratedStatement,
) -> Option<Failure> {
    // EXPLAIN can fail for a statement that the engine prepares, so the
    // refusal is the error of the statement itself.
    let turso_refusal = turso_conn.prepare(&stmt.sql).err();
    let sqlite_refusal = sqlite_conn.prepare(&stmt.sql).err();
    let (turso_result, sqlite_result) = match (turso_refusal, sqlite_refusal) {
        (Some(refusal), None) => (
            QueryResult::Error(refusal.to_string()),
            sqlite_result_without_a_change(sqlite_conn, &stmt.sql)?,
        ),
        // Turso runs only a query here, which changes nothing.
        (None, Some(refusal)) if GeneratedStatement::replayed(&stmt.sql).is_read_only() => (
            DifferentialOracle::execute_turso(turso_conn, &stmt.sql),
            // The class of the error must not hold the statement.
            QueryResult::Error(without_statement(&refusal.to_string(), &stmt.sql).to_string()),
        ),
        (Some(_), Some(_)) | (None, _) => return None,
    };
    match (&turso_result, &sqlite_result) {
        (QueryResult::Error(_), QueryResult::Error(_)) => None,
        (QueryResult::Error(error), _) => Some(Failure::refusal(
            Divergence::TursoRefusal(error_class(error)),
            error,
            format!(
                "Turso refuses the statement and SQLite runs it:\n  SQL: {stmt}\n  Error: {error}"
            ),
        )),
        (_, QueryResult::Error(error)) => Some(Failure::refusal(
            Divergence::ReferenceRefusal(error_class(error)),
            error,
            format!(
                "SQLite refuses the statement and Turso runs it:\n  SQL: {stmt}\n  Error: {error}"
            ),
        )),
        _ => unreachable!("one engine refused the statement"),
    }
}

/// `error` without the text of the statement `sql`. SQLite ends the error
/// of a statement that it does not prepare with " in <statement> at offset
/// <number>".
fn without_statement<'a>(error: &'a str, sql: &str) -> &'a str {
    error.find(sql).map_or(error, |start| {
        error[..start].trim_end_matches(" in ").trim()
    })
}

/// The result of SQLite for `sql`, with the database as it was before:
///
/// - A query runs as it is.
/// - An INSERT, UPDATE, DELETE, CREATE, DROP or ALTER runs in a savepoint
///   that is rolled back. This needs a connection without an open
///   transaction: a statement can roll back the whole transaction (`INSERT
///   OR ROLLBACK`), and the savepoint must then be all that is lost.
///
/// `None` for another statement, such as COMMIT or PRAGMA, for a write in
/// an open transaction, and for a statement that needs more than
/// [`REFUSAL_STEP_LIMIT`] steps.
fn sqlite_result_without_a_change(
    sqlite_conn: &rusqlite::Connection,
    sql: &str,
) -> Option<QueryResult> {
    if GeneratedStatement::replayed(sql).is_read_only() {
        return sqlite_conn
            .prepare(sql)
            .is_ok_and(|statement| statement.readonly())
            .then(|| sqlite_result_within_step_limit(sqlite_conn, sql))
            .flatten();
    }
    const WRITES: [&str; 8] = [
        "INSERT", "REPLACE", "UPDATE", "DELETE", "WITH", "CREATE", "DROP", "ALTER",
    ];
    let first = tokenize(sql).into_iter().next()?;
    if !WRITES.iter().any(|keyword| first.is_keyword(keyword)) || !sqlite_conn.is_autocommit() {
        return None;
    }
    const SAVEPOINT: &str = "differential_fuzzer_refusal";
    if DifferentialOracle::execute_sqlite(sqlite_conn, &format!("SAVEPOINT {SAVEPOINT}")).is_error()
    {
        return None;
    }
    let result = sqlite_result_within_step_limit(sqlite_conn, sql);
    // The savepoint is gone when the statement rolled the transaction back.
    DifferentialOracle::execute_sqlite(sqlite_conn, &format!("ROLLBACK TO {SAVEPOINT}"));
    DifferentialOracle::execute_sqlite(sqlite_conn, &format!("RELEASE {SAVEPOINT}"));
    assert!(
        sqlite_conn.is_autocommit(),
        "SQLite must have no open transaction after the savepoint"
    );
    result
}

/// The largest number of steps of its bytecode that SQLite runs for a
/// statement which only SQLite runs. A statement that fires triggers with
/// joins can run for minutes, and its result only shows that SQLite runs
/// it. A statement that reaches the limit is skipped. A limit of steps, not
/// of time, gives the same answer on every machine.
const REFUSAL_STEP_LIMIT: usize = 1_000_000;

/// The result of SQLite for `sql`, or `None` when SQLite needs more than
/// [`REFUSAL_STEP_LIMIT`] steps for it.
fn sqlite_result_within_step_limit(
    sqlite_conn: &rusqlite::Connection,
    sql: &str,
) -> Option<QueryResult> {
    const STEPS_PER_CALL: usize = 1_000;
    let stopped = Arc::new(AtomicBool::new(false));
    let mut calls = 0;
    let stop = Arc::clone(&stopped);
    sqlite_conn.progress_handler(
        STEPS_PER_CALL as i32,
        Some(move || {
            calls += 1;
            let over = calls * STEPS_PER_CALL > REFUSAL_STEP_LIMIT;
            if over {
                stop.store(true, Ordering::Relaxed);
            }
            over
        }),
    );
    let result = DifferentialOracle::execute_sqlite(sqlite_conn, sql);
    sqlite_conn.progress_handler(0, None::<fn() -> bool>);
    (!stopped.load(Ordering::Relaxed)).then_some(result)
}

/// Whether SQLite itself gives another result for the query `sql` when it
/// reads or sorts the rows in another order, and that other result shows
/// that SQL does not define what Turso and SQLite differ on. `baseline` is
/// the result that SQLite gave for `sql`, and `turso` the result of Turso.
///
/// - Both engines give rows: SQLite must give other rows in another order,
///   and Turso must agree with SQLite in the columns that SQLite does not
///   change (see [`other_orders_explain_rows`]).
/// - Only Turso fails: SQLite must fail too in another order.
/// - Only SQLite fails: SQLite must give the rows of Turso in another
///   order. Example: sum() fails with "integer overflow" for 1, MAX, -1
///   and not for -1, 1, MAX.
///
/// The probe runs the query again on SQLite in three ways:
///
/// - With `PRAGMA reverse_unordered_selects`, which makes SQLite read each
///   table and index backwards where no ORDER BY asks for an order. This
///   shows a LIMIT without ORDER BY and an aggregate that depends on the
///   order of its input.
/// - With an ORDER BY that has no ties (see [`with_ties_broken`]), once
///   ascending and once descending. This shows a LIMIT, a scalar subquery
///   or an ordered aggregate that cuts or orders rows which are equal in
///   the ORDER BY terms.
/// - With the rows of each table in the order of their rowids (see
///   [`with_tables_in_order`]), once ascending and once descending. This
///   shows a window function that reads the rows next to a row, such as
///   `lead(a) OVER (ORDER BY b)`, when rows are equal in `b`. The pragma
///   does not show it: SQLite sorts the input of a window that has an
///   ORDER BY or a PARTITION BY, and it reads a table backwards only for a
///   query without a sort.
///
/// A query that passes all three can still be undefined, so the generator
/// keeps its own rules: the analysis of a LIMIT
/// (`GeneratedStatement::has_unordered_limit`), and an ORDER BY with every
/// column for a window function that reads the rows next to a row. The
/// probe covers statements that have no such rules: the candidates of the
/// shrinker and the scripts of the probe tool.
fn reference_result_is_unstable(
    sqlite_conn: &rusqlite::Connection,
    sql: &str,
    baseline: &QueryResult,
    turso: &QueryResult,
) -> bool {
    // Only a statement that writes nothing can run again.
    let read_only = sqlite_conn
        .prepare(sql)
        .is_ok_and(|statement| statement.readonly());
    if !read_only {
        return false;
    }

    if DifferentialOracle::execute_sqlite(sqlite_conn, "PRAGMA reverse_unordered_selects=ON")
        .is_error()
    {
        return false;
    }
    let reversed = DifferentialOracle::execute_sqlite(sqlite_conn, sql);
    let restored =
        DifferentialOracle::execute_sqlite(sqlite_conn, "PRAGMA reverse_unordered_selects=OFF");
    assert!(
        !restored.is_error(),
        "SQLite must turn reverse_unordered_selects off again"
    );

    let tokens = tokenize(sql);
    // The results of a rewrite of the query in its two directions.
    let in_both_directions = |rewrite: &dyn Fn(&str) -> Option<Vec<Token>>| {
        rewrite("ASC")
            .zip(rewrite("DESC"))
            .map(|(ascending, descending)| {
                (
                    DifferentialOracle::execute_sqlite(sqlite_conn, &render(&ascending)),
                    DifferentialOracle::execute_sqlite(sqlite_conn, &render(&descending)),
                )
            })
            // When the rewrite is not valid for the query, both fail, and
            // the rewrite shows nothing.
            .filter(|(ascending, descending)| !(ascending.is_error() && descending.is_error()))
    };
    let ties = in_both_directions(&|direction| with_ties_broken(&tokens, direction));
    // The copies of the tables have no indexes, so SQLite can choose
    // another plan for them, and a plan can change a result that no order
    // of the rows changes: the error of an expression that SQLite computes
    // from an index for a row that the rest of the WHERE clause removes.
    // Only a result that differs between the two directions depends on the
    // order of the rows.
    let tables =
        in_both_directions(&|direction| with_tables_in_order(sqlite_conn, &tokens, direction))
            .filter(|(ascending, descending)| query_results_differ(ascending, descending));
    let rewrites: Vec<(QueryResult, QueryResult)> = [ties, tables].into_iter().flatten().collect();

    match (turso, baseline) {
        (QueryResult::Error(_), _) | (_, QueryResult::Error(_)) => {
            // Whether `other`, a result of SQLite in another order, is what
            // the doc comment asks for.
            let explains = |other: &QueryResult| match turso {
                QueryResult::Error(_) => other.is_error(),
                QueryResult::Rows(_) | QueryResult::Ok => !query_results_differ(turso, other),
            };
            explains(&reversed)
                || rewrites
                    .iter()
                    .any(|(ascending, descending)| explains(ascending) || explains(descending))
        }
        (QueryResult::Rows(turso), QueryResult::Rows(baseline)) => {
            let mut others = vec![&reversed];
            for (ascending, descending) in &rewrites {
                if query_results_differ(ascending, descending) {
                    others.extend([ascending, descending]);
                }
            }
            other_orders_explain_rows(turso, baseline, &others)
        }
        (QueryResult::Rows(_) | QueryResult::Ok, QueryResult::Rows(_) | QueryResult::Ok) => {
            query_results_differ(baseline, &reversed)
                || rewrites
                    .iter()
                    .any(|(ascending, descending)| query_results_differ(ascending, descending))
        }
    }
}

/// Whether `others`, the results of SQLite for a query in other orders of
/// its rows, show that SQL does not define what the rows of Turso and the
/// rows `baseline` of SQLite differ on.
///
/// When SQLite gives an error or another number of rows in another order,
/// the whole result is not defined. When SQLite changes only the values of
/// some columns, only those columns are not defined: Turso must give the
/// rows of SQLite in the other columns. Example: SQLite gives `'x,y'` and
/// `'y,x'` for the first column of `SELECT group_concat(a), typeof(b) FROM
/// t`, so a difference in the second column is a failure.
fn other_orders_explain_rows(
    turso: &ResultSet,
    baseline: &ResultSet,
    others: &[&QueryResult],
) -> bool {
    let mut same_shape = Vec::new();
    for other in others {
        match other {
            QueryResult::Rows(other)
                if other.column_count() == baseline.column_count()
                    && other.len() == baseline.len() =>
            {
                same_shape.push(other);
            }
            QueryResult::Rows(_) | QueryResult::Ok | QueryResult::Error(_) => return true,
        }
    }
    let projection = |rows: &ResultSet, columns: &[usize]| {
        let rows = rows
            .rows()
            .iter()
            .map(|row| {
                Row(columns
                    .iter()
                    .map(|column| row.0[*column].clone())
                    .collect())
            })
            .collect();
        ResultSet::new(columns.len(), rows).expect("each row has every column")
    };
    let same = |a: &ResultSet, b: &ResultSet, columns: &[usize]| {
        diff_result_sets(&projection(a, columns), &projection(b, columns)).is_empty()
    };
    // The columns in which SQLite gives the same rows in each order. A
    // column is added only when the rows of all the columns so far stay the
    // same, because two columns can each keep their values and change which
    // values share a row.
    let mut stable: Vec<usize> = Vec::new();
    for column in 0..baseline.column_count() {
        stable.push(column);
        if same_shape
            .iter()
            .any(|other| !same(baseline, other, &stable))
        {
            stable.pop();
        }
    }
    if stable.len() == baseline.column_count() {
        return false;
    }
    turso.column_count() == baseline.column_count()
        && turso.len() == baseline.len()
        && same(turso, baseline, &stable)
}

/// Whether two results of a statement differ. A statement without result
/// columns and an empty row set are the same result.
pub fn query_results_differ(a: &QueryResult, b: &QueryResult) -> bool {
    match (a, b) {
        (QueryResult::Rows(a), QueryResult::Rows(b)) => !diff_result_sets(a, b).is_empty(),
        (QueryResult::Ok, QueryResult::Ok) | (QueryResult::Error(_), QueryResult::Error(_)) => {
            false
        }
        (QueryResult::Ok, QueryResult::Rows(rows)) | (QueryResult::Rows(rows), QueryResult::Ok) => {
            !rows.is_empty()
        }
        (QueryResult::Error(_), QueryResult::Rows(_) | QueryResult::Ok)
        | (QueryResult::Rows(_) | QueryResult::Ok, QueryResult::Error(_)) => true,
    }
}

/// `tokens` with more ORDER BY terms, in the direction `direction`, where
/// the result can depend on the order of rows that are equal in the given
/// ORDER BY terms:
///
/// - Every result column is added to the ORDER BY of the statement when it
///   has a LIMIT, and of each subquery: a subquery in place of a value gives
///   its first row. A query without ORDER BY gets one.
/// - The first argument of an aggregate is added to the ORDER BY in its
///   arguments, as in `group_concat(a ORDER BY b)`. An aggregate that joins
///   its input values, such as `group_concat(DISTINCT a)`, gets an ORDER BY
///   with its first argument.
///
/// Returns `None` when there is no such place. A query whose result columns
/// cannot be counted (`*`) is left as it is.
pub(crate) fn with_ties_broken(tokens: &[Token], direction: &str) -> Option<Vec<Token>> {
    let nesting = Nesting::of(tokens);
    let comma = || Token::new(TokenKind::Punct, ",".to_string());
    // (index to insert at, tokens to insert).
    let mut inserts: Vec<(usize, Vec<Token>)> = Vec::new();

    // The queries: the statement, and each bracket group that starts with
    // SELECT. `start..end` are the tokens of the query.
    let mut queries = vec![(0, tokens.len(), true)];
    for open in 0..tokens.len() {
        if let Some(close) = nesting.close_of(open) {
            if tokens[open].is_punct("(")
                && tokens.get(open + 1).is_some_and(|t| t.is_keyword("SELECT"))
            {
                queries.push((open + 1, close, false));
            }
        }
    }
    for (start, end, is_statement) in queries {
        let Some(depth) = (start < end).then(|| nesting.depth(start)) else {
            continue;
        };
        let at_depth = |index: usize| nesting.depth(index) == depth;
        let find = |from: usize, to: usize, keywords: &[&str]| {
            (from..to).find(|&i| {
                at_depth(i) && keywords.iter().any(|keyword| tokens[i].is_keyword(keyword))
            })
        };
        let limit = find(start, end, &["LIMIT"]);
        // The rows of a statement are compared as a multiset, so only a
        // LIMIT makes their order matter.
        if is_statement && limit.is_none() {
            continue;
        }
        let Some(select) = find(start, end, &["SELECT"]) else {
            continue;
        };
        let list_end = find(
            select + 1,
            end,
            &[
                "FROM",
                "WHERE",
                "GROUP",
                "ORDER",
                "LIMIT",
                "UNION",
                "EXCEPT",
                "INTERSECT",
            ],
        )
        .unwrap_or(end);
        if (select + 1..list_end).any(|i| at_depth(i) && tokens[i].is_punct("*")) {
            continue;
        }
        let columns = 1
            + (select + 1..list_end)
                .filter(|&i| at_depth(i) && tokens[i].is_punct(","))
                .count();
        let insert_at = limit.unwrap_or(end);
        let mut terms = Vec::new();
        if (start..insert_at)
            .rev()
            .any(|i| at_depth(i) && tokens[i].is_keyword("ORDER"))
        {
            terms.push(comma());
        } else {
            terms.push(Token::word("ORDER"));
            terms.push(Token::word("BY"));
        }
        for column in 1..=columns {
            if column > 1 {
                terms.push(comma());
            }
            terms.push(Token::number(&column.to_string()));
            terms.push(Token::word(direction));
        }
        inserts.push((insert_at, terms));
    }

    // The aggregates whose result depends on the order of their input: a
    // call whose arguments have an ORDER BY, and a call that joins its
    // input values in the order in which it reads them.
    const JOINS_ITS_INPUT: [&str; 4] = [
        "group_concat",
        "string_agg",
        "json_group_array",
        "jsonb_group_array",
    ];
    for open in 0..tokens.len() {
        let Some(close) = nesting.close_of(open) else {
            continue;
        };
        let is_call = tokens[open].is_punct("(")
            && open > 0
            && tokens[open - 1].kind == TokenKind::Word
            && !tokens[open + 1].is_keyword("SELECT");
        if !is_call {
            continue;
        }
        let depth = nesting.depth(open) + 1;
        let at_depth = |index: usize| nesting.depth(index) == depth;
        let order = (open + 1..close).find(|&i| at_depth(i) && tokens[i].is_keyword("ORDER"));
        let joins_its_input = JOINS_ITS_INPUT
            .iter()
            .any(|name| tokens[open - 1].is_keyword(name));
        if order.is_none() && !joins_its_input {
            continue;
        }
        let arguments_end = order.unwrap_or(close);
        let first = if tokens[open + 1].is_keyword("DISTINCT") {
            open + 2
        } else {
            open + 1
        };
        let argument_end = (first..arguments_end)
            .find(|&i| at_depth(i) && tokens[i].is_punct(","))
            .unwrap_or(arguments_end);
        if first >= argument_end {
            continue;
        }
        let mut terms = match order {
            Some(_) => vec![comma()],
            None => vec![Token::word("ORDER"), Token::word("BY")],
        };
        terms.extend_from_slice(&tokens[first..argument_end]);
        terms.push(Token::word(direction));
        inserts.push((close, terms));
    }

    if inserts.is_empty() {
        return None;
    }
    // Insert from the end, so that the earlier indexes stay valid.
    inserts.sort_by_key(|(at, _)| std::cmp::Reverse(*at));
    let mut out = tokens.to_vec();
    for (at, terms) in inserts {
        out.splice(at..at, terms);
    }
    Some(out)
}

/// `tokens` with a WITH clause in front that gives each table that the query
/// names the rows of that table in the order `direction` of their rowids:
///
/// ```sql
/// WITH "t" AS MATERIALIZED (SELECT * FROM "main"."t" ORDER BY rowid DESC)
/// SELECT lead(a) OVER (ORDER BY b) FROM t
/// ```
///
/// The query reads the same rows and columns, with the column types and
/// collations of the table, in another order. The copy has no indexes, so
/// SQLite can also choose another plan: the caller uses the two directions
/// only when their results differ. A query that names a table with its
/// database (`main.t`) reads that table itself. A query that the WITH clause makes invalid, such as one that
/// reads `t.rowid`, fails in both directions.
///
/// Returns `None` when the statement is not a query or names no table with
/// rowids.
fn with_tables_in_order(
    sqlite_conn: &rusqlite::Connection,
    tokens: &[Token],
    direction: &str,
) -> Option<Vec<Token>> {
    let has_with = tokens.first()?.is_keyword("WITH");
    if !has_with && !tokens[0].is_keyword("SELECT") {
        return None;
    }
    // A name without a database is the table of the temp database first,
    // then of main, then of each attached database in the order of ATTACH.
    let tables: Vec<(String, String)> = sqlite_conn
        .prepare(
            "SELECT list.schema, list.name
             FROM pragma_table_list AS list
             JOIN pragma_database_list AS database ON database.name = list.schema
             WHERE list.type = 'table' AND list.wr = 0 AND substr(list.name, 1, 7) <> 'sqlite_'
             ORDER BY database.name <> 'temp', database.seq",
        )
        .and_then(|mut statement| {
            statement
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
                .collect()
        })
        .ok()?;
    let named: HashSet<String> = tokens.iter().filter_map(Token::name).collect();
    let mut copied = HashSet::new();
    let copies: Vec<String> = tables
        .iter()
        .filter(|(_, table)| {
            let name = table.to_lowercase();
            named.contains(&name) && copied.insert(name)
        })
        .map(|(database, table)| {
            format!(
                "{} AS MATERIALIZED (SELECT * FROM {}.{} ORDER BY rowid {direction})",
                quoted(table),
                quoted(database),
                quoted(table)
            )
        })
        .collect();
    if copies.is_empty() {
        return None;
    }
    let mut clause = tokenize(&copies.join(", "));
    // The copies go in front of the WITH clause of the query, if it has one.
    let at = if has_with {
        clause.push(Token::new(TokenKind::Punct, ",".to_string()));
        1 + usize::from(
            tokens
                .get(1)
                .is_some_and(|token| token.is_keyword("RECURSIVE")),
        )
    } else {
        clause.insert(0, Token::word("WITH"));
        0
    };
    let mut out = tokens.to_vec();
    out.splice(at..at, clause);
    Some(out)
}

/// `name` in double quotes, so that any name is a valid identifier.
fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// The warning for a row mismatch on a query whose rows SQLite itself
/// changes when it reads the tables in another order.
fn format_unstable_reference_warning(stmt: &GeneratedStatement) -> String {
    format!(
        "UNSTABLE_REFERENCE_WARNING sql_hash={:016x}\n  SQL(prefix): {}",
        sql_hash(&stmt.sql),
        short_sql(&stmt.sql, 240),
    )
}

/// Compare the rows of every table of `schema` on both engines, as the
/// oracle does after a write. Returns the failure, if any.
pub(crate) fn table_snapshot_failure(
    turso_conn: &Arc<turso_core::Connection>,
    sqlite_conn: &rusqlite::Connection,
    schema: &Schema,
    rowids: HiddenRowids,
) -> Option<Failure> {
    let stmt = GeneratedStatement::replayed("-- comparison of the tables");
    match DifferentialOracle::verify_table_snapshots(turso_conn, sqlite_conn, schema, &stmt, rowids)
    {
        OracleResult::Fail(failure) => Some(failure),
        OracleResult::Pass
        | OracleResult::PassWithUnnestingInvariant
        | OracleResult::Skipped(_)
        | OracleResult::AcceptedGap(_)
        | OracleResult::Warning(_) => None,
    }
}

/// Run `PRAGMA integrity_check` on both engines. Returns a description of
/// the first result that is not "ok".
pub(crate) fn integrity_check_failure(
    turso_conn: &Arc<turso_core::Connection>,
    sqlite_conn: &rusqlite::Connection,
) -> Option<String> {
    let sql = "PRAGMA integrity_check";
    let results = [
        ("Turso", DifferentialOracle::execute_turso(turso_conn, sql)),
        (
            "SQLite",
            DifferentialOracle::execute_sqlite(sqlite_conn, sql),
        ),
    ];
    for (engine, result) in results {
        match result {
            QueryResult::Rows(rows)
                if rows.len() == 1
                    && rows.rows()[0].0.as_slice() == [QueryValue::Text("ok".to_string())] => {}
            QueryResult::Rows(rows) => {
                return Some(format!("{engine} integrity check failed: {rows:?}"));
            }
            QueryResult::Error(error) => {
                return Some(format!("{engine} integrity check errored: {error}"));
            }
            QueryResult::Ok => {
                return Some(format!("{engine} integrity check returned no results"));
            }
        }
    }
    None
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
pub(crate) fn transaction_ended(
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
pub(crate) fn foreign_key_violations_differ(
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
pub(crate) fn chosen_value_columns(
    sqlite_conn: &rusqlite::Connection,
    sql: &str,
) -> Vec<Option<ChosenValue>> {
    let Some(select) = parse_select(sql) else {
        return Vec::new();
    };
    chosen_columns(sqlite_conn, sql, &select, &mut Vec::new())
}

/// Per result column of `select`, which SQLite prepares from `sql`: how to
/// compare the column when `select`, or a FROM subquery or CTE whose column
/// it reads, chose its value, otherwise `None`. `open_ctes` names the CTEs
/// whose definitions are being read, so that a recursive CTE is read once.
fn chosen_columns(
    sqlite_conn: &rusqlite::Connection,
    sql: &str,
    select: &Select,
    open_ctes: &mut Vec<String>,
) -> Vec<Option<ChosenValue>> {
    let Some(columns) = origin_columns(sqlite_conn, sql) else {
        return Vec::new();
    };

    let mut chosen = vec![false; columns.len()];
    let arms: Vec<&OneSelect> = std::iter::once(&select.body.select)
        .chain(
            select
                .body
                .compounds
                .iter()
                .map(|compound| &compound.select),
        )
        .collect();
    if select
        .body
        .compounds
        .iter()
        .any(|compound| compound.operator != CompoundOperator::UnionAll)
    {
        chosen.fill(true);
    }
    // A FROM subquery or CTE that chose a value passes it on in the result
    // columns that read that column of it.
    let mut fed: Vec<Option<ChosenValue>> = vec![None; columns.len()];
    for arm in &arms {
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
        if distinctness == &Some(SelectDistinctness::Distinct)
            && !distinct_reads_a_unique_key(
                sqlite_conn,
                select,
                from.as_ref(),
                result_columns,
                &columns,
            )
        {
            chosen.fill(true);
        }
        if let Some(group_by) = group_by {
            for (position, chosen) in chosen.iter_mut().enumerate() {
                *chosen |= group_by
                    .exprs
                    .iter()
                    .any(|term| groups_by_result_column(term, result_columns, position));
            }
        }
        if let Some(from) = from {
            let items = from_items(sqlite_conn, select.with.as_ref(), from, open_ctes);
            for (fed, read) in fed.iter_mut().zip(read_columns(result_columns, &items)) {
                if let Some(read) = read {
                    let fed = fed.get_or_insert(read);
                    fed.integer_matches_real |= read.integer_matches_real;
                }
            }
        }
    }

    let integer_matches_real = if select.body.compounds.is_empty() {
        columns
            .iter()
            .map(|column| {
                column.as_ref().is_some_and(|column| {
                    declared_type_numbers(&column.declared_type) == Numbers::BOTH
                })
            })
            .collect()
    } else {
        compound_integer_matches_real(sqlite_conn, select, &arms, columns.len())
    };

    columns
        .into_iter()
        .zip(chosen)
        .zip(fed)
        .zip(integer_matches_real)
        .map(|(((column, chosen), fed), integer_matches_real)| {
            if !chosen && fed.is_none() {
                return None;
            }
            let column = column?;
            Some(ChosenValue {
                collation: ChosenValueCollation::from_name(&column.collation)?,
                integer_matches_real: integer_matches_real
                    || fed.is_some_and(|fed| fed.integer_matches_real),
            })
        })
        .collect()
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
                let (_, table, origin, declared_type, collation, not_null, primary_key, _) =
                    prepared.column_metadata(column).ok()??;
                Some(OriginColumn {
                    table: table.to_str().ok()?.to_ascii_lowercase(),
                    declared_type: declared_type
                        .and_then(|declared_type| declared_type.to_str().ok())
                        .unwrap_or("")
                        .to_ascii_uppercase(),
                    collation: collation
                        .and_then(|collation| collation.to_str().ok())?
                        .to_string(),
                    unique: !origin.is_empty()
                        && primary_key
                        && (not_null || declared_type_is_integer(declared_type)),
                })
            })
            .collect(),
    )
}

/// The table column behind a result column, as SQLite reports it.
struct OriginColumn {
    /// Table name, in lowercase.
    table: String,
    /// Declared type, in uppercase; empty when the column has none.
    declared_type: String,
    collation: String,
    /// Whether the column alone is a primary key that holds no NULL, so no
    /// two rows of the table share its value.
    unique: bool,
}

fn declared_type_is_integer(declared_type: Option<&std::ffi::CStr>) -> bool {
    declared_type
        .and_then(|declared_type| declared_type.to_str().ok())
        .is_some_and(|declared_type| declared_type.eq_ignore_ascii_case("INTEGER"))
}

/// Which kinds of number with an integer value a result column can hold: the
/// integer 2, the real 2.0, or both.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Numbers {
    integer: bool,
    real: bool,
}

impl Numbers {
    const NONE: Numbers = Numbers {
        integer: false,
        real: false,
    };
    const INTEGER: Numbers = Numbers {
        integer: true,
        real: false,
    };
    const REAL: Numbers = Numbers {
        integer: false,
        real: true,
    };
    const BOTH: Numbers = Numbers {
        integer: true,
        real: true,
    };

    fn union(self, other: Numbers) -> Numbers {
        Numbers {
            integer: self.integer || other.integer,
            real: self.real || other.real,
        }
    }
}

/// Which numbers with an integer value a column with `declared_type` (in
/// uppercase) holds, by its affinity, determined by the rules in
/// <https://sqlite.org/datatype3.html#determination_of_column_affinity>.
/// INTEGER and NUMERIC affinity store the real 2.0 as the integer 2, REAL
/// affinity stores the integer 2 as the real 2.0, TEXT affinity stores both
/// as text, and only BLOB affinity keeps each value's storage class.
fn declared_type_numbers(declared_type: &str) -> Numbers {
    let has = |part| declared_type.contains(part);
    if has("INT") {
        Numbers::INTEGER
    } else if has("CHAR") || has("CLOB") || has("TEXT") {
        Numbers::NONE
    } else if declared_type.is_empty() || has("BLOB") {
        Numbers::BOTH
    } else if has("REAL") || has("FLOA") || has("DOUB") {
        Numbers::REAL
    } else {
        Numbers::INTEGER
    }
}

/// Which numbers with an integer value the result column `expr` without a
/// table column behind it can hold. A numeric literal holds its own kind; a
/// text, blob or NULL literal holds none; any other expression may hold both.
fn expression_numbers(expr: &Expr) -> Numbers {
    match expr {
        Expr::Literal(Literal::Numeric(number)) => {
            let is_hex = number.starts_with("0x") || number.starts_with("0X");
            if !is_hex && number.contains(['.', 'e', 'E']) {
                Numbers::REAL
            } else {
                Numbers::INTEGER
            }
        }
        Expr::Literal(Literal::True | Literal::False) => Numbers::INTEGER,
        Expr::Literal(Literal::String(_) | Literal::Blob(_) | Literal::Null) => Numbers::NONE,
        Expr::Unary(UnaryOperator::Negative | UnaryOperator::Positive, operand) => {
            expression_numbers(operand)
        }
        Expr::Parenthesized(exprs) if exprs.len() == 1 => expression_numbers(&exprs[0]),
        _ => Numbers::BOTH,
    }
}

/// Per result column of the compound SELECT `select` with the arms `arms`,
/// whether the operator may compare an integer and a real with the same
/// value as equal: some arm holds both in the column, or one arm holds an
/// integer and another a real.
fn compound_integer_matches_real(
    sqlite_conn: &rusqlite::Connection,
    select: &Select,
    arms: &[&OneSelect],
    width: usize,
) -> Vec<bool> {
    let mut numbers = vec![Numbers::NONE; width];
    for arm in arms {
        let arm_numbers: Vec<Numbers> = match arm {
            OneSelect::Values(rows) => (0..width)
                .map(|position| {
                    rows.iter()
                        .map(|row| {
                            row.get(position)
                                .map_or(Numbers::BOTH, |expr| expression_numbers(expr))
                        })
                        .fold(Numbers::NONE, Numbers::union)
                })
                .collect(),
            OneSelect::Select {
                columns: result_columns,
                ..
            } => {
                let arm_select = Select {
                    with: select.with.clone(),
                    body: SelectBody {
                        select: (*arm).clone(),
                        compounds: Vec::new(),
                    },
                    order_by: Vec::new(),
                    limit: None,
                };
                let only_expressions = result_columns
                    .iter()
                    .all(|column| matches!(column, ResultColumn::Expr(..)));
                match origin_columns(sqlite_conn, &arm_select.to_string()) {
                    Some(origins) => origins
                        .iter()
                        .enumerate()
                        .map(
                            |(position, origin)| match (origin, result_columns.get(position)) {
                                (Some(origin), _) => declared_type_numbers(&origin.declared_type),
                                (None, Some(ResultColumn::Expr(expr, _))) if only_expressions => {
                                    expression_numbers(expr)
                                }
                                (None, _) => Numbers::BOTH,
                            },
                        )
                        .collect(),
                    None => vec![Numbers::BOTH; width],
                }
            }
        };
        for (numbers, arm_numbers) in numbers.iter_mut().zip(arm_numbers) {
            *numbers = numbers.union(arm_numbers);
        }
    }
    numbers
        .into_iter()
        .map(|numbers| numbers == Numbers::BOTH)
        .collect()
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
/// `result_columns`: it names the column's position or alias, has the same
/// text, or names the same column.
fn groups_by_result_column(term: &Expr, result_columns: &[ResultColumn], position: usize) -> bool {
    if result_columns
        .iter()
        .any(|column| !matches!(column, ResultColumn::Expr(..)))
    {
        return false;
    }
    let Some(ResultColumn::Expr(expr, alias)) = result_columns.get(position) else {
        return false;
    };
    if let Expr::Literal(Literal::Numeric(number)) = term {
        return number.parse::<usize>() == Ok(position + 1);
    }
    if let (Expr::Id(name), Some(alias)) = (term, alias) {
        if name.as_str().eq_ignore_ascii_case(alias.name().as_str()) {
            return true;
        }
    }
    if term.to_string() == expr.to_string() {
        return true;
    }
    match (column_name(term), column_name(expr)) {
        (Some(term), Some(expr)) => term.eq_ignore_ascii_case(expr),
        _ => false,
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
    /// Per column, how to compare it when the subquery or CTE chose its
    /// value; empty for a table.
    chosen: Vec<Option<ChosenValue>>,
    /// The columns in the USING clause of its join, in lowercase.
    using: Vec<String>,
    /// Whether its join is NATURAL.
    natural: bool,
}

impl FromItem {
    fn chosen_at(&self, index: usize) -> Option<ChosenValue> {
        self.chosen.get(index).copied().flatten()
    }

    fn is_named(&self, name: &Name) -> bool {
        self.name
            .as_deref()
            .is_some_and(|own| own.eq_ignore_ascii_case(name.as_str()))
    }
}

/// The items of `from`, in order, with the chosen columns of each FROM
/// subquery and of each CTE of `with` that `from` reads. A parenthesized
/// join is one item whose columns no subquery chose.
fn from_items(
    sqlite_conn: &rusqlite::Connection,
    with: Option<&With>,
    from: &FromClause,
    open_ctes: &mut Vec<String>,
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
        let (name, chosen) = match table {
            SelectTable::Select {
                select, alias: as_, ..
            } => {
                let source = with_scope(select, with);
                (
                    alias(as_),
                    chosen_columns(sqlite_conn, &source.to_string(), &source, open_ctes),
                )
            }
            SelectTable::Table(qualified, as_, _) => {
                let table_name = lowercase(&qualified.name);
                let cte = with
                    .filter(|_| qualified.namespace.is_none())
                    .and_then(|with| {
                        with.ctes
                            .iter()
                            .find(|cte| lowercase(&cte.tbl_name) == table_name)
                    });
                let chosen = match cte {
                    Some(cte) if !open_ctes.contains(&table_name) => {
                        open_ctes.push(table_name.clone());
                        let source = with_scope(&cte.select, with);
                        let chosen =
                            chosen_columns(sqlite_conn, &source.to_string(), &source, open_ctes);
                        open_ctes.pop();
                        chosen
                    }
                    _ => Vec::new(),
                };
                (alias(as_).or(Some(table_name)), chosen)
            }
            SelectTable::TableCall(qualified, _, as_) => (
                alias(as_).or_else(|| Some(lowercase(&qualified.name))),
                Vec::new(),
            ),
            SelectTable::Sub(_, as_) => (alias(as_), Vec::new()),
            SelectTable::RowsFrom(..) => unreachable!("the SQLite parser writes no ROWS FROM"),
        };
        items.push(FromItem {
            name,
            columns: star_columns(sqlite_conn, with, table),
            chosen,
            using: match join.and_then(|join| join.constraint.as_ref()) {
                Some(JoinConstraint::Using(names)) => names.iter().map(lowercase).collect(),
                _ => Vec::new(),
            },
            natural: join.is_some_and(|join| {
                matches!(join.operator, JoinOperator::TypedJoin(Some(join_type))
                    if join_type.contains(JoinType::NATURAL))
            }),
        });
    }
    items
}

/// The column names, in lowercase, of `SELECT * FROM table` with the CTEs
/// of `with` in scope; `None` when SQLite cannot prepare it.
fn star_columns(
    sqlite_conn: &rusqlite::Connection,
    with: Option<&With>,
    table: &SelectTable,
) -> Option<Vec<String>> {
    let select = Select {
        with: with.cloned(),
        body: SelectBody {
            select: OneSelect::Select {
                distinctness: None,
                columns: vec![ResultColumn::Star],
                from: Some(FromClause {
                    select: Box::new(table.clone()),
                    joins: Vec::new(),
                }),
                where_clause: None,
                group_by: None,
                window_clause: Vec::new(),
            },
            compounds: Vec::new(),
        },
        order_by: Vec::new(),
        limit: None,
    };
    let prepared = sqlite_conn.prepare(&select.to_string()).ok()?;
    Some(
        prepared
            .column_names()
            .into_iter()
            .map(str::to_ascii_lowercase)
            .collect(),
    )
}

/// Per result column of `result_columns`, which read `items`, the chosen
/// value of the subquery or CTE column that it reads; `None` for a column
/// that reads a table or no column. The list ends early where SQLite could
/// not list the columns of a `*`.
fn read_columns(result_columns: &[ResultColumn], items: &[FromItem]) -> Vec<Option<ChosenValue>> {
    let mut read = Vec::new();
    for result_column in result_columns {
        match result_column {
            ResultColumn::Expr(expr, _) => read.push(read_column(expr, items)),
            ResultColumn::Star => {
                // `*` leaves out the column of the right item of a USING or
                // NATURAL join that the join merges with a column to its left.
                let Some(item_columns) = items
                    .iter()
                    .map(|item| item.columns.as_ref())
                    .collect::<Option<Vec<_>>>()
                else {
                    return read;
                };
                for (position, (item, columns)) in items.iter().zip(&item_columns).enumerate() {
                    for (index, column) in columns.iter().enumerate() {
                        let merged = item.using.contains(column)
                            || (item.natural
                                && item_columns[..position]
                                    .iter()
                                    .any(|left| left.contains(column)));
                        if !merged {
                            read.push(item.chosen_at(index));
                        }
                    }
                }
            }
            ResultColumn::TableStar(name) => {
                let Some(item) = items.iter().find(|item| item.is_named(name)) else {
                    return read;
                };
                let Some(columns) = &item.columns else {
                    return read;
                };
                read.extend((0..columns.len()).map(|index| item.chosen_at(index)));
            }
        }
    }
    read
}

/// The chosen value of the subquery or CTE column of `items` that the
/// result column `expr` reads. A qualified column reads the item with that
/// name; an unqualified one reads the leftmost item that has the column.
fn read_column(expr: &Expr, items: &[FromItem]) -> Option<ChosenValue> {
    match expr {
        Expr::Id(column) | Expr::Name(column) => {
            for item in items {
                let index = item
                    .columns
                    .as_ref()?
                    .iter()
                    .position(|own| own.eq_ignore_ascii_case(column.as_str()));
                if let Some(index) = index {
                    return item.chosen_at(index);
                }
            }
            None
        }
        Expr::Qualified(table, column) => {
            let item = items.iter().find(|item| item.is_named(table))?;
            let index = item
                .columns
                .as_ref()?
                .iter()
                .position(|own| own.eq_ignore_ascii_case(column.as_str()))?;
            item.chosen_at(index)
        }
        Expr::Parenthesized(exprs) if exprs.len() == 1 => read_column(&exprs[0], items),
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
            return OracleResult::Fail(Failure::new(
                Divergence::Reexecution,
                format!(
                    "Turso prepared the statement once but not again:\n  SQL: {stmt}\n  Error: {error}"
                ),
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
                return OracleResult::Fail(Failure::new(
                    Divergence::Reexecution,
                    format!(
                        "Re-executing after a reset failed (attempt {attempt}, reset after {rows_before_reset} rows):\n  SQL: {stmt}\n  Error: {error}"
                    ),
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
            return OracleResult::Fail(Failure::new(
                Divergence::Reexecution,
                format!(
                    "Re-execution after a reset returned different rows (attempt {attempt}, reset after {rows_before_reset} rows, {compared}):\n  SQL: {stmt}\n  First run: {} rows\n  Rerun: {} rows\n{}",
                    first_run.len(),
                    rerun.len(),
                    diff_result_sets(&rerun, first_run).describe("Rerun", "First run", 20),
                ),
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

    fn fail() -> OracleResult {
        OracleResult::Fail(Failure::new(Divergence::Harness, "test".to_string()))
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

        assert!(fail().is_fail());
        assert!(!fail().is_pass());
        assert!(!fail().is_warning());
    }

    #[test]
    fn an_error_of_one_engine_is_unstable_only_when_sqlite_shows_the_same_outcome() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE t (a);
             INSERT INTO t VALUES (1), (2);
             CREATE TABLE late (n);
             INSERT INTO late VALUES (-1), (1), (9223372036854775807);
             CREATE TABLE early (n);
             INSERT INTO early VALUES (9223372036854775807), (1), (-1);",
        )
        .unwrap();
        let run = |sql: &str| DifferentialOracle::execute_sqlite(&conn, sql);
        let unstable = |sql: &str, turso: &QueryResult| {
            reference_result_is_unstable(&conn, sql, &run(sql), turso)
        };
        let error = QueryResult::Error("integer overflow".to_string());

        // Only Turso fails. SQLite fails too when it reads `late` from the
        // end, so the error depends on the order of the rows.
        assert!(!run("SELECT sum(n) FROM late").is_error());
        assert!(unstable("SELECT sum(n) FROM late", &error));
        // SQLite gives another row in another order, but it never fails:
        // the error of Turso is a failure.
        assert!(!unstable("SELECT a FROM t LIMIT 1", &error));
        assert!(!unstable("SELECT a FROM t", &error));

        // Only SQLite fails. In another order it gives the sum that Turso
        // gives.
        assert!(run("SELECT sum(n) FROM early").is_error());
        assert!(unstable(
            "SELECT sum(n) FROM early",
            &run("SELECT 9223372036854775807")
        ));
        // Turso gives another value than SQLite gives in any order.
        assert!(!unstable("SELECT sum(n) FROM early", &run("SELECT 5")));
    }

    #[test]
    fn a_window_over_equal_rows_is_unstable_only_in_the_column_that_reads_neighbor_rows() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE t0 (c0);
             INSERT INTO t0 VALUES (0), (0);
             CREATE TABLE t1 (c1, c2);
             INSERT INTO t1 VALUES (0, 'x'), (1, 'y');",
        )
        .unwrap();
        let run = |sql: &str| DifferentialOracle::execute_sqlite(&conn, sql);
        // `turso` is a query that gives the rows of Turso.
        let unstable = |sql: &str, turso: &str| {
            reference_result_is_unstable(&conn, sql, &run(sql), &run(turso))
        };

        // The four rows of the join are equal in the ORDER BY of `lead`, so
        // `lead` gives the c2 of any other row. SQLite reads t0 in the outer
        // loop. An engine that reads t1 there gives the rows of `turso`.
        let join = "SELECT c1, lead(c2) OVER (ORDER BY 0) FROM t0 JOIN t1";
        assert!(!query_results_differ(
            &run(join),
            &run("VALUES (0, 'y'), (1, 'x'), (0, 'y'), (1, NULL)")
        ));
        let turso = "VALUES (0, 'x'), (0, 'y'), (1, 'y'), (1, NULL)";
        assert!(unstable(join, turso));
        // The first column is the same in each order of the rows.
        assert!(!unstable(
            join,
            "VALUES (5, 'x'), (0, 'y'), (1, 'y'), (1, NULL)"
        ));

        // No two rows are equal in this ORDER BY, so each difference is a
        // failure.
        let ordered = "SELECT c1, lead(c2) OVER (ORDER BY c1) FROM t1";
        assert!(!unstable(ordered, "VALUES (0, NULL), (1, 'x')"));
        // rank() gives equal rows the same number in each order.
        let rank = "SELECT c1, rank() OVER (ORDER BY 0) FROM t0 JOIN t1";
        assert!(!unstable(rank, "VALUES (0, 1), (1, 2), (0, 3), (1, 4)"));
    }

    #[test]
    fn tables_in_order_gives_each_named_table_a_copy_in_a_with_clause() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE t (a);
             CREATE TABLE \"two words\" (a);
             CREATE TABLE other (a);
             CREATE TABLE keyed (a PRIMARY KEY) WITHOUT ROWID;
             CREATE VIEW v AS SELECT a FROM t;
             CREATE TEMP TABLE shadow (a);
             CREATE TABLE main.shadow (a);",
        )
        .unwrap();
        let rewrite = |sql: &str| {
            with_tables_in_order(&conn, &tokenize(sql), "DESC").map(|tokens| render(&tokens))
        };
        // `render` writes no space between a word and a bracket.
        let copy = |database: &str, table: &str| {
            format!(
                "\"{table}\" AS MATERIALIZED(SELECT * FROM \"{database}\".\"{table}\" ORDER BY rowid DESC)"
            )
        };

        assert_eq!(
            rewrite("SELECT a FROM T"),
            Some(format!("WITH {} SELECT a FROM T", copy("main", "t")))
        );
        assert_eq!(
            rewrite("SELECT 1 FROM \"two words\""),
            Some(format!(
                "WITH {} SELECT 1 FROM \"two words\"",
                copy("main", "two words")
            ))
        );
        // The copies go in front of the WITH clause of the query.
        assert_eq!(
            rewrite("WITH c AS (SELECT a FROM t) SELECT a FROM c"),
            Some(format!(
                "WITH {}, c AS (SELECT a FROM t) SELECT a FROM c",
                copy("main", "t")
            ))
        );
        assert_eq!(
            rewrite("WITH RECURSIVE c AS (SELECT a FROM t) SELECT a FROM c"),
            Some(format!(
                "WITH RECURSIVE {}, c AS (SELECT a FROM t) SELECT a FROM c",
                copy("main", "t")
            ))
        );
        // A name without a database is the temp table.
        assert_eq!(
            rewrite("SELECT a FROM shadow"),
            Some(format!(
                "WITH {} SELECT a FROM shadow",
                copy("temp", "shadow")
            ))
        );
        // A table without rowids and a view have no copy, and a statement
        // that is not a query has no WITH clause.
        assert_eq!(rewrite("SELECT a FROM keyed JOIN v"), None);
        assert_eq!(rewrite("SELECT 1"), None);
        assert_eq!(rewrite("PRAGMA table_info(t)"), None);
        assert_eq!(rewrite("INSERT INTO other SELECT a FROM t"), None);
    }

    #[test]
    fn a_query_that_the_copies_of_the_tables_make_invalid_is_not_unstable() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE t (a, b); INSERT INTO t VALUES ('x', 0), ('y', 0);")
            .unwrap();
        let run = |sql: &str| DifferentialOracle::execute_sqlite(&conn, sql);
        let error = QueryResult::Error("no such column".to_string());

        // The copy of `t` has no rowid, so the query fails with the copy in
        // each direction. That does not show that SQLite fails in another
        // order of the rows.
        let sql = "SELECT t.rowid, lead(a) OVER (ORDER BY b, rowid) FROM t";
        assert!(!run(sql).is_error());
        assert!(!reference_result_is_unstable(&conn, sql, &run(sql), &error));
        assert!(!reference_result_is_unstable(
            &conn,
            sql,
            &run(sql),
            &run("VALUES (1, 'x'), (2, NULL)")
        ));
    }

    #[test]
    fn a_result_that_only_the_plan_of_the_copies_changes_is_not_unstable() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE t (a, b);
             INSERT INTO t VALUES (1, 5), (2, -9223372036854775808);
             CREATE INDEX i ON t (b);",
        )
        .unwrap();
        let run = |sql: &str| DifferentialOracle::execute_sqlite(&conn, sql);

        // SQLite computes abs(b) from the index for the second row, before
        // it reads the row and sees that `a = 1` removes it. The copies of
        // `t` have no index, so SQLite reads the terms from the left and
        // gives the row in both directions. No order of the rows gives the
        // row with the index, so the error is not a result of the order.
        let sql = "SELECT a FROM t WHERE b <= 5 AND a = 1 AND abs(b) > 0";
        assert!(run(sql).is_error());
        let tokens = tokenize(sql);
        for direction in ["ASC", "DESC"] {
            let copy = with_tables_in_order(&conn, &tokens, direction).unwrap();
            assert!(!query_results_differ(
                &run(&render(&copy)),
                &run("SELECT 1")
            ));
        }
        assert!(!reference_result_is_unstable(
            &conn,
            sql,
            &run(sql),
            &run("SELECT 1")
        ));
    }

    #[test]
    fn a_difference_in_a_column_that_sqlite_does_not_change_is_not_unstable() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE t (a, b); INSERT INTO t VALUES ('x', 0), ('y', 0);")
            .unwrap();
        let run = |sql: &str| DifferentialOracle::execute_sqlite(&conn, sql);
        // `turso` is a query that gives the rows of Turso.
        let unstable = |sql: &str, turso: &str| {
            reference_result_is_unstable(&conn, sql, &run(sql), &run(turso))
        };

        // SQLite gives 'x,y' or 'y,x' for the first column, and 'text' for
        // the second column in each order.
        let aggregate = "SELECT group_concat(a), 'text' FROM t";
        assert!(unstable(aggregate, "SELECT 'y,x', 'text'"));
        assert!(!unstable(aggregate, "SELECT 'x,y', 'blob'"));
        assert!(!unstable(aggregate, "SELECT 'y,x', 'blob'"));

        let subquery = "SELECT (SELECT a FROM t), 'text'";
        assert!(unstable(subquery, "SELECT 'y', 'text'"));
        assert!(!unstable(subquery, "SELECT 'x', 'blob'"));

        // SQLite gives one row in each order, so two rows are a failure.
        assert!(unstable("SELECT a FROM t LIMIT 1", "SELECT 'y'"));
        assert!(!unstable("SELECT a FROM t LIMIT 1", "SELECT a FROM t"));

        // Each of the first two columns keeps its values in each order, but
        // the values change rows. The third column stays the same.
        let numbered = "SELECT a, row_number() OVER (), 'text' FROM t";
        assert!(unstable(
            numbered,
            "SELECT 'y', 1, 'text' UNION ALL SELECT 'x', 2, 'text'"
        ));
        assert!(!unstable(
            numbered,
            "SELECT 'y', 1, 'blob' UNION ALL SELECT 'x', 2, 'blob'"
        ));
    }

    #[test]
    fn a_query_whose_rows_sqlite_itself_changes_is_unstable() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE t (a, b);
             INSERT INTO t VALUES (1, 0), (2, 0), (3, 1), (4, 1);
             CREATE TABLE big (n);
             INSERT INTO big VALUES (-1), (1), (9223372036854775807);",
        )
        .unwrap();
        let unstable = |sql: &str| {
            let baseline = DifferentialOracle::execute_sqlite(&conn, sql);
            // Turso gives rows too.
            reference_result_is_unstable(&conn, sql, &baseline, &baseline)
        };
        for sql in [
            // A LIMIT without ORDER BY.
            "SELECT a FROM t LIMIT 1",
            // A LIMIT that cuts between rows with the same `b`.
            "SELECT a FROM t ORDER BY b LIMIT 1",
            "SELECT a FROM t ORDER BY b LIMIT 2 OFFSET 1",
            "SELECT (SELECT a FROM t ORDER BY b LIMIT 1)",
            "SELECT count(*) FROM (SELECT a FROM t ORDER BY b LIMIT 3) WHERE a = 3",
            // A subquery in place of a value gives its first row.
            "SELECT (SELECT a FROM t ORDER BY b)",
            "SELECT (SELECT a FROM t)",
            // An aggregate that depends on the order of its input.
            "SELECT group_concat(a) FROM t",
            "SELECT group_concat(a ORDER BY b) FROM t",
            "SELECT group_concat(DISTINCT a ORDER BY b DESC) FROM t",
            // SQLite sorts the values of a DISTINCT, but no rule says so.
            "SELECT group_concat(DISTINCT a) FROM t",
            // An error that depends on the order of the input.
            "SELECT sum(n) FROM big",
            // A function that gives another value on each call.
            "SELECT random()",
        ] {
            assert!(unstable(sql), "{sql}");
        }
        for sql in [
            "SELECT a FROM t",
            "SELECT a FROM t ORDER BY a LIMIT 1",
            "SELECT a FROM t ORDER BY b, a LIMIT 3",
            // The LIMIT cuts between rows that are equal in every column.
            "SELECT b FROM t ORDER BY b LIMIT 1",
            "SELECT count(*), sum(a) FROM t",
            "SELECT (SELECT a FROM t ORDER BY a DESC LIMIT 1)",
            "SELECT (SELECT a FROM t ORDER BY b, a)",
            "SELECT a FROM t WHERE a IN (SELECT a FROM t ORDER BY b)",
            "SELECT group_concat(a ORDER BY a) FROM t",
            "SELECT group_concat(a ORDER BY b, a DESC) FROM t",
            "SELECT sum(n) FROM (SELECT n FROM big ORDER BY n)",
            "SELECT nosuchfunction(a) FROM t",
            // A statement that writes cannot run again.
            "INSERT INTO t VALUES (5, 2) RETURNING a",
        ] {
            assert!(!unstable(sql), "{sql}");
        }
        // The probe leaves the connection as it was.
        let order: i64 = conn
            .query_row("PRAGMA reverse_unordered_selects", [], |row| row.get(0))
            .unwrap();
        assert_eq!(order, 0);
        let rows: i64 = conn
            .query_row("SELECT count(*) FROM t", [], |row| row.get(0))
            .unwrap();
        assert_eq!(rows, 5);
    }

    #[test]
    fn every_limit_gets_all_result_columns_as_order_by_terms() {
        let broken = |sql: &str| with_ties_broken(&tokenize(sql), "DESC").map(|t| render(&t));
        assert_eq!(
            broken("SELECT a, b + 1 FROM t ORDER BY b LIMIT 2").as_deref(),
            Some("SELECT a, b + 1 FROM t ORDER BY b, 1 DESC, 2 DESC LIMIT 2")
        );
        assert_eq!(
            broken("SELECT (SELECT max(a, b) FROM t LIMIT 1), c FROM u").as_deref(),
            Some("SELECT (SELECT max(a, b) FROM t ORDER BY 1 DESC LIMIT 1), c FROM u")
        );
        assert_eq!(
            broken("SELECT (SELECT a FROM t), group_concat(DISTINCT a, '-' ORDER BY b) FROM t")
                .as_deref(),
            Some(
                "SELECT (SELECT a FROM t ORDER BY 1 DESC), \
                 group_concat(DISTINCT a, '-' ORDER BY b, a DESC) FROM t"
            )
        );
        assert_eq!(broken("SELECT a FROM t ORDER BY b"), None);
        assert_eq!(broken("SELECT * FROM t LIMIT 1"), None);
        assert_eq!(broken("SELECT count(a), max(a, b) FROM t"), None);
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
            turso_overflow_gap: None,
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
            turso_overflow_gap: None,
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
            turso_overflow_gap: None,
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
            turso_overflow_gap: None,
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
            turso_overflow_gap: None,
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
    fn an_overflow_in_a_subquery_that_sqlite_skips_is_accepted_without_the_write() {
        let (turso_conn, sqlite_conn) = engine_pair("oracle-subquery-overflow.db");
        let schema = SchemaBuilder::new()
            .table(Table::new(
                "t",
                vec![ColumnDef::new("a", DataType::Integer).primary_key()],
            ))
            .table(Table::new(
                "s",
                vec![ColumnDef::new("x", DataType::Integer)],
            ))
            .build();
        let setup = [
            "CREATE TABLE t(a INTEGER PRIMARY KEY)",
            "CREATE TABLE s(x INTEGER)",
            "INSERT INTO t VALUES (1)",
            "INSERT INTO s VALUES (-9223372036854775808)",
        ];
        for sql in setup {
            DifferentialOracle::execute_turso(&turso_conn, sql);
            DifferentialOracle::execute_sqlite(&sqlite_conn, sql);
        }
        // SQLite never runs the subquery, so it updates the row. Turso runs
        // the subquery, and abs() of the smallest integer overflows.
        let mut write = GeneratedStatement {
            sql: "UPDATE t SET a = 2 WHERE CASE WHEN 1 THEN 1 \
                  ELSE 1 IN (SELECT 1 FROM s WHERE abs(x)) END"
                .to_string(),
            is_ddl: false,
            mutates_data: true,
            has_unordered_limit: false,
            unordered_limit_reason: None,
            check_unnesting_invariant: false,
            written_table: None,
            turso_overflow_gap: Some(KnownGap::SubqueryRunsWhereSqliteSkipsIt),
        };
        let check = |stmt: &GeneratedStatement| {
            check_differential(
                &turso_conn,
                &sqlite_conn,
                &schema,
                stmt,
                false,
                HiddenRowids::Compare,
            )
        };

        assert!(matches!(
            check(&write),
            OracleResult::AcceptedGap(KnownGap::SubqueryRunsWhereSqliteSkipsIt)
        ));
        let unchanged =
            QueryResult::Rows(ResultSet::new(1, vec![Row(vec![QueryValue::Integer(1)])]).unwrap());
        assert_eq!(
            DifferentialOracle::execute_sqlite(&sqlite_conn, "SELECT a FROM t"),
            unchanged
        );

        write.turso_overflow_gap = None;
        assert!(check(&write).is_fail());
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
            OracleResult::Fail(failure) => assert!(
                failure
                    .reason
                    .contains("Post-DML table snapshot mismatch for q"),
                "{failure:?}"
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

    /// The warning covers only the bad text. A row that only Turso has
    /// stands in for a Turso bug next to such text: it is still a failure,
    /// also when the bad text is in RETURNING.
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

        for sql in [
            "SELECT char(55296), (SELECT n FROM t WHERE id = 2)",
            "SELECT * FROM t",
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
            OracleResult::Fail(failure) => assert!(
                failure
                    .reason
                    .contains("Post-DML table snapshot mismatch for u"),
                "{failure:?}"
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
                None,
            ]
        );
        assert_eq!(
            chosen_value_columns(&sqlite_conn, "SELECT rtrim_key FROM p"),
            [None]
        );

        let rtrim = [chosen(RTrim, false)];
        let rows = |values: &[&str]| {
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
        };
        let stmt = select_stmt("SELECT DISTINCT rtrim_key FROM p");
        assert!(
            DifferentialOracle
                .check_with_chosen_values(&stmt, &rows(&["x", "x  "]), &rows(&["x"]), &rtrim)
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
                "SELECT b FROM t UNION ALL SELECT DISTINCT b FROM u",
                vec![chosen(NoCase, false)],
            ),
            (
                "SELECT r, a FROM (SELECT DISTINCT r, 1 AS a FROM t)",
                vec![chosen(RTrim, false), None],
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

    /// A Turso database and a SQLite database after the statements `setup`.
    fn engines_after(setup: &[&str]) -> (Arc<turso_core::Connection>, rusqlite::Connection) {
        // Turso shares a database between the connections that open the
        // same path, so each call has its own path.
        static DATABASES: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let number = DATABASES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let io = Arc::new(MemorySimIO::new(456));
        let turso_db = Database::open_file_with_flags(
            io,
            &format!("oracle-validation-refusal-{number}.db"),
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
        for sql in setup {
            assert!(!DifferentialOracle::execute_turso(&turso_conn, sql).is_error());
            assert!(!DifferentialOracle::execute_sqlite(&sqlite_conn, sql).is_error());
        }
        (turso_conn, sqlite_conn)
    }

    /// The result of the oracle for `sql` as a statement of a script.
    fn check(
        turso_conn: &Arc<turso_core::Connection>,
        sqlite_conn: &rusqlite::Connection,
        sql: &str,
    ) -> OracleResult {
        check_differential(
            turso_conn,
            sqlite_conn,
            &Schema::default(),
            &GeneratedStatement::replayed(sql),
            true,
            HiddenRowids::Compare,
        )
    }

    #[test]
    fn a_write_that_only_turso_refuses_is_a_failure_and_changes_no_database() {
        let (turso_conn, sqlite_conn) =
            engines_after(&["CREATE TABLE t(a)", "INSERT INTO t VALUES (1)"]);
        // SQLite does not look at the CTE, because `0 AND ..` is false
        // without it. Turso refuses the column list of the CTE. By itself,
        // SQLite sets `a` to 2.
        let sql = "WITH cte(x) AS (SELECT 1, 2) \
                   UPDATE t SET a = 2 WHERE NOT (0 AND EXISTS (SELECT * FROM cte))";

        let OracleResult::Fail(failure) = check(&turso_conn, &sqlite_conn, sql) else {
            panic!("the statement must be a failure");
        };
        assert!(
            matches!(failure.divergence, Divergence::TursoRefusal(_)),
            "{failure}"
        );
        for result in [
            DifferentialOracle::execute_turso(&turso_conn, "SELECT a FROM t"),
            DifferentialOracle::execute_sqlite(&sqlite_conn, "SELECT a FROM t"),
        ] {
            assert!(!query_results_differ(
                &result,
                &DifferentialOracle::execute_sqlite(&sqlite_conn, "SELECT 1")
            ));
        }
        assert!(sqlite_conn.is_autocommit());
    }

    #[test]
    fn a_query_that_only_sqlite_refuses_is_a_failure() {
        let (turso_conn, sqlite_conn) =
            engines_after(&["CREATE TABLE t(a)", "INSERT INTO t VALUES (1)"]);
        // SQLite makes `0 AND a` the number 0, and then takes it for the
        // number of a result column.
        let sql = "SELECT a FROM t ORDER BY 0 AND a";

        let OracleResult::Fail(failure) = check(&turso_conn, &sqlite_conn, sql) else {
            panic!("the statement must be a failure");
        };
        // The class of the error does not hold the statement.
        assert_eq!(
            failure.divergence,
            Divergence::ReferenceRefusal(
                "? order by term out of range - should be between ? and ?".to_string()
            )
        );
        // SQLite puts the statement in the error of a statement that it
        // does not prepare.
        let ambiguous = "SELECT a FROM t JOIN t AS u";
        let error = sqlite_conn.prepare(ambiguous).unwrap_err().to_string();
        assert!(error.contains(ambiguous), "{error}");
        assert_eq!(
            without_statement(&error, ambiguous),
            "ambiguous column name: a"
        );
    }

    #[test]
    fn a_statement_that_sqlite_refuses_when_it_runs_is_skipped() {
        let (turso_conn, sqlite_conn) =
            engines_after(&["CREATE TABLE t(a, b)", "CREATE INDEX i ON t(a) WHERE b > 0"]);
        // Turso refuses to prepare the statement. SQLite prepares it and
        // fails when it runs it, so both engines refuse it.
        let sql = "ALTER TABLE t DROP COLUMN a";
        assert!(turso_conn.prepare(sql).is_err());
        assert!(sqlite_conn.prepare(sql).is_ok());

        assert!(check(&turso_conn, &sqlite_conn, sql).is_skipped());
        assert!(!DifferentialOracle::execute_sqlite(&sqlite_conn, "SELECT a FROM t").is_error());
    }

    #[test]
    fn a_statement_that_only_sqlite_runs_stops_at_the_step_limit() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE t(a); INSERT INTO t VALUES (1);")
            .unwrap();
        let count_to = |rows: usize| {
            format!(
                "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < {rows}) \
                 SELECT count(*) FROM c"
            )
        };

        let small = sqlite_result_without_a_change(&conn, &count_to(100));
        assert!(small.is_some_and(|result| !query_results_differ(
            &result,
            &DifferentialOracle::execute_sqlite(&conn, "SELECT 100")
        )));
        assert!(sqlite_result_without_a_change(&conn, &count_to(100_000_000)).is_none());
        // A write that stops at the limit changes nothing, and the
        // connection has no limit after it.
        let write = format!("UPDATE t SET a = ({})", count_to(100_000_000));
        assert!(sqlite_result_without_a_change(&conn, &write).is_none());
        assert!(conn.is_autocommit());
        assert!(!query_results_differ(
            &DifferentialOracle::execute_sqlite(&conn, "SELECT a FROM t"),
            &DifferentialOracle::execute_sqlite(&conn, "SELECT 1")
        ));
        assert!(!DifferentialOracle::execute_sqlite(&conn, &count_to(500_000)).is_error());
    }

    #[test]
    fn a_write_that_only_turso_refuses_in_a_transaction_is_skipped() {
        let (turso_conn, sqlite_conn) =
            engines_after(&["CREATE TABLE t(a)", "INSERT INTO t VALUES (1)", "BEGIN"]);
        let sql = "WITH cte(x) AS (SELECT 1, 2) \
                   UPDATE t SET a = 2 WHERE NOT (0 AND EXISTS (SELECT * FROM cte))";

        match check(&turso_conn, &sqlite_conn, sql) {
            OracleResult::Skipped(reason) => {
                assert!(reason.contains("Statement skipped because EXPLAIN failed"));
                assert!(reason.contains("Turso error=Some"));
                assert!(reason.contains("SQLite error=None"));
            }
            other => panic!("expected skipped statement, got {other:?}"),
        }
        assert!(!sqlite_conn.is_autocommit());
        assert!(!query_results_differ(
            &DifferentialOracle::execute_sqlite(&sqlite_conn, "SELECT a FROM t"),
            &DifferentialOracle::execute_sqlite(&sqlite_conn, "SELECT 1")
        ));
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
                turso_overflow_gap: None,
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
            turso_overflow_gap: None,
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
                turso_overflow_gap: None,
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
